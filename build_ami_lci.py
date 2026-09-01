#!/usr/bin/env python3
"""Build the LCI/Reconverse AMI on top of the UCX image.

Launches one instance from the base image, runs setup_aws_lci.sh on it,
snapshots the result, and terminates the builder. The build runs on a larger
instance than the fleet uses; an image is not tied to the instance type it was
made on, only to the architecture.

  python3 build_ami_lci.py                       # build it
  python3 build_ami_lci.py --keep                # leave the builder running
  python3 build_ami_lci.py --instance-id i-...   # reuse a running builder
"""

import argparse
import subprocess
import sys
import time

import boto3

REGION = 'us-east-2'

# An image is not tied to the instance type it was built on, only to the
# architecture, so both profiles build on a larger instance than the fleet uses.
CPU_PROFILE = {
    'ami': 'ami-0e3320e57c1b9136a',     # charm-ucx-norestart-v3, arm64
    'instance': 'c6gn.4xlarge',
    'root_gib': 16,                     # base ships 8 GiB; ~800 MB of new stack
                                        # fits, but not with build headroom
    'setup': 'setup_aws_lci.sh',
    'name': 'charm-lci-norestart',
    'desc': 'Charm++ on Reconverse over LCI, no-restart shrink/expand',
}
GPU_PROFILE = {
    'ami': 'ami-0ad576e9a3d1f6fe3',     # charm-gpu-norestart-cudawarmup, x86_64
    # Built on a wide T4 box for compile speed; the fleet then runs this image
    # on g4dn.xlarge, the same instance type the paper's GPU numbers used. EFA
    # is not requested: with host staging in LCI, device buffers no longer need
    # a provider that can register them.
    'instance': 'g4dn.4xlarge',
    'root_gib': 40,                     # base ships 20 GiB; the CUDA build tree
                                        # is substantially larger than the CPU one
    'setup': 'setup_aws_lci_gpu.sh',
    'name': 'charm-lci-gpu-norestart',
    'desc': 'Charm++ on Reconverse over LCI with CUDA, no-restart shrink/expand',
}
KEY_NAME = 'charm'
KEY_PATH = '/home/aditya/charm.pem'
SUBNET_ID = 'subnet-0a9bd0e60a998d409'
SECURITY_GROUP_ID = 'sg-01d547bcbf0ba3c13'
LCI_REPO = '/home/aditya/lci'           # UIUC-PPL/lci is private; ship a bundle
LCI_BRANCH = 'paw-atm26-shrinkexpand'
BUNDLE = '/tmp/lci.bundle'
# Local commits not yet on the remote, shipped as incremental bundles on top of
# the pushed head so the image matches the working tree.
INCREMENTAL = [
    ('/home/aditya/charm', 'd305ef401', '/tmp/charm-fix.bundle'),
    ('/home/aditya/charm/reconverse', 'a68cc80', '/tmp/reconverse-fix.bundle'),
]
USER = 'ec2-user'

SSH = ['ssh', '-o', 'StrictHostKeyChecking=no', '-o', 'UserKnownHostsFile=/dev/null',
       '-o', 'LogLevel=ERROR', '-i', KEY_PATH]


def log(msg):
    print(f'[ami] {msg}', flush=True)


def launch(ec2, prof):
    log(f"launching {prof['instance']} from {prof['ami']}")
    nic = {
        'DeviceIndex': 0,
        'SubnetId': SUBNET_ID,
        'Groups': [SECURITY_GROUP_ID],
        'AssociatePublicIpAddress': True,
    }
    # The GPU image is gated on the efa provider advertising FI_HMEM, which
    # cannot be observed unless an EFA interface is actually attached.
    if prof.get('efa'):
        nic['InterfaceType'] = 'efa'
    r = ec2.run_instances(
        ImageId=prof['ami'],
        InstanceType=prof['instance'],
        KeyName=KEY_NAME,
        MinCount=1, MaxCount=1,
        NetworkInterfaces=[nic],
        BlockDeviceMappings=[{
            'DeviceName': '/dev/xvda',
            'Ebs': {'VolumeSize': prof['root_gib'], 'VolumeType': 'gp3',
                    'DeleteOnTermination': True},
        }],
        TagSpecifications=[{
            'ResourceType': 'instance',
            'Tags': [{'Key': 'Name', 'Value': prof['name'] + '-builder'}],
        }],
    )
    iid = r['Instances'][0]['InstanceId']
    log(f'instance {iid}, waiting for it to run')
    ec2.get_waiter('instance_running').wait(InstanceIds=[iid])
    return iid


def public_ip(ec2, iid):
    d = ec2.describe_instances(InstanceIds=[iid])
    return d['Reservations'][0]['Instances'][0].get('PublicIpAddress')


def wait_for_ssh(ip, timeout=300):
    log(f'waiting for ssh on {ip}')
    deadline = time.time() + timeout
    while time.time() < deadline:
        p = subprocess.run(SSH + ['-o', 'ConnectTimeout=5', f'{USER}@{ip}', 'true'],
                           capture_output=True)
        if p.returncode == 0:
            log('ssh is up')
            return True
        time.sleep(5)
    return False


def grow_filesystem(ip):
    # The instance boots with the base image's 8 GiB filesystem on a bigger
    # volume until it is grown.
    log('growing the root filesystem')
    subprocess.run(SSH + [f'{USER}@{ip}',
                          'sudo growpart /dev/nvme0n1 1 || true; '
                          'sudo xfs_growfs -d / || sudo resize2fs /dev/nvme0n1p1 || true; '
                          'df -h / | tail -1'], check=False)


def bundle_lci():
    # The builder has no credentials for the private LCI repository, so the
    # branch travels as a bundle. Made fresh each time so the image always
    # matches the local checkout.
    log(f'bundling {LCI_BRANCH} from {LCI_REPO}')
    subprocess.run(['git', '-C', LCI_REPO, 'bundle', 'create', BUNDLE, LCI_BRANCH],
                   check=True, capture_output=True)
    head = subprocess.run(['git', '-C', LCI_REPO, 'rev-parse', '--short', LCI_BRANCH],
                          check=True, capture_output=True, text=True).stdout.strip()
    log(f'bundled LCI at {head}')
    return BUNDLE


def bundle_increments():
    out = []
    for repo, base, path in INCREMENTAL:
        head = subprocess.run(['git', '-C', repo, 'rev-parse', '--short', LCI_BRANCH],
                              check=True, capture_output=True, text=True).stdout.strip()
        if head.startswith(base[:7]):
            log(f'{repo}: nothing local beyond {base}, skipping')
            continue
        subprocess.run(['git', '-C', repo, 'bundle', 'create', path,
                        f'{base}..{LCI_BRANCH}'], check=True, capture_output=True)
        log(f'{repo}: incremental bundle {base}..{head}')
        out.append(path)
    return out


def provision(ip, prof):
    SETUP = prof['setup']
    log(f'copying {SETUP} and the bundles')
    subprocess.run(['scp', '-o', 'StrictHostKeyChecking=no',
                    '-o', 'UserKnownHostsFile=/dev/null', '-o', 'LogLevel=ERROR',
                    '-i', KEY_PATH, SETUP, bundle_lci(), *bundle_increments(),
                    f'{USER}@{ip}:~/'], check=True)
    log('provisioning (this takes a while; output follows)')
    p = subprocess.run(SSH + [f'{USER}@{ip}', f'bash -l ~/{SETUP} 2>&1'])
    if p.returncode != 0:
        raise SystemExit(f'[ami] provisioning failed (rc={p.returncode}); '
                         f'the builder is still up at {ip} for inspection')
    log('provisioning succeeded')


def snapshot(ec2, iid, prof):
    name = f'{prof["name"]}-{time.strftime("%Y%m%d-%H%M%S")}'
    log('stopping the builder for a clean image')
    ec2.stop_instances(InstanceIds=[iid])
    ec2.get_waiter('instance_stopped').wait(InstanceIds=[iid])
    log(f'creating image {name}')
    img = ec2.create_image(
        InstanceId=iid, Name=name, Description=prof['desc'],
    )['ImageId']
    log(f'image {img}, waiting for it to become available')
    ec2.get_waiter('image_available').wait(ImageIds=[img],
                                           WaiterConfig={'Delay': 20, 'MaxAttempts': 90})
    log(f'image available: {img}')
    return img


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--keep', action='store_true',
                    help='leave the builder running instead of terminating it')
    ap.add_argument('--instance-id', help='reuse an existing builder instance')
    ap.add_argument('--no-image', action='store_true',
                    help='provision only, do not snapshot')
    ap.add_argument('--gpu', action='store_true',
                    help='build the CUDA/GPUDirect image instead of the CPU one')
    args = ap.parse_args()
    prof = GPU_PROFILE if args.gpu else CPU_PROFILE

    ec2 = boto3.client('ec2', region_name=REGION)
    iid = args.instance_id or launch(ec2, prof)
    ok = False
    try:
        ip = public_ip(ec2, iid)
        if not wait_for_ssh(ip):
            raise SystemExit(f'[ami] ssh never came up on {ip} ({iid})')
        grow_filesystem(ip)
        provision(ip, prof)
        # The bundle is a build input, not something the image should carry.
        subprocess.run(SSH + [f'{USER}@{ip}',
                              'rm -f ~/*.bundle ~/' + prof['setup']], check=False)
        if args.no_image:
            ok = True
            log(f'provisioned; builder {iid} at {ip}')
            return
        img = snapshot(ec2, iid, prof)
        ok = True
        print(f'\nAMI: {img}')
    finally:
        # A failed build is worth more alive than tidy: the half-finished tree
        # is the only record of what went wrong.
        if args.keep or args.no_image or not ok:
            log(f'leaving builder {iid} running — terminate it when done')
        else:
            log(f'terminating builder {iid}')
            ec2.terminate_instances(InstanceIds=[iid])


if __name__ == '__main__':
    sys.exit(main())
