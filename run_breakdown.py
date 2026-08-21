"""
Measure the no-restart rescale timing breakdown vs. instance count
(paper Section VI-A figure: total + per-stage time, shrink and expand,
at 4/8/16/32 instances).

For each instance count N:
  1. Launch an all-on-demand fleet of N instances (on-demand so no real
     spot interruption perturbs the controlled experiment).
  2. Start jacobi2d through charmrun_elastic (GreedyRefineCentralLB).
  3. For each trial: shrink by the last instance's PEs, wait for the
     "Charm> Rescale timing (PE 0)" block, then expand back onto the
     same instance (send_signal spawns the newcomers), wait again.
  4. Kill the app, terminate the fleet, parse all timing blocks.

Results land in breakdown_results.csv (core columns) and
breakdown_results.json (every segment line of every block).

Parse-only mode (re-extract from existing logs, no AWS calls):
    python run_breakdown.py --parse-only breakdown_n4.out breakdown_n8.out
"""

import argparse
import asyncio
import csv
import json
import os
import re
import subprocess
import sys
import time

from aws import CharmCloudManager

# ---- cluster configuration (mirrors run.py) --------------------------------
KEY_PATH = '/home/aditya/charm.pem'
REGION = 'us-east-2'
KEY_NAME = 'charm'
SUBNET_IDS = ['subnet-0a9bd0e60a998d409']
SECURITY_GROUP_IDS = ['sg-01d547bcbf0ba3c13']
CCS_PORT = 1234

# CPU and GPU fleets run different images holding different Charm++ builds and
# different applications, so image, instance type, application, and every path
# change together. The two profiles below were verified against the live
# images; note the application lives in the BUILD tree on the CPU image but in
# the SOURCE tree on the GPU image, and those are independent copies (only the
# one that was relinked after a runtime rebuild carries the current runtime).
CPU = {
    'ami': 'ami-0e3320e57c1b9136a',
    'build': 'ucx-linux-arm8-openpmix',
    'instance': 'c6gn.large',
    'app_dir': '/home/ec2-user/charm/ucx-linux-arm8-openpmix'
               '/examples/charm++/shrink_expand/jacobi2d-iter',
    'app': 'jacobi2d',
    'client': '/home/ec2-user/charm/ucx-linux-arm8-openpmix'
              '/examples/charm++/shrink_expand/client',
    'args': ('16384 2048 1000000 40 +balancer GreedyRefineCentralLB '
             '+LBDebug 3 +LBPercentMoves 15'),
    'ready': r'starting new iteration',
    'env': '',
}
GPU = {
    'ami': 'ami-0ad576e9a3d1f6fe3',  # hapiExit gate + newcomer CUDA warmup overlap
    'build': 'ucx-linux-x86_64-cuda-openpmix',
    'instance': 'g4dn.xlarge',
    'app_dir': '/home/ec2-user/charm/examples/charm++/cuda/stencil2d',
    'app': 'stencil2d',
    # The GPU image has no client binary in its build tree; this source-tree
    # copy is the only one present and predates the current protocol, so
    # rebuild it on the image before trusting a GPU sweep.
    'client': '/home/ec2-user/charm/examples/charm++/shrink_expand/client',
    # Stencil2D configuration matching the AsHES interruption experiments
    # (gpu_4.out: -s 16384 -b 2048), so the GPU numbers are directly
    # comparable; balancer changed to GreedyRefineCentralLB, the only
    # rescale-safe strategy. Do NOT scale the blocks up: at -b 8192 each
    # chare carries 537 MB of device data and a shrink's whole-GPU
    # evacuation burst OOMs the receiving T4s (immigrateGPU's cudaMalloc
    # fails unchecked and aborts as a missing post buffer).
    # Iteration count raised from AsHES's 30000: at 16+ GPUs an iteration
    # takes ~1.3 ms, so 30000 iterations finish in ~40 s, before three
    # rescale trials can be requested and serviced. The app is killed once
    # its trials are done, so a large count costs nothing at any scale.
    'args': ('-s 16384 -b 2048 -i 1000000 -y -r 1 '
             '+balancer GreedyRefineCentralLB +LBDebug 3'),
    # Chare 0 prints this every 100 iterations. Note stencil2d only reaches
    # AtSync (and so can only rescale) every 1000 iterations.
    'ready': r'\] Iteration \d+',
    # g4dn has no RDMA NIC (inter-node transport is TCP), and gdrcopy's
    # gdr_pin_buffer fails fatally on these virtualized T4s the moment a
    # GPU-resident chare migrates. Disable it; CUDA transfers stage through
    # cuda_copy instead, which is the only useful path over TCP anyway.
    # charmrun_ssh forwards all UCX_* variables to every rank.
    'env': 'UCX_TLS=^gdr_copy',
}


# The LCI/Reconverse image replaces the UCX build, so ~/charm is the Reconverse
# tree and the application lives in the SOURCE example directory (that is where
# the image's provisioning script builds it). Application arguments are kept
# identical to the CPU profile so the numbers are directly comparable to the
# UCX measurements in the paper.
LCI = {
    'ami': 'ami-0e572dfbacd1b5401',
    'build': 'reconverse-linux-arm8',
    'instance': 'c6gn.large',
    'app_dir': '/home/ec2-user/charm/examples/charm++/shrink_expand/jacobi2d-iter',
    'app': 'jacobi2d',
    'client': '/home/ec2-user/charm/examples/charm++/shrink_expand/client',
    'args': CPU['args'],
    'ready': r'starting new iteration',
    # ssh runs a non-login shell, so /etc/profile.d is not read and the ranks
    # would not find liblci or libreconverse. charmrun_ssh forwards
    # LD_LIBRARY_PATH from its own environment to every rank.
    # No CHARM_COORDINATOR_PUSH_RECONFIG: node 0 now fans the committed delta
    # out to survivors over the job's own transport. Turning the coordinator's
    # push back on would be actively harmful, not merely redundant, since the
    # unread RECONFIG frame would be picked up by the next barrier's socket
    # read in place of its reply.
    'env': ('LD_LIBRARY_PATH=/opt/lci/lib64:'
            '/home/ec2-user/charm/reconverse-linux-arm8/lib:'
            '/home/ec2-user/charm/reconverse/build'),
}


# Fixes that postdate the image. The LCI image ships a charmrun_elastic that
# always invokes charmrun, but the Reconverse build's charmrun is the compiled
# netlrts binary, which cannot honour CHARM_LAUNCHER=ssh and so cannot
# bootstrap LCI's PMI. Ship the current script until the image is rebuilt.
LOCAL_FIXES = [('/home/aditya/charm/src/arch/common/charmrun_elastic',
                'charmrun_elastic')]

# Sources that postdate the image and have to be rebuilt on each instance.
# Each entry is (local path, destination name, shell command to rebuild).
# Cheap for a single application file; the alternative is re-cutting the image.
LOCAL_REBUILDS = []
# The GPU image predates the fix that stopped jacobi2d printing once per chare
# per iteration, which would otherwise sit on the critical path of the timings
# being measured. Rebuilding one source on each instance is cheaper than
# re-cutting the image.
_GPU_BUILD = '/home/ec2-user/charm/reconverse-linux-x86_64-cuda'
_STENCIL = '/home/ec2-user/charm/examples/charm++/cuda/stencil2d'
# stencil2d is in the image's source tree but was never built there, and its
# Makefile resolves charmc and the headers relative to a build tree it is not
# sitting in, so both are given explicitly.
# No pipe to tail on the make: the pipeline's status would be tail's, which
# silently turned a failed build into a successful step and left the run to
# fail later with a bare exit 127.
# convcore.cpp carries the fix that makes abort messages reach stderr instead
# of dying in a discarded stdout buffer. Rebuilding libreconverse takes a
# couple of minutes but is the difference between a diagnosable failure and a
# bare exit status.
LCI_GPU_REBUILDS = [
  # LCI first: charm and reconverse link against the installed library.
  (
    '/home/aditya/lci/src/network/ofi/backend_ofi.hpp', 'backend_ofi.hpp',
    f'cp {_STENCIL}/backend_ofi.hpp ~/lci/src/network/ofi/backend_ofi.hpp',
  ),
  (
    '/home/aditya/lci/src/network/ofi/backend_ofi.cpp', 'backend_ofi.cpp',
    f'cp {_STENCIL}/backend_ofi.cpp ~/lci/src/network/ofi/backend_ofi.cpp && '
    f'cmake --build ~/lci/build -j$(nproc) > /tmp/lci_build.log 2>&1 '
    f'|| {{ tail -20 /tmp/lci_build.log >&2; exit 1; }} && '
    f'sudo cmake --install ~/lci/build > /dev/null 2>&1',
  ),
  (
    '/home/aditya/charm/reconverse/src/convcore.cpp',
    'convcore.cpp',
    f'cp {_STENCIL}/convcore.cpp ~/charm/reconverse/src/convcore.cpp',
  ),
  (
    '/home/aditya/charm/reconverse/include/converse.h', 'converse.h',
    f'cp {_STENCIL}/converse.h ~/charm/reconverse/include/converse.h',
  ),
  (
    '/home/aditya/charm/reconverse/src/rescale/rescale.cpp', 'rescale.cpp',
    f'cp {_STENCIL}/rescale.cpp ~/charm/reconverse/src/rescale/rescale.cpp && '
    f'cd {_GPU_BUILD}/_deps/reconverse-build && make -j$(nproc) '
    f'> /tmp/rc_build.log 2>&1 || {{ tail -20 /tmp/rc_build.log >&2; exit 1; }}',
  ),
  (
    '/home/aditya/charm/src/ck-core/cklocation.C', 'cklocation.C',
    f'cp {_STENCIL}/cklocation.C ~/charm/src/ck-core/cklocation.C',
  ),
  (
    '/home/aditya/charm/src/ck-core/init.C', 'init.C',
    f'cp {_STENCIL}/init.C ~/charm/src/ck-core/init.C',
  ),
  (
    '/home/aditya/charm/src/arch/cuda/hybridAPI/hapi_impl.h', 'hapi_impl.h',
    f'cp {_STENCIL}/hapi_impl.h ~/charm/src/arch/cuda/hybridAPI/hapi_impl.h',
  ),
  (
    '/home/aditya/charm/src/arch/cuda/hybridAPI/hapi_impl.cpp', 'hapi_impl.cpp',
    f'cp {_STENCIL}/hapi_impl.cpp ~/charm/src/arch/cuda/hybridAPI/hapi_impl.cpp',
  ),
  (
    '/home/aditya/charm/src/ck-ldb/GreedyRefineCentralLB.C',
    'GreedyRefineCentralLB.C',
    f'cp {_STENCIL}/GreedyRefineCentralLB.C ~/charm/src/ck-ldb/GreedyRefineCentralLB.C',
  ),
  (
    '/home/aditya/charm/src/ck-core/ckrdmadevice.C', 'ckrdmadevice.C',
    f'cp {_STENCIL}/ckrdmadevice.C ~/charm/src/ck-core/ckrdmadevice.C && '
    f'cd {_GPU_BUILD} && make -j$(nproc) > /tmp/ck_build.log 2>&1 '
    f'|| {{ tail -20 /tmp/ck_build.log >&2; exit 1; }}',
  ),
  (
    '/home/aditya/charm/examples/charm++/cuda/stencil2d/stencil2d.cu',
    'stencil2d.cu',
    f'cd {_STENCIL} && make '
    f'CHARMC="{_GPU_BUILD}/bin/charmc -O3 -L/opt/lci/lib64 -llci -llct" '
    f'CUDATOOLKIT_HOME=/usr/local/cuda CHARM_INC="-I{_GPU_BUILD}/include" '
    f'> /tmp/stencil_build.log 2>&1 || {{ tail -20 /tmp/stencil_build.log >&2; '
    f'exit 1; }}; test -x {_STENCIL}/stencil2d',
  ),
]


def push_local_fixes(mgr, workdir):
    scp = ['scp', '-o', 'StrictHostKeyChecking=no',
           '-o', 'UserKnownHostsFile=/dev/null', '-o', 'LogLevel=ERROR',
           '-i', KEY_PATH]
    for src, name in LOCAL_FIXES:
        for inst in mgr.active_instances:
            host = inst.get('public_dns') or inst.get('public_ip')
            subprocess.run(scp + [src, f'ec2-user@{host}:{workdir}/{name}'],
                           check=True)
    for src, name, rebuild in LOCAL_REBUILDS:
        if src is not None:
            for inst in mgr.active_instances:
                host = inst.get('public_dns') or inst.get('public_ip')
                subprocess.run(scp + [src, f'ec2-user@{host}:{workdir}/{name}'],
                               check=True)
        procs = []
        for inst in mgr.active_instances:
            host = inst.get('public_dns') or inst.get('public_ip')
            procs.append(subprocess.Popen(
                ['ssh', '-o', 'StrictHostKeyChecking=no',
                 '-o', 'UserKnownHostsFile=/dev/null', '-o', 'LogLevel=ERROR',
                 '-i', KEY_PATH, f'ec2-user@{host}', rebuild],
                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE))
        for inst, proc in zip(mgr.active_instances, procs):
            _, err = proc.communicate()
            if proc.returncode != 0:
                raise RuntimeError(
                    f'rebuild of {name} failed on {inst["instance_id"]}: '
                    f'{err.decode()[-500:]}')
        print(f'  rebuilt {name} on {len(mgr.active_instances)} instances')

    print(f'  pushed {len(LOCAL_FIXES)} local fix(es) to '
          f'{len(mgr.active_instances)} instances')


# The GPU LCI image. Note the build tree carries the -cuda suffix, since
# ./build appends each option to the directory name. The application is
# stencil2d, which is what the paper's GPU measurements used; those runs had
# GPUDirect disabled (UCX_TLS=^gdr_copy), so reproducing them means the
# host-buffer path, not the gpudirect example.
LCI_GPU = {
    'ami': 'ami-0d42158a51146eef6',
    'build': 'reconverse-linux-x86_64-cuda',
    'instance': 'g4dn.xlarge',          # 1x T4, matching the paper's GPU fleet
    'app_dir': '/home/ec2-user/charm/examples/charm++/cuda/stencil2d',
    'app': 'stencil2d',
    'client': '/home/ec2-user/charm/examples/charm++/shrink_expand/client',
    # The paper's GPU configuration verbatim, so the number is comparable.
    # stencil2d only reaches AtSync every 1000 iterations, so a rescale
    # request waits up to that long to be serviced.
    'args': ('-s 16384 -b 2048 -i 1000000 -y -r 1 '
             '+balancer GreedyRefineCentralLB +LBDebug 3'),
    # Chare 0 prints this every 100 iterations.
    'ready': r'\] Iteration \d+',
    'env': ('LD_LIBRARY_PATH=/opt/lci/lib64:'
            '/home/ec2-user/charm/reconverse-linux-x86_64-cuda/lib:'
            '/usr/local/cuda/lib64 '
            'CHARM_NEWCOMER_WIREUP=' + os.environ.get('WIREUP', '1') +
            (' CHARM_DISABLE_CUPTI=1' if os.environ.get('NOCUPTI') else '')),
}


def coordinator_for(build):
    return f'/home/ec2-user/charm/{build}/bin/charm_coordinator'

# ---- output parsing --------------------------------------------------------
HEADER_RE = re.compile(
    r'Rescale timing \(PE 0\): total=([\d.]+)s restore=([\d.]+)s overhead=([\d.]+)s')
SEGMENT_RE = re.compile(r'^\s+(.+?)\s+\(.*?\)\s*: ([\d.]+)s\s*$')
COMMIT_RE = re.compile(r'coordinator COMMIT: epoch \d+->\d+, (\d+) kills, (\d+) taken')

CSV_COLUMNS = ['instances', 'op', 'trial', 'total_s', 'overhead_s', 'restore_s',
               'orchestration_s', 'commit_s', 'ep_reinit_s', 'post_barrier_s']

CSV_SEGMENT_MAP = {  # timing-block label prefix -> csv column
    'orchestration': 'orchestration_s',
    'coord COMMIT': 'commit_s',
    'ep reinit': 'ep_reinit_s',
    'post barrier': 'post_barrier_s',
}


def parse_timing_blocks(path):
    """Extract every rescale timing block from a charmrun output file.

    Returns a list of dicts: {op, total_s, restore_s, overhead_s,
    segments: {label: seconds}}. op is classified from the nearest
    preceding coordinator COMMIT line (kills > 0 -> shrink, else expand).
    """
    blocks = []
    pending_op = None
    current = None
    with open(path, errors='replace') as f:
        for line in f:
            # EC2 logs prefix every line with the rank, e.g. "[0] "; strip it
            # so the indentation-anchored segment regex still matches.
            line = re.sub(r'^\[\d+\] ?', '', line)
            m = COMMIT_RE.search(line)
            if m:
                kills, taken = int(m.group(1)), int(m.group(2))
                pending_op = 'shrink' if kills > 0 else 'expand'
                continue
            m = HEADER_RE.search(line)
            if m:
                current = {
                    'op': pending_op or 'unknown',
                    'total_s': float(m.group(1)),
                    'restore_s': float(m.group(2)),
                    'overhead_s': float(m.group(3)),
                    'segments': {},
                }
                blocks.append(current)
                pending_op = None
                continue
            if current is not None:
                m = SEGMENT_RE.match(line)
                if m:
                    current['segments'][m.group(1).strip()] = float(m.group(2))
                # Do NOT close the block on an unrelated line: with many ranks
                # writing to one stream, another PE's output interleaves into
                # the indented segment list and would otherwise truncate it
                # (observed at 32 and 64 PEs, losing every segment of a
                # block). The segment pattern is specific enough that the
                # block can safely run until the next COMMIT or timing header.
    return blocks


async def wait_for_blocks(path, count, timeout=600, poll=3):
    """Poll a local output file until it holds `count` timing blocks."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if os.path.exists(path):
            with open(path, errors='replace') as f:
                seen = sum(1 for line in f if HEADER_RE.search(line))
            if seen >= count:
                return seen
        await asyncio.sleep(poll)
    raise TimeoutError(f'{path}: expected {count} timing blocks within {timeout}s')


async def wait_for_pattern(path, pattern, timeout=900, poll=5):
    rex = re.compile(pattern)
    deadline = time.time() + timeout
    while time.time() < deadline:
        if os.path.exists(path):
            with open(path, errors='replace') as f:
                if any(rex.search(line) for line in f):
                    return
        await asyncio.sleep(poll)
    raise TimeoutError(f'{path}: pattern {pattern!r} not seen within {timeout}s')


async def wait_for_ssh(mgr, timeout=600, poll=10):
    """Block until every launched instance accepts SSH.

    The fleet call returns as soon as instances are 'running', which is well
    before sshd is up; GPU images in particular take a while to boot. Without
    this the first remote command fails outright (observed as a connect
    refusal on port 22) and the run proceeds with no application started.
    """
    import socket
    deadline = time.time() + timeout
    pending = [i for i in mgr.active_instances]
    while pending and time.time() < deadline:
        still = []
        for inst in pending:
            host = inst.get('public_dns') or inst.get('public_ip')
            try:
                with socket.create_connection((host, 22), timeout=5):
                    pass
            except OSError:
                still.append(inst)
        pending = still
        if pending:
            await asyncio.sleep(poll)
    if pending:
        raise TimeoutError(f'{len(pending)} instance(s) never accepted SSH '
                           f'within {timeout}s')
    print(f'  all {len(mgr.active_instances)} instances accepting SSH')


# ---- one sweep point -------------------------------------------------------
async def breakdown_for_count(mgr, n_instances, trials, instance_type, app_args,
                              coordinator_bin, terminate, gpu_enabled=False,
                              ami_id=None, workdir=None, app_binary=None,
                              ready_pattern=r'starting new iteration',
                              out_prefix='breakdown', extra_env=''):
    out_base = f'{out_prefix}_n{n_instances}'
    out_path = out_base + '.out'
    cluster = f'charm-breakdown-{n_instances}'

    pg = f'{cluster}-pg-cluster'
    mgr.create_placement_group(pg, strategy='cluster')
    template_id = mgr.create_launch_template(
        template_name=f'{cluster}-template-cluster',
        ami_id=ami_id, key_name=KEY_NAME,
        security_group_ids=SECURITY_GROUP_IDS,
        placement_group=pg,
        user_data='#!/bin/bash\n# none\n',
        replace_existing=True,
        tags=[{'Key': 'Name', 'Value': f'{cluster}-instance'},
              {'Key': 'Cluster', 'Value': cluster}],
    )
    # All on-demand: this is a controlled mechanism benchmark; real spot
    # interruptions mid-experiment would contaminate the timings.
    fleet_id = mgr.launch(
        launch_template_id=template_id,
        total_target_capacity=n_instances,
        on_demand_count=n_instances,
        instance_types=[instance_type],
        spot_allocation_strategy='diversified',
        fleet_type='maintain',
        subnet_ids=SUBNET_IDS,
        gpu_enabled=gpu_enabled,
    )
    time.sleep(10)

    run_task = None
    try:
        # A fleet can come up short (g4dn capacity in a single AZ with a
        # cluster placement group is often tight). Proceeding would silently
        # record a smaller cluster under this point's label, so fail loudly.
        got = len(mgr.active_instances)
        if got != n_instances:
            raise RuntimeError(
                f'fleet fulfilled {got}/{n_instances} instances; refusing to '
                f'record a {got}-instance measurement as n={n_instances}')
        await wait_for_ssh(mgr)
        push_local_fixes(mgr, workdir)
        master = await mgr.write_nodelist_file('/tmp/nodelist', gpu_enabled=gpu_enabled)

        if gpu_enabled:
            num_pes = sum(i.get('gpus', 0) or i['vcpus'] for i in mgr.active_instances)
        else:
            num_pes = sum(i['vcpus'] for i in mgr.active_instances)

        command = (f'{workdir}/charmrun_elastic +p{num_pes} {workdir}/{app_binary} '
                   f'{app_args} ++nodelist /tmp/nodelist '
                   f'++server ++server-port {CCS_PORT}')
        app_info = mgr.parse_charmrun_command(command)

        # Coordinator log outside /dev/shm: the rescale path wipes /dev/shm,
        # which twice destroyed the evidence of a coordinator crash.
        launch_cmd = (f'{extra_env} CHARM_COORDINATOR={coordinator_bin} '
                      f'CHARM_COORDINATOR_LOG=/tmp/charm_coordinator.log '
                      f'CHARM_LAUNCHER=ssh {command}').lstrip()
        print(f'[n={n_instances}] launching: {launch_cmd}')
        run_task = asyncio.create_task(
            mgr.run_command(launch_cmd, master['public_dns'], output_file=out_base))

        # App is up once PE 0 starts iterating.
        await wait_for_pattern(out_path, ready_pattern)
        print(f'[n={n_instances}] application running on {num_pes} PEs')

        expected_blocks = 0
        for trial in range(trials):
            victim = mgr.active_instances[-1]  # never the master (index 0)

            print(f'[n={n_instances}] trial {trial}: shrink '
                  f'(killing {victim["instance_id"]})')
            await mgr.send_signal(master, [victim['instance_id']], [],
                                  app_info, gpu_enabled=gpu_enabled)
            expected_blocks += 1
            await wait_for_blocks(out_path, expected_blocks)

            print(f'[n={n_instances}] trial {trial}: expand '
                  f'(re-adding {victim["instance_id"]})')
            await mgr.send_signal(master, [], [victim],
                                  app_info, gpu_enabled=gpu_enabled)
            expected_blocks += 1
            await wait_for_blocks(out_path, expected_blocks)

            await asyncio.sleep(10)  # let iterations settle between trials

        # Tear the app down on EVERY instance (newcomer processes on
        # re-added instances run outside charmrun's process tree). The
        # [b]racket trick stops pkill from matching its own shell's
        # command line and killing the session mid-command.
        kill_cmd = ("pkill -f '[c]harmrun_elastic'; pkill -f '[j]acobi2d'; "
                    "pkill -f '[c]harm_coordinator'; true")
        for inst in mgr.active_instances:
            try:
                await asyncio.wait_for(
                    mgr.run_command(kill_cmd, inst['public_dns']), timeout=30)
            except (asyncio.TimeoutError, Exception) as e:
                print(f'  teardown pkill on {inst["instance_id"]}: {e!r} (ignored)')
    finally:
        if run_task is not None:
            run_task.cancel()
            try:
                await asyncio.wait_for(run_task, timeout=30)
            except (asyncio.TimeoutError, asyncio.CancelledError, Exception):
                pass
        if terminate:
            mgr.terminate_fleet(fleet_id, terminate_instances=True)
        mgr.active_instances = []
        mgr.interrupted_instances = []

    blocks = parse_timing_blocks(out_path)
    # Blocks arrive strictly in request order because each operation is awaited
    # before the next is sent. The Reconverse path prints no 'coordinator
    # COMMIT' line for the regex to classify on, so trust the request sequence
    # and only fall back to the parsed value if the counts disagree.
    requested = [op for _ in range(trials) for op in ('shrink', 'expand')]
    if len(blocks) == len(requested):
        for b, op in zip(blocks, requested):
            b['op'] = op
    else:
        print(f'[n={n_instances}] WARNING: {len(blocks)} blocks for '
              f'{len(requested)} requested operations; leaving op labels as parsed')
    print(f'[n={n_instances}] parsed {len(blocks)} timing blocks from {out_path}')
    return blocks


def blocks_to_rows(n_instances, blocks):
    rows = []
    trial_counter = {'shrink': 0, 'expand': 0}
    for b in blocks:
        op = b['op']
        row = {
            'instances': n_instances,
            'op': op,
            'trial': trial_counter.get(op, 0),
            'total_s': b['total_s'],
            'overhead_s': b['overhead_s'],
            'restore_s': b['restore_s'],
        }
        trial_counter[op] = trial_counter.get(op, 0) + 1
        for label, col in CSV_SEGMENT_MAP.items():
            row[col] = next((v for k, v in b['segments'].items()
                             if k.startswith(label)), None)
        rows.append(row)
    return rows


SUMMARY_VALUE_COLS = ['total_s', 'overhead_s', 'restore_s', 'orchestration_s',
                      'commit_s', 'ep_reinit_s', 'post_barrier_s']


def summarize(all_rows, warmup_trials):
    """Per-(instances, op) minimum of each value column across trials.
    The minimum is the noise-free estimate of the mechanism cost and is
    inherently robust to the one-time isomalloc/wireup warmup that the
    first rescale pays, so warmup_trials is normally 0. Note the
    per-column minima may come from different trials, so the segment
    minima need not sum exactly to total_min."""
    from collections import defaultdict
    groups = defaultdict(list)
    for r in all_rows:
        if r['trial'] < warmup_trials:
            continue
        groups[(r['instances'], r['op'])].append(r)
    out = []
    for (n, op), rows in sorted(groups.items()):
        entry = {'instances': n, 'op': op, 'trials_used': len(rows)}
        for col in SUMMARY_VALUE_COLS:
            vals = [r[col] for r in rows if r[col] is not None]
            entry[f'{col}_min'] = min(vals) if vals else None
        out.append(entry)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--counts', type=int, nargs='+', default=[4, 8, 16, 32])
    ap.add_argument('--trials', type=int, default=5)
    ap.add_argument('--warmup-trials', type=int, default=0,
                    help='initial trials per op excluded from the summary '
                         '(default 0: the min aggregation is already '
                         'insensitive to first-rescale warmup)')
    ap.add_argument('--lci-gpu', action='store_true',
                    help='LCI/Reconverse GPU fleet: CUDA build, GPUDirect '
                         'jacobi2d, one GPU per instance')
    ap.add_argument('--lci', action='store_true',
                    help='LCI/Reconverse fleet: selects the LCI image, build '
                         'tree, and library path')
    ap.add_argument('--gpu', action='store_true',
                    help='GPU fleet: selects the GPU image, instance type, '
                         'and Charm++ build tree')
    ap.add_argument('--instance-type',
                    help=f"default {CPU['instance']}, or {GPU['instance']} with --gpu")
    ap.add_argument('--ami', help='override the image selected by --gpu')
    ap.add_argument('--build',
                    help=f"Charm++ build holding the coordinator; default "
                         f"{CPU['build']}, or {GPU['build']} with --gpu")
    ap.add_argument('--app-args', help='override the profile application arguments')
    ap.add_argument('--coordinator-bin',
                    help='override the coordinator path derived from --build')
    ap.add_argument('--out-prefix', default='breakdown',
                    help='output file prefix, e.g. breakdown_gpu (default '
                         'breakdown); keeps CPU and GPU runs from colliding')
    ap.add_argument('--no-terminate', action='store_true',
                    help='leave fleets running after the sweep')
    ap.add_argument('--parse-only', nargs='*', metavar='OUTFILE',
                    help='skip AWS entirely; parse existing output files '
                         '(instance count inferred from breakdown_nN.out names)')
    args = ap.parse_args()

    all_rows = []
    all_blocks = {}

    if args.parse_only is not None:
        files = args.parse_only or sorted(
            f for f in os.listdir('.')
            if re.fullmatch(rf'{re.escape(args.out_prefix)}_n\d+\.out', f))
        for path in files:
            m = re.search(r'n(\d+)', os.path.basename(path))
            n = int(m.group(1)) if m else 0
            blocks = parse_timing_blocks(path)
            # Same request-order labelling as a live sweep: the Reconverse path
            # prints no 'coordinator COMMIT' line for the regex to classify on.
            requested = [op for _ in range(args.trials)
                         for op in ('shrink', 'expand')]
            if blocks and len(blocks) == len(requested):
                for b, op in zip(blocks, requested):
                    b['op'] = op
            all_blocks[n] = blocks
            all_rows.extend(blocks_to_rows(n, blocks))
    else:
        if args.lci_gpu:
            profile = LCI_GPU
            args.gpu = True   # PE count follows GPUs, not vCPUs
            LOCAL_REBUILDS.extend(LCI_GPU_REBUILDS)
        else:
            profile = LCI if args.lci else (GPU if args.gpu else CPU)
        ami = args.ami or profile['ami']
        build = args.build or profile['build']
        instance_type = args.instance_type or profile['instance']
        app_args = args.app_args or profile['args']
        coordinator = args.coordinator_bin or coordinator_for(build)
        print(f"image {ami}, {instance_type}, build {build}\n"
              f"app {profile['app_dir']}/{profile['app']} {app_args}")

        mgr = CharmCloudManager(KEY_PATH, REGION)
        # send_signal shells out to the client binary to trigger each
        # shrink/expand, so it must match the running protocol.
        mgr.client_path = profile['client']
        mgr.newcomer_env = profile.get('env', '')
        for n in args.counts:
            blocks = asyncio.run(breakdown_for_count(
                mgr, n, args.trials, instance_type, app_args,
                coordinator, terminate=not args.no_terminate,
                gpu_enabled=args.gpu, ami_id=ami,
                workdir=profile['app_dir'], app_binary=profile['app'],
                ready_pattern=profile['ready'], out_prefix=args.out_prefix,
                extra_env=profile.get('env', '')))
            all_blocks[n] = blocks
            all_rows.extend(blocks_to_rows(n, blocks))

    if not all_rows:
        print('no timing blocks found', file=sys.stderr)
        sys.exit(1)

    with open(f'{args.out_prefix}_results.csv', 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=CSV_COLUMNS)
        w.writeheader()
        w.writerows(all_rows)
    with open(f'{args.out_prefix}_results.json', 'w') as f:
        json.dump({str(k): v for k, v in all_blocks.items()}, f, indent=2)

    print(f'wrote {args.out_prefix}_results.csv ({len(all_rows)} rows) '
          f'and {args.out_prefix}_results.json')
    for row in all_rows:
        print(f"  n={row['instances']} {row['op']} trial {row['trial']}: "
              f"total={row['total_s']*1e3:.2f}ms "
              f"commit={1e3*(row['commit_s'] or 0):.2f}ms "
              f"ep_reinit={1e3*(row['ep_reinit_s'] or 0):.3f}ms")

    summary = summarize(all_rows, args.warmup_trials)
    if summary:
        fieldnames = list(summary[0].keys())
        with open(f'{args.out_prefix}_summary.csv', 'w', newline='') as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(summary)
        print(f'wrote {args.out_prefix}_summary.csv (min over trials, '
              f'warmup trials excluded: {args.warmup_trials})')
        for s in summary:
            print(f"  n={s['instances']:3d} {s['op']:6s} "
                  f"({s['trials_used']} trials, min): "
                  f"total={1e3*s['total_s_min']:.2f}ms "
                  f"ep_reinit={1e3*(s['ep_reinit_s_min'] or 0):.2f}ms "
                  f"commit={1e3*(s['commit_s_min'] or 0):.2f}ms")


if __name__ == '__main__':
    main()
