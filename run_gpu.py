from aws import CharmCloudManager

charm_aws_launcher = CharmCloudManager('/home/aditya/charm.pem', 'us-east-2')

ami_id = 'ami-021adb7c00ab19e17'
workdir = '/home/ec2-user/charm/examples/charm++/cuda/stencil2d'
#workdir = '/home/ec2-user/charm/examples/charm++/shrink_expand/startup'
#command1 = f'time {workdir}/charmrun_hapi +p%(num_pes)s {workdir}/startup ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command2 = f'time {workdir}/charmrun +p%(num_pes)s {workdir}/startup ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command1 = f'time {workdir}/charmrun_hapi +p%(num_pes)s {workdir}/stencil2d -s 16384 -b 2048 -i 60000 -y -r 1 +balancer GreedyCentralLB +LBDebug 3 ++nodelist /tmp/nodelist ++server ++server-port 1234'
command1 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/stencil2d -s 8192 -b 4096 -i 1000 -y -r 1 +balancer GreedyCentralLB +LBDebug 3 ++nodelist /tmp/nodelist ++server ++server-port 1234'
command2 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/stencil2d -s 8192 -b 2048 -i 1000 -y -r 1 +balancer GreedyCentralLB +LBDebug 3 ++nodelist /tmp/nodelist ++server ++server-port 1234'
command3 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/stencil2d -s 8192 -b 1024 -i 1000 -y -r 1 +balancer GreedyCentralLB +LBDebug 3 ++nodelist /tmp/nodelist ++server ++server-port 1234'
command4 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/stencil2d -s 8192 -b 512 -i 1000 -y -r 1 +balancer GreedyCentralLB +LBDebug 3 ++nodelist /tmp/nodelist ++server ++server-port 1234'
commands = [command1, command2, command3, command4]
#workdir = '/home/ec2-user/charm/examples/charm++/shrink_expand/startup'
#command = f'time {workdir}/charmrun_hapi +p%(num_pes)s {workdir}/startup ++nodelist /tmp/nodelist'
#commands = [command1, command2]

charm_aws_launcher.run(
    ami_id, ["g4dn.xlarge"], 'charm-example',
    commands, total_target_capacity=4, on_demand_count=1,
    key_name='charm',
    subnet_ids=['subnet-0a9bd0e60a998d409'],
    security_group_ids=['sg-01d547bcbf0ba3c13'],
    gpu_enabled=True
)

# fleet-2e562ba4-8f36-4f6d-99b3-5a0d49143239