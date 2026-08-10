from aws import CharmCloudManager

charm_aws_launcher = CharmCloudManager('/home/aditya/charm.pem', 'us-east-2')

ami_id = 'ami-008b360726cfbeced'
workdir = '/home/ec2-user/charm/examples/charm++/cuda/stencil2d'
#workdir = '/home/ec2-user/charm/examples/charm++/shrink_expand/startup' 16384
#command1 = f'time {workdir}/charmrun_hapi +p%(num_pes)s {workdir}/startup ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command2 = f'time {workdir}/charmrun +p%(num_pes)s {workdir}/startup ++nodelist /tmp/nodelist ++server ++server-port 1234'
command1 = f'time {workdir}/charmrun_hapi +p%(num_pes)s {workdir}/stencil2d -s 65536 -b 8192 -i 30000 -y -r 1 +balancer GreedyCentralLB +LBDebug 3 ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command1 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/jacobi2d -W 131072 -H 131072 -w 16384 -h 16384 -i 100 ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command2 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/jacobi2d -W 131072 -H 131072 -w 8192 -h 8192 -i 100 ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command3 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/jacobi2d -W 131072 -H 131072 -w 4096 -h 4096 -i 100 ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command4 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/jacobi2d -W 131072 -H 131072 -w 2048 -h 2048 -i 100 ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command3 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/jacobi2d -W 16384 -H 16384 -w 1024 -h 1024 -i 10000 -f 100 -b 12000 -m 0 +balancer GreedyRefineLB +LBDebug 3 +LBTestPESpeed ++nodelist /tmp/nodelist ++server ++server-port 1234'
commands = [command1]
#workdir = '/home/ec2-user/charm/examples/charm++/shrink_expand/startup'
#command = f'time {workdir}/charmrun_hapi +p%(num_pes)s {workdir}/startup ++nodelist /tmp/nodelist'
#commands = [command1, command2]

charm_aws_launcher.run(
    ami_id, ["g4dn.xlarge"], 'charm-example',
    commands, total_target_capacity=16, on_demand_count=8,
    key_name='charm',
    subnet_ids=['subnet-0a9bd0e60a998d409'],
    security_group_ids=['sg-01d547bcbf0ba3c13'],
    gpu_enabled=True,
    terminate=False,
    fleet_id='fleet-0e9b083d-0d4f-4951-851c-b8be38a14b6e'
)

# fleet-86475039-ada2-4ca3-9727-4f9aaa92a0b2