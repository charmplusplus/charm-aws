from aws import CharmCloudManager

charm_aws_launcher = CharmCloudManager('/home/aditya/charm.pem', 'us-east-2')

ami_id = 'ami-0f54ed23d46c8243b'
workdir = '/home/ec2-user/charm/examples/charm++/cuda/gpudirect/jacobi2d'
#workdir = '/home/ec2-user/charm/examples/charm++/shrink_expand/startup' 16384
#command1 = f'time {workdir}/charmrun_hapi +p%(num_pes)s {workdir}/startup ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command2 = f'time {workdir}/charmrun +p%(num_pes)s {workdir}/startup ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command1 = f'time {workdir}/charmrun_hapi +p%(num_pes)s {workdir}/stencil2d -s 16384 -b 2048 -i 60000 -y -r 1 +balancer GreedyCentralLB +LBDebug 3 ++nodelist /tmp/nodelist ++server ++server-port 1234'
command1 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/jacobi2d -W 131072 -H 131072 -w 16384 -h 16384 -i 100 ++nodelist /tmp/nodelist ++server ++server-port 1234'
command2 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/jacobi2d -W 131072 -H 131072 -w 8192 -h 8192 -i 100 ++nodelist /tmp/nodelist ++server ++server-port 1234'
command3 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/jacobi2d -W 131072 -H 131072 -w 4096 -h 4096 -i 100 ++nodelist /tmp/nodelist ++server ++server-port 1234'
command4 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/jacobi2d -W 131072 -H 131072 -w 2048 -h 2048 -i 100 ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command3 = f'{workdir}/charmrun_hapi +p%(num_pes)s {workdir}/jacobi2d -W 16384 -H 16384 -w 1024 -h 1024 -i 10000 -f 100 -b 12000 -m 0 +balancer GreedyRefineLB +LBDebug 3 +LBTestPESpeed ++nodelist /tmp/nodelist ++server ++server-port 1234'
commands = [command1, command2, command3, command4]
#workdir = '/home/ec2-user/charm/examples/charm++/shrink_expand/startup'
#command = f'time {workdir}/charmrun_hapi +p%(num_pes)s {workdir}/startup ++nodelist /tmp/nodelist'
#commands = [command1, command2]

charm_aws_launcher.run(
    ami_id, ["g4dn.metal"], 'charm-example',
    commands, total_target_capacity=64, on_demand_count=8,
    key_name='charm',
    subnet_ids=['subnet-0a9bd0e60a998d409'],
    security_group_ids=['sg-01d547bcbf0ba3c13'],
    gpu_enabled=True,
    terminate=False,
    #fleet_id='fleet-80f93629-8e26-4a08-8009-f3a63dddcf5d'
)

# fleet-86475039-ada2-4ca3-9727-4f9aaa92a0b2