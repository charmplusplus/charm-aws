from aws import CharmCloudManager

charm_aws_launcher = CharmCloudManager('/home/aditya/charm.pem', 'us-east-2')

ami_id = 'ami-0405b8753fd6eca8c' #ami-099155005c8fd8625
#workdir = '/home/ec2-user/leanmd'
#workdir = '/home/ec2-user/leanmd/'
workdir = '/home/ec2-user/charm/examples/charm++/shrink_expand/jacobi2d-iter'
# command1 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/jacobi2d 16384 8192 200 ++nodelist /tmp/nodelist ++server ++server-port 1234'
# command2 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/jacobi2d 16384 4096 200 ++nodelist /tmp/nodelist ++server ++server-port 1234'
# command3 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/jacobi2d 16384 2048 200 ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command4 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/jacobi2d 16384 1024 200 ++nodelist /tmp/nodelist ++server ++server-port 1234'
command2 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/jacobi2d 16384 2048 20 40 +balancer GreedyRefineCentralLB +LBDebug 3 +LBPercentMoves 15 ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command3 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/jacobi2d 65536 1024 1000 +balancer GreedyRefineLB +LBDebug 3 ++nodelist /tmp/nodelist ++server ++server-port 1234 +LBTestPESpeed'
#workdir = '/home/ec2-user/charm/examples/charm++/speeds'
#command1 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/leanmd 8 8 8 500 10 100 ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command2 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/leanmd 8 8 8 500 10 100 +balancer GreedyRefineLB +LBDebug 3 ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command3 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/leanmd 8 8 8 500 10 100 +balancer GreedyRefineLB +LBDebug 3 +LBTestPESpeed ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command3 = f'cat /var/log/efs-setup.log && cat /var/log/amazon/efs/mount.log && mount | grep efs'
#command2 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/../../shrink_expand/startup/startup ++nodelist /tmp/nodelist'
#command1 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/stencil2d -s 16384 -b 2048 -i 60000 -y -r 1 +balancer GreedyCentralLB +LBDebug 3 +shrinkexpand_basedir /mnt/efs ++nodelist /tmp/nodelist ++server ++server-port 1234'
#command2 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/jacobi2d 65536 2048 500 100 ++nodelist /tmp/nodelist ++server ++server-port 1234 +balancer GreedyRefineLB +LBTestPESpeed'
#command3 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/jacobi2d 65536 1024 500 100 ++nodelist /tmp/nodelist ++server ++server-port 1234 +balancer GreedyRefineLB +LBTestPESpeed'
#command4 = f'{workdir}/charmrun_elastic +p%(num_pes)s {workdir}/jacobi2d 65536 512 500 100 ++nodelist /tmp/nodelist ++server ++server-port 1234 +balancer GreedyRefineLB +LBTestPESpeed'
#commands = [command1, command2, command3, command4]
#commands = [command3, command2, command1]
commands = [command2]
# ["c5.large", "c5.xlarge", "c5.2xlarge", "c5.4xlarge", "c5.9xlarge", "c5.12xlarge", "c5.18xlarge", "c5.24xlarge", "c5.metal",
#     "c5a.large", "c5a.xlarge", "c5a.2xlarge", "c5a.4xlarge", "c5a.8xlarge", "c5a.12xlarge", "c5a.16xlarge", "c5a.24xlarge",
#     "c5ad.large", "c5ad.xlarge", "c5ad.2xlarge", "c5ad.4xlarge", "c5ad.8xlarge", "c5ad.12xlarge", "c5ad.16xlarge", "c5ad.24xlarge",
#     "c5d.large", "c5d.xlarge", "c5d.2xlarge", "c5d.4xlarge", "c5d.9xlarge", "c5d.12xlarge", "c5d.18xlarge", "c5d.24xlarge", "c5d.metal",
#     "c4.large", "c4.xlarge", "c4.2xlarge", "c4.4xlarge", "c4.8xlarge"] fleet-a36767bf-9d0f-45d4-a230-bd3e069a39db

instance_types_arm = [
    "a1.medium", "a1.large",
    "c6g.medium",
    "c6g.large",
    "c6g.xlarge",
    "c6g.2xlarge",
    "c6g.4xlarge",
    "c6g.8xlarge",
    #"c6g.12xlarge",
    #"c6g.16xlarge",
    #"c6g.metal",
    "c7g.medium",
    "c7g.large",
    "c7g.xlarge",
    "c7g.2xlarge",
    "c7g.4xlarge",
    "c7g.8xlarge",
    "c7g.12xlarge",
    "c7g.16xlarge",
    #"c7g.metal",
    "c6gn.medium",
    "c6gn.large",
    "c6gn.xlarge",
    "c6gn.2xlarge",
    "c6gn.4xlarge",
    "c6gn.8xlarge",
    #"c6gn.12xlarge",
    #"c6gn.16xlarge",
]

instance_types_x86_all = [
    "c7i.large", "c7i.xlarge", "c7i.2xlarge", "c7i.4xlarge", "c7i.8xlarge", "c7i.12xlarge", "c7i.16xlarge", "c7i.24xlarge", "c7i.48xlarge",
    "c5a.large", "c5a.xlarge", "c5a.2xlarge", "c5a.4xlarge", "c5a.8xlarge", "c5a.12xlarge", "c5a.16xlarge",
    #"c6i.large", "c6i.xlarge", "c6i.2xlarge", "c6i.4xlarge", "c6i.8xlarge", "c6i.12xlarge", "c6i.16xlarge", "c6i.24xlarge", "c6i.32xlarge", "c6i.metal",
    #"c5d.8xlarge", 
    "c5ad.8xlarge", 
    #"c5.8xlarge",
    "c6a.large", "c6a.xlarge", "c6a.2xlarge", "c6a.4xlarge", "c6a.8xlarge", "c6a.12xlarge", "c6a.16xlarge", "c6a.24xlarge", "c6a.32xlarge", "c6a.48xlarge",
    #"c6id.large", "c6id.xlarge", "c6id.2xlarge", "c6id.4xlarge", "c6id.8xlarge", "c6id.12xlarge", "c6id.16xlarge", "c6id.24xlarge", "c6id.32xlarge", "c6id.metal",
]

instance_types_x86_large = [t for t in instance_types_x86_all if t.endswith('.xlarge')]

charm_aws_launcher.run(
    ami_id, ["c6gn.large"], 'charm-example',
    commands, total_target_capacity=4, on_demand_count=1,
    key_name='charm',
    subnet_ids=['subnet-0a9bd0e60a998d409'],
    security_group_ids=['sg-01d547bcbf0ba3c13'],
    terminate=False,
    #fleet_id='fleet-8551c09e-66c4-4528-ae06-a523e82c5dc8'
)


#fleet-736c4b09-6e56-45a5-bc36-3f49da4de8dc