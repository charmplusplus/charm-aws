from aws import CharmCloudManager
import sys

charm_aws_launcher = CharmCloudManager('/home/aditya/charm.pem')

charm_aws_launcher.terminate_fleet(sys.argv[1])
