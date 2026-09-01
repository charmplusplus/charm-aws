import boto3
from datetime import datetime, timezone

# Parameters
region = 'us-east-1'
instance_type = 'c5.2xlarge'
product_description = 'Linux/UNIX'

# On-demand price from public sources (as of April 2025)
ON_DEMAND_PRICE = 0.17  # USD/hour for c5.xlarge in us-east-1 [1][3][4]

# Boto3 EC2 client
ec2 = boto3.client('ec2', region_name=region)

# Get latest spot price
response = ec2.describe_spot_price_history(
    InstanceTypes=[instance_type],
    ProductDescriptions=[product_description],
    StartTime=datetime.now(timezone.utc),
    MaxResults=1
)

spot_price = None
az = None
timestamp = None
for price in response['SpotPriceHistory']:
    spot_price = float(price['SpotPrice'])
    az = price['AvailabilityZone']
    timestamp = price['Timestamp']

print(f"Instance type: {instance_type}")
print(f"Region: {region}")
print(f"Availability Zone: {az}")
print(f"Spot price (latest): ${spot_price:.4f} USD/hour (as of {timestamp})")
print(f"On-demand price:     ${ON_DEMAND_PRICE:.4f} USD/hour")