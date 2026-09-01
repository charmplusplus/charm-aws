import boto3
from datetime import datetime, timezone

def get_spot_price(instance_type, region='us-west-2', product_description='Linux/UNIX'):
    ec2 = boto3.client('ec2', region_name=region)
    # Get all AZs in the region
    azs = ec2.describe_availability_zones()['AvailabilityZones']
    prices = {}
    for az in azs:
        az_name = az['ZoneName']
        response = ec2.describe_spot_price_history(
            InstanceTypes=[instance_type],
            ProductDescriptions=[product_description],
            AvailabilityZone=az_name,
            MaxResults=1,
            StartTime=datetime.now(timezone.utc)
        )
        if response['SpotPriceHistory']:
            spot = response['SpotPriceHistory'][0]
            prices[az_name] = float(spot['SpotPrice'])
    return prices

# Example usage:
spot_prices = get_spot_price('t3.medium', region='us-west-2')
print("Spot prices per AZ:", spot_prices)
