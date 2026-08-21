import boto3
import base64
import os
import time
import paramiko
import sys
import asyncio
import asyncssh
import json
from datetime import datetime, timedelta


class CharmCloudManager:
    """A class to launch and manage AWS EC2 instances for Charm++ applications."""
    
    def __init__(self, key_path, region_name='us-east-2'):
        """
        Initialize the CharmCloudManager.
        
        Args:
            region_name (str): AWS region to use (default: 'us-east-1')
        """
        self.key_path = key_path
        self.region_name = region_name
        self.active_instances = []
        self.interrupted_instances = []

    def create_placement_group(self, group_name, strategy='cluster'):
        """
        Create a placement group with the specified strategy.
        
        Args:
            group_name (str): Name for the placement group
            strategy (str): Placement strategy ('cluster', 'spread', or 'partition')
            
        Returns:
            str: Name of the created placement group
        """
        ec2_client = boto3.client('ec2', region_name=self.region_name)
        
        try:
            ec2_client.create_placement_group(
                GroupName=group_name,
                Strategy=strategy
            )
            print(f"Created placement group: {group_name} with strategy: {strategy}")
            return group_name
        except ec2_client.exceptions.ClientError as e:
            if 'already exists' in str(e):
                print(f"Placement group {group_name} already exists")
                return group_name
            else:
                print(f"Error creating placement group: {e}")
                raise

    def create_launch_template(
            self,
            template_name,
            ami_id,
            key_name=None,
            security_group_ids=None,
            placement_group=None,
            user_data=None,
            iam_instance_profile=None,
            ebs_optimized=False,
            network_interfaces=None,
            tags=None,
            replace_existing=True
    ):
        """
        Create a launch template with specified parameters including placement group.
        
        Args:
            template_name (str): Name for the launch template
            ami_id (str): AMI ID to use
            instance_types (list): List of instance types (used in fleet overrides, not template)
            key_name (str): SSH key pair name
            security_group_ids (list): List of security group IDs
            placement_group (str): Placement group name
            user_data (str): User data script (will be base64 encoded)
            iam_instance_profile (str): IAM instance profile name or ARN
            ebs_optimized (bool): Whether to enable EBS optimization
            network_interfaces (list): Network interface specifications
            tags (list): List of tags for the instance
            replace_existing (bool): Whether to replace existing template with same name (default: True)
            
        Returns:
            str: ID of the created launch template
        """
        ec2_client = boto3.client('ec2', region_name=self.region_name)
        
        # Prepare launch template data
        launch_template_data = {
            'ImageId': ami_id,
            'EbsOptimized': ebs_optimized
        }
        
        # For instance type overrides, we don't specify InstanceType in the launch template
        # The instance types will be specified in the fleet overrides instead

        # Add placement group if specified
        if placement_group:
            launch_template_data['Placement'] = {
                'GroupName': placement_group
            }
        
        # Add optional parameters if provided
        if key_name:
            launch_template_data['KeyName'] = key_name
        
        if security_group_ids:
            launch_template_data['SecurityGroupIds'] = security_group_ids
        
        if user_data:
            # Base64 encode the user data
            encoded_user_data = base64.b64encode(
                user_data.encode('utf-8')).decode('utf-8')
            launch_template_data['UserData'] = encoded_user_data
        
        if iam_instance_profile:
            if iam_instance_profile.startswith('arn:'):
                launch_template_data['IamInstanceProfile'] = {
                    'Arn': iam_instance_profile
                }
            else:
                launch_template_data['IamInstanceProfile'] = {
                    'Name': iam_instance_profile
                }
        else:
            # Create instance profile
            iam_client = boto3.client('iam', region_name=self.region_name)
            try:
                instance_profile = iam_client.create_instance_profile(
                    InstanceProfileName='charm-instance-profile2'
                )

                # Attach role to instance profile
                iam_client.add_role_to_instance_profile(
                    InstanceProfileName='charm-instance-profile2',
                    RoleName='ec2-hpc'  # Use your existing role name
                )

                launch_template_data['IamInstanceProfile'] = {
                    'Name': 'charm-instance-profile2'
                }
            except:
                print("Instance profile already exists or role is already attached")

        
        if network_interfaces:
            launch_template_data['NetworkInterfaces'] = network_interfaces
        
        if tags:
            launch_template_data['TagSpecifications'] = [
                {
                    'ResourceType': 'instance',
                    'Tags': tags
                }
            ]
        
        try:
            response = ec2_client.create_launch_template(
                LaunchTemplateName=template_name,
                VersionDescription='Initial version',
                LaunchTemplateData=launch_template_data
            )
            
            template_id = response['LaunchTemplate']['LaunchTemplateId']
            print(f"Created launch template: {template_name} (ID: {template_id})")
            return template_id
        except ec2_client.exceptions.ClientError as e:
            if 'already in use' in str(e):
                if replace_existing:
                    print(f"Launch template {template_name} already exists, deleting and recreating...")
                    
                    # Delete the existing template using our helper method
                    self.delete_launch_template(template_name)
                    
                    # Wait a moment for deletion to complete
                    time.sleep(2)
                    
                    # Create the new template
                    response = ec2_client.create_launch_template(
                        LaunchTemplateName=template_name,
                        VersionDescription='Initial version',
                        LaunchTemplateData=launch_template_data
                    )
                    
                    template_id = response['LaunchTemplate']['LaunchTemplateId']
                    print(f"Created new launch template: {template_name} (ID: {template_id})")
                    return template_id
                else:
                    # Return existing template ID if not replacing
                    print(f"Launch template {template_name} already exists, using existing template")
                    response = ec2_client.describe_launch_templates(
                        LaunchTemplateNames=[template_name]
                    )
                    template_id = response['LaunchTemplates'][0]['LaunchTemplateId']
                    return template_id
            else:
                print(f"Error creating launch template: {e}")
                raise

    def delete_launch_template(self, template_name):
        """
        Delete a launch template by name.
        
        Args:
            template_name (str): Name of the launch template to delete
            
        Returns:
            bool: True if deleted successfully, False if template doesn't exist
        """
        ec2_client = boto3.client('ec2', region_name=self.region_name)
        
        try:
            # First, check if the template exists
            response = ec2_client.describe_launch_templates(
                LaunchTemplateNames=[template_name]
            )
            
            if not response['LaunchTemplates']:
                print(f"Launch template {template_name} does not exist")
                return False
                
            template_id = response['LaunchTemplates'][0]['LaunchTemplateId']
            
            # Delete the template
            ec2_client.delete_launch_template(
                LaunchTemplateId=template_id
            )
            print(f"Successfully deleted launch template: {template_name} (ID: {template_id})")
            return True
            
        except ec2_client.exceptions.ClientError as e:
            if 'does not exist' in str(e).lower():
                print(f"Launch template {template_name} does not exist")
                return False
            else:
                print(f"Error deleting launch template {template_name}: {e}")
                raise
        except Exception as e:
            print(f"Unexpected error deleting launch template {template_name}: {e}")
            raise

    def launch(
            self,
            launch_template_id,
            total_target_capacity,
            on_demand_count=1,  # Number of on-demand instances
            instance_types=None,
            spot_allocation_strategy='capacity-optimized',
            fleet_type='instant',
            subnet_ids=None,
            gpu_enabled=False,
            fleet_id=None
    ):
        """
        Launch an EC2 Fleet with a mix of on-demand and spot instances.
        
        Args:
            launch_template_id (str): ID of the launch template to use
            total_target_capacity (int): Total target capacity (instances, vCPUs, or GPUs)
            on_demand_count (int): Number of on-demand instances (rest will be spot)
            instance_types (list): List of instance types to consider
            spot_allocation_strategy (str): Strategy for allocating spot instances
            fleet_type (str): Type of fleet ('instant', 'request', or 'maintain')
            subnet_ids (list): List of subnet IDs to launch instances in
            gpu_enabled (bool): If True, use GPU count for target capacity, otherwise use vCPU count
            
        Returns:
            dict: Contains fleet response and detailed information about launched 
                  instances
        """
        ec2_client = boto3.client('ec2', region_name=self.region_name)
        
        # When gpu_enabled=True, total_target_capacity represents total GPU count
        # We need to calculate the equivalent number of instances needed
        if gpu_enabled and instance_types:
            # Check if any of the instance types have GPUs
            gpu_info = self.get_gpus(instance_types)
            has_gpu_instances = any(gpu_count > 0 for gpu_count in gpu_info.values())
            
            if has_gpu_instances:
                # For GPU instances, calculate required instances from target GPU count
                # Use the first GPU instance type to estimate
                gpu_instance_types = [itype for itype in instance_types if gpu_info.get(itype, 0) > 0]
                if gpu_instance_types:
                    # Use the first GPU instance type for calculation
                    gpus_per_instance = gpu_info[gpu_instance_types[0]]
                    target_instances = max(1, total_target_capacity // gpus_per_instance)
                    if total_target_capacity % gpus_per_instance != 0:
                        target_instances += 1  # Round up to ensure we get at least the target GPU count
                    
                    print(f"GPU-enabled mode: targeting {total_target_capacity} GPUs")
                    print(f"Estimated {target_instances} instances needed ({gpus_per_instance} GPUs per instance)")
                    
                    # Update target capacity to be instance count
                    actual_target_capacity = target_instances
                    target_capacity_unit_type = 'units'
                else:
                    # No GPU instances found, fall back to vCPU mode
                    actual_target_capacity = total_target_capacity
                    target_capacity_unit_type = 'vcpu'
                    print(f"No GPU instances found, using vCPU mode")
            else:
                # No GPU instances detected
                actual_target_capacity = total_target_capacity
                target_capacity_unit_type = 'vcpu'
                print(f"No GPU instances detected, using vCPU mode")
        else:
            # Standard vCPU mode
            actual_target_capacity = total_target_capacity
            target_capacity_unit_type = 'vcpu'
            print(f"Using vCPU count for target capacity")
        
        # Calculate spot count
        spot_count = max(0, actual_target_capacity - on_demand_count)
        
        # Create launch template configuration
        # Create launch template configuration with instance type overrides
        launch_template_config = {
            'LaunchTemplateSpecification': {
                'LaunchTemplateId': launch_template_id,
                'Version': '$Latest'
            }
        }
        
        # Create overrides for instance types and subnets
        overrides = []
        
        if instance_types and subnet_ids:
            # Create override for each combination of instance type and subnet
            for i, instance_type in enumerate(instance_types):
                for subnet_id in subnet_ids:
                    overrides.append({
                        "InstanceType": instance_type,
                        "SubnetId": subnet_id,
                        "Priority": 10 * (len(instance_types) - i)
                    })
        elif instance_types:
            # Only instance types specified, no subnet constraints
            for i, instance_type in enumerate(instance_types):
                overrides.append({
                    "InstanceType": instance_type,
                    "Priority": len(instance_types) - i # Higher priority for earlier types
                })
        elif subnet_ids:
            # Only subnets specified, no instance type constraints  
            for subnet_id in subnet_ids:
                overrides.append({
                    "SubnetId": subnet_id
                })
        
        if overrides:
            launch_template_config['Overrides'] = overrides
        
        launch_template_configs = [launch_template_config]
        
        # Prepare fleet specifications
        fleet_specs = {
            'LaunchTemplateConfigs': launch_template_configs,
            'TargetCapacitySpecification': {
                #'TargetCapacityUnitType': target_capacity_unit_type,
                'TotalTargetCapacity': actual_target_capacity,
                'OnDemandTargetCapacity': on_demand_count,
                'SpotTargetCapacity': spot_count,
                # Set default to on-demand to prioritize on-demand allocation
                'DefaultTargetCapacityType': 'spot',
            },
            'Type': fleet_type
        }
        
        # Add spot options
        if spot_count > 0:
            fleet_specs['SpotOptions'] = {
                'AllocationStrategy': spot_allocation_strategy,  # Better for price per unit (vCPU/GPU)
                'InstanceInterruptionBehavior': 'terminate'
            }
        
        # Add on-demand options
        if on_demand_count > 0:
            fleet_specs['OnDemandOptions'] = {
                'AllocationStrategy': 'prioritized',  # Prioritizes instance types in order specified
                'SingleInstanceType': False,  # Allow multiple instance types
                'MinTargetCapacity': max(1, on_demand_count)  # Ensure minimum on-demand capacity
            }
        
        try:
            # Create the fleet
            if fleet_type == "maintain":
                fleet_specs["ReplaceUnhealthyInstances"] = False
                fleet_specs["ExcessCapacityTerminationPolicy"] = 'no-termination'
            print(fleet_specs)
            if fleet_id is None:
                fleet_response = ec2_client.create_fleet(**fleet_specs)
                fleet_id = fleet_response['FleetId']
                print(
                    f"Successfully created EC2 Fleet {fleet_id} with "
                    f"{on_demand_count} on-demand and {spot_count} spot instances"
                )
                time.sleep(30)
            else:
                print(f"Using existing fleet ID: {fleet_id}")
                fleet_response = {'FleetId': fleet_id}

            print(fleet_response)
            
            # Get detailed information about the instances
            instances_info = {
                'on_demand_instances': [],
                'spot_instances': [],
                'all_instances': []
            }
            
            # For instant fleets, we need to use describe_fleets 
            # to get instance information
            if fleet_type == 'instant':
                time.sleep(5)
                fleet_details = ec2_client.describe_fleets(FleetIds=[fleet_id])
                print(fleet_details)
                
                if fleet_details['Fleets']:
                    fleet = fleet_details['Fleets'][0]
                    if 'Instances' in fleet:
                        # Get on-demand instances
                        for instances_data in fleet['Instances']:
                            if instances_data['Lifecycle'] == 'on-demand':
                                instance_ids = instances_data['InstanceIds']
                                for instance_id in instance_ids:
                                    instances_info['on_demand_instances'].append({
                                        'instance_id': instance_id,
                                        'instance_type': instances_data.get('InstanceType', 'N/A'),
                                        'lifecycle': 'on-demand'
                                    })
                                    instances_info['all_instances'].append(instance_id)
                            elif instances_data['Lifecycle'] == 'spot':
                                instance_ids = instances_data['InstanceIds']
                                for instance_id in instance_ids:
                                    instances_info['spot_instances'].append({
                                        'instance_id': instance_id,
                                        'instance_type': instances_data.get('InstanceType', 'N/A'),
                                        'lifecycle': 'spot',
                                    })
                                    instances_info['all_instances'].append(instance_id)

                print(instances_info['all_instances'])
            # For non-instant fleets, use describe_fleet_instances
            else:
                fleet_instances = ec2_client.describe_fleet_instances(
                    FleetId=fleet_id
                )
                print(fleet_instances)
                
                # We need to get instance details to determine 
                # if they're spot or on-demand
                instance_ids = [
                    instance['InstanceId'] 
                    for instance in fleet_instances['ActiveInstances']
                ]
                print(instance_ids)
                
                if instance_ids:
                    instances_response = ec2_client.describe_instances(
                        InstanceIds=instance_ids
                    )
                    
                    for reservation in instances_response['Reservations']:
                        for instance in reservation['Instances']:
                            instance_id = instance['InstanceId']
                            instance_type = instance['InstanceType']
                            
                            # Check if it's a spot instance
                            if ('InstanceLifecycle' in instance and 
                                    instance['InstanceLifecycle'] == 'spot'):
                                instances_info['spot_instances'].append({
                                    'instance_id': instance_id,
                                    'instance_type': instance_type,
                                    'lifecycle': 'spot',
                                    'spot_instance_request_id': instance.get(
                                        'SpotInstanceRequestId', 'N/A')
                                })
                            else:
                                instances_info['on_demand_instances'].append({
                                    'instance_id': instance_id,
                                    'instance_type': instance_type,
                                    'lifecycle': 'on-demand'
                                })
                            
                            instances_info['all_instances'].append(instance_id)
            
            # Wait for instances to be in the running state
            if instances_info['all_instances']:
                waiter = ec2_client.get_waiter('instance_running')
                try:
                    waiter.wait(InstanceIds=instances_info['all_instances'])
                    print(
                        f"All {len(instances_info['all_instances'])} "
                        f"instances are now running"
                    )
                except Exception as e:
                    print(f"Warning: Not all instances reached running state: {e}")
            
            # Get detailed information about all instances
            # Initialized outside the branch below: a fleet that fulfils no
            # instances at all (capacity shortage) would otherwise raise
            # UnboundLocalError here instead of reporting the shortage.
            unique_instance_types = []
            if instances_info['all_instances']:
                detailed_instances = ec2_client.describe_instances(
                    InstanceIds=instances_info['all_instances']
                )

                #print(detailed_instances)
                
                # Process and add detailed information
                detailed_info = []
                for reservation in detailed_instances['Reservations']:
                    for instance in reservation['Instances']:
                        # Determine if it's spot or on-demand
                        lifecycle = 'on-demand'
                        if ('InstanceLifecycle' in instance and 
                                instance['InstanceLifecycle'] == 'spot'):
                            lifecycle = 'spot'
                        
                        # Get instance name if it exists
                        instance_name = 'N/A'
                        if 'Tags' in instance:
                            for tag in instance['Tags']:
                                if tag['Key'] == 'Name':
                                    instance_name = tag['Value']
                                    break
                        
                        # Get private and public IPs
                        private_ip = instance.get('PrivateIpAddress', 'N/A')
                        public_ip = instance.get('PublicIpAddress', 'N/A')
                        
                        detailed_info.append({
                            'instance_id': instance['InstanceId'],
                            'instance_type': instance['InstanceType'],
                            'lifecycle': lifecycle,
                            'state': instance['State']['Name'],
                            'name': instance_name,
                            'private_ip': private_ip,
                            'public_ip': public_ip,
                            'public_dns': instance.get('PublicDnsName', 'N/A'),
                            'private_dns': instance.get('PrivateDnsName', 'N/A'),
                            'availability_zone': instance['Placement']['AvailabilityZone'],
                            'subnet_id': instance.get('SubnetId', 'N/A'),
                            'launch_time': instance['LaunchTime'].isoformat()
                        })

                        instance_type = instance['InstanceType']
                        if instance_type not in unique_instance_types:
                            unique_instance_types.append(instance_type)
                
                instances_info['detailed_instances'] = detailed_info
            
            vcpus_map = self.get_vcpus(unique_instance_types)
            gpus_map = self.get_gpus(unique_instance_types)
            for instance in instances_info['detailed_instances']:
                instance['vcpus'] = vcpus_map.get(instance['instance_type'], -1)
                instance['gpus'] = gpus_map.get(instance['instance_type'], 0)

            self.active_instances = instances_info['detailed_instances']  # Save active instances

            # Validate that we have the required on-demand instances
            actual_on_demand = len([i for i in self.active_instances if i['lifecycle'] == 'on-demand'])
            if on_demand_count > 0 and actual_on_demand == 0:
                print(f"WARNING: No on-demand instances were allocated despite requesting {on_demand_count}")
                print("This may cause issues with master node selection. Consider:")
                print("1. Checking instance type availability in your region")
                print("2. Using less restrictive instance requirements")
                print("3. Increasing your on-demand capacity or budget limits")
            elif actual_on_demand < on_demand_count:
                print(f"WARNING: Only {actual_on_demand} on-demand instances allocated (requested {on_demand_count})")

            return fleet_id
        
        except Exception as e:
            print(f"Error creating EC2 Fleet: {e}")
            raise
    
    def build_instance_requirements(self, instance_types=None, max_vcpus=128):
        """
        Build instance requirements dictionary for launch template.
        
        Args:
            instance_types (list, optional): List of allowed instance types
            max_vcpus (int): Maximum number of vCPUs allowed (default: 128)
            
        Returns:
            dict: Instance requirements specification, or None if no requirements needed
        """
        if not instance_types:
            return None
            
        requirements = {
            "VCpuCount": {"Min": 2, "Max": max_vcpus},
            "MemoryMiB": {"Min": 2048}
        }
        
        if instance_types:
            requirements["AllowedInstanceTypes"] = instance_types
            
        return requirements
    
    def get_vcpus(self, instance_types):
        """
        Get the number of vCPUs for the specified instance types.
        If hyperthreading is enabled, returns half the vCPU count (physical cores).
        
        Args:
            instance_types (list): List of EC2 instance types
            
        Returns:
            dict: Mapping of instance type to vCPU count (physical cores if hyperthreading enabled)
        """
        ec2 = boto3.client('ec2', region_name=self.region_name)

        # Prepare the request parameters
        params = {}
        if instance_types:
            params['InstanceTypes'] = instance_types
        
        # Get instance type information
        instance_vcpus = {}
        paginator = ec2.get_paginator('describe_instance_types')
        
        for page in paginator.paginate(**params):
            for instance_type in page['InstanceTypes']:
                type_name = instance_type['InstanceType']
                vcpu_info = instance_type['VCpuInfo']
                vcpu_count = vcpu_info['DefaultVCpus']
                
                # Get threads per core and divide to get physical cores
                threads_per_core = vcpu_info.get('DefaultThreadsPerCore', 1)
                physical_cores = vcpu_count // threads_per_core
                
                instance_vcpus[type_name] = physical_cores
                
                if threads_per_core > 1:
                    print(f"Instance {type_name}: Using {physical_cores} physical cores ({vcpu_count} vCPUs / {threads_per_core} threads per core)")
        
        return instance_vcpus
    
    def get_gpus(self, instance_types):
        """
        Get the number of GPUs for the specified instance types.
        
        Args:
            instance_types (list): List of EC2 instance types
            
        Returns:
            dict: Mapping of instance type to GPU count
        """
        ec2 = boto3.client('ec2', region_name=self.region_name)

        # Prepare the request parameters
        params = {}
        if instance_types:
            params['InstanceTypes'] = instance_types
        
        # Get instance type information
        instance_gpus = {}
        paginator = ec2.get_paginator('describe_instance_types')
        
        for page in paginator.paginate(**params):
            for instance_type in page['InstanceTypes']:
                type_name = instance_type['InstanceType']
                gpu_count = 0
                
                # Check if the instance has GPUs
                if 'GpuInfo' in instance_type and 'Gpus' in instance_type['GpuInfo']:
                    for gpu in instance_type['GpuInfo']['Gpus']:
                        gpu_count += gpu.get('Count', 0)
                
                instance_gpus[type_name] = gpu_count
        
        return instance_gpus
    
    def get_instance_pricing(self, instance_types, region='us-east-2'):
        """
        Get on-demand and spot pricing for instance types using AWS Pricing API.
        
        Args:
            instance_types (list): List of EC2 instance types
            region (str): AWS region
            
        Returns:
            dict: Mapping of instance type to pricing information
        """
        # Create Pricing client (must use us-east-1 region)
        pricing = boto3.client('pricing', region_name='us-east-1')
        
        # Map region codes to pricing API location names
        region_map = {
            'us-east-1': 'US East (N. Virginia)',
            'us-east-2': 'US East (Ohio)',
            'us-west-1': 'US West (N. California)',
            'us-west-2': 'US West (Oregon)',
            'eu-west-1': 'Europe (Ireland)',
            'eu-central-1': 'Europe (Frankfurt)',
            'ap-southeast-1': 'Asia Pacific (Singapore)',
            'ap-northeast-1': 'Asia Pacific (Tokyo)',
        }
        
        location = region_map.get(region, 'US East (Ohio)')
        pricing_info = {}
        
        for instance_type in instance_types:
            try:
                # Get on-demand pricing
                response = pricing.get_products(
                    ServiceCode='AmazonEC2',
                    Filters=[
                        {'Type': 'TERM_MATCH', 'Field': 'instanceType', 'Value': instance_type},
                        {'Type': 'TERM_MATCH', 'Field': 'location', 'Value': location},
                        {'Type': 'TERM_MATCH', 'Field': 'tenancy', 'Value': 'Shared'},
                        {'Type': 'TERM_MATCH', 'Field': 'operating-system', 'Value': 'Linux'},
                        {'Type': 'TERM_MATCH', 'Field': 'preInstalledSw', 'Value': 'NA'}
                    ]
                )
                
                ondemand_price = None
                for price_item in response['PriceList']:
                    price_data = json.loads(price_item)
                    terms = price_data['terms']['OnDemand']
                    for term_key, term_value in terms.items():
                        price_dimensions = term_value['priceDimensions']
                        for dimension_key, dimension_value in price_dimensions.items():
                            ondemand_price = float(dimension_value['pricePerUnit']['USD'])
                            break
                        if ondemand_price:
                            break
                    if ondemand_price:
                        break
                
                pricing_info[instance_type] = {
                    'ondemand': ondemand_price or 0.0
                }
                
            except Exception as e:
                print(f"Warning: Could not fetch pricing for {instance_type}: {e}")
                # Fallback prices (approximate)
                fallback_prices = {
                    'c5.large': 0.085,
                    'c5.xlarge': 0.17,
                    'c5.2xlarge': 0.34,
                    'c5.4xlarge': 0.68,
                    'c4.large': 0.1,
                    'c4.xlarge': 0.199,
                    'c5a.large': 0.077,
                    'c5a.xlarge': 0.154,
                    'm5.large': 0.096,
                    'm5.xlarge': 0.192,
                }
                pricing_info[instance_type] = {
                    'ondemand': fallback_prices.get(instance_type, 0.1)
                }
        
        return pricing_info
    
    def get_current_spot_prices(self, instance_types):
        """
        Get current spot prices for instance types in the region.
        
        Args:
            instance_types (list): List of EC2 instance types
            
        Returns:
            dict: Mapping of instance type to current spot price
        """
        ec2_client = boto3.client('ec2', region_name=self.region_name)
        spot_prices = {}
        
        try:
            # Get availability zones in the region
            az_response = ec2_client.describe_availability_zones()
            availability_zones = [az['ZoneName'] for az in az_response['AvailabilityZones']]
            
            for instance_type in instance_types:
                zone_prices = []
                for az in availability_zones:
                    try:
                        response = ec2_client.describe_spot_price_history(
                            InstanceTypes=[instance_type],
                            AvailabilityZone=az,
                            ProductDescriptions=['Linux/UNIX (Amazon VPC)'],
                            MaxResults=1  # Get only the most recent price
                        )
                        
                        if response['SpotPriceHistory']:
                            price = float(response['SpotPriceHistory'][0]['SpotPrice'])
                            zone_prices.append(price)
                    except Exception as e:
                        print(f"Warning: Could not get spot price for {instance_type} in {az}: {e}")
                
                if zone_prices:
                    # Use the average spot price across all AZs
                    avg_spot_price = sum(zone_prices) / len(zone_prices)
                    spot_prices[instance_type] = avg_spot_price
                else:
                    print(f"Warning: No spot price found for {instance_type}, using fallback")
                    spot_prices[instance_type] = None
        
        except Exception as e:
            print(f"Error fetching spot prices: {e}")
        
        return spot_prices
    
    def get_spot_price_for_instance(self, instance_type, availability_zone):
        """
        Get the current spot price for a specific instance type in a specific AZ.
        
        Args:
            instance_type (str): EC2 instance type
            availability_zone (str): Availability zone
            
        Returns:
            float: Current spot price, or None if unavailable
        """
        ec2_client = boto3.client('ec2', region_name=self.region_name)
        
        try:
            response = ec2_client.describe_spot_price_history(
                InstanceTypes=[instance_type],
                AvailabilityZone=availability_zone,
                ProductDescriptions=['Linux/UNIX (Amazon VPC)'],
                MaxResults=1  # Get only the most recent price
            )
            
            if response['SpotPriceHistory']:
                return float(response['SpotPriceHistory'][0]['SpotPrice'])
            else:
                return None
                
        except Exception as e:
            print(f"Error fetching spot price for {instance_type} in {availability_zone}: {e}")
            return None
    
    def calculate_fleet_cost(self, instances):
        """
        Calculate the total cost per hour for the fleet using actual spot prices.
        
        Args:
            instances (list): List of instance information dictionaries
            
        Returns:
            float: Total cost per hour in USD
        """
        # Get unique instance types
        instance_types = list(set([instance['instance_type'] for instance in instances]))
        
        # Get pricing information
        pricing_info = self.get_instance_pricing(instance_types, self.region_name)
        spot_prices = self.get_current_spot_prices(instance_types)
        
        total_cost = 0.0
        cost_breakdown = {}
        
        for instance in instances:
            instance_type = instance['instance_type']
            lifecycle = instance['lifecycle']
            availability_zone = instance.get('availability_zone', 'N/A')
            
            if instance_type in pricing_info:
                ondemand_price = pricing_info[instance_type]['ondemand']
                
                if lifecycle == 'spot':
                    # Try to get AZ-specific spot price first
                    if availability_zone != 'N/A':
                        az_spot_price = self.get_spot_price_for_instance(instance_type, availability_zone)
                        if az_spot_price is not None:
                            instance_cost = az_spot_price
                            savings_pct = ((ondemand_price - az_spot_price) / ondemand_price) * 100
                            cost_type = f"{instance_type} (spot-{availability_zone}) [{savings_pct:.1f}% savings]"
                        else:
                            # Fall back to region average
                            if instance_type in spot_prices and spot_prices[instance_type] is not None:
                                actual_spot_price = spot_prices[instance_type]
                                instance_cost = actual_spot_price
                                savings_pct = ((ondemand_price - actual_spot_price) / ondemand_price) * 100
                                cost_type = f"{instance_type} (spot-avg) [{savings_pct:.1f}% savings]"
                            else:
                                # Final fallback to estimate
                                estimated_spot_price = ondemand_price * 0.7
                                instance_cost = estimated_spot_price
                                cost_type = f"{instance_type} (spot-estimated)"
                    else:
                        # Use region average if AZ not available
                        if instance_type in spot_prices and spot_prices[instance_type] is not None:
                            actual_spot_price = spot_prices[instance_type]
                            instance_cost = actual_spot_price
                            savings_pct = ((ondemand_price - actual_spot_price) / ondemand_price) * 100
                            cost_type = f"{instance_type} (spot-avg) [{savings_pct:.1f}% savings]"
                        else:
                            # Fallback to estimate
                            estimated_spot_price = ondemand_price * 0.7
                            instance_cost = estimated_spot_price
                            cost_type = f"{instance_type} (spot-estimated)"
                else:
                    instance_cost = ondemand_price
                    cost_type = f"{instance_type} (on-demand)"
                
                total_cost += instance_cost
                
                if cost_type not in cost_breakdown:
                    cost_breakdown[cost_type] = {'count': 0, 'unit_cost': instance_cost, 'total_cost': 0}
                cost_breakdown[cost_type]['count'] += 1
                cost_breakdown[cost_type]['total_cost'] += instance_cost
        
        # Print detailed breakdown
        print(f"\n📊 Cost Breakdown (Actual Spot Prices):")
        for cost_type, details in cost_breakdown.items():
            print(f"  {cost_type}: {details['count']}x @ ${details['unit_cost']:.4f}/hr = ${details['total_cost']:.4f}/hr")
        
        return total_cost

    async def write_nodelist_file(self, filename, gpu_enabled=False):
        """
        Write a nodelist file for Charm++ to an instance.
        
        Args:
            filename (str): Path where the nodelist file should be created
            gpu_enabled (bool): If True, use GPU count instead of vCPU count
            
        Returns:
            str: Instance ID of the master node
        """
        nodelist_str = ''
        updated_instances = []
        master = None
        for instance in self.active_instances:
            # Use GPU count if gpu_enabled and instance has GPUs, otherwise use vCPUs
            if gpu_enabled and instance.get('gpus', 0) > 0:
                slots = instance['gpus']
            else:
                slots = instance['vcpus']
                
            if instance['lifecycle'] == 'on-demand' and master is None:
                master = instance
                nodelist_str = (
                    f"{instance['private_dns']} slots={slots}\n" 
                    + nodelist_str
                )
                updated_instances = [instance] + updated_instances  # Master first
            else:
                nodelist_str += f"{instance['private_dns']} slots={slots}\n"
                updated_instances.append(instance)

        self.active_instances = updated_instances
        print("Writing nodelist file: ", nodelist_str)

        if master is not None:
            print(
                f"=== ON-DEMAND MASTER ===\n"
                f"  instance_id: {master['instance_id']}\n"
                f"  instance_type: {master['instance_type']}\n"
                f"  public_dns:  {master['public_dns']}\n"
                f"  private_ip:  {master['private_ip']}\n"
                f"========================"
            )

        escaped_content = nodelist_str.replace("'", "'\\''")
        command = f"echo '{escaped_content}' > {filename}"

        await self.run_command(command, master['public_dns'])
        return master
    
    async def update_nodelist_file(self, interrupted_instances, new_instances, filename, gpu_enabled=False):
        # FIXME for now ignoring new_instances
        #new_active_instances = []
        nodelist_str = ""
        for instance in self.active_instances:
            if not instance['instance_id'] in interrupted_instances:
                #new_active_instances.append(instance)
                # Use GPU count if gpu_enabled and instance has GPUs, otherwise use vCPUs
                if gpu_enabled and instance.get('gpus', 0) > 0:
                    slots = instance['gpus']
                else:
                    slots = instance['vcpus']
                nodelist_str += f"{instance['private_dns']} slots={slots}\n"

        for instance in new_instances:
            # Use GPU count if gpu_enabled and instance has GPUs, otherwise use vCPUs  
            if gpu_enabled and instance.get('gpus', 0) > 0:
                slots = instance['gpus']
            else:
                slots = instance['vcpus']
            nodelist_str += f"{instance['private_dns']} slots={slots}\n"

        #self.active_instances = new_active_instances
        master = self.active_instances[0]
        
        print("Writing nodelist file: ", nodelist_str)

        escaped_content = nodelist_str.replace("'", "'\\''")
        command = f"> {filename} && echo '{escaped_content}' > {filename}"

        await self.run_command(command, master['public_dns'])
        return master
        
    async def run_command(self, command, public_ip, output_file=None, capture_output=False):
        """
        Run a command on an EC2 instance and save/capture the output asynchronously.
        
        Args:
            command (str): Command to run
            public_ip (str): Public IP or DNS of the instance
            output_file (str, optional): Base name for output files (.out and .err will be appended)
            capture_output (bool, optional): Whether to capture and return output (default: False)
        
        Returns:
            dict: Contains exit_status and captured stdout/stderr if capture_output=True
        """
        # Prepare the output files
        if output_file:
            fout = open(output_file + ".out", 'w')
            ferr = open(output_file + ".err", 'w')
        else:
            fout = sys.stdout
            ferr = sys.stderr
        
        # For output capturing
        stdout_content = []
        stderr_content = []
        
        try:
            # Connect to the SSH server
            async with asyncssh.connect(
                host=public_ip,
                username='ec2-user',
                client_keys=[self.key_path],
                known_hosts=None  # Equivalent to AutoAddPolicy
            ) as conn:
                # Run the command
                async with conn.create_process(command) as process:
                    # Process stdout and stderr concurrently
                    async def handle_stdout():
                        async for line in process.stdout:
                            fout.write(line)
                            fout.flush()
                            if capture_output:
                                stdout_content.append(line)
                    
                    async def handle_stderr():
                        async for line in process.stderr:
                            ferr.write(line)
                            ferr.flush()
                            if capture_output:
                                stderr_content.append(line)
                    
                    # Create tasks for stdout and stderr
                    stdout_task = asyncio.create_task(handle_stdout())
                    stderr_task = asyncio.create_task(handle_stderr())
                    
                    # Wait for both tasks to complete
                    await asyncio.gather(stdout_task, stderr_task)
                    
                    # Get the exit status
                    exit_status = await process.wait()
                    print(f"\nCommand exited with status {exit_status}")
                    
                    if capture_output:
                        return {
                            'exit_status': exit_status,
                            'stdout': ''.join(stdout_content),
                            'stderr': ''.join(stderr_content)
                        }
                    else:
                        return exit_status
        
        except (OSError, asyncssh.Error) as exc:
            error_msg = f"SSH connection failed in {command}: {exc}"
            print(error_msg, file=sys.stderr)
            if output_file:
                ferr.write(error_msg + "\n")
            
            if capture_output:
                return {
                    'exit_status': 255,
                    'stdout': '',
                    'stderr': error_msg
                }
            else:
                return 255
        
        finally:
            # Close file handles if needed
            if output_file:
                fout.close()
                ferr.close()

    async def check_interruptions(self, instances, interrupted_instances):
        """
        Monitor EC2 instances for spot interruption notices using CloudWatch Events.
        
        Args:
            instance_ids (list): List of instance IDs to monitor.
            window_seconds (int, optional): Time window in seconds to check for interruption notices.
                                        Default is 60 seconds (1 minute).
        
        Returns:
            dict: Dictionary of instances with interruption notices and their details
        """
        # Validate input
        if not instances:
            raise ValueError("At least one instance ID must be provided")
        
        check_command = (
            "TOKEN=`curl -X PUT \"http://169.254.169.254/latest/api/token\" "
            "-H \"X-aws-ec2-metadata-token-ttl-seconds: 21600\"` && "
            "curl -S http://169.254.169.254/latest/meta-data/spot/instance-action "
            "-H \"X-aws-ec2-metadata-token: $TOKEN\""
        )

        num_interruptions = 0
        for instance in instances:
            if instance['lifecycle'] == 'spot':
                # Check for interruption notice using instance metadata
                try:
                    print("Checking instance: ", instance['instance_id'], 
                          instance['public_dns'])
                    result = await self.run_command(check_command, instance['public_dns'],
                                                    capture_output=True)
                    output = result['stdout'] if isinstance(result, dict) else result
                    if "\"action\":\"terminate\"" in output:
                        print(f"Instance {instance['instance_id']} has a spot interruption notice.")
                        interrupted_instances.append(instance['instance_id'])
                        num_interruptions += 1
                except Exception as e:
                    print(f"Error checking instance {instance['instance_id']}: {str(e)}")
        
        return num_interruptions, interrupted_instances
    
    def check_replacement_instances(self, instance_ids, fleet_id):
        ec2_client = boto3.client('ec2', region_name=self.region_name)
        try:
            # Get all instances in the fleet
            fleet_instances = ec2_client.describe_fleet_instances(FleetId=fleet_id)
            active_instance_ids = [
                instance['InstanceId'] for instance in fleet_instances['ActiveInstances']
            ]

            # Find instances that are not in the provided instance_ids
            new_instances = [
                instance_id for instance_id in active_instance_ids \
                    if instance_id not in instance_ids and instance_id not in self.interrupted_instances
            ]

            # Get detailed information about the new instances
            if new_instances:
                instances_response = ec2_client.describe_instances(InstanceIds=new_instances)
                detailed_instances = []
                for reservation in instances_response['Reservations']:
                    for instance in reservation['Instances']:
                        instance_info = {
                            'instance_id': instance['InstanceId'],
                            'instance_type': instance['InstanceType'],
                            'lifecycle': 'spot' if 'InstanceLifecycle' in instance and instance['InstanceLifecycle'] == 'spot' else 'on-demand',
                            'private_dns': instance.get('PrivateDnsName', 'N/A'),
                            'public_dns': instance.get('PublicDnsName', 'N/A'),
                            'private_ip': instance.get('PrivateIpAddress', 'N/A'),
                            'public_ip': instance.get('PublicIpAddress', 'N/A'),
                            'vcpus': self.get_vcpus([instance['InstanceType']]).get(instance['InstanceType'], -1),
                            'gpus': self.get_gpus([instance['InstanceType']]).get(instance['InstanceType'], 0)
                        }
                        detailed_instances.append(instance_info)
                waiter = ec2_client.get_waiter('instance_running')
                try:
                    waiter.wait(InstanceIds=new_instances)
                except Exception as e:
                    print(f"Warning: Not all instances reached running state: {e}")
                time.sleep(30)
                return detailed_instances
            else:
                return []
        except Exception as e:
            print(f"Error checking replacement instances: {e}")
            raise
    
    def parse_charmrun_command(self, command):
        """
        Parse a charmrun_elastic command and extract the app binary, app args, and CCS port.
        Strips charmrun-specific flags (+p, ++nodelist, ++server, ++server-port) so the
        remaining app args can be reused when spawning newcomer processes.

        Returns a dict with keys: app_binary, app_args (list), ccs_port (int or None).
        """
        tokens = command.split()
        if not tokens:
            raise ValueError("Empty command")

        # Skip the first token (the charmrun_elastic binary)
        i = 1
        ccs_port = None
        app_binary = None
        app_args = []

        while i < len(tokens):
            tok = tokens[i]

            # +p<N> (combined) or +p N (separate)
            if tok.startswith('+p'):
                if tok == '+p' and i + 1 < len(tokens):
                    i += 2
                else:
                    i += 1
                continue

            if tok == '++server-port' and i + 1 < len(tokens):
                try:
                    ccs_port = int(tokens[i + 1])
                except ValueError:
                    pass
                i += 2
                continue

            if tok == '++nodelist' and i + 1 < len(tokens):
                i += 2
                continue

            if tok == '++server':
                i += 1
                continue

            # First non-charmrun token is the app binary; everything after is app args
            if app_binary is None:
                app_binary = tok
            else:
                app_args.append(tok)
            i += 1

        return {
            'app_binary': app_binary,
            'app_args': app_args,
            'ccs_port': ccs_port,
        }

    def find_killed_pes(self, interrupted_instances, gpu_enabled=False):
        killed = []
        current_pes = 0
        for i, instance in enumerate(self.active_instances):
            # Use GPU count if gpu_enabled and instance has GPUs, otherwise use vCPUs
            if gpu_enabled and instance.get('gpus', 0) > 0:
                instance_units = instance['gpus']
            else:
                instance_units = instance['vcpus']

            if instance['instance_id'] in interrupted_instances:
                if i == 0:
                    # Master owns PE 0 which drives the COMMIT — refusing to kill
                    print(f"WARNING: Master instance {instance['instance_id']} marked as "
                          f"interrupted but owns PE 0; skipping kill.")
                else:
                    for j in range(current_pes, current_pes + instance_units):
                        killed.append(j)
            current_pes += instance_units
        return killed

    async def send_signal(self, master, interrupted_instances, new_instances, app_info,
                          gpu_enabled=False):
        # Default targets the CPU (arm8) build tree; callers running a
        # different build (e.g. the x86_64 GPU image) set mgr.client_path.
        client = getattr(self, 'client_path',
                         "/home/ec2-user/charm/ucx-linux-arm8-openpmix/examples/charm++/shrink_expand/client")

        # Never send a kill request for the master (owns PE 0)
        master_id = self.active_instances[0]['instance_id']
        if master_id in interrupted_instances:
            interrupted_instances = [iid for iid in interrupted_instances if iid != master_id]

        killed_pes = self.find_killed_pes(interrupted_instances, gpu_enabled=gpu_enabled)

        # Total processing units before any rescale (what client expects as <old_npes>)
        if gpu_enabled:
            total_active_units = sum(
                [i.get('gpus', 0) if i.get('gpus', 0) > 0 else i['vcpus']
                 for i in self.active_instances])
            total_new_units = sum(
                [i.get('gpus', 0) if i.get('gpus', 0) > 0 else i['vcpus']
                 for i in new_instances])
        else:
            total_active_units = sum([i['vcpus'] for i in self.active_instances])
            total_new_units = sum([i['vcpus'] for i in new_instances])

        ccs_port = app_info['ccs_port']

        # Expansion: spawn one newcomer process per new PE before issuing the client request.
        # Coordinator listens for newcomer registration on (40000 + ccs_port).
        if new_instances:
            newcomer_port = 40000 + ccs_port
            coordinator_addr = f"{master['private_ip']}:{newcomer_port}"
            app_binary = app_info['app_binary']
            app_args_str = ' '.join(app_info['app_args'])
            workdir = os.path.dirname(app_binary) or '.'

            newcomer_tasks = []
            for instance in new_instances:
                if gpu_enabled and instance.get('gpus', 0) > 0:
                    num_new_pes = instance['gpus']
                else:
                    num_new_pes = instance['vcpus']

                for _ in range(num_new_pes):
                    # Same env as the main ranks (e.g. UCX transport
                    # overrides); output to a per-host file so a newcomer
                    # that dies at startup leaves evidence (async capture
                    # of a fire-and-forget task loses it otherwise).
                    newcomer_env = getattr(self, 'newcomer_env', '')
                    newcomer_cmd = (
                        f"cd {workdir} && "
                        f"{newcomer_env} {app_binary} +newcomer "
                        f"+coordinator {coordinator_addr} "
                        f"+restart /dev/shm {app_args_str} "
                        f">> /tmp/charm_newcomer.log 2>&1"
                    ).replace('  ', ' ')
                    # Fire and forget: newcomers live for the duration of the app
                    newcomer_tasks.append(
                        asyncio.create_task(
                            self.run_command(newcomer_cmd, instance['public_dns'])
                        )
                    )

            print(f"Spawned {len(newcomer_tasks)} newcomer processes "
                  f"({len(new_instances)} new instance(s)); waiting for registration...")
            # TODO: replace fixed sleep with a real readiness check (e.g. poll TCP
            # established connections on coordinator port, or wait on a stdout pattern)
            await asyncio.sleep(5)

        rescale_command = (
            f"{client} {master['private_ip']} {ccs_port} {total_active_units} "
            f"{len(killed_pes)} {' '.join(map(str, killed_pes))} "
            f"{total_new_units}"
        )
        await self.run_command(rescale_command, master['public_dns'])

        new_active_instances = []
        for instance in self.active_instances:
            if instance['instance_id'] not in interrupted_instances:
                new_active_instances.append(instance)
        self.active_instances = new_active_instances + new_instances
        
        # # Recalculate and print updated cost
        # if len(new_instances) > 0:
        #     total_cost_per_hour = self.calculate_fleet_cost(self.active_instances)
        #     print(f"\n💰 Updated Fleet Cost After Replacement:")
        #     print(f"Total cost per hour: ${total_cost_per_hour:.4f}")
        #     print(f"Active instances: {len(self.active_instances)}")
        #     print(f"Total vCPUs: {sum([i['vcpus'] for i in self.active_instances])}")
    
    async def monitor_instances(self, fleet_id, app_info, timeout=10, setup_command=None,
                                 gpu_enabled=False):
        while True:
            instance_ids = [instance['instance_id'] for instance in self.active_instances]
            num_interruptions, self.interrupted_instances = await self.check_interruptions(
                self.active_instances, self.interrupted_instances)
            new_instances = self.check_replacement_instances(instance_ids, fleet_id)

            # send signal to application to shrink/expand
            if num_interruptions > 0 or len(new_instances) > 0:
                print("ACTIVE INSTANCES: ", len(self.active_instances))

                if setup_command and new_instances:
                    setup_tasks = []
                    for instance in new_instances:
                        setup_tasks.append(
                            asyncio.create_task(self.run_command(setup_command, instance['public_dns']))
                        )
                    await asyncio.gather(*setup_tasks)

                master = self.active_instances[0]
                print("Sending signal to master: ", master['private_ip'])
                await self.send_signal(master, self.interrupted_instances, new_instances,
                                       app_info=app_info, gpu_enabled=gpu_enabled)

            await asyncio.sleep(timeout)
    
    async def async_run(
            self,
            ami_id,
            instance_types,
            cluster_name,
            commands,
            setup_command=None,
            total_target_capacity=3,
            on_demand_count=1,  # One on-demand, rest spot
            key_name=None,
            security_group_ids=None,
            subnet_ids=None,
            user_data=None,
            output_file='output',
            gpu_enabled=False,
            efs_filesystem_id=None,
            efs_mount_point='/mnt/efs',
            fleet_id=None,
            terminate=True
    ):
        """
        Create a clustered EC2 fleet with a mix of on-demand and spot instances.
        
        Args:
            ami_id (str): AMI ID to use
            instance_types (list): List of instance types to consider
            cluster_name (str): Base name for the cluster resources
            commands (list): List of commands to run on the master node
            total_target_capacity (int): Total target capacity (instances, vCPUs, or GPUs)
            on_demand_count (int): Number of on-demand instances (rest will be spot)
            key_name (str): SSH key pair name
            security_group_ids (list): List of security group IDs
            subnet_ids (list): List of subnet IDs
            user_data (str): User data script
            output_file (str): Path to the file where command output will be saved
            gpu_enabled (bool): If True, use GPU count for target capacity and processing units
            efs_filesystem_id (str): EFS filesystem ID to mount (optional)
            efs_mount_point (str): Mount point for the EFS filesystem (default: /mnt/efs)
        """
        # Create a placement group
        placement_group_name = f"{cluster_name}-pg-cluster"
        self.create_placement_group(placement_group_name, strategy='cluster')
        
        # Configure EFS access policy if filesystem ID is provided
        if efs_filesystem_id:
            print(f"Configuring EFS access policy for filesystem {efs_filesystem_id}")
            self.configure_efs_access_policy(efs_filesystem_id)
            
            # Check security group configuration for EFS access
            if security_group_ids:
                self.check_efs_security_group_rules(security_group_ids, efs_filesystem_id)
        
        # Prepare EFS mounting user data if filesystem ID is provided
        efs_user_data = ""
        if efs_filesystem_id:
            print(f"Configuring EFS filesystem {efs_filesystem_id} to mount at {efs_mount_point}")
            efs_user_data = f"""
# EFS Setup - Log everything for debugging
exec > >(tee -a /var/log/efs-setup.log)
exec 2>&1
echo "Starting EFS setup at $(date)"

# Detect OS and use appropriate package manager
if [ -f /etc/os-release ]; then
    . /etc/os-release
    echo "Detected OS: $NAME $VERSION_ID"
fi

# Install EFS utilities based on OS (skip system update for speed)
echo "Installing amazon-efs-utils..."
if command -v dnf &> /dev/null; then
    # Amazon Linux 2023 uses dnf
    echo "Using dnf package manager..."
    dnf install -y amazon-efs-utils
    INSTALL_STATUS=$?
elif command -v yum &> /dev/null; then
    # Amazon Linux 2 uses yum
    echo "Using yum package manager..."
    yum install -y amazon-efs-utils
    INSTALL_STATUS=$?
else
    echo "ERROR: Neither dnf nor yum found"
    exit 1
fi

if [ $INSTALL_STATUS -ne 0 ]; then
    echo "ERROR: Failed to install amazon-efs-utils (exit code $INSTALL_STATUS)"
    exit 1
fi

echo "amazon-efs-utils installed successfully"

# Create mount point
echo "Creating mount point {efs_mount_point}..."
mkdir -p {efs_mount_point}

# Mount the filesystem (using TLS but not IAM since no instance profile is configured)
echo "Mounting EFS filesystem {efs_filesystem_id}..."
mount -t efs -o tls {efs_filesystem_id}:/ {efs_mount_point}
MOUNT_STATUS=$?
if [ $MOUNT_STATUS -ne 0 ]; then
    echo "ERROR: Failed to mount EFS (exit code $MOUNT_STATUS)"
    echo "Checking if stunnel is running..."
    ps aux | grep stunnel
    echo "Checking mount.efs logs..."
    tail -20 /var/log/amazon/efs/mount.log 2>/dev/null || echo "No mount logs found"
    exit 1
fi

# Wait for mount to be fully ready
sleep 5

# Verify mount is actually there
if ! mountpoint -q {efs_mount_point}; then
    echo "ERROR: {efs_mount_point} is not a mount point after mounting"
    df -h
    mount | grep efs
    exit 1
fi

echo "Mount verified successfully"

# Set ownership and permissions to allow write access
echo "Setting permissions..."
# Make root directory fully accessible
chmod 777 {efs_mount_point}
chown ec2-user:ec2-user {efs_mount_point}

# Test write access
echo "Testing write access..."
sudo -u ec2-user touch {efs_mount_point}/test_write 2>&1 && {{
    echo "Write test successful"
    rm -f {efs_mount_point}/test_write
}} || {{
    echo "ERROR: Write test failed"
    ls -ld {efs_mount_point}
    exit 1
}}

# Add to fstab for persistence after reboot
echo "{efs_filesystem_id}.efs.{self.region_name}.amazonaws.com:/ {efs_mount_point} efs defaults,_netdev,fsc,tls 0 0" >> /etc/fstab

# Verify mount and permissions
echo "Verifying EFS mount and permissions..."
df -h {efs_mount_point}
ls -ld {efs_mount_point}
mount | grep {efs_mount_point}
echo "EFS setup complete at $(date)"
"""
        
        # Combine existing user_data with EFS mounting commands
        combined_user_data = f"""#!/bin/bash
{efs_user_data}

{user_data if user_data else "# No additional user data"}
"""
        
        # Create a launch template with the placement group
        efa_network_interface = {
            'DeviceIndex': 0,
            'InterfaceType': 'efa',
            'SubnetId': subnet_ids[0],  # Use your subnet
            'Groups': security_group_ids,  # Use your security groups
            # Optionally, set 'AssociatePublicIpAddress': True
        }
        
        # Build instance requirements if instance types are specified
        #instance_requirements = self.build_instance_requirements(
        #    instance_types=instance_types
        #)
        
        template_name = f"{cluster_name}-template-cluster"
        template_id = self.create_launch_template(
            template_name=template_name,
            ami_id=ami_id,
            key_name=key_name,
            security_group_ids=security_group_ids,
            placement_group=placement_group_name,
            user_data=combined_user_data,
            #instance_requirements=instance_requirements,
            replace_existing=True,  # Always replace existing templates for fresh configuration
            tags=[
                {
                    'Key': 'Name',
                    'Value': f"{cluster_name}-instance"
                },
                {
                    'Key': 'Cluster',
                    'Value': cluster_name
                }
            ],
            #network_interfaces=[efa_network_interface]
        )
        
        # Launch the EC2 fleet with mixed instance types
        fleet_id = self.launch(
            launch_template_id=template_id,
            total_target_capacity=total_target_capacity,
            on_demand_count=on_demand_count,
            instance_types=instance_types,
            spot_allocation_strategy='diversified',  # Best for price per unit
            fleet_type='maintain',
            subnet_ids=subnet_ids,
            gpu_enabled=gpu_enabled,
            fleet_id=fleet_id
        )

        time.sleep(10)

        master = await self.write_nodelist_file('/tmp/nodelist', gpu_enabled=gpu_enabled)

        for i, command in enumerate(commands):
            # Calculate total processing units based on gpu_enabled flag
            if gpu_enabled:
                num_pes = sum([i.get('gpus', 0) if i.get('gpus', 0) > 0 else i['vcpus'] for i in self.active_instances])
            else:
                num_pes = sum([i['vcpus'] for i in self.active_instances])
            command = command % {'num_pes': num_pes}

            # Parse app binary, args, and CCS port — needed later for spawning newcomers
            app_info = self.parse_charmrun_command(command)
            if app_info['ccs_port'] is None:
                raise ValueError(
                    f"Could not find ++server-port in command (needed for newcomer "
                    f"coordinator address): {command}"
                )
            if app_info['app_binary'] is None:
                raise ValueError(f"Could not find app binary in command: {command}")

            # Run setup_command on all active instances if provided
            if setup_command:
                setup_tasks = []
                for instance in self.active_instances:
                    setup_tasks.append(
                        asyncio.create_task(self.run_command(setup_command, instance['public_dns']))
                    )
                await asyncio.gather(*setup_tasks)

            # CHARM_COORDINATOR env var lets charmrun_elastic launch the coordinator binary.
            # CHARM_LAUNCHER=prterun tells charmrun_elastic to use PRRTE's prterun.
            # PRTE_MCA_* vars: tolerate ranks exiting without MPI_Finalize, ignore
            # non-zero exit codes (Charm uses 100 for rescale-restart), and disable the
            # prted heartbeat so PRRTE doesn't tear the job down when vacated ranks go away.
            # TODO: export CHARM_BUILD from setup_aws.sh and switch this to $CHARM_BUILD/bin/charm_coordinator
            launch_cmd = (
                f"CHARM_COORDINATOR=/home/ec2-user/charm/ucx-linux-arm8-openpmix/bin/charm_coordinator "
                f"CHARM_LAUNCHER=ssh "
                f"{command}"
            )

            # run the charmrun command on master node
            run_task = asyncio.create_task(self.run_command(launch_cmd, master['public_dns'],
                                                            output_file=f"{output_file}_{i}"))
            monitor_task = asyncio.create_task(
                self.monitor_instances(
                    fleet_id,
                    app_info=app_info,
                    setup_command=setup_command,
                    timeout=30,  # Poll every 30 seconds
                    gpu_enabled=gpu_enabled
                )
            )
            # Stream the coordinator log from the master back to a local file.
            # -F follows by name and retries until the file is created.
            coord_log_task = asyncio.create_task(
                self.run_command(
                    "tail -F /dev/shm/charm_coordinator.log",
                    master['public_dns'],
                    output_file=f"{output_file}_{i}_coordinator"
                )
            )

            # Wait for the first task to complete
            await run_task

            coord_log_task.cancel()
            try:
                await coord_log_task
            except asyncio.CancelledError:
                pass

        print(f"Cancelling pending task...")
        monitor_task.cancel()
        try:
            await monitor_task
        except asyncio.CancelledError:
            print("Task was cancelled successfully")
        
        if terminate:
            self.terminate_fleet(fleet_id, terminate_instances=True)

    def run(
            self,
            ami_id,
            instance_types,
            cluster_name,
            commands,
            setup_command=None,
            total_target_capacity=3,
            on_demand_count=1,  # One on-demand, rest spot
            key_name=None,
            security_group_ids=None,
            subnet_ids=None,
            user_data=None,
            output_file='output',
            gpu_enabled=False,
            efs_filesystem_id=None,
            efs_mount_point='/mnt/efs',
            fleet_id=None,
            terminate=True
    ):
        asyncio.run(self.async_run(
            ami_id=ami_id,
            instance_types=instance_types,
            cluster_name=cluster_name,
            commands=commands,
            setup_command=setup_command,
            total_target_capacity=total_target_capacity,
            on_demand_count=on_demand_count,
            key_name=key_name,
            security_group_ids=security_group_ids,
            subnet_ids=subnet_ids,
            user_data=user_data,
            output_file=output_file,
            gpu_enabled=gpu_enabled,
            efs_filesystem_id=efs_filesystem_id,
            efs_mount_point=efs_mount_point,
            fleet_id=fleet_id,
            terminate=terminate
        ))

    def terminate_fleet(self, fleet_id, terminate_instances=True):
        """
        Terminate an EC2 Fleet.
        
        Args:
            fleet_id (str): The ID of the EC2 Fleet to terminate
            terminate_instances (bool): Whether to terminate the instances in the fleet
                                    If False, the instances will continue running
        
        Returns:
            dict: Response from the delete_fleets API call containing termination details
        """
        ec2_client = boto3.client('ec2', region_name=self.region_name)
        
        try:
            # Determine the termination behavior
            termination_behavior = 'terminate' if terminate_instances else 'no-termination'
            
            # Delete the fleet
            response = ec2_client.delete_fleets(
                FleetIds=[fleet_id],
                TerminateInstances=terminate_instances
            )
            
            # Check if the deletion was successful
            successful_deletions = response.get('SuccessfulFleetDeletions', [])
            unsuccessful_deletions = response.get('UnsuccessfulFleetDeletions', [])
            
            if successful_deletions:
                fleet_info = successful_deletions[0]
                print(
                    f"Successfully deleted fleet {fleet_id} "
                    f"with termination behavior: {termination_behavior}"
                )
                
                if terminate_instances:
                    print("Instances are being terminated")
                else:
                    print("Instances will continue running")
            
            if unsuccessful_deletions:
                for failure in unsuccessful_deletions:
                    error_code = failure.get('Error', {}).get('Code', 'Unknown')
                    error_message = failure.get('Error', {}).get('Message', 'Unknown error')
                    print(
                        f"Failed to delete fleet {failure.get('FleetId')}: "
                        f"{error_code} - {error_message}"
                    )
            
            return response
        
        except Exception as e:
            print(f"Error terminating EC2 Fleet {fleet_id}: {e}")
            raise

    def check_efs_security_group_rules(self, security_group_ids, efs_filesystem_id):
        """
        Check if the security groups allow EFS access (port 2049).
        
        Args:
            security_group_ids (list): List of security group IDs used by EC2 instances
            efs_filesystem_id (str): EFS filesystem ID
            
        Returns:
            bool: True if EFS access is properly configured, False otherwise
        """
        ec2_client = boto3.client('ec2', region_name=self.region_name)
        efs_client = boto3.client('efs', region_name=self.region_name)
        
        try:
            # Get EFS mount targets to find the security groups
            mount_targets = efs_client.describe_mount_targets(FileSystemId=efs_filesystem_id)
            efs_security_groups = set()
            
            for mt in mount_targets['MountTargets']:
                mt_details = efs_client.describe_mount_target_security_groups(MountTargetId=mt['MountTargetId'])
                efs_security_groups.update(mt_details['SecurityGroups'])
            
            # Check if any of the EC2 security groups can access EFS security groups on port 2049
            sg_response = ec2_client.describe_security_groups(GroupIds=security_group_ids)
            
            has_efs_access = False
            for sg in sg_response['SecurityGroups']:
                for rule in sg.get('IpPermissions', []):
                    # Check if rule allows port 2049 (NFS)
                    if (rule.get('FromPort') == 2049 and rule.get('ToPort') == 2049) or \
                       (rule.get('FromPort', 0) <= 2049 <= rule.get('ToPort', 65535)):
                        has_efs_access = True
                        break
                if has_efs_access:
                    break
            
            if not has_efs_access:
                print("WARNING: Security groups may not allow EFS access on port 2049 (NFS)")
                print("Make sure your security groups allow inbound/outbound traffic on port 2049")
                print(f"EFS security groups: {list(efs_security_groups)}")
                print(f"EC2 security groups: {security_group_ids}")
            else:
                print("✓ Security groups appear to allow EFS access")
            
            return has_efs_access
            
        except Exception as e:
            print(f"Warning: Could not verify EFS security group configuration: {e}")
            return False

    def configure_efs_access_policy(self, filesystem_id, vpc_id=None):
        """
        Configure EFS access policy to allow EC2 instances to write to the filesystem.
        
        Args:
            filesystem_id (str): The EFS filesystem ID
            vpc_id (str, optional): VPC ID to restrict access to
            
        Returns:
            dict: Response from put_file_system_policy API call
        """
        efs_client = boto3.client('efs', region_name=self.region_name)
        
        # Create a policy that allows full access from EC2 instances
        policy_document = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Sid": "AllowEC2Access",
                    "Effect": "Allow",
                    "Principal": {
                        "AWS": "*"
                    },
                    "Action": [
                        "elasticfilesystem:ClientMount",
                        "elasticfilesystem:ClientWrite",
                        "elasticfilesystem:ClientRootAccess"
                    ],
                    "Resource": f"arn:aws:elasticfilesystem:{self.region_name}:*:file-system/{filesystem_id}",
                    "Condition": {
                        "Bool": {
                            "aws:SecureTransport": "false"
                        }
                    }
                }
            ]
        }
        
        # Add VPC restriction if specified
        if vpc_id:
            policy_document["Statement"][0]["Condition"]["StringEquals"] = {
                "elasticfilesystem:AccessPointArn": f"arn:aws:elasticfilesystem:{self.region_name}:*:access-point/*"
            }
        
        try:
            response = efs_client.put_file_system_policy(
                FileSystemId=filesystem_id,
                Policy=json.dumps(policy_document)
            )
            print(f"Successfully configured EFS access policy for {filesystem_id}")
            return response
        except Exception as e:
            print(f"Warning: Could not set EFS access policy: {e}")
            print("You may need to manually configure EFS access policies in the AWS console")
            return None


# Example usage with EFS filesystem
if __name__ == "__main__":
    # Example of how to use the CharmCloudManager with EFS
    pass
    
    # Uncomment and modify the following example to use with your specific configuration:
    """
    manager = CharmCloudManager(
        key_path='/path/to/your/key.pem',
        region_name='us-east-2'
    )
    
    # Note: Make sure your security groups allow NFS traffic (port 2049) for EFS access
    # Your security group should have rules like:
    # - Inbound: NFS (2049) from the same security group or VPC CIDR
    # - Outbound: NFS (2049) to the same security group or VPC CIDR
    
    manager.run(
        ami_id='ami-0c7217cdde317cfec',  # Your AMI ID
        instance_types=['c5.large', 'c5.xlarge'],
        cluster_name='my-charm-cluster',
        commands=[
            'cd /mnt/efs && charmrun +p%(num_pes)s ./myprogram',  # Use EFS mount point
        ],
        total_target_capacity=4,
        on_demand_count=1,
        key_name='your-key-name',
        security_group_ids=['sg-xxxxxxxxx'],  # Must allow NFS (port 2049)
        subnet_ids=['subnet-xxxxxxxxx'],
        efs_filesystem_id='fs-02b9e7024fb173fa7',  # Your EFS filesystem ID
        efs_mount_point='/mnt/efs',  # Mount point for shared storage
        gpu_enabled=False
    )
    """
