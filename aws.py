import boto3
import base64
import os
import re
import secrets
import shlex
import time
import paramiko
import sys
import asyncio
import asyncssh
import json
from datetime import datetime, timedelta, timezone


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
        self.lost_instances = set()  # to be reclaimed; the job could not leave them

        # Capacity rebalancing state (see monitor_instances).
        # Job members with an EC2 rebalance recommendation: instance_id ->
        # time.monotonic() at which it was first observed. Insertion order is
        # arrival order, so the first entry is the oldest recommendation.
        self.rebalance_instances = {}
        # Replacement instances that are running, set up, and whose newcomer
        # processes have been spawned: ready to be admitted to the job.
        self.replacement_instances = []
        # Instances removed from the job. An instance vacated because of a
        # rebalance recommendation keeps running (and stays in the fleet's
        # instance list) until the manager terminates it, so it must not be
        # mistaken for new capacity in the meantime.
        self.retired_instances = set()
        # instance_id -> time.monotonic() at which its newcomer processes were
        # spawned; cleared once they are admitted.
        self.newcomer_spawn_times = {}
        # Seconds a newcomer process needs to register with the coordinator.
        self.newcomer_register_wait = 5
        # Seconds between checks on an instance that is booting (replacement)
        # or being vacated (retire_instances).
        self.instance_poll_interval = 5
        self._last_newcomer_spawn = 0.0
        # Set by async_run: tags for every resource created, and the hours
        # after which EC2 deletes the fleet and its instances by itself.
        self.tags = {}
        self.max_hours = None
        self._preparing = {}      # instance_id -> preparation task
        self._background = set()  # references to fire-and-forget tasks
        self._spawn_lock = None
        self._spawn_lock_loop = None

    def _tag_specs(self, *resource_types):
        """The TagSpecifications argument that puts self.tags on new resources."""
        if not self.tags:
            return {}
        tags = [{'Key': k, 'Value': v} for k, v in self.tags.items()]
        return {'TagSpecifications': [{'ResourceType': t, 'Tags': tags}
                                      for t in resource_types]}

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
                Strategy=strategy,
                **self._tag_specs('placement-group')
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

        if network_interfaces:
            launch_template_data['NetworkInterfaces'] = network_interfaces
        
        if tags:
            launch_template_data['TagSpecifications'] = [
                {
                    'ResourceType': resource_type,
                    'Tags': tags
                }
                for resource_type in ('instance', 'volume')
            ]

        if self.max_hours:
            launch_template_data['InstanceInitiatedShutdownBehavior'] = 'terminate'
        
        try:
            response = ec2_client.create_launch_template(
                LaunchTemplateName=template_name,
                VersionDescription='Initial version',
                LaunchTemplateData=launch_template_data,
                **self._tag_specs('launch-template')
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
                        LaunchTemplateData=launch_template_data,
                        **self._tag_specs('launch-template')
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

    @staticmethod
    def _wait_for_fleet(ec2_client, fleet_id, fleet_specs, timeout, min_wait=30,
                        poll=10):
        """
        Wait until a new fleet is fully fulfilled, or its on-demand part is and
        min_wait seconds have passed. On timeout without the on-demand part,
        delete the fleet (nothing else knows about it yet) and raise.
        """
        spec = fleet_specs['TargetCapacitySpecification']
        total = spec['TotalTargetCapacity']
        on_demand = spec.get('OnDemandTargetCapacity', 0)
        start = time.monotonic()
        while True:
            time.sleep(poll)
            fleet = ec2_client.describe_fleets(FleetIds=[fleet_id])['Fleets'][0]
            got = fleet.get('FulfilledCapacity', 0)
            got_od = fleet.get('FulfilledOnDemandCapacity', 0)
            waited = time.monotonic() - start
            if got >= total or (got_od >= on_demand and waited >= min_wait):
                print(f"Fleet {fleet_id}: {got:g}/{total} fulfilled "
                      f"({got_od:g}/{on_demand} on-demand) after {waited:.0f}s")
                return
            if waited > timeout:
                ec2_client.delete_fleets(FleetIds=[fleet_id], TerminateInstances=True)
                raise RuntimeError(
                    f"fleet {fleet_id}: on-demand capacity {got_od:g}/{on_demand} after "
                    f"{waited:.0f}s; deleted the fleet. Last fleet errors: "
                    f"{[e.get('ErrorMessage') for e in fleet.get('Errors', [])][-3:]}")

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
            fleet_id=None,
            capacity_rebalance=False,
            launch_timeout=300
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
            capacity_rebalance (bool): Have the fleet launch a replacement as soon
                as a spot instance receives a rebalance recommendation, rather
                than after it is interrupted. Requires fleet_type='maintain';
                applies only when creating a fleet, not to an existing fleet_id.
            launch_timeout (int): For a new 'maintain' or 'request' fleet, seconds
                to wait for its on-demand instances (the job's master is one).
                Returns once the whole target is fulfilled, or once the on-demand
                part is and at least 30 s have passed; spot capacity that comes
                later is left to the caller. Raises RuntimeError if the
                on-demand part is not fulfilled in time.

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
            'Type': fleet_type,
            **self._tag_specs('fleet')
        }
        if self.max_hours:
            fleet_specs['ValidUntil'] = (datetime.now(timezone.utc)
                                         + timedelta(hours=self.max_hours))
            fleet_specs['TerminateInstancesWithExpiration'] = True
        
        # Add spot options
        if spot_count > 0:
            fleet_specs['SpotOptions'] = {
                'AllocationStrategy': spot_allocation_strategy,  # Better for price per unit (vCPU/GPU)
                'InstanceInterruptionBehavior': 'terminate'
            }
            if capacity_rebalance:
                if fleet_type != 'maintain':
                    print(f"WARNING: capacity rebalancing requires a 'maintain' fleet; "
                          f"not enabled for fleet type '{fleet_type}'")
                else:
                    # 'launch' rather than 'launch-before-terminate': EC2 starts
                    # the replacement but leaves the at-risk instance running,
                    # and the manager terminates it once the application has
                    # vacated it. A fixed termination delay could fire while the
                    # rescale is still deferred (monitor_instances) and take
                    # live PEs down with it.
                    fleet_specs['SpotOptions']['MaintenanceStrategies'] = {
                        'CapacityRebalance': {'ReplacementStrategy': 'launch'}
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
                if fleet_type == 'instant':
                    time.sleep(30)
                else:
                    self._wait_for_fleet(ec2_client, fleet_id, fleet_specs,
                                         launch_timeout)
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

        # sshrun starts process r on the host in line r: a line per PE.
        hosts = ''.join(f"{i['private_dns']}\n" * self._units(i, gpu_enabled)
                        for i in self.active_instances)
        command = f"printf %s {shlex.quote(hosts)} > {filename}"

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
                    
                    # Get the exit status. wait() returns an SSHCompletedProcess;
                    # returncode is the exit status, or -signal if killed.
                    exit_status = (await process.wait()).returncode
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

    # Where the coordinator logs on the master.
    COORDINATOR_LOG = '/tmp/charm_coordinator.log'

    async def wait_for_ssh(self, instance, timeout=600):
        """Block until `instance` runs a command over SSH; TimeoutError if it never does."""
        deadline = time.monotonic() + timeout
        while True:
            try:
                status = await asyncio.wait_for(
                    self.run_command('true', instance['public_dns']), timeout=30)
            except asyncio.TimeoutError:
                status = None
            if status == 0:
                return
            if time.monotonic() > deadline:
                raise TimeoutError(f"{instance['instance_id']} did not accept SSH "
                                   f"within {timeout}s")
            await asyncio.sleep(self.instance_poll_interval)

    async def copy_files_to(self, instance, files):
        """Copy (local path, remote path) pairs to `instance`, keeping file modes."""
        async with asyncssh.connect(host=instance['public_dns'], username='ec2-user',
                                    client_keys=[self.key_path],
                                    known_hosts=None) as conn:
            for local_path, remote_path in files:
                await asyncssh.scp(local_path, (conn, remote_path), preserve=True)
        print(f"Copied {len(files)} file(s) to {instance['instance_id']}")

    # Reads both instance-metadata notices in a single SSH session. Prints one
    # "<path>=<json>" line per notice, with the JSON empty when the notice is
    # absent (curl -f prints nothing on the 404).
    METADATA_NOTICES_COMMAND = (
        "TOKEN=$(curl -s -X PUT http://169.254.169.254/latest/api/token "
        "-H 'X-aws-ec2-metadata-token-ttl-seconds: 21600'); "
        "for p in spot/instance-action events/recommendations/rebalance; do "
        "printf '%s=' \"$p\"; "
        "curl -s -f -H \"X-aws-ec2-metadata-token: $TOKEN\" "
        "\"http://169.254.169.254/latest/meta-data/$p\" | tr -d '\\n'; "
        "echo; done"
    )

    @staticmethod
    def parse_metadata_notices(output):
        """
        Parse the output of METADATA_NOTICES_COMMAND.

        Returns:
            tuple: (spot interruption action such as 'terminate', or None;
                    rebalance recommendation notice time, or None)
        """
        action = notice_time = None
        for line in output.splitlines():
            path, sep, payload = line.partition('=')
            if not sep or not payload.strip():
                continue
            try:
                doc = json.loads(payload)
            except ValueError:
                continue  # an error page, not a notice
            if not isinstance(doc, dict):
                continue
            if path == 'spot/instance-action':
                action = doc.get('action')
            elif path == 'events/recommendations/rebalance':
                notice_time = doc.get('noticeTime')
        return action, notice_time

    async def check_interruptions(self, instances, interrupted_instances,
                                  track_rebalance=False):
        """
        Poll the instance metadata of every spot instance in `instances` for a
        spot interruption notice and, if track_rebalance, an EC2 rebalance
        recommendation. All instances are queried concurrently, each over one
        SSH session.

        An instance with a new interruption notice is appended to
        interrupted_instances (once). A new rebalance recommendation is
        recorded in self.rebalance_instances with the time it was first seen.

        Returns:
            tuple: (number of new interruption notices, interrupted_instances)
        """
        if not instances:
            raise ValueError("At least one instance must be provided")

        spot = [i for i in instances if i['lifecycle'] == 'spot']
        results = await asyncio.gather(
            *(self.run_command(self.METADATA_NOTICES_COMMAND, i['public_dns'],
                               capture_output=True)
              for i in spot),
            return_exceptions=True)

        now = time.monotonic()
        num_new = 0
        for instance, result in zip(spot, results):
            instance_id = instance['instance_id']
            if isinstance(result, BaseException):
                print(f"Error checking instance {instance_id}: {result!r}")
                continue
            if result['exit_status'] != 0:
                print(f"Error checking instance {instance_id}: {result['stderr'].strip()}")
                continue
            action, notice_time = self.parse_metadata_notices(result['stdout'])
            if action and instance_id not in interrupted_instances:
                print(f"Instance {instance_id} has a spot interruption notice "
                      f"(action: {action}).")
                interrupted_instances.append(instance_id)
                num_new += 1
            if (track_rebalance and notice_time
                    and instance_id not in self.rebalance_instances):
                print(f"Instance {instance_id} has a rebalance recommendation "
                      f"(notice time {notice_time}).")
                self.rebalance_instances[instance_id] = now

        return num_new, interrupted_instances

    def find_new_fleet_instances(self, fleet_id):
        """
        IDs of the fleet's instances that the manager is not tracking yet: not
        a job member, not a replacement (ready or being prepared), and not an
        instance the job has vacated or is about to lose.
        """
        ec2_client = boto3.client('ec2', region_name=self.region_name)
        fleet_instance_ids = []
        kwargs = {'FleetId': fleet_id}
        while True:
            response = ec2_client.describe_fleet_instances(**kwargs)
            fleet_instance_ids += [i['InstanceId'] for i in response['ActiveInstances']]
            if not response.get('NextToken'):
                break
            kwargs['NextToken'] = response['NextToken']

        known = {i['instance_id'] for i in self.active_instances}
        known.update(i['instance_id'] for i in self.replacement_instances)
        known.update(self._preparing)
        known.update(self.retired_instances)
        known.update(self.interrupted_instances)
        return [iid for iid in fleet_instance_ids if iid not in known]

    def instance_state(self, instance_id):
        """EC2 state name of an instance, e.g. 'running' or 'terminated'."""
        ec2_client = boto3.client('ec2', region_name=self.region_name)
        response = ec2_client.describe_instances(InstanceIds=[instance_id])
        return response['Reservations'][0]['Instances'][0]['State']['Name']

    def describe_new_instance(self, instance_id):
        """
        The record of a newly launched instance, in the format of
        active_instances, once it is running; None while it is still pending.
        """
        ec2_client = boto3.client('ec2', region_name=self.region_name)
        try:
            response = ec2_client.describe_instances(InstanceIds=[instance_id])
        except ec2_client.exceptions.ClientError as e:
            # A just-launched instance can be briefly invisible to the API.
            if e.response.get('Error', {}).get('Code') == 'InvalidInstanceID.NotFound':
                return None
            raise
        instance = response['Reservations'][0]['Instances'][0]
        state = instance['State']['Name']
        if state == 'pending':
            return None
        if state != 'running':
            raise RuntimeError(f"instance {instance_id} is {state}")
        instance_type = instance['InstanceType']
        return {
            'instance_id': instance_id,
            'instance_type': instance_type,
            'lifecycle': 'spot' if instance.get('InstanceLifecycle') == 'spot' else 'on-demand',
            'private_dns': instance.get('PrivateDnsName', 'N/A'),
            'public_dns': instance.get('PublicDnsName', 'N/A'),
            'private_ip': instance.get('PrivateIpAddress', 'N/A'),
            'public_ip': instance.get('PublicIpAddress', 'N/A'),
            'availability_zone': instance['Placement']['AvailabilityZone'],
            'vcpus': self.get_vcpus([instance_type]).get(instance_type, -1),
            'gpus': self.get_gpus([instance_type]).get(instance_type, 0),
        }

    async def prepare_replacement(self, instance_id, master, app_info, setup_command=None,
                                  gpu_enabled=False, ready_timeout=900, push_files=None):
        """
        Bring new fleet capacity to the point where admitting it costs the
        rescale nothing: wait until the instance runs and accepts SSH, copy
        push_files and run setup_command on it, and spawn its newcomer
        processes, which register
        with the coordinator (and initialise CUDA for GPU jobs) while the
        application keeps running. The instance is then appended to
        self.replacement_instances. On failure the instance is dropped and the
        next fleet poll rediscovers it and tries again.
        """
        deadline = time.monotonic() + ready_timeout
        try:
            info = None
            while info is None:
                info = await asyncio.to_thread(self.describe_new_instance, instance_id)
                if info is None:
                    if time.monotonic() > deadline:
                        raise TimeoutError(f"still pending after {ready_timeout}s")
                    await asyncio.sleep(self.instance_poll_interval)

            await self.wait_for_ssh(info, timeout=max(0, deadline - time.monotonic()))
            if push_files:
                await self.copy_files_to(info, push_files)
            if setup_command:
                status = await self.run_command(setup_command, info['public_dns'])
                if status != 0:
                    print(f"[monitor] WARNING: setup command exited with status "
                          f"{status} on {instance_id}")

            await self.spawn_newcomers(master, [info], app_info, gpu_enabled=gpu_enabled)
            self.replacement_instances.append(info)
            print(f"[monitor] replacement {instance_id} ({info['instance_type']}) is "
                  f"ready: {self._units(info, gpu_enabled)} newcomer PE(s) waiting")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            print(f"[monitor] could not prepare replacement {instance_id}: {e!r}")
        finally:
            self._preparing.pop(instance_id, None)
    
    def parse_charmrun_command(self, command):
        """
        Parse a command and extract the app binary, app args, and CCS port. The
        first word (a launcher's name) is ignored: launch_command starts the job.
        Strips the flags +p, ++nodelist, ++server and ++server-port so the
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

    @staticmethod
    def _units(instance, gpu_enabled=False):
        """PEs an instance contributes: one per GPU in GPU mode, else one per core."""
        if gpu_enabled and instance.get('gpus', 0) > 0:
            return instance['gpus']
        return instance['vcpus']

    def find_killed_pes(self, interrupted_instances, gpu_enabled=False):
        killed = []
        current_pes = 0
        for i, instance in enumerate(self.active_instances):
            instance_units = self._units(instance, gpu_enabled)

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

    def _start_background(self, coro):
        """Run coro as a task the manager holds a reference to until it ends."""
        task = asyncio.create_task(coro)
        self._background.add(task)
        task.add_done_callback(self._background.discard)
        return task

    def _get_spawn_lock(self):
        # One lock per event loop: drivers such as run_endtoend.py reuse a
        # manager across successive asyncio.run() calls.
        loop = asyncio.get_running_loop()
        if self._spawn_lock_loop is not loop:
            self._spawn_lock = asyncio.Lock()
            self._spawn_lock_loop = loop
        return self._spawn_lock

    async def spawn_newcomers(self, master, instances, app_info, gpu_enabled=False):
        """
        Start one newcomer process per PE on each of `instances` that does not
        have them yet, pointed at the coordinator on the master. The processes
        register with the coordinator and wait for a COMMIT to admit them; they
        live for the rest of the run.

        The coordinator admits newcomers in registration order, while
        find_killed_pes assumes each instance's PEs are contiguous and in the
        order the instances were added. Spawning is therefore serialised
        across instances: each instance's processes get newcomer_register_wait
        seconds to register before the next instance's are started.
        """
        # Coordinator listens for newcomer registration on (40000 + ccs_port).
        coordinator_addr = f"{master['private_ip']}:{40000 + app_info['ccs_port']}"
        app_binary = app_info['app_binary']
        app_args_str = ' '.join(app_info['app_args'])
        workdir = os.path.dirname(app_binary) or '.'
        # A newcomer is a job of one PE until it is admitted.
        # Same env as the main ranks (e.g. UCX transport overrides); output to
        # a per-host file so a newcomer that dies at startup leaves evidence
        # (async capture of a fire-and-forget task loses it otherwise).
        newcomer_env = getattr(self, 'newcomer_env', '')
        newcomer_cmd = (
            f"cd {workdir} && "
            f"CHARM_COORDINATOR_TOKEN={app_info['token']} "
            f"{newcomer_env} {app_binary} {app_args_str} "
            f"+pe 1 +rescalable +coordinator {coordinator_addr} +newcomer "
            f">> /tmp/charm_newcomer.log 2>&1"
        ).replace('  ', ' ')

        async with self._get_spawn_lock():
            for instance in instances:
                instance_id = instance['instance_id']
                if instance_id in self.newcomer_spawn_times:
                    continue  # pre-spawned by prepare_replacement
                gap = (self._last_newcomer_spawn + self.newcomer_register_wait
                       - time.monotonic())
                if gap > 0:
                    await asyncio.sleep(gap)
                num_new_pes = self._units(instance, gpu_enabled)
                for _ in range(num_new_pes):
                    # Fire and forget: newcomers live for the duration of the app
                    self._start_background(
                        self.run_command(newcomer_cmd, instance['public_dns']))
                self._last_newcomer_spawn = time.monotonic()
                self.newcomer_spawn_times[instance_id] = self._last_newcomer_spawn
                print(f"Spawned {num_new_pes} newcomer process(es) on {instance_id}")

    @staticmethod
    def wrote_checkpoint(output_file):
        """Whether the program that wrote this output wrote a disk checkpoint."""
        with open(f"{output_file}.out", errors='replace') as f:
            return any('Checkpoint to disk finished' in line for line in f)

    def launch_command(self, app_info, num_pes, master_ip, build_dir, nodelist, env=''):
        """
        The shell command, for the master, that starts the coordinator and the
        job, waits for the job and stops the coordinator. It sets
        app_info['token'], which the newcomers of this job need too.
        """
        app_info['token'] = secrets.token_hex(16)
        port = 40000 + app_info['ccs_port']
        app = app_info['app_binary']
        forward = ' '.join(f"-x {shlex.quote(v)}" for v in shlex.split(env))
        return (
            f"cd {os.path.dirname(app) or '.'} && "
            f"export CHARM_COORDINATOR_TOKEN={app_info['token']} && "
            f"{{ {build_dir}/bin/charm_coordinator --port {port} "
            f"--initial-size {num_pes} --verbose > {self.COORDINATOR_LOG} 2>&1 & "
            f"coord=$!; "
            f"{build_dir}/bin/sshrun -n {num_pes} -H {nodelist} {forward} "
            f"{app} {' '.join(app_info['app_args'])} +pe {num_pes} +rescalable "
            f"+coordinator {master_ip}:{port} "
            f"++server ++server-port {app_info['ccs_port']}; "
            f"status=$?; kill $coord; exit $status; }}")

    RESCALE_REPLY_RE = re.compile(
        r'^client: rescale: ((?:CARRIED_OUT|SUPERSEDED|REFUSED|EXPIRED).*)$', re.M)

    async def request_rescale(self, master, app_info, target, keep, timeout, give_up=0):
        """
        Send one request to the job and wait for its reply, which comes when
        the request has been carried out or refused, or was not carried out
        within `give_up` seconds (0: no limit). The program is then told to
        write a checkpoint and exit (CkRescaleOnExpired).

        Returns:
            str: the reply, or what went wrong. It starts with CARRIED_OUT if
            the rescale was done.
        """
        client = getattr(self, 'client_path',
                         "/home/ec2-user/charm/examples/charm++/shrink_expand/client")
        result = await self.run_command(
            f"{client} {master['private_ip']} {app_info['ccs_port']} "
            f"rescale {target} {keep} {timeout} {give_up}",
            master['public_dns'], capture_output=True)
        reply = self.RESCALE_REPLY_RE.search(result['stdout'])
        if reply:
            return reply.group(1)
        return f"no reply: {(result['stdout'] + result['stderr']).strip()}"

    async def send_signal(self, master, interrupted_instances, new_instances, app_info,
                          gpu_enabled=False, timeout=600, give_up=0):
        """
        Request one rescaling operation that removes the PEs of
        `interrupted_instances` (instance IDs) and admits `new_instances`
        (instance records). Newcomer processes are spawned on any of
        new_instances that do not have them yet.

        The runtime applies the request at a later load balancing step. This
        returns once it has replied, after at most `timeout` seconds, and
        updates active_instances only if the rescale was carried out. If a
        request that removes and adds is refused, one that only removes
        follows, since the instances to remove may be about to disappear.
        `give_up`: see request_rescale. If the request was not carried out in
        that time, the instances to remove are noted in self.lost_instances.

        Returns:
            dict: {'removed': [records of the removed instances],
                   'added': [records of the added instances],
                   'reply': the last reply}
        """
        # Never send a kill request for the master (owns PE 0)
        master_id = self.active_instances[0]['instance_id']
        if master_id in interrupted_instances:
            interrupted_instances = [iid for iid in interrupted_instances if iid != master_id]

        killed_pes = set(self.find_killed_pes(interrupted_instances, gpu_enabled=gpu_enabled))
        total_active_units = sum(self._units(i, gpu_enabled) for i in self.active_instances)
        keep = ''.join('0' if pe in killed_pes else '1' for pe in range(total_active_units))

        if new_instances:
            await self.spawn_newcomers(master, new_instances, app_info,
                                       gpu_enabled=gpu_enabled)
            # A request is refused unless enough newcomers have registered.
            # Ones pre-spawned by the monitor registered long ago; ones spawned
            # just now need a moment.
            latest = max(self.newcomer_spawn_times[i['instance_id']] for i in new_instances)
            delay = latest + self.newcomer_register_wait - time.monotonic()
            if delay > 0:
                print(f"Waiting {delay:.1f}s for newcomers to register...")
                await asyncio.sleep(delay)

        attempts = [list(new_instances)]
        if killed_pes and new_instances:
            attempts.append([])
        for added in attempts:
            target = (total_active_units - len(killed_pes)
                      + sum(self._units(i, gpu_enabled) for i in added))
            reply = await self.request_rescale(master, app_info, target, keep, timeout,
                                               give_up)
            print(f"Rescale from {total_active_units} to {target} PEs: {reply}")
            if not reply.startswith('REFUSED'):
                break
        if not reply.startswith('CARRIED_OUT'):
            if give_up and reply.startswith(('EXPIRED', 'REFUSED')):
                self.lost_instances = set(interrupted_instances)
            return {'removed': [], 'added': [], 'reply': reply}

        removed_ids = set(interrupted_instances)
        removed = [i for i in self.active_instances if i['instance_id'] in removed_ids]
        self.active_instances = (
            [i for i in self.active_instances if i['instance_id'] not in removed_ids]
            + added)

        for instance in removed:
            self.rebalance_instances.pop(instance['instance_id'], None)
            self.retired_instances.add(instance['instance_id'])
        self.interrupted_instances = [
            iid for iid in self.interrupted_instances if iid not in removed_ids]
        added_ids = {i['instance_id'] for i in added}
        for instance_id in added_ids:
            # Admitted: a later re-add of the same instance needs new processes.
            self.newcomer_spawn_times.pop(instance_id, None)
            self.retired_instances.discard(instance_id)
        self.replacement_instances = [
            i for i in self.replacement_instances if i['instance_id'] not in added_ids]

        return {'removed': removed, 'added': added, 'reply': reply}

    def plan_rescale(self, capacity_rebalance=True, rebalance_timeout=120, now=None):
        """
        Decide whether to rescale now, following the capacity rebalancing
        policy of ASHES '26 (Sec. III-C2), retained in CANOPIE '26 (Sec. V-B).
        A rescale is triggered by

          * an interruption notice on a job member (emergency override),
          * every at-risk member having a ready replacement (complete
            replacement), or
          * rebalance_timeout seconds since the oldest outstanding rebalance
            recommendation (timeout), so that ready replacements do not sit
            idle waiting for the rest.

        The operation uses the capacity that is ready: replacements go first to
        interrupted members, then to at-risk members, oldest recommendation
        first. At-risk members left without a replacement keep running.
        Replacements with no at-risk member to wait for (new capacity after an
        interruption, or instances the fleet launched late) are admitted at
        once.

        Returns:
            None to wait, or (reason, IDs of members to remove,
            replacement records to admit).
        """
        now = time.monotonic() if now is None else now
        members = {i['instance_id'] for i in self.active_instances[1:]}  # never the master
        interrupted = [iid for iid in dict.fromkeys(self.interrupted_instances)
                       if iid in members]
        at_risk = []
        if capacity_rebalance:
            at_risk = [iid for iid in self.rebalance_instances
                       if iid in members and iid not in interrupted]
        ready = list(self.replacement_instances)

        if interrupted:
            reason = 'interruption notice'
        elif not ready:
            return None
        elif not at_risk:
            reason = 'new capacity'
        elif len(ready) >= len(at_risk):
            reason = 'all at-risk instances replaced'
        elif now - self.rebalance_instances[at_risk[0]] >= rebalance_timeout:
            reason = 'rebalance timeout'
        else:
            return None

        spare = max(0, len(ready) - len(interrupted))
        return reason, interrupted + at_risk[:spare], ready

    @staticmethod
    def _app_process_pattern(app_info):
        """
        pgrep -f pattern for the application's processes on a worker. It
        matches the application's directory, not its file name: the binary is
        often a wrapper (jacobi2d_norand exec's jacobi2d under setarch -R), so
        no running process carries the wrapper's name, and on a worker only
        application processes run from that directory. A relative path names
        no directory worth matching, so the file name is used for one.
        """
        binary = app_info['app_binary']
        token = (os.path.dirname(binary) + '/' if os.path.isabs(binary)
                 else os.path.basename(binary))
        # The [x]yz form keeps pgrep from matching the shell running it.
        return f"[{token[0]}]{re.escape(token[1:])}"

    async def drop_reclaimed_replacements(self, app_info):
        """
        Drop ready replacements that received a spot interruption notice before
        being admitted. Their newcomers are stopped as well: a COMMIT admits
        waiting newcomers by count in registration order, and the coordinator
        forgets a newcomer only once its connection closes.
        """
        notified = []
        await self.check_interruptions(self.replacement_instances, notified)
        dropped = [r for r in self.replacement_instances if r['instance_id'] in notified]
        if not dropped:
            return
        self.replacement_instances = [r for r in self.replacement_instances
                                      if r['instance_id'] not in notified]
        kill = f"pkill -f {shlex.quote(self._app_process_pattern(app_info))}"
        for instance in dropped:
            instance_id = instance['instance_id']
            print(f"[monitor] replacement {instance_id} is being reclaimed before "
                  f"admission; dropping it")
            self.retired_instances.add(instance_id)
            self.newcomer_spawn_times.pop(instance_id, None)
            await self.run_command(kill, instance['public_dns'])

    async def retire_instances(self, instances, app_info, exit_timeout=120):
        """
        Terminate instances the application has vacated, each once no
        application process is left on it. An instance still running one
        after exit_timeout seconds is left alone: the rescale that was to
        vacate it may not have been applied.
        """
        pattern = self._app_process_pattern(app_info)
        check = f"pgrep -f {shlex.quote(pattern)} > /dev/null && echo RUNNING || echo EXITED"

        async def retire(instance):
            instance_id = instance['instance_id']
            deadline = time.monotonic() + exit_timeout
            while True:
                result = await self.run_command(check, instance['public_dns'],
                                                capture_output=True)
                if result['exit_status'] == 0 and 'EXITED' in result['stdout']:
                    break
                if result['exit_status'] != 0:
                    # Unreachable: fine if EC2 is already taking it down.
                    state = await asyncio.to_thread(self.instance_state, instance_id)
                    if state in ('shutting-down', 'terminated'):
                        return
                if time.monotonic() > deadline:
                    print(f"[monitor] WARNING: could not confirm the application left "
                          f"{instance_id} within {exit_timeout}s; not terminating it")
                    return
                await asyncio.sleep(self.instance_poll_interval)
            await asyncio.to_thread(self.terminate_instances, [instance_id])

        results = await asyncio.gather(*(retire(i) for i in instances),
                                       return_exceptions=True)
        for instance, result in zip(instances, results):
            if isinstance(result, Exception):
                print(f"[monitor] could not retire {instance['instance_id']}: {result!r}")

    def terminate_instances(self, instance_ids):
        """Terminate EC2 instances by ID and return the API response."""
        if not instance_ids:
            return {}
        ec2_client = boto3.client('ec2', region_name=self.region_name)
        print(f"Terminating {len(instance_ids)} instance(s): {list(instance_ids)}")
        response = ec2_client.terminate_instances(InstanceIds=list(instance_ids))
        for change in response.get('TerminatingInstances', []):
            print(f"  {change['InstanceId']}: {change['PreviousState']['Name']} -> "
                  f"{change['CurrentState']['Name']}")
        return response

    async def monitor_instances(self, fleet_id, app_info, timeout=10, setup_command=None,
                                 gpu_enabled=False, capacity_rebalance=False,
                                 rebalance_timeout=120,
                                 rescale_timeout=600, push_files=None,
                                 interruption_give_up=60):
        """
        Watch the fleet every `timeout` seconds and rescale the application in
        response to spot interruptions and new capacity.

        Without capacity_rebalance the response is reactive: an interruption
        notice shrinks the job, and the replacement EC2 launches once the
        instance is gone is admitted by a later expansion.

        With capacity_rebalance (for a fleet launched with
        capacity_rebalance=True), a rebalance recommendation marks a member at
        risk and EC2 launches a replacement for it. The replacement is prepared
        in the background (prepare_replacement) while the job keeps running at
        full capacity, and the rescale that swaps at-risk members for
        replacements is deferred per plan_rescale, so that a batch of
        replacements costs one combined rescaling operation.

        At most one rescale request is outstanding, because a request names PEs
        by their numbers at that time. It runs in the background until the job
        has replied, for at most rescale_timeout seconds, while the monitor
        goes on watching for notices; a notice withdraws a request that it
        did not cause. Vacated instances are terminated once
        the application has exited on them.
        """
        master = self.active_instances[0]
        inflight = None
        try:
            while True:
                try:
                    # 1. Has the job replied to the outstanding request?
                    if inflight is not None and inflight['task'].done():
                        task, reason = inflight['task'], inflight['reason']
                        waited = time.monotonic() - inflight['sent_at']
                        inflight = None
                        result = task.result()
                        print(f"[monitor] rescale ({reason}): {result['reply']} "
                              f"(after {waited:.0f}s)")
                        if result['removed']:
                            self._start_background(
                                self.retire_instances(result['removed'], app_info))

                    # 2. Interruption notices and rebalance recommendations.
                    await self.check_interruptions(
                        self.active_instances, self.interrupted_instances,
                        track_rebalance=capacity_rebalance)
                    # 2b. A ready replacement can itself be reclaimed before it
                    # is admitted. The request in flight may name them all.
                    if self.replacement_instances and inflight is None:
                        await self.drop_reclaimed_replacements(app_info)

                    # 3. New capacity is prepared in the background.
                    new_ids = await asyncio.to_thread(self.find_new_fleet_instances, fleet_id)
                    for instance_id in new_ids:
                        print(f"[monitor] new fleet instance {instance_id}; preparing it")
                        self._preparing[instance_id] = asyncio.create_task(
                            self.prepare_replacement(instance_id, master, app_info,
                                                     setup_command=setup_command,
                                                     gpu_enabled=gpu_enabled,
                                                     push_files=push_files))

                    # 3b. A notice must not wait for a request with no time
                    # limit. A request that changes nothing takes its place, and
                    # its reply then tells how the PEs are numbered. If it has
                    # been carried out meanwhile, this one is harmless.
                    members = {i['instance_id'] for i in self.active_instances}
                    if (inflight is not None and not inflight['withdrawn']
                            and inflight['reason'] != 'interruption notice'
                            and members.intersection(self.interrupted_instances)):
                        inflight['withdrawn'] = True
                        print("[monitor] interruption notice: withdrawing the request in flight")
                        pes = sum(self._units(i, gpu_enabled) for i in self.active_instances)
                        self._start_background(self.request_rescale(
                            master, app_info, pes, '1' * pes, rescale_timeout))

                    # 4. Rescale now, or keep deferring.
                    if inflight is None and not self.lost_instances:
                        plan = self.plan_rescale(capacity_rebalance, rebalance_timeout)
                        if plan is not None:
                            reason, remove, add = plan
                            print(f"[monitor] rescaling ({reason}): removing {remove}, "
                                  f"adding {[i['instance_id'] for i in add]}; "
                                  f"{len(self.active_instances)} instances before")
                            inflight = {
                                'reason': reason, 'sent_at': time.monotonic(),
                                'withdrawn': False,
                                'task': self._start_background(
                                    self.send_signal(master, remove, add,
                                                     app_info=app_info,
                                                     gpu_enabled=gpu_enabled,
                                                     timeout=rescale_timeout,
                                                     give_up=interruption_give_up
                                                     if reason == 'interruption notice'
                                                     else 0))}
                        else:
                            at_risk = [iid for iid in self.rebalance_instances
                                       if iid in members]
                            if at_risk:
                                age = time.monotonic() - self.rebalance_instances[at_risk[0]]
                                print(f"[monitor] deferring rescale: {len(at_risk)} at-risk, "
                                      f"{len(self.replacement_instances)} replacement(s) "
                                      f"ready, {len(self._preparing)} being prepared; "
                                      f"oldest recommendation {age:.0f}s ago "
                                      f"(timeout {rebalance_timeout}s)")
                except Exception as e:
                    print(f"[monitor] error during monitoring: {e!r}")

                await asyncio.sleep(timeout)
        finally:
            for task in list(self._preparing.values()):
                task.cancel()
            if inflight is not None:
                inflight['task'].cancel()
            # Replacements not admitted by now hold newcomers registered with
            # this run's coordinator. Forget them so that a later run (the
            # next command of async_run) rediscovers and prepares them afresh.
            for instance in self.replacement_instances:
                self.newcomer_spawn_times.pop(instance['instance_id'], None)
            self.replacement_instances = []
    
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
            terminate=True,
            capacity_rebalance=True,
            rebalance_timeout=120,
            monitor_interval=30,
            build='reconverse-linux-arm8',
            env='',
            push_files=None,
            tags=None,
            max_hours=None,
            interruption_give_up=60,
            restart_args=''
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
            capacity_rebalance (bool): Replace spot instances proactively on a
                rebalance recommendation and defer rescaling until the
                replacements are ready (see monitor_instances). If False,
                interruptions are handled reactively.
            rebalance_timeout (int): Seconds after the oldest outstanding
                rebalance recommendation at which ready replacements are
                admitted without waiting for the rest (default: 120)
            monitor_interval (int): Seconds between fleet polls (default: 30)
            build (str): Charm++ build directory under ~/charm on the image,
                whose bin/charm_coordinator and bin/sshrun start the job
                (default: the Reconverse/LCI arm64 build)
            env (str): Environment assignments for the job and for newcomer
                processes, e.g. 'LD_LIBRARY_PATH=...' so the ranks find liblci
            push_files (list): (local path, remote path) pairs copied to every
                instance, replacements included, before it runs anything;
                e.g. an application newer than the image's
            tags (dict): Tags put on every resource created
            interruption_give_up (int): Seconds after an interruption notice is
                seen in which the job must have left the instance; after them
                the program is told to write a checkpoint and exit. AWS gives
                120 s from the notice, of which up to monitor_interval have
                passed when it is seen (default: 60)
            restart_args (str): Arguments with which the program goes on from
                that checkpoint, e.g. '+restart /mnt/efs/ckpt +balancer
                GreedyRefineCentralLB'. They replace the program's arguments.
                The directory must be on a shared file system. If empty, the
                program is not restarted
            max_hours (float): EC2 deletes the fleet and its instances after
                this time, even if this program has died
        """
        self.tags = dict(tags or {})
        self.max_hours = max_hours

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
        if self.max_hours:
            # Ten minutes after the fleet expires, in case that fails.
            combined_user_data += f"shutdown -h +{int(self.max_hours * 60) + 10}\n"
        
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
            ] + [{'Key': k, 'Value': v} for k, v in self.tags.items()],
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
            fleet_id=fleet_id,
            capacity_rebalance=capacity_rebalance
        )

        time.sleep(10)

        # Everything after the fleet exists runs under try/finally, so that a
        # failure part-way (an instance that never accepts SSH, a bad command)
        # still tears the fleet down when terminate is set.
        run_task = monitor_task = coord_log_task = None
        try:
            # The fleet call returns once instances are 'running', well before
            # sshd is up; the first remote command would otherwise fail.
            await asyncio.gather(*(self.wait_for_ssh(instance)
                                   for instance in self.active_instances))
            if push_files:
                await asyncio.gather(*(self.copy_files_to(instance, push_files)
                                       for instance in self.active_instances))
            if env:
                # Newcomers need the same environment as the initial ranks.
                self.newcomer_env = env

            master = await self.write_nodelist_file('/tmp/nodelist', gpu_enabled=gpu_enabled)
            # sshrun and the ranks accept the hosts' keys without asking.
            await self.run_command(
                "grep -qs StrictHostKeyChecking ~/.ssh/config || "
                "{ printf 'Host *\\n  StrictHostKeyChecking no\\n' >> ~/.ssh/config; "
                "chmod 600 ~/.ssh/config; }", master['public_dns'])

            # The runs to come: number, command, restart arguments.
            runs = [(i, command, '') for i, command in enumerate(commands)]
            while runs:
                i, template, restart = runs.pop(0)
                self.lost_instances = set()
                # Calculate total processing units based on gpu_enabled flag
                num_pes = sum(self._units(inst, gpu_enabled) for inst in self.active_instances)
                command = template % {'num_pes': num_pes}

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
                    await asyncio.gather(*(self.run_command(setup_command, inst['public_dns'])
                                           for inst in self.active_instances))

                if restart:
                    app_info['app_args'] = restart.split()
                launch_cmd = self.launch_command(
                    app_info, num_pes, master['private_ip'],
                    f"/home/ec2-user/charm/{build}", '/tmp/nodelist', env)

                run_output = f"{output_file}_{i}" + ('_restart' if restart else '')
                # run it on the master node
                run_task = asyncio.create_task(self.run_command(launch_cmd, master['public_dns'],
                                                                output_file=run_output))
                monitor_task = asyncio.create_task(
                    self.monitor_instances(
                        fleet_id,
                        app_info=app_info,
                        setup_command=setup_command,
                        timeout=monitor_interval,
                        gpu_enabled=gpu_enabled,
                        capacity_rebalance=capacity_rebalance,
                        rebalance_timeout=rebalance_timeout,
                        push_files=push_files,
                        interruption_give_up=interruption_give_up
                    )
                )
                # Stream the coordinator log from the master back to a local file.
                # -F follows by name and retries until the file is created.
                coord_log_task = asyncio.create_task(
                    self.run_command(
                        f"tail -F {self.COORDINATOR_LOG}",
                        master['public_dns'],
                        output_file=f"{output_file}_{i}_coordinator"
                    )
                )

                # Wait for the application to finish. Shielded so that a
                # cancellation (Ctrl-C) reaches the finally block at once:
                # unshielded, it would first wait for run_task's SSH channel to
                # unwind, which never happens while the job is hung, and the
                # fleet would never be terminated.
                await asyncio.shield(run_task)

                # Stop this command's monitor before the next command starts its
                # own: two monitors would issue conflicting rescale requests.
                # The remote tail -F never exits by itself (it would notice the
                # closed channel only on its next write, and the log has gone
                # quiet), so stop it rather than wait on it; and bound the wait
                # for the same reason as in the finally block below.
                print(f"Cancelling pending task...")
                await self.run_command(f"pkill -f '[t]ail -F {self.COORDINATOR_LOG}'",
                                       master['public_dns'])
                monitor_task.cancel()
                await asyncio.wait([coord_log_task, monitor_task], timeout=15)
                for task in (coord_log_task, monitor_task):
                    task.cancel()
                run_task = monitor_task = coord_log_task = None
                print("Task was cancelled successfully")

                if (self.lost_instances and restart_args
                        and self.wrote_checkpoint(run_output)):
                    # Go on without the instances that are being reclaimed.
                    lost = self.lost_instances
                    print(f"Restarting without {sorted(lost)}")
                    self.retired_instances |= lost
                    self.active_instances = [inst for inst in self.active_instances
                                             if inst['instance_id'] not in lost]
                    master = await self.write_nodelist_file('/tmp/nodelist',
                                                            gpu_enabled=gpu_enabled)
                    runs.insert(0, (i, template, restart_args))
        finally:
            # Bounded: a task stuck on an unresponsive SSH channel must not
            # keep the fleet from being terminated.
            pending = [task for task in (run_task, coord_log_task, monitor_task)
                       if task is not None and not task.done()]
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.wait(pending, timeout=15)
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
            terminate=True,
            capacity_rebalance=True,
            rebalance_timeout=120,
            monitor_interval=30,
            build='reconverse-linux-arm8',
            env='',
            push_files=None,
            tags=None,
            max_hours=None,
            interruption_give_up=60,
            restart_args=''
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
            terminate=terminate,
            capacity_rebalance=capacity_rebalance,
            rebalance_timeout=rebalance_timeout,
            monitor_interval=monitor_interval,
            build=build,
            env=env,
            push_files=push_files,
            tags=tags,
            max_hours=max_hours,
            interruption_give_up=interruption_give_up,
            restart_args=restart_args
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
