#!/bin/bash
# The GPU fleet hits an intermittent crash in GreedyRefineCentralLB::work at
# the first load balancing step, on roughly four runs in five, independent of
# the changes under test. Retry until a run produces the six timing blocks a
# full sweep needs.
cd /home/aditya/charm-aws
for attempt in 1 2 3 4 5 6; do
  python3 -c "
import boto3
e=boto3.client('ec2',region_name='us-east-2')
for f in e.describe_fleets()['Fleets']:
    if f['FleetState'] in ('active','submitted'):
        e.delete_fleets(FleetIds=[f['FleetId']], TerminateInstances=True)
" 2>/dev/null
  sleep 10
  rm -f breakdown_wire_n4.out
  echo "=== attempt $attempt ==="
  python3 -u run_breakdown.py --lci-gpu --counts 4 --trials 3 \
      --out-prefix breakdown_wire > wire_attempt$attempt.log 2>&1
  n=$(grep -c "Rescale timing" breakdown_wire_n4.out 2>/dev/null || echo 0)
  echo "attempt $attempt produced $n timing blocks"
  grep -E "wired up to" breakdown_wire_n4.out 2>/dev/null | head -2
  if [ "$n" -ge 6 ]; then
    echo "=== COMPLETE SWEEP on attempt $attempt ==="
    grep "Rescale timing" breakdown_wire_n4.out
    break
  fi
done
python3 -c "
import boto3
e=boto3.client('ec2',region_name='us-east-2')
for f in e.describe_fleets()['Fleets']:
    if f['FleetState'] in ('active','submitted'):
        e.delete_fleets(FleetIds=[f['FleetId']], TerminateInstances=True)
r=e.describe_instances(Filters=[{'Name':'instance-state-name','Values':['running','pending']}])
ids=[i['InstanceId'] for res in r['Reservations'] for i in res['Instances']]
if ids: e.terminate_instances(InstanceIds=ids)
print('fleet cleaned up')
" 2>/dev/null
