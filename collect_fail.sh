#!/bin/bash
# Grab coordinator + survivor + newcomer logs from all live instances.
K=/home/aditya/charm.pem
OUT=/tmp/claude-1000/-home-aditya-charm/41afed48-2835-4796-83fb-3105eff0f52a/scratchpad/faillogs
mkdir -p $OUT; rm -f $OUT/*
IPS=$(python3 -c "
import boto3
e=boto3.client('ec2',region_name='us-east-2')
r=e.describe_instances(Filters=[{'Name':'instance-state-name','Values':['running']}])
print(' '.join(i['PublicIpAddress'] for res in r['Reservations'] for i in res['Instances'] if i.get('PublicIpAddress')))")
for ip in $IPS; do
  echo "=== $ip ==="
  ssh -i $K -o StrictHostKeyChecking=no -o ConnectTimeout=8 ec2-user@$ip \
    'for f in /tmp/charm_coordinator.log /tmp/charm_newcomer.log /tmp/charm_app.log; do
       [ -f $f ] && echo "--- $f ---" && tail -60 $f; done' > $OUT/$ip.txt 2>&1
  echo "  saved $(wc -l < $OUT/$ip.txt) lines"
done
echo "logs in $OUT"
