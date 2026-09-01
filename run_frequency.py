"""
Rescaling frequency study (paper Section VI-D): aggregate slowdown versus
rescaling period.

For each period T in --periods, the script runs the application to
completion on --instances instances while forcing a rescaling operation
every T seconds, alternating between shrinking by one instance and
expanding back onto it. Period 0 is the baseline run with no rescaling.
Slowdown is reported relative to that baseline.

Because an expansion needs a process to admit, one newcomer is spawned on
the departed instance immediately before each expand, exactly as the fleet
manager does when replacement capacity arrives.

Results land in <prefix>_results.csv and <prefix>_results.json.

    python run_frequency.py                          # CPU
    python run_frequency.py --gpu --out-prefix frequency_gpu
"""

import argparse
import asyncio
import csv
import json
import os
import re
import sys
import time

from aws import CharmCloudManager
from run_breakdown import (CPU, GPU, KEY_PATH, REGION, KEY_NAME, SUBNET_IDS,
                           SECURITY_GROUP_IDS, CCS_PORT, coordinator_for,
                           wait_for_ssh, wait_for_pattern)
from run_endtoend import DONE_RE, parse_runtime

COMMIT_RE = re.compile(r'coordinator COMMIT: epoch \d+->\d+')


async def rescale_loop(mgr, master, app_info, victim, period, out_path, gpu):
    """Alternate shrink and expand every `period` seconds until cancelled."""
    shrunk = False
    try:
        while True:
            await asyncio.sleep(period)
            if os.path.exists(out_path):
                with open(out_path, errors='replace') as f:
                    if DONE_RE.search(f.read()):
                        return
            if shrunk:
                await mgr.send_signal(master, [], [victim], app_info,
                                      gpu_enabled=gpu)
            else:
                await mgr.send_signal(master, [victim['instance_id']], [],
                                      app_info, gpu_enabled=gpu)
            shrunk = not shrunk
    except asyncio.CancelledError:
        return


async def run_one(mgr, period, profile, args, coordinator):
    """One run with a rescaling operation forced every `period` seconds."""
    tag = 'base' if period == 0 else f't{period}'
    out_base = f'{args.out_prefix}_{tag}'
    out_path = out_base + '.out'
    cluster = f'charm-frequency-{tag}'

    pg = f'{cluster}-pg-cluster'
    mgr.create_placement_group(pg, strategy='cluster')
    template_id = mgr.create_launch_template(
        template_name=f'{cluster}-template-cluster',
        ami_id=args.ami or profile['ami'], key_name=KEY_NAME,
        security_group_ids=SECURITY_GROUP_IDS, placement_group=pg,
        user_data='#!/bin/bash\n# none\n', replace_existing=True,
        tags=[{'Key': 'Name', 'Value': f'{cluster}-instance'},
              {'Key': 'Cluster', 'Value': cluster}])
    fleet_id = mgr.launch(
        launch_template_id=template_id, total_target_capacity=args.instances,
        on_demand_count=args.instances,
        instance_types=[args.instance_type or profile['instance']],
        spot_allocation_strategy='diversified', fleet_type='maintain',
        subnet_ids=SUBNET_IDS, gpu_enabled=args.gpu)
    time.sleep(10)

    run_task = loop_task = None
    try:
        got = len(mgr.active_instances)
        if got != args.instances:
            raise RuntimeError(f'fleet fulfilled {got}/{args.instances} instances')
        await wait_for_ssh(mgr)
        master = await mgr.write_nodelist_file('/tmp/nodelist',
                                               gpu_enabled=args.gpu)
        pes = sum((i.get('gpus', 0) or i['vcpus']) if args.gpu else i['vcpus']
                  for i in mgr.active_instances)
        workdir, app = profile['app_dir'], profile['app']
        command = (f'{workdir}/charmrun_elastic +p{pes} {workdir}/{app} '
                   f'{args.app_args or profile["args"]} ++nodelist /tmp/nodelist '
                   f'++server ++server-port {CCS_PORT}')
        app_info = mgr.parse_charmrun_command(command)
        launch_cmd = (f'{profile.get("env", "")} CHARM_COORDINATOR={coordinator} '
                      f'CHARM_COORDINATOR_LOG=/tmp/charm_coordinator.log '
                      f'CHARM_LAUNCHER=ssh {command}').lstrip()
        print(f'[{tag}] launching on {pes} PEs')
        run_task = asyncio.create_task(
            mgr.run_command(launch_cmd, master['public_dns'],
                            output_file=out_base))
        await wait_for_pattern(out_path, profile['ready'])

        if period:
            victim = mgr.active_instances[-1]  # never the master
            print(f'[{tag}] rescaling every {period}s')
            loop_task = asyncio.create_task(
                rescale_loop(mgr, master, app_info, victim, period,
                             out_path, args.gpu))

        await wait_for_pattern(out_path, DONE_RE.pattern, timeout=args.timeout)
        if loop_task:
            loop_task.cancel()
        runtime = parse_runtime(out_path, args.iterations)
        with open(out_path, errors='replace') as f:
            ops = len(COMMIT_RE.findall(f.read()))
        print(f'[{tag}] {runtime:.2f}s over {ops} rescaling operations')
        return runtime, ops
    finally:
        for t in (loop_task, run_task):
            if t is not None:
                t.cancel()
                try:
                    await asyncio.wait_for(t, timeout=30)
                except Exception:
                    pass
        kill = ("pkill -f '[c]harmrun_elastic'; pkill -f '[j]acobi2d'; "
                "pkill -f '[s]tencil2d'; pkill -f '[c]harm_coordinator'; true")
        for inst in mgr.active_instances:
            try:
                await asyncio.wait_for(
                    mgr.run_command(kill, inst['public_dns']), timeout=30)
            except Exception:
                pass
        if not args.no_terminate:
            mgr.terminate_fleet(fleet_id, terminate_instances=True)
        mgr.active_instances = []
        mgr.interrupted_instances = []


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--periods', type=int, nargs='+',
                    default=[0, 300, 120, 60, 30, 10],
                    help='rescaling periods in seconds (0 = no rescaling)')
    ap.add_argument('--instances', type=int, default=16)
    ap.add_argument('--iterations', type=int, default=10000)
    ap.add_argument('--timeout', type=int, default=3600)
    ap.add_argument('--gpu', action='store_true')
    ap.add_argument('--instance-type')
    ap.add_argument('--ami')
    ap.add_argument('--app-args')
    ap.add_argument('--out-prefix', default='frequency')
    ap.add_argument('--no-terminate', action='store_true')
    ap.add_argument('--parse-only', nargs='*', metavar='OUTFILE')
    args = ap.parse_args()

    profile = GPU if args.gpu else CPU
    rows = []

    if args.parse_only is not None:
        files = args.parse_only or sorted(
            f for f in os.listdir('.')
            if re.fullmatch(rf'{re.escape(args.out_prefix)}_(base|t\d+)\.out', f))
        for path in files:
            m = re.search(r'_(base|t(\d+))\.out', path)
            period = 0 if m.group(1) == 'base' else int(m.group(2))
            with open(path, errors='replace') as f:
                ops = len(COMMIT_RE.findall(f.read()))
            rows.append({'period_s': period,
                         'runtime_s': parse_runtime(path, args.iterations),
                         'operations': ops})
    else:
        coordinator = coordinator_for(profile['build'])
        mgr = CharmCloudManager(KEY_PATH, REGION)
        mgr.client_path = profile['client']
        mgr.newcomer_env = profile.get('env', '')
        for period in args.periods:
            rt, ops = asyncio.run(run_one(mgr, period, profile, args, coordinator))
            rows.append({'period_s': period, 'runtime_s': rt, 'operations': ops})

    rows = [r for r in rows if r['runtime_s']]
    if not rows:
        print('no completed runs found', file=sys.stderr)
        sys.exit(1)
    base = next((r['runtime_s'] for r in rows if r['period_s'] == 0), None)
    for r in rows:
        r['slowdown_pct'] = (100 * (r['runtime_s'] - base) / base) if base else None
        r['per_op_s'] = ((r['runtime_s'] - base) / r['operations']
                         if base and r['operations'] else None)
    rows.sort(key=lambda r: (r['period_s'] == 0, -r['period_s']))

    with open(f'{args.out_prefix}_results.csv', 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    with open(f'{args.out_prefix}_results.json', 'w') as f:
        json.dump(rows, f, indent=2)
    print(f'wrote {args.out_prefix}_results.csv/json')
    for r in rows:
        s = '' if r['slowdown_pct'] is None else f"  slowdown {r['slowdown_pct']:6.2f}%"
        p = '' if r['per_op_s'] is None else f"  per op {r['per_op_s']*1e3:7.1f} ms"
        label = 'baseline' if r['period_s'] == 0 else f"T={r['period_s']:>4}s"
        print(f"  {label}  {r['runtime_s']:8.2f}s  ops={r['operations']:>3}{s}{p}")


if __name__ == '__main__':
    main()
