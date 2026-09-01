"""
End-to-end interruption experiment (paper Section VI-C): total execution
time versus the number of simultaneous spot interruptions.

For each interruption count k in --counts, the script runs the application
to completion on a fleet of --instances instances and, once the run has
reached --trigger-frac of its iterations, interrupts k instances in a
single combined rescaling operation: k newcomers are spawned on the
replacement instances, and one client request removes the k victims and
admits the k replacements at once. This is the capacity-rebalanced
handling path of Section V, in which an interruption for which replacement
capacity is available costs exactly one rescaling operation.

k=0 is the uninterrupted baseline. Overhead is reported relative to it.

The fleet is launched with --instances + --spare instances so that
replacement capacity is already available when the interruptions are
injected; the spares are idle until then, exactly as they are after a
capacity-rebalance recommendation.

Results land in <prefix>_results.csv and <prefix>_results.json.

    python run_endtoend.py                       # CPU, k = 0 1 2 4 8
    python run_endtoend.py --gpu --out-prefix endtoend_gpu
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

# Application completion lines: Jacobi2D prints its average iteration time,
# Stencil2D its total time. Either one marks the end of a run.
DONE_RE = re.compile(
    r'Program Done!|Finished due to max iterations \d+, total time ([\d.]+)')
TOTAL_RE = re.compile(r'total time ([\d.]+) seconds')
AVG_ITER_RE = re.compile(r'Program Done! avg_it:([\d.]+)')
ITER_RE = re.compile(r'(?:starting new iteration; iteration|\] Iteration) (\d+)')


def parse_runtime(path, iterations):
    """Total execution time of a completed run, in seconds."""
    text = open(path, errors='replace').read()
    m = TOTAL_RE.search(text)
    if m:
        return float(m.group(1))
    m = AVG_ITER_RE.search(text)
    if m:  # Jacobi2D reports mean iteration time over the whole run
        return float(m.group(1)) * iterations
    return None


async def wait_for_iteration(path, target, timeout=3600, poll=5):
    """Block until the application reports reaching `target` iterations."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if os.path.exists(path):
            with open(path, errors='replace') as f:
                seen = [int(m.group(1)) for line in f
                        for m in [ITER_RE.search(line)] if m]
            if seen and max(seen) >= target:
                return max(seen)
        await asyncio.sleep(poll)
    raise TimeoutError(f'{path}: iteration {target} not reached in {timeout}s')


async def run_one(mgr, k, profile, args, coordinator):
    """One end-to-end run with k simultaneous interruptions."""
    out_base = f'{args.out_prefix}_k{k}'
    out_path = out_base + '.out'
    cluster = f'charm-endtoend-{k}'
    total = args.instances + (args.spare if k else 0)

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
        launch_template_id=template_id, total_target_capacity=total,
        on_demand_count=total, instance_types=[args.instance_type or profile['instance']],
        spot_allocation_strategy='diversified', fleet_type='maintain',
        subnet_ids=SUBNET_IDS, gpu_enabled=args.gpu)
    time.sleep(10)

    run_task = None
    try:
        got = len(mgr.active_instances)
        if got != total:
            raise RuntimeError(f'fleet fulfilled {got}/{total} instances')
        await wait_for_ssh(mgr)

        # The job runs on the first --instances entries; the remainder are
        # the idle replacements held for the interruption.
        job_instances = mgr.active_instances[:args.instances]
        spares = mgr.active_instances[args.instances:]
        saved = mgr.active_instances
        mgr.active_instances = job_instances
        master = await mgr.write_nodelist_file('/tmp/nodelist',
                                               gpu_enabled=args.gpu)
        pes = sum((i.get('gpus', 0) or i['vcpus']) if args.gpu else i['vcpus']
                  for i in job_instances)
        workdir, app = profile['app_dir'], profile['app']
        command = (f'{workdir}/charmrun_elastic +p{pes} {workdir}/{app} '
                   f'{args.app_args or profile["args"]} ++nodelist /tmp/nodelist '
                   f'++server ++server-port {CCS_PORT}')
        app_info = mgr.parse_charmrun_command(command)
        launch_cmd = (f'{profile.get("env", "")} CHARM_COORDINATOR={coordinator} '
                      f'CHARM_COORDINATOR_LOG=/tmp/charm_coordinator.log '
                      f'CHARM_LAUNCHER=ssh {command}').lstrip()
        print(f'[k={k}] launching on {pes} PEs ({args.instances} instances)')
        mgr.active_instances = saved
        run_task = asyncio.create_task(
            mgr.run_command(launch_cmd, master['public_dns'],
                            output_file=out_base))
        await wait_for_pattern(out_path, profile['ready'])

        if k:
            trigger = int(args.iterations * args.trigger_frac)
            print(f'[k={k}] waiting for iteration {trigger} before interrupting')
            await wait_for_iteration(out_path, trigger)
            victims = [i['instance_id'] for i in job_instances[-k:]]
            print(f'[k={k}] interrupting {k} instance(s) in one operation')
            mgr.active_instances = job_instances
            await mgr.send_signal(master, victims, spares[:k], app_info,
                                  gpu_enabled=args.gpu)
            mgr.active_instances = saved

        print(f'[k={k}] waiting for completion')
        await wait_for_pattern(out_path, DONE_RE.pattern, timeout=args.timeout)
        runtime = parse_runtime(out_path, args.iterations)
        print(f'[k={k}] total execution time {runtime:.2f}s')
        return runtime
    finally:
        if run_task is not None:
            run_task.cancel()
            try:
                await asyncio.wait_for(run_task, timeout=30)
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
    ap.add_argument('--counts', type=int, nargs='+', default=[0, 1, 2, 4, 8],
                    help='numbers of simultaneous interruptions (0 = baseline)')
    ap.add_argument('--instances', type=int, default=16)
    ap.add_argument('--spare', type=int, default=8,
                    help='idle replacement instances held for the interruption')
    ap.add_argument('--iterations', type=int, default=10000,
                    help='application iteration count (must match --app-args)')
    ap.add_argument('--trigger-frac', type=float, default=0.5,
                    help='fraction of the run completed before interrupting')
    ap.add_argument('--timeout', type=int, default=3600)
    ap.add_argument('--gpu', action='store_true')
    ap.add_argument('--instance-type')
    ap.add_argument('--ami')
    ap.add_argument('--app-args')
    ap.add_argument('--out-prefix', default='endtoend')
    ap.add_argument('--no-terminate', action='store_true')
    ap.add_argument('--parse-only', nargs='*', metavar='OUTFILE')
    args = ap.parse_args()

    profile = GPU if args.gpu else CPU
    rows = []

    if args.parse_only is not None:
        files = args.parse_only or sorted(
            f for f in os.listdir('.')
            if re.fullmatch(rf'{re.escape(args.out_prefix)}_k\d+\.out', f))
        for path in files:
            k = int(re.search(r'_k(\d+)', path).group(1))
            rows.append({'interruptions': k,
                         'runtime_s': parse_runtime(path, args.iterations)})
    else:
        coordinator = coordinator_for(profile['build'])
        mgr = CharmCloudManager(KEY_PATH, REGION)
        mgr.client_path = profile['client']
        mgr.newcomer_env = profile.get('env', '')
        for k in args.counts:
            rt = asyncio.run(run_one(mgr, k, profile, args, coordinator))
            rows.append({'interruptions': k, 'runtime_s': rt})

    rows = [r for r in rows if r['runtime_s']]
    if not rows:
        print('no completed runs found', file=sys.stderr)
        sys.exit(1)
    base = next((r['runtime_s'] for r in rows if r['interruptions'] == 0), None)
    for r in rows:
        r['overhead_s'] = (r['runtime_s'] - base) if base else None
        r['overhead_pct'] = (100 * r['overhead_s'] / base) if base else None

    with open(f'{args.out_prefix}_results.csv', 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    with open(f'{args.out_prefix}_results.json', 'w') as f:
        json.dump(rows, f, indent=2)
    print(f'wrote {args.out_prefix}_results.csv/json')
    for r in rows:
        o = '' if r['overhead_s'] is None else \
            f"  overhead {r['overhead_s']:6.2f}s ({r['overhead_pct']:.2f}%)"
        print(f"  k={r['interruptions']:>2}  {r['runtime_s']:8.2f}s{o}")


if __name__ == '__main__':
    main()
