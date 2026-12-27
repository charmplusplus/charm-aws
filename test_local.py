#!/usr/bin/env python3
"""Runs the monitor against a real job on this machine, without AWS.

    python3 test_local.py <charm build directory> <directory of server and client>

The job is examples/charm++/shrink_expand/server, on "instances" that are all
this machine. Notices and fleet changes are set by the test; the monitor, the
requests, the coordinator and the processes are the real ones. lcrun stands in
for sshrun. A second job cannot obey a notice in time: it writes a checkpoint and
exits, and async_run restarts it without the instance.
"""
import asyncio
import os
import signal
import sys
import tempfile
import time
import types

for name in ('boto3', 'paramiko', 'asyncssh'):
    try:
        __import__(name)
    except ImportError:
        sys.modules[name] = types.ModuleType(name)
from aws import CharmCloudManager  # noqa: E402

build, example = (os.path.abspath(p) for p in sys.argv[1:3])
work = tempfile.mkdtemp(prefix='charm-aws-')
PORT = 21000 + os.getpid() % 4000


def instance(name, vcpus=1):
    return {'instance_id': name, 'vcpus': vcpus, 'gpus': 0, 'lifecycle': 'spot',
            'instance_type': 'local', 'private_ip': '127.0.0.1',
            'private_dns': 'localhost', 'public_dns': name}


class LocalManager(CharmCloudManager):
    """The instances are this machine; the test sets what EC2 would say."""

    def __init__(self):
        super().__init__(key_path=None)
        self.client_path = f'{example}/client'
        self.newcomer_env = 'LCI_ATTR_BACKEND=ofi'
        self.newcomer_register_wait = 1
        self.instance_poll_interval = 0.2
        self.fleet, self.notices, self.recommended = {}, set(), set()
        self.terminated, self.requests, self.sent = [], [], 0

    def launch(self, **kwargs):
        self.active_instances = [instance('master', 1), instance('a', 1), instance('b', 1)]
        return 'fleet'

    def create_placement_group(self, *args, **kwargs):
        pass

    create_launch_template = terminate_fleet = create_placement_group

    async def write_nodelist_file(self, path, gpu_enabled=False):
        self.nodelist = [i['instance_id'] for i in self.active_instances]
        return self.active_instances[0]

    async def run_command(self, command, public_ip, output_file=None, capture_output=False):
        if '.ssh/config' in command:
            return 0
        if '/sshrun ' in command and hasattr(self, 'nodelist'):
            now = [i['instance_id'] for i in self.active_instances]
            assert self.nodelist == now, f'started on {self.nodelist}, not {now}'
        command = command.replace('/home/ec2-user/charm/local', work)
        out = open(output_file + '.out', 'w') if output_file else asyncio.subprocess.PIPE
        proc = await asyncio.create_subprocess_exec(
            'bash', '-c', command, stdin=asyncio.subprocess.DEVNULL,
            stdout=out, stderr=asyncio.subprocess.STDOUT, start_new_session=True)
        try:
            text = ((await proc.communicate())[0] or b'').decode()
        except asyncio.CancelledError:
            os.killpg(proc.pid, signal.SIGTERM)
            raise
        if capture_output:
            return {'exit_status': proc.returncode, 'stdout': text, 'stderr': ''}
        return proc.returncode

    async def request_rescale(self, master, app_info, target, keep, timeout, give_up=0):
        self.sent += 1
        reply = await super().request_rescale(master, app_info, target, keep, timeout,
                                              give_up)
        self.requests.append((target, keep, reply.split()[0]))
        return reply

    async def check_interruptions(self, instances, interrupted, track_rebalance=False):
        for i in (i['instance_id'] for i in instances):
            if i in self.notices and i not in interrupted:
                interrupted.append(i)
            if track_rebalance and i in self.recommended:
                self.rebalance_instances.setdefault(i, time.monotonic())

    def find_new_fleet_instances(self, fleet_id):
        known = {i['instance_id'] for i in self.active_instances + self.replacement_instances}
        known |= set(self._preparing) | self.retired_instances | set(self.interrupted_instances)
        return [i for i in self.fleet if i not in known]

    def describe_new_instance(self, instance_id):
        return self.fleet[instance_id]

    async def wait_for_ssh(self, instance, timeout=600):
        pass

    async def retire_instances(self, instances, app_info, exit_timeout=120):
        # All processes are on one machine, so none can be told apart.
        self.terminated += [i['instance_id'] for i in instances]


def job_output(name='job'):
    try:
        with open(f'{work}/{name}.out') as f:
            return f.read()
    except FileNotFoundError:
        return ''


async def until(what, condition, limit=30):
    end = time.monotonic() + limit
    while not condition():
        if time.monotonic() > end:
            raise SystemExit(f'test_local: FAILED: {what} did not happen in {limit} s')
        await asyncio.sleep(0.1)
    print(f'test_local: {what}')


async def main():
    os.makedirs(f'{work}/bin')
    os.symlink(f'{build}/bin/charm_coordinator', f'{work}/bin/charm_coordinator')
    with open(f'{work}/bin/sshrun', 'w') as f:  # -n N -H hosts [-x VAR=VALUE] program
        f.write('#!/bin/bash\nn=$2; shift 4\n'
                'while [ "$1" = -x ]; do export "$2"; shift 2; done\n'
                f'exec {build}/bin/lcrun -n $n "$@"\n')
    os.chmod(f'{work}/bin/sshrun', 0o755)

    mgr = LocalManager()
    mgr.COORDINATOR_LOG = f'{work}/coordinator.log'
    mgr.active_instances = [instance('master', 1), instance('a', 2), instance('b', 1)]
    names = lambda: [i['instance_id'] for i in mgr.active_instances]
    master = mgr.active_instances[0]
    app = mgr.parse_charmrun_command(
        f'charmrun_elastic +p4 {example}/server +balancer GreedyRefineCentralLB '
        f'++nodelist x ++server ++server-port {PORT}')
    job = asyncio.create_task(mgr.run_command(
        mgr.launch_command(app, 4, '127.0.0.1', work, 'x', 'LCI_ATTR_BACKEND=ofi'),
        'master', output_file=f'{work}/job'))
    await until('the job runs', lambda: 'server: ready' in job_output())
    monitor = asyncio.create_task(mgr.monitor_instances(
        'fleet', app, timeout=0.2, capacity_rebalance=True, rescale_timeout=60))
    try:
        mgr.notices.add('a')
        await until('a notice removes an instance in the middle',
                    lambda: names() == ['master', 'b'] and mgr.terminated == ['a'])
        mgr.fleet['c'] = instance('c', 2)
        await until('new capacity joins', lambda: names() == ['master', 'b', 'c'])
        mgr.recommended.add('b')
        await asyncio.sleep(1)
        assert names() == ['master', 'b', 'c'], 'removed without a replacement'
        mgr.fleet['d'] = instance('d', 1)
        await until('a replacement takes the place of an instance at risk',
                    lambda: names() == ['master', 'c', 'd'] and 'b' in mgr.terminated)
        # The newcomers of e never register: the notice must still be obeyed.
        mgr.newcomer_spawn_times['e'] = time.monotonic()
        mgr.fleet['e'] = instance('e', 1)
        await until('a request is refused when too few processes wait',
                    lambda: mgr.requests[-1] == (5, '1111', 'REFUSED'))
        assert names() == ['master', 'c', 'd'], 'a refused request changed the instances'
        mgr.notices.add('c')
        await until('a removal goes ahead without a replacement that is not there',
                    lambda: names() == ['master', 'd'])
        assert (3, '1001', 'REFUSED') in mgr.requests, mgr.requests
    finally:
        monitor.cancel()
        await mgr.run_command(f'{mgr.client_path} 127.0.0.1 {PORT} quit', 'master',
                              capture_output=True)
    status = await asyncio.wait_for(job, 30)
    tail = job_output().splitlines()[-1]
    if status != 0:
        raise SystemExit(f'test_local: FAILED: the job exited with {status}: {tail}')
    await restart(PORT + 1, 'late')
    await restart(PORT + 2, 'early')
    print(f'test_local: PASSED ({tail})')


async def restart(port, replacement):
    """
    No load balancing step runs (-hold 99), so the notice's request expires. The
    new instance is there after the notice (late), or before it (early): then a
    request to add it is waiting when the notice comes.
    """
    mgr = LocalManager()
    mgr.COORDINATOR_LOG = f'{work}/coordinator-{replacement}.log'
    output, ckpt = f'run_{replacement}', f'{work}/ckpt-{replacement}'
    time.sleep = lambda seconds: None  # async_run waits for EC2 with it
    run = asyncio.create_task(mgr.async_run(
        'ami', ['local'], 'c', [
            f'charmrun_elastic +p%(num_pes)d {example}/server -hold 99 -ckpt {ckpt} '
            f'+balancer GreedyRefineCentralLB ++nodelist x ++server ++server-port {port}',
            f'charmrun_elastic +p%(num_pes)d {example}/server ++nodelist x ++server '
            f'++server-port {port + 2}'],
        subnet_ids=['x'], output_file=f'{work}/{output}', env='LCI_ATTR_BACKEND=ofi',
        build='local', monitor_interval=0.2, interruption_give_up=4,
        restart_args=f'+restart {ckpt} +balancer GreedyRefineCentralLB'))
    try:
        await until('the second job runs', lambda: 'server: ready, 3 PEs' in job_output(f'{output}_0'))
        if replacement == 'early':
            mgr.fleet['f'] = instance('f', 1)
            await until('a request to add an instance waits', lambda: mgr.sent == 1)
            mgr.notices.add('b')
        else:
            mgr.notices.add('b')
            # Its replacement waits to join the first run when that ends.
            await until('the request is sent', lambda: mgr.sent == 1)
            mgr.fleet['f'] = instance('f', 1)
            await until('the replacement waits', lambda: mgr.replacement_instances)
        await until('a notice that cannot be obeyed leads to a checkpoint',
                    lambda: 'server: checkpoint written' in job_output(f'{output}_0'))
        await until('the job restarts without the instance',
                    lambda: 'server: ready, 2 PEs' in job_output(f'{output}_0_restart'))
        if replacement == 'early':
            assert mgr.requests[0] == (4, '111', 'SUPERSEDED'), mgr.requests
            assert (3, '110', 'EXPIRED') in mgr.requests, mgr.requests
        else:
            assert mgr.requests[0] == (2, '110', 'EXPIRED'), mgr.requests
        assert [i['instance_id'] for i in mgr.active_instances] == ['master', 'a'] or \
            [i['instance_id'] for i in mgr.active_instances] == ['master', 'a', 'f']
        await until('its replacement joins the restarted job',
                    lambda: [i['instance_id'] for i in mgr.active_instances] == ['master', 'a', 'f'])
        await LocalManager.run_command(mgr, f'{mgr.client_path} 127.0.0.1 {port} quit',
                                       'master', capture_output=True)
        await until('the next command runs on the instances there are now',
                    lambda: run.done() or 'server: ready, 3 PEs' in job_output(f'{output}_1'))
        if not run.done():
            await LocalManager.run_command(
                mgr, f'{mgr.client_path} 127.0.0.1 {port + 2} quit', 'master', capture_output=True)
        await asyncio.wait_for(run, 30)
    finally:
        run.cancel()


try:
    asyncio.run(main())
except BaseException:
    print(f'test_local: the output is in {work}')
    raise
