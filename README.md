# charm-aws: elastic Charm++ on EC2 spot capacity (`no-restart` branch)

`aws.py` runs a Charm++ job on an EC2 Fleet of on-demand and spot instances and
keeps it running as the fleet changes. When a spot instance is about to go
away, or new capacity arrives, it asks the running job to shrink, expand, or do
both at once. The job is never checkpointed to disk or restarted: surviving
processes keep their state, departing ones hand off their objects, and new
processes join in place. Only if a job cannot leave an instance in time after
an interruption notice does it write a disk checkpoint, from which it is
restarted without the instance (`interruption_give_up`, `restart_args`).

This branch targets the Reconverse runtime over LCI (Charm++
`paw-atm26-shrinkexpand`, LCI `reconfigure-peers` from
[charmplusplus/lci](https://github.com/charmplusplus/lci)), on CPU and GPU
instances. It implements the capacity
rebalancing policy of the ASHES '26 paper (Sec. III-C2), retained in CANOPIE '26
(Sec. V-B): replace at-risk spot instances before they are reclaimed, and fold
the replacements in with a single combined rescale.

## Running on recharm (branch `recharm`)

This branch drives Charm++'s `recharm` line instead of `paw-atm26-shrinkexpand`
(charmplusplus/charm#4653, charmplusplus/reconverse#437). The fleet handling
and the policy (`plan_rescale`) are unchanged. What differs:

| | `no-restart` | here |
|---|---|---|
| Starting the job | `charmrun_elastic`, `charmrun_ssh` | `launch_command`: the build's `charm_coordinator` and `sshrun`. The first word of a command is ignored, so old commands still work |
| Token | none | a random `CHARM_COORDINATOR_TOKEN` per job, given to the coordinator and all processes |
| Newcomers | `+newcomer +coordinator A +restart /dev/shm` | `+pe 1 +rescalable +coordinator A +newcomer` |
| A request | `client host port <old PEs> <n> <PEs...> <n joining>`, no reply | `client host port rescale <target> <keep, e.g. 1101> <timeout>`, and the job replies when it is done |
| Completion | the line `Rescale timing (PE 0)` in the output | the reply; the monitor goes on watching while it waits |
| Membership (`active_instances`) | updated when the request is sent | updated when the reply is `CARRIED_OUT` |
| Fewer newcomers than asked for | the job takes those that are there | the job refuses; if the request also removes PEs, one that only removes them follows |

On the image, build LCI, Reconverse and Charm++ from the branches of those two
pull requests with `--enable-shrinkexpand`; Reconverse fetches the right LCI.
`env` must contain `LCI_ATTR_BACKEND=ofi`. The image sections and the timing
harness (`run_breakdown.py`) below still describe `paw-atm26-shrinkexpand`.

Two new `run()` parameters: `tags` are put on every resource created, and after
`max_hours` EC2 deletes the fleet and its instances even if the driver has died.
The instance profile `charm-instance-profile2` is no longer created, since
nothing on the instances uses AWS credentials.

`test_local.py` runs the monitor against a real job on one machine without AWS,
and then a job that cannot obey a notice in time and is restarted from its
checkpoint.

## Contents

| File | What it is |
|---|---|
| `aws.py` | `CharmCloudManager`: fleet launch, job start, the monitor that rescales the job, teardown |
| `run_breakdown.py` | Measures the per-stage rescale timing breakdown across instance counts |
| `run.py`, `run_gpu.py` | Older examples written for the UCX images; they still show the `run()` call shape |
| `collect_fail.sh`, `watch_status.sh` | Debugging helpers with hard-coded paths; edit them before use |

## What you need

- **Python 3** with `boto3`, `paramiko` and `asyncssh`.
- **AWS credentials** for the region you run in (the default chain: environment,
  `~/.aws/credentials`, SSO). Everything below assumes `us-east-2`.
- **An EC2 key pair**: its name for the launch template, and the private key file
  on the machine running the driver. The driver logs in as `ec2-user`.
- **A security group** that allows all traffic between its own members (ranks,
  the coordinator and the CCS server talk to each other on many ports), plus SSH
  (22) from the machine running the driver.
- **A subnet.** The fleet uses a cluster placement group, so all instances land
  in that subnet's availability zone.
- **An image** with the runtime and your application built (next section).

## The image

Instances boot from an AMI that already contains everything; the driver
installs nothing. The current LCI images in the group's account (us-east-2):

| Image | For | Charm++ build | Name |
|---|---|---|---|
| `ami-0162bb4ccfec2df56` | arm64 CPU (c6gn) | `reconverse-linux-arm8` | `charm-lci-norestart-20261209-175329` |
| `ami-05b9d674f8e367d4e` | x86_64 with CUDA 13 (g4dn, one T4 per `g4dn.xlarge`) | `reconverse-linux-x86_64-cuda` | `charm-lci-gpu-norestart-20261209-200529` |

Images older than 2026-12-09 lack the R19 fix (see `RESCALE_KNOWN_ISSUES.md` in
Charm++) and crash at the first rescale after a job grows past its starting
size. GPU jobs also need R20 and R21, which only `ami-05b9d674f8e367d4e` has:
without them a GPU newcomer aborts as it joins, or joins and is never given any
objects.

The driver expects this layout on the image:

| Path | Contents |
|---|---|
| `/opt/lci` (libraries in `lib64`) | LCI `reconfigure-peers`, built with the `ofi` backend against the EFA libfabric in `/opt/amazon/efa`; on the GPU image also with `-DLCI_USE_CUDA=ON` |
| `~/charm` | Charm++ `paw-atm26-shrinkexpand`, with Reconverse `paw-atm26-shrinkexpand` in `~/charm/reconverse` |
| `~/charm/reconverse-linux-arm8` (GPU: `reconverse-linux-x86_64-cuda`) | The Charm++ build; `bin/charm_coordinator` and `bin/charmrun_elastic` come from here |
| `~/charm/examples/charm++/shrink_expand/client` | The CCS client the driver uses to send rescale requests |
| `~/charm/examples/charm++/shrink_expand/jacobi2d-iter` (CPU), `~/charm/examples/charm++/cuda/stencil2d` (GPU) | The example applications, each with a `_norand` wrapper |
| your application directory | The application, built against the build above |

To rebuild those on an instance launched from an existing image:

```bash
export OFI_ROOT=/opt/amazon/efa
export PKG_CONFIG_PATH=/opt/amazon/efa/lib/pkgconfig:$PKG_CONFIG_PATH

# LCI
cd ~/lci        # reconfigure-peers checked out
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/opt/lci \
    -DLCI_NETWORK_BACKENDS=ofi -DLCI_WITH_TESTS=OFF -DLCI_WITH_EXAMPLES=OFF \
    -DLCI_WITH_BENCHMARKS=OFF -DLCI_WITH_DOC=OFF
cmake --build build -j"$(nproc)"
sudo rm -rf /opt/lci && sudo cmake --install build

# Charm++ and Reconverse. Without LCI_ROOT, Reconverse quietly fetches its own
# LCI, which cannot rescale.
cd ~/charm      # paw-atm26-shrinkexpand checked out, reconverse/ likewise
LCI_ROOT=/opt/lci ./build charm++ reconverse-linux-arm8 \
    --with-production --enable-shrinkexpand --force \
    --with-fetch-reconverse-dir="$HOME/charm/reconverse" -j"$(nproc)"

# The example application and the CCS client
B=$HOME/charm/reconverse-linux-arm8
cd ~/charm/examples/charm++/shrink_expand/jacobi2d-iter
make clean && make CHARMC="$B/bin/charmc -O3 -L/opt/lci/lib64 -llci -llct"
cd .. && g++ -O2 -DCMK_NOT_USE_CONVERSE=1 \
    -I"$HOME/charm/src/conv-ccs" -I"$HOME/charm/src/util" -I"$B/include" \
    -o client client.C "$HOME/charm/src/conv-ccs/ccs-client.C"
```

On the GPU image the steps differ only in these places:

```bash
# LCI: add -DLCI_USE_CUDA=ON to the cmake line above.

# Charm++ and Reconverse
LCI_ROOT=/opt/lci ./build charm++ reconverse-linux-x86_64 cuda \
    --with-production --enable-shrinkexpand --force \
    --with-fetch-reconverse-dir="$HOME/charm/reconverse" -j"$(nproc)"

# stencil2d
B=$HOME/charm/reconverse-linux-x86_64-cuda
cd ~/charm/examples/charm++/cuda/stencil2d
make clean && make CHARMC="$B/bin/charmc -O3 -L/opt/lci/lib64 -llci -llct" \
    CUDATOOLKIT_HOME=/usr/local/cuda CHARM_INC="-I$B/include"
```

Then stop the instance and create an image from it. Recompile applications
after any runtime rebuild; relinking alone is not enough when message layouts
change.

`reconfigure-peers` on charmplusplus/lci (1fbb49ff or later) is all the LCI
these images need. Its last three commits were added for them: staging device
buffers through host memory when the libfabric provider cannot register
device memory, linking the CUDA runtime API, and carrying surviving peers
across a membership change. The two current images predate those commits on
the branch and carry them as patches; the CPU image has only the last two,
which is all it uses.

## Quick start

```python
from aws import CharmCloudManager

APP = '/home/ec2-user/charm/examples/charm++/shrink_expand/jacobi2d-iter'

mgr = CharmCloudManager('/path/to/your-key.pem', region_name='us-east-2')
mgr.client_path = '/home/ec2-user/charm/examples/charm++/shrink_expand/client'

command = (f"{APP}/charmrun_elastic +p%(num_pes)s {APP}/jacobi2d_norand "
           f"16384 2048 4000 40 +balancer GreedyRefineCentralLB +LBPercentMoves 15 "
           f"++nodelist /tmp/nodelist ++server ++server-port 1234")

mgr.run(
    ami_id='ami-0162bb4ccfec2df56',
    instance_types=['c6gn.large'],
    cluster_name='my-elastic-run',
    commands=[command],
    total_target_capacity=4,          # instances: 1 on-demand + 3 spot
    on_demand_count=1,
    key_name='your-key-pair-name',
    security_group_ids=['sg-...'],
    subnet_ids=['subnet-...'],
    output_file='app',                # app_0.out, app_0.err, app_0_coordinator.out
    terminate=True,                   # delete the fleet when the command ends
    capacity_rebalance=True,
    rebalance_timeout=120,
    monitor_interval=10,
    build='reconverse-linux-arm8',
    env=('LD_LIBRARY_PATH=/opt/lci/lib64:'
         '/home/ec2-user/charm/reconverse-linux-arm8/lib:'
         '/home/ec2-user/charm/reconverse/build'),
)
```

`run()` blocks until the command exits. The driver's own output is the monitor
log: fleet changes, rescale decisions and their completion. Ctrl-C tears
everything down (with `terminate=True`) in well under a minute.

## GPU jobs

Use the GPU image and its build, set `gpu_enabled=True` (one PE per GPU), and
add the CUDA libraries to `LD_LIBRARY_PATH`. This is the configuration that
was tested live on g4dn spot capacity:

```python
APP = '/home/ec2-user/charm/examples/charm++/cuda/stencil2d'
BUILD = 'reconverse-linux-x86_64-cuda'

# -y -r 1 puts every chare on the GPU; -i sets the run length.
command = (f"{APP}/charmrun_elastic +p%(num_pes)s {APP}/stencil2d_norand "
           f"-s 16384 -b 2048 -i 250000 -y -r 1 +balancer GreedyRefineCentralLB "
           f"++nodelist /tmp/nodelist ++server ++server-port 1234")

mgr.run(
    ami_id='ami-05b9d674f8e367d4e',
    instance_types=['g4dn.xlarge', 'g4dn.2xlarge'],
    cluster_name='my-gpu-run',
    commands=[command],
    total_target_capacity=2,
    on_demand_count=1,
    # key_name, security_group_ids, subnet_ids, output_file, terminate,
    # capacity_rebalance, rebalance_timeout, monitor_interval: as above
    gpu_enabled=True,
    build=BUILD,
    env=('LD_LIBRARY_PATH=/opt/lci/lib64:'
         f'/home/ec2-user/charm/{BUILD}/lib:/usr/local/cuda/lib64'),
)
```

The tested run started on 2 instances, was grown to 4 with `modify-fleet`
(2 to 3 to 4 GPUs), and then had 2 and later 1 spot instances interrupted with
FIS. Each swap committed before the two-minute interruption notice, the
balancer gave every newcomer its share of the chares, and the job ran its
250,000 iterations to a clean exit. A rescale itself takes about 3-4 ms to
shrink and 8-11 ms to expand on PE 0 at 4 GPUs.

- `charmrun_elastic` and `charmrun_ssh` sit next to the application because
  `charmc` copies them from the build's `bin/` whenever it links one. (The
  tested run also pushed `charmrun_elastic` with `push_files`, a holdover from
  the August images, whose launcher could not start LCI ranks; the file it
  pushed was identical to the image's.)
- stencil2d load balances, and so can rescale, only every 1000 iterations:
  about 3.3 s on 4 T4s, 13 s on one.
- g4dn has no EFA. LCI runs over libfabric's `tcp` provider and stages device
  buffers through host memory; `LCI_LOG_LEVEL=info` shows "cannot register
  device memory ... staged through host memory" at startup. `+gpushm` is not
  needed.
- The balancer sees no GPU load on this build (see "Known limitations"), so it
  balances by object count. That is right for stencil2d's equal chares and
  wrong for uneven ones.

## Writing the command

The command is a `charmrun_elastic` line with a few requirements:

- **`+p%(num_pes)s`**: the driver substitutes the total PE count, one PE per
  vCPU (one per GPU with `gpu_enabled=True`).
- **`++nodelist /tmp/nodelist ++server ++server-port <port>`**: the driver writes
  the nodelist, and sends rescale requests over CCS on that port. The
  coordinator takes newcomer registrations on `40000 + <port>`.
- **A load balancer and periodic `AtSync`**: a rescale is applied at the job's
  next load balancing step, so the application must balance regularly
  (jacobi2d's fourth argument is the period, in iterations).
- **Address-space randomization off for every process.** Isomalloc agrees on one
  address range for the whole job, and a newcomer started with randomization on
  can find that range taken and be refused. Ranks start over ssh and do not
  inherit the launcher's settings, so run the binary through a wrapper such as
  `jacobi2d_norand` (`exec setarch "$(uname -m)" -R .../jacobi2d "$@"`).
  Newcomers are started with the same binary path, so they get the wrapper too.
- **`env`** must set `LD_LIBRARY_PATH` to find `liblci` and `libreconverse`:
  ranks run in a non-login shell and do not read `/etc/profile.d`.
  `charmrun_elastic` forwards `LD_LIBRARY_PATH` and `CHARM_*` variables to every
  rank, and the driver gives newcomers the same `env`.

Newcomers run `<binary> +newcomer +coordinator <master>:<40000+port> +restart
/dev/shm <your app args>`, so the application must accept its arguments
unchanged when joining.

## What happens during a run

1. **Fleet.** The driver creates a placement group `<cluster_name>-pg-cluster`,
   a launch template `<cluster_name>-template-cluster` (replaced on every run),
   and an EC2 Fleet of type `maintain`. With `capacity_rebalance=True` the fleet
   has `CapacityRebalance` turned on, so EC2 launches a replacement as soon as a
   spot instance gets a rebalance recommendation. `instance_types` become the
   fleet's overrides.
2. **Start.** The job starts once the whole fleet is fulfilled, or once the
   on-demand part is and 30 s have passed. Spot capacity that arrives later
   joins by expansion. The first on-demand instance is the master: it runs PE 0
   and the coordinator, and is never removed.
3. **Watching.** Every `monitor_interval` seconds the monitor reads each
   member's instance metadata for interruption notices and rebalance
   recommendations, and looks for fleet instances it does not know yet.
4. **Preparing new capacity.** Each new instance is prepared in the background
   while the job keeps running: wait for SSH, copy `push_files`, run
   `setup_command`, start its newcomer processes, and let them register with the
   coordinator. Only then does it count as ready.
5. **Deciding when to rescale** (`plan_rescale`):

   | Trigger | What the rescale does |
   |---|---|
   | An interruption notice on a member | Removes it at once (emergency override), admitting any ready replacements in the same operation. If the job has not left it after `interruption_give_up` seconds, the runtime withdraws the request and tells the program (`CkRescaleOnExpired`), which writes a checkpoint and exits; with `restart_args` it is started again on the other instances |
   | Every at-risk member has a ready replacement | One combined swap: the at-risk members out, their replacements in |
   | `rebalance_timeout` seconds since the oldest outstanding recommendation | Ready replacements take the place of the oldest at-risk members; at-risk members without one keep running |
   | Ready capacity with no at-risk member to wait for | Admitted at once (an expand) |

   With `capacity_rebalance=False` the monitor only reacts: an interruption
   notice shrinks the job, and EC2's replacement is admitted after it arrives.
6. **Applying it.** One request is outstanding at a time. The runtime applies it
   at its next load balancing step; the monitor waits for PE 0's
   `Charm> Rescale timing` line in the application output before sending
   another. Instances that left the job are terminated once no application
   process remains on them.
7. **End.** When the command exits, or on Ctrl-C or an error, `terminate=True`
   deletes the fleet and terminates its instances.

To grow a running job, raise the fleet's target; the new instances are admitted
by expansion:

```bash
aws ec2 modify-fleet --fleet-id fleet-... \
    --target-capacity-specification TotalTargetCapacity=6
```

## `run()` parameters

| Parameter | Default | Meaning |
|---|---|---|
| `ami_id`, `instance_types`, `cluster_name`, `commands` | required | Image, allowed types, name prefix for AWS resources, and the commands to run one after another |
| `total_target_capacity` | 3 | Fleet size in **instances** (the log line "Using vCPU count for target capacity" is stale) |
| `on_demand_count` | 1 | On-demand instances; the rest are spot. Must be at least 1: the master is on-demand |
| `key_name`, `security_group_ids`, `subnet_ids` | | See "What you need" |
| `output_file` | `'output'` | Prefix of local output files: `<prefix>_<i>.out/.err`, plus `<prefix>_<i>_coordinator.out` |
| `capacity_rebalance` | True | Proactive replacement and deferred, combined rescales (see above) |
| `rebalance_timeout` | 120 | Seconds after the oldest recommendation before ready replacements go in without waiting for the rest |
| `monitor_interval` | 30 | Seconds between monitor polls. An interruption notice gives 2 minutes; 10 is a good choice |
| `interruption_give_up` | 60 | Seconds after a notice is seen in which the job must have left the instance. Up to `monitor_interval` of the 2 minutes have passed by then. Needs a program that registers `CkRescaleOnExpired`, and a Charm++ whose CCS client takes a give-up time |
| `restart_args` | `''` | Arguments with which the program goes on from its checkpoint, e.g. `+restart /mnt/efs/ckpt +balancer GreedyRefineCentralLB`; the directory must be on a shared file system. Empty: no restart |
| `build` | `'reconverse-linux-arm8'` | Build directory under `~/charm` holding `bin/charm_coordinator` |
| `env` | `''` | Environment for the ranks and for newcomers |
| `push_files` | None | `(local, remote)` pairs copied to every instance, replacements included, before it runs anything, e.g. a newer `charmrun_elastic` |
| `setup_command` | None | Shell command run on every instance before it joins |
| `terminate` | True | Delete the fleet and its instances at the end |
| `fleet_id` | None | Reuse an existing fleet instead of launching one |
| `gpu_enabled` | False | One PE per GPU instead of per vCPU |
| `user_data`, `efs_filesystem_id`, `efs_mount_point` | | Extra boot script; optionally mount an EFS file system |

Set `mgr.client_path` if the CCS client is not at the path in the quick start.

## Logs

- Locally: the driver's stdout (the monitor log); `<prefix>_<i>.out`, the job's
  output as `charmrun_elastic` prints it on the master; and
  `<prefix>_<i>_coordinator.out`, the coordinator log streamed from the master.
- On the instances: `/tmp/charm_coordinator.log` on the master and
  `/tmp/charm_newcomer.log` on every instance that started newcomers.

A healthy rescale shows up in the application output as
`Charm> coordinator COMMIT: epoch N->N+1, <k> leaving, <m> joining, <n> members`,
followed by `Charm> Rescale timing (PE 0): ...`.

## Testing with simulated interruptions (AWS FIS)

AWS Fault Injection Service can send real spot signals to chosen instances.
Its `aws:ec2:send-spot-instance-interruptions` action sends a rebalance
recommendation at once, an interruption notice 2 minutes before the end of
`durationBeforeInterruption`, and then terminates the instance. With a
4-minute duration, the replacement is normally ready, and the swap done, before
the notice arrives.

FIS needs an IAM role it can assume (trust principal `fis.amazonaws.com`) with
the `AWSFaultInjectionSimulatorEC2Access` managed policy. Then:

```python
import boto3, time
fis = boto3.client('fis', region_name='us-east-2')
arns = ['arn:aws:ec2:us-east-2:<account>:instance/i-...']   # spot members only
tpl = fis.create_experiment_template(
    clientToken=f'charm-{time.time()}',
    description='spot interruption test',
    stopConditions=[{'source': 'none'}],
    targets={'spot': {'resourceType': 'aws:ec2:spot-instance',
                      'resourceArns': arns, 'selectionMode': 'ALL'}},
    actions={'interrupt': {'actionId': 'aws:ec2:send-spot-instance-interruptions',
                           'parameters': {'durationBeforeInterruption': 'PT4M'},
                           'targets': {'SpotInstances': 'spot'}}},
    roleArn='arn:aws:iam::<account>:role/<fis-role>',
)['experimentTemplate']
fis.start_experiment(clientToken=f'charm-x-{time.time()}',
                     experimentTemplateId=tpl['id'])
```

Expected monitor output: `rebalance recommendation`, then `deferring rescale`
while the replacement boots, then `rescaling (all at-risk instances replaced)`
and `rescale (...) complete`. Delete the experiment templates afterwards.

## Cleaning up

`terminate=True` deletes the fleet and its instances. Left behind, and reused
by the next run with the same `cluster_name`: the launch template and the
placement group. If the driver is killed without a chance to clean up
(`kill -9`, a lost machine), delete the fleet yourself:

```bash
aws ec2 describe-fleets --query 'Fleets[?FleetState==`active`].FleetId'
aws ec2 delete-fleets --fleet-ids fleet-... --terminate-instances
```

## Timing breakdown harness

`run_breakdown.py` measures how long each stage of a rescale takes, for a range
of instance counts. For each count it launches an all-on-demand fleet (so that
no real interruption disturbs the measurement), starts jacobi2d, and repeatedly
shrinks by the last instance and expands back onto it.

```bash
python run_breakdown.py --lci --counts 4 8 --trials 5 --out-prefix breakdown_lci
python run_breakdown.py --parse-only breakdown_lci_n4.out    # re-parse, no AWS
```

The key, subnet and security group are constants at the top of the script;
edit them for your account. `--ami` overrides the profile's image. Results go
to `<prefix>_results.csv`, `<prefix>_results.json` and `<prefix>_summary.csv`.

`--lci-gpu` runs stencil2d on g4dn.xlarge instead, one PE per GPU. Its profile
(`LCI_GPU`) predates the current GPU image: it names the August image, and
`LCI_GPU_REBUILDS` copies sources from the local checkouts onto every instance
and rebuilds them there. For `ami-05b9d674f8e367d4e`, set the profile's `ami` to
it and its `app` to `stencil2d_norand`, and empty `LCI_GPU_REBUILDS`: the image
already has those changes, and local LCI sources older than 1fbb49ff would pick
the `shm` provider, which cannot reach other nodes, and hang. The tested runs
also set `WIREUP=0`, which leaves the newcomer's speculative wireup off as it
is by default outside the harness:

```bash
WIREUP=0 python run_breakdown.py --lci-gpu --counts 4 --trials 3 --out-prefix breakdown_lcigpu
```

## Known limitations

- The master (PE 0) must be on-demand and is never removed; if it fails, the job
  is lost.
- If a newcomer dies between a rescale request and its COMMIT, the driver's view
  of the membership can go wrong.
- Capacity rebalancing has been tested live on the arm64 LCI CPU image
  (c6gn.large, jacobi2d) and the LCI GPU image (g4dn, stencil2d). Other
  instance families and applications have not been tried.
- GPU load is not measured on the LCI GPU build: object loads read as 0 at
  every load balancing step, so the balancer weighs every object the same.
  It has been this way since 2026-08-20; the UCX GPU runs before that did
  measure it.
- GreedyRefine picks its most balanced candidate plan whatever it costs in
  migrations. After a GPU expand from 3 to 4 it moved 36 chares where 16
  would have balanced the job.
- Instance-type priorities are reversed: `aws.py` gives earlier entries in
  `instance_types` a larger `Priority`, and EC2 treats a smaller number as
  more preferred, so the last type listed is favoured. In the GPU test the
  on-demand master came up as a g4dn.2xlarge.
- An instance profile `charm-instance-profile2` (role `ec2-hpc`) is created on
  first use; "Instance profile already exists" on later runs is harmless. Nothing
  on the instances needs AWS credentials.
