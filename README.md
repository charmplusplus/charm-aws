# charm-aws: elastic Charm++ on EC2 spot fleets

Fleet management and experiment drivers for the no-restart rescaling
mechanism described in *No-Restart Elasticity in an Adaptive Runtime System
for Cloud-Native HPC*. The `canopie26` branch contains the exact scripts
used to produce the figures in that paper.

## Contents

| File | Purpose |
| --- | --- |
| `aws.py` | `CharmCloudManager`: EC2 fleet lifecycle, nodelist generation, spot monitoring, and the shrink/expand signalling path |
| `run_breakdown.py` | Rescaling overhead breakdown vs. instance count (Section VI-A) |
| `run_endtoend.py` | End-to-end runs with simultaneous interruptions (Section VI-C) |
| `run_frequency.py` | Rescaling frequency sweep (Section VI-D) |
| `plot_breakdown.py`, `plot_mode_comparison_norestart.py` | Figure generation |

## Runtime version

The mechanism itself lives in the Charm++ tree, not in this repository. The
figures in the paper were produced with:

| Component | Repository | Branch | Commit |
| --- | --- | --- | --- |
| Charm++ runtime with no-restart rescaling | `https://github.com/charmplusplus/charm` | `shrinkexpand-ucx-copy` | `534753f1b` |
| Spot interruption injector (AWS FIS wrapper) | `https://github.com/aws/amazon-ec2-spot-interrupter` | `main` | vendored at run time |

Both machine images described below were built from that commit. Rebuild the
runtime from this exact revision before reproducing any measurement; the
rescaling path is under active development and later revisions change stage
timings.

## Prerequisites

* An AWS account with EC2 permissions, a key pair, a security group
  permitting SSH and unrestricted traffic within the group, and a subnet.
  Defaults live at the top of `run_breakdown.py`.
* Quota for the instance types used: `c6gn.large` (CPU) and `g4dn.xlarge`
  (GPU). The 32-instance GPU points need 128 vCPUs of On-Demand G capacity.
* `python3` with `boto3` and `asyncssh`, and `matplotlib` for the figures.
* Two machine images, one per platform, each containing a Charm++ tree
  built with the no-restart extensions and the benchmark binaries linked
  against it:

  * CPU: `ucx-linux-arm8-openpmix` build, `examples/charm++/shrink_expand/jacobi2d-iter`
  * GPU: `ucx-linux-x86_64-cuda-openpmix` build, `examples/charm++/cuda/stencil2d`

  Build Charm++ with `./build charm++ ucx-linux-<arch> openpmix --with-production`
  (add `cuda` for the GPU image), then `make` in the benchmark directory so
  the application is linked against the built runtime. **Relink the
  benchmark whenever the runtime is rebuilt**: the source and build trees
  hold independent copies of the binary, and only the one that was relinked
  carries the current runtime.

The image and path for each platform are recorded in the `CPU` and `GPU`
profiles at the top of `run_breakdown.py`; point them at your own images
before running anything.

## Running the experiments

Each driver launches its own fleet, runs the experiment, tears the fleet
down, and writes `<prefix>_results.csv` and `<prefix>_results.json`. All of
them accept `--gpu` to select the GPU profile and `--no-terminate` to leave
the fleet running for debugging.

```bash
# Section VI-A: overhead breakdown at 4/8/16/32 instances, 3 trials each
python run_breakdown.py --counts 4 8 16 32 --trials 3
python run_breakdown.py --gpu --counts 4 8 16 32 --trials 3 --out-prefix breakdown_gpu

# Section VI-C: 0/1/2/4/8 simultaneous interruptions on 16 instances
python run_endtoend.py --counts 0 1 2 4 8 --instances 16
python run_endtoend.py --gpu --counts 0 1 2 4 8 --instances 16 --out-prefix endtoend_gpu

# Section VI-D: rescaling every T seconds, sweeping T
python run_frequency.py --periods 0 300 120 60 30 10 --instances 16
python run_frequency.py --gpu --periods 0 300 120 60 30 10 --out-prefix frequency_gpu
```

Every driver also accepts `--parse-only`, which re-derives the results from
output files already on disk without touching AWS. This is the quickest way
to inspect the pipeline, and it works on the logs included with a results
archive.

## Generating the figures

```bash
python plot_breakdown.py breakdown_results.json --out rescale_breakdown_both \
       --combine breakdown_gpu_results.json          # Figure 3
python plot_mode_comparison_norestart.py             # Figure 4
```

The mode comparison combines measurements from this work with the
kill-and-restart measurements of the prior ASHES paper, which are recorded
as constants in `plot_mode_comparison_norestart.py`.

## Notes and pitfalls

* **Application lifetime.** The drivers kill the application once their
  trials finish, so a large iteration count costs nothing. Too small a count
  is a real hazard: at 16 GPUs an iteration takes about 1.3 ms, so 30,000
  iterations finish in 40 s, before three rescaling trials can run.
* **Short fleets.** `run_breakdown.py` aborts if EC2 fulfils fewer instances
  than requested rather than silently recording a smaller cluster under the
  requested label. `g4dn` capacity in a single availability zone with a
  cluster placement group is frequently tight at 32 instances.
* **GPU transports.** The GPU profile sets `UCX_TLS=^gdr_copy`. On
  virtualised T4 instances `gdr_pin_buffer` fails fatally the moment a
  GPU-resident chare migrates; disabling gdrcopy stages device transfers
  through `cuda_copy`, which is the only useful path over TCP anyway.
* **Load balancer.** All experiments use `GreedyRefineCentralLB`. The
  TreeLB strategies are not rescale-safe: their statistics serialization
  does not survive the reinitialization path.
* **Logs.** Application output is captured locally as `<prefix>_*.out`.
  Newcomer processes write to `/tmp/charm_newcomer.log` on their own host,
  and the coordinator to `/tmp/charm_coordinator.log` on the master, since
  both outlive or precede the captured session.
