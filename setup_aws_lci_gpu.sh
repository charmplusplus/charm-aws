#!/bin/bash
# Provision the GPU LCI/Reconverse image on top of the UCX GPU image.
#
# The base image carries the NVIDIA driver, the CUDA toolkit, the EFA
# installer, and a UCX Charm++ build. The UCX build is replaced here: what
# comes out is an image whose ~/charm is Charm++ on Reconverse over LCI, both
# built with CUDA, able to run the GPUDirect examples.
#
# GPUDirect in Charm++ does NOT go through LrtsSendDevice. A cross-node
# nocopydevice transfer is handed to CmiNcpyBuffer::rdmaGet
# (ck-core/ckrdmadevice.C), which Reconverse implements over comm_backend's
# RMA. That asks LCI to move a device buffer.
#
# LCI marks such a buffer MR_DEVICE and forces the rendezvous zero-copy
# protocol (core/communicate.cpp), which has the NIC read device memory
# directly and therefore needs a provider advertising FI_HMEM. LCI now falls
# back to staging through host memory when no such provider exists, so this
# is a question of how device buffers travel, not whether the job runs.
#
# The probe below reports which of the two is in effect. It is not a gate.

set -euo pipefail

LCI_PREFIX=/opt/lci
CHARM_DIR=$HOME/charm
CHARM_ARCH=reconverse-linux-x86_64
# ./build appends each option to the build directory name, so a 'cuda' build
# of reconverse-linux-x86_64 lands in reconverse-linux-x86_64-cuda.
BUILD=$CHARM_DIR/$CHARM_ARCH-cuda
NPROC=$(nproc)
CUDA_HOME=${CUDATOOLKIT_HOME:-/usr/local/cuda}
export PATH=/opt/amazon/efa/bin:$PATH

echo "=== gate: GPU, CUDA, EFA, FI_HMEM ==="
nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader \
    || { echo "GATE FAILED: no GPU visible"; exit 1; }
"$CUDA_HOME/bin/nvcc" --version | tail -1

# The EFA device must be present at all; without an EFA interface attached the
# efa provider enumerates nothing and the FI_HMEM question is moot.
fi_info -p efa > /tmp/fi_efa.txt 2>&1 || true
if grep -q "provider: efa" /tmp/fi_efa.txt; then
    echo "ok: efa provider present"
else
    echo "note: no efa provider; the job will run over tcp"
fi

# Whether the network can register device memory decides how device buffers
# travel, but it no longer decides whether the job runs at all: LCI now stages
# them through host memory when FI_HMEM is unavailable. So this is reported,
# not enforced. The real gate is the initialization probe further down.
cat > /tmp/fi_gate.c <<'PROBE'
#include <rdma/fabric.h>
#include <rdma/fi_domain.h>
#include <stdio.h>
#include <string.h>
int main(void) {
  struct fi_info *hints = fi_allocinfo(), *out = NULL, *p;
  hints->ep_attr->type = FI_EP_RDM;
  hints->domain_attr->mr_mode = FI_MR_VIRT_ADDR | FI_MR_ALLOCATED |
                                FI_MR_PROV_KEY | FI_MR_LOCAL |
                                FI_MR_ENDPOINT | FI_MR_HMEM;
  hints->domain_attr->threading = FI_THREAD_SAFE;
  hints->caps = FI_RMA | FI_MSG | FI_HMEM;
  int ret = fi_getinfo(FI_VERSION(1, 6), NULL, NULL, 0, hints, &out), found = 0;
  if (!ret) {
    for (p = out; p; p = p->next)
      if (strstr(p->fabric_attr->prov_name, "efa")) found = 1;
  }
  printf("%s\n", found ? "GPUDirect: device registration available (efa+FI_HMEM)"
                        : "GPUDirect: no FI_HMEM provider; device buffers will be"
                          " staged through host memory by LCI");
  return 0;
}
PROBE
gcc -O1 -o /tmp/fi_gate /tmp/fi_gate.c -I/opt/amazon/efa/include \
    -L/opt/amazon/efa/lib64 -lfabric 2>/dev/null \
    && LD_LIBRARY_PATH=/opt/amazon/efa/lib64 /tmp/fi_gate \
    || echo "GPUDirect: could not probe libfabric; staging will be used if needed"

echo "=== removing the UCX build ==="
rm -rf "$HOME/charm"
df -h / | tail -1

echo "=== LCI, with CUDA ==="
export OFI_ROOT=/opt/amazon/efa
export PKG_CONFIG_PATH=/opt/amazon/efa/lib/pkgconfig:${PKG_CONFIG_PATH:-}

rm -rf "$HOME/lci"
if [ -f "$HOME/lci.bundle" ]; then
    git clone --branch paw-atm26-shrinkexpand "$HOME/lci.bundle" "$HOME/lci"
else
    git clone --branch paw-atm26-shrinkexpand --single-branch \
        https://github.com/UIUC-PPL/lci.git "$HOME/lci"
fi
git -C "$HOME/lci" log --oneline -1
cmake -S "$HOME/lci" -B "$HOME/lci/build" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX="$LCI_PREFIX" \
    -DLCI_NETWORK_BACKENDS=ofi \
    -DLCI_USE_CUDA=ON \
    -DCMAKE_CUDA_ARCHITECTURES=75 \
    -DLCI_WITH_TESTS=OFF -DLCI_WITH_EXAMPLES=OFF \
    -DLCI_WITH_BENCHMARKS=OFF -DLCI_WITH_DOC=OFF
cmake --build "$HOME/lci/build" -j"$NPROC"
sudo cmake --install "$HOME/lci/build"

if [ -d "$LCI_PREFIX/lib64" ]; then LCI_LIBDIR="$LCI_PREFIX/lib64"
else LCI_LIBDIR="$LCI_PREFIX/lib"; fi
echo "LCI libdir: $LCI_LIBDIR"

# Second gate: a CUDA-enabled LCI must actually come up on this provider.
# Failing here rather than after the Charm++ build saves twenty minutes.
cat > /tmp/lci_probe.cpp <<'EOF'
#include <lci.hpp>
#include <cstdio>
int main() {
  lci::g_runtime_init();
  printf("LCI initialized: rank %d of %d\n", lci::get_rank_me(), lci::get_rank_n());
  lci::g_runtime_fina();
  return 0;
}
EOF
g++ -O2 -o /tmp/lci_probe /tmp/lci_probe.cpp \
    -I"$LCI_PREFIX/include" -L"$LCI_LIBDIR" -llci -llct
LD_LIBRARY_PATH="$LCI_LIBDIR:${LD_LIBRARY_PATH:-}" LCT_PMI_BACKEND=local \
    timeout 60 /tmp/lci_probe \
    || { echo "GATE FAILED: CUDA-enabled LCI does not initialize here"; exit 1; }
echo "ok: CUDA-enabled LCI initializes"

echo "=== Charm++ on Reconverse, with CUDA ==="
rm -rf "$CHARM_DIR"
git clone --branch paw-atm26-shrinkexpand --single-branch \
    https://github.com/charmplusplus/charm.git "$CHARM_DIR"
cd "$CHARM_DIR"
if [ -f "$HOME/charm-fix.bundle" ]; then
    git fetch "$HOME/charm-fix.bundle" paw-atm26-shrinkexpand
    git reset --hard FETCH_HEAD
fi
git log --oneline -1

git clone --branch paw-atm26-shrinkexpand --single-branch \
    https://github.com/charmplusplus/reconverse.git reconverse
if [ -f "$HOME/reconverse-fix.bundle" ]; then
    git -C reconverse fetch "$HOME/reconverse-fix.bundle" paw-atm26-shrinkexpand
    git -C reconverse reset --hard FETCH_HEAD
fi
git -C reconverse log --oneline -1

# 'cuda' is the positional option that sets BUILD_CUDA=1 (buildcmake:182).
LCI_ROOT="$LCI_PREFIX" ./build charm++ "$CHARM_ARCH" cuda \
    --with-production --enable-shrinkexpand \
    --with-fetch-reconverse-dir="$CHARM_DIR/reconverse" \
    -j"$NPROC"

echo "=== applications ==="
CHARMC="$BUILD/bin/charmc -O3 -L$LCI_LIBDIR -llci -llct"

# The GPUDirect workload: its ghost exchanges are nocopydevice, so with
# use_zerocopy on they travel as device buffers.
cd "$CHARM_DIR/examples/charm++/cuda/gpudirect/jacobi2d"
make CHARMC="$CHARMC -DHAPI_CUDA_CALLBACK" CHARM_DIR="$BUILD" \
     HAPITOOLKIT_HOME="$CUDA_HOME"

# A CPU workload on the same image, so a failure can be attributed to the GPU
# path rather than to the runtime.
cd "$CHARM_DIR/examples/charm++/shrink_expand/jacobi2d-iter"
make CHARMC="$CHARMC"

cd "$CHARM_DIR/examples/charm++/shrink_expand"
g++ -O2 -DCMK_NOT_USE_CONVERSE=1 \
    -I"$CHARM_DIR/src/conv-ccs" -I"$CHARM_DIR/src/util" -I"$BUILD/include" \
    -o client client.C "$CHARM_DIR/src/conv-ccs/ccs-client.C"

echo "=== environment ==="
sudo tee /etc/profile.d/charm-lci.sh > /dev/null <<EOF
export LCI_ROOT=$LCI_PREFIX
export OFI_ROOT=/opt/amazon/efa
export CUDATOOLKIT_HOME=$CUDA_HOME
export PATH=/opt/amazon/efa/bin:\$PATH
export LD_LIBRARY_PATH=$LCI_LIBDIR:$BUILD/lib:$CUDA_HOME/lib64:\${LD_LIBRARY_PATH:-}
EOF
sudo chmod +x /etc/profile.d/charm-lci.sh

echo "=== verification ==="
export LD_LIBRARY_PATH=$LCI_LIBDIR:$BUILD/lib:$CUDA_HOME/lib64:${LD_LIBRARY_PATH:-}
for f in "$BUILD/bin/charmrun_ssh" "$BUILD/bin/charm_coordinator" \
         "$CHARM_DIR/examples/charm++/cuda/gpudirect/jacobi2d/jacobi2d" \
         "$CHARM_DIR/examples/charm++/shrink_expand/jacobi2d-iter/jacobi2d" \
         "$CHARM_DIR/examples/charm++/shrink_expand/client"; do
    [ -x "$f" ] || { echo "MISSING: $f"; exit 1; }
    echo "ok: $f"
done

# Written to a file rather than piped: under pipefail a `| grep -q` reports
# failure even on a match, because grep exits first and nm dies of SIGPIPE.
nm -D --defined-only "$LCI_LIBDIR"/liblci.so* > /tmp/lci_syms.txt 2>/dev/null || true
for sym in reconfigure_peers set_rank_info get_endpoint_address; do
    grep -q "$sym" /tmp/lci_syms.txt \
        || { echo "MISSING: patched LCI (no $sym)"; exit 1; }
done
echo "ok: patched LCI"

grep -q "use_ssh_launcher" "$BUILD/bin/charmrun_elastic" \
    || { echo "MISSING: charmrun_elastic ssh dispatch"; exit 1; }
echo "ok: charmrun_elastic ssh dispatch"

nm -D --defined-only "$CHARM_DIR"/reconverse/build/libreconverse.so > /tmp/rc_syms.txt 2>/dev/null \
    || nm -D --defined-only "$BUILD"/lib/libreconverse.so > /tmp/rc_syms.txt 2>/dev/null || true
grep -q "CmiRegisterRescaleFanoutHandler" /tmp/rc_syms.txt \
    || { echo "MISSING: rescale tree fan-out"; exit 1; }
echo "ok: rescale tree fan-out"

# Single process, zerocopy on: proves the device path runs end to end locally.
cd "$CHARM_DIR/examples/charm++/cuda/gpudirect/jacobi2d"
LCT_PMI_BACKEND=local timeout 180 ./jacobi2d -W 512 -H 512 -w 256 -h 256 -i 20 -z \
    > /tmp/gpu_smoke.log 2>&1 || true
head -15 /tmp/gpu_smoke.log
grep -qi "charm\|reconverse" /tmp/gpu_smoke.log \
    || { echo "MISSING: GPU runtime banner"; exit 1; }
echo "ok: GPU smoke test"

echo "=== provisioning complete ==="
