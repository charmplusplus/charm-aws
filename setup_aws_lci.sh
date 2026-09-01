#!/bin/bash
# Provision the LCI/Reconverse image on top of the UCX image.
#
# The base image (charm-ucx-norestart-v3) carries the EFA installer,
# development tools, cmake, and a UCX Charm++ build. The UCX build is replaced
# here: what comes out is an image whose ~/charm is Charm++ on Reconverse over
# LCI. /opt/ucx is left alone, being small and harmless.
#
# Branches are the pushed no-restart shrink/expand work:
#   LCI        UIUC-PPL/lci             paw-atm26-shrinkexpand  (via bundle)
#   Reconverse charmplusplus/reconverse paw-atm26-shrinkexpand
#   Charm++    charmplusplus/charm      paw-atm26-shrinkexpand

set -euo pipefail

LCI_PREFIX=/opt/lci
CHARM_DIR=$HOME/charm
CHARM_ARCH=reconverse-linux-arm8
BUILD=$CHARM_DIR/$CHARM_ARCH
NPROC=$(nproc)

echo "=== removing the UCX build ==="
# Freeing this first also makes room on the base image's small root volume.
rm -rf "$HOME/charm"
df -h / | tail -1

echo "=== LCI ==="
# libfabric comes from the EFA installer on the base image; FindOFI honours
# OFI_ROOT, and pkg-config alone does not find it there.
export OFI_ROOT=/opt/amazon/efa
export PKG_CONFIG_PATH=/opt/amazon/efa/lib/pkgconfig:${PKG_CONFIG_PATH:-}

rm -rf "$HOME/lci"
# UIUC-PPL/lci is a private repository, so the builder cannot clone it over
# https. The branch arrives as a git bundle instead, which keeps the commit
# hashes intact and puts no credentials on the image.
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
    -DLCI_WITH_TESTS=OFF -DLCI_WITH_EXAMPLES=OFF \
    -DLCI_WITH_BENCHMARKS=OFF -DLCI_WITH_DOC=OFF
cmake --build "$HOME/lci/build" -j"$NPROC"
sudo cmake --install "$HOME/lci/build"

# Amazon Linux installs to lib64 where Ubuntu uses lib, and every downstream
# -L and LD_LIBRARY_PATH has to agree with whichever one cmake picked.
if [ -d "$LCI_PREFIX/lib64" ]; then LCI_LIBDIR="$LCI_PREFIX/lib64"
else LCI_LIBDIR="$LCI_PREFIX/lib"; fi
echo "LCI libdir: $LCI_LIBDIR"
ls "$LCI_LIBDIR"/liblci.so* "$LCI_LIBDIR"/liblct.so* >/dev/null

echo "=== Charm++ on Reconverse ==="
rm -rf "$CHARM_DIR"
git clone --branch paw-atm26-shrinkexpand --single-branch \
    https://github.com/charmplusplus/charm.git "$CHARM_DIR"
cd "$CHARM_DIR"
# Commits made locally and not yet pushed arrive as an incremental bundle on
# top of what the remote carries. A few kilobytes, and the commit hashes match
# the local checkout exactly.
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

# LCI_ROOT is how Reconverse's CMake finds the install; without it the build
# silently autofetches its own LCI and loses the rescale support.
LCI_ROOT="$LCI_PREFIX" ./build charm++ "$CHARM_ARCH" \
    --with-production --enable-shrinkexpand \
    --with-fetch-reconverse-dir="$CHARM_DIR/reconverse" \
    -j"$NPROC"

echo "=== applications ==="
# Applications link LCI explicitly. charmc does not carry -llci/-llct through
# yet, so every application build has to add them.
CHARMC="$BUILD/bin/charmc -O3 -L$LCI_LIBDIR -llci -llct"

cd "$CHARM_DIR/examples/charm++/shrink_expand/jacobi2d-iter"
make CHARMC="$CHARMC"

# The CCS client is a plain socket program with no Charm++ dependency; the
# example Makefile does not build it, and the build tree ships no copy.
cd "$CHARM_DIR/examples/charm++/shrink_expand"
g++ -O2 -DCMK_NOT_USE_CONVERSE=1 \
    -I"$CHARM_DIR/src/conv-ccs" -I"$CHARM_DIR/src/util" -I"$BUILD/include" \
    -o client client.C "$CHARM_DIR/src/conv-ccs/ccs-client.C"

echo "=== environment ==="
sudo tee /etc/profile.d/charm-lci.sh > /dev/null <<EOF
export LCI_ROOT=$LCI_PREFIX
export OFI_ROOT=/opt/amazon/efa
export LD_LIBRARY_PATH=$LCI_LIBDIR:$BUILD/lib:\${LD_LIBRARY_PATH:-}
EOF
sudo chmod +x /etc/profile.d/charm-lci.sh

echo "=== verification ==="
export LD_LIBRARY_PATH=$LCI_LIBDIR:$BUILD/lib:${LD_LIBRARY_PATH:-}
for f in "$BUILD/bin/charmrun_ssh" "$BUILD/bin/charm_coordinator" \
         "$CHARM_DIR/examples/charm++/shrink_expand/jacobi2d-iter/jacobi2d" \
         "$CHARM_DIR/examples/charm++/shrink_expand/client"; do
    [ -x "$f" ] || { echo "MISSING: $f"; exit 1; }
    echo "ok: $f"
done
# The rescale hooks have to be the patched LCI, not an autofetched one.
# Written to a file rather than piped: under pipefail a `| grep -q` reports
# failure even on a match, because grep exits first and nm dies of SIGPIPE.
nm -D --defined-only "$LCI_LIBDIR"/liblci.so* > /tmp/lci_syms.txt 2>/dev/null || true
for sym in reconfigure_peers set_rank_info get_endpoint_address; do
    grep -q "$sym" /tmp/lci_syms.txt \
        || { echo "MISSING: patched LCI (no $sym)"; exit 1; }
done
echo "ok: patched LCI"

# The two fixes this image exists to carry. Cheap to check, and their absence
# is otherwise only visible as a multi-node launch failure or a rescale hang.
grep -q "use_ssh_launcher" "$BUILD/bin/charmrun_elastic" \
    || { echo "MISSING: charmrun_elastic ssh dispatch"; exit 1; }
echo "ok: charmrun_elastic ssh dispatch"
nm -D --defined-only "$CHARM_DIR"/reconverse/build/libreconverse.so > /tmp/rc_syms.txt 2>/dev/null \
    || nm -D --defined-only "$BUILD"/lib/libreconverse.so > /tmp/rc_syms.txt 2>/dev/null || true
grep -q "CmiRegisterRescaleFanoutHandler" /tmp/rc_syms.txt \
    || { echo "MISSING: rescale tree fan-out"; exit 1; }
echo "ok: rescale tree fan-out"

# A single process must at least reach the runtime banner. Captured to a file
# for the same pipefail reason: `| head` would SIGPIPE the application.
cd "$CHARM_DIR/examples/charm++/shrink_expand/jacobi2d-iter"
LCT_PMI_BACKEND=local timeout 60 ./jacobi2d 256 64 20 10 > /tmp/smoke.log 2>&1 || true
head -5 /tmp/smoke.log
grep -q "Charm++" /tmp/smoke.log || { echo "MISSING: runtime banner"; exit 1; }
echo "ok: smoke test"

echo "=== provisioning complete ==="
