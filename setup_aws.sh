sudo yum update -y
sudo yum groupinstall "Development Tools" -y
sudo yum install kernel-devel-$(uname -r) -y
sudo yum install -y gcc-c++ git zlib-devel cmake

curl -O https://efa-installer.amazonaws.com/aws-efa-installer-1.43.2.tar.gz
tar -xf aws-efa-installer-1.43.2.tar.gz && cd aws-efa-installer
sudo ./efa_installer.sh -y
##!!!!!!!!! Disconnect and reconnect to the instance after this step ##

sudo yum install environment-modules -y

### UCX
git clone https://github.com/openucx/ucx.git
cd ucx
./autogen.sh
./configure --prefix=/opt/ucx --with-verbs --with-rc --with-ud --with-rdma --with-libfabric=/opt/amazon/efa/libfabric
make -j$(nproc)
sudo make install
cd ~

### Charm++ ###

git clone https://github.com/charmplusplus/charm.git
cd charm
git checkout shrinkexpand-ucx-copy
./build charm++ ucx-linux-arm8 openpmix --with-production --enable-shrinkexpand --force --basedir=/opt/ucx/ --basedir=/opt/amazon/pmix -j$(nproc)
cd examples/charm++/shrink_expand/ && make clean && make
cd jacobi2d-iter && make clean && make
cd ../startup && make clean && make
cd ~/charm/examples/charm++/speeds && make clean && make
cd ~/charm/examples/charm++/osu_bw && make clean && make
cd ~/charm/examples/charm++/osu_latency && make clean && make
cd ~

sudo tee /etc/profile.d/myvars.sh > /dev/null <<'EOF'
export LD_LIBRARY_PATH=$LD_LIBRARY_PATH:/opt/ucx/lib/
export LD_LIBRARY_PATH=$LD_LIBRARY_PATH:/opt/amazon/pmix/lib64/
EOF
sudo chmod +x /etc/profile.d/myvars.sh

#### Setup passwordless SSH ####

ssh-keygen -t rsa -b 4096 -f ~/.ssh/id_rsa -N ""
chmod 700 ~/.ssh
chmod 600 ~/.ssh/id_rsa
chmod 644 ~/.ssh/id_rsa.pub

cat ~/.ssh/id_rsa.pub > ~/.ssh/authorized_keys

cat > ~/.ssh/config << EOF
Host *
  StrictHostKeyChecking no
  UserKnownHostsFile /dev/null
  LogLevel ERROR
EOF

chmod 600 ~/.ssh/config