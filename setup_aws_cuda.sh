sudo dnf update -y
sudo dnf upgrade --releasever=latest
echo latest | sudo tee /etc/dnf/vars/releasever
sudo reboot
#!!!!!!!!!!!!!!!!!!!!!!!!! Reboot the instance after this step !!!!!!!!!!!!!!!!!!!!!!!!!!

sudo yum update -y
sudo yum groupinstall "Development Tools" -y
sudo yum install -y wget kernel-devel-$(uname -r) kernel-headers-$(uname -r)
sudo yum install -y gcc-c++ git zlib-devel cmake

sudo dnf clean all
sudo dnf install -y dkms 
sudo systemctl enable --now dkms
if (uname -r | grep -q ^6\\.12\\.); then
  if ( dnf search kernel6.12-headers | grep -q kernel ); then
    sudo dnf install -y kernel6.12-headers-$(uname -r) kernel6.12-devel-$(uname -r) kernel6.12-modules-extra-$(uname -r) kernel6.12-modules-extra-common-$(uname -r) --allowerasing
  else  
    sudo dnf install -y kernel-headers-$(uname -r) kernel-devel-$(uname -r) kernel6.12-modules-extra-$(uname -r) kernel-modules-extra-common-$(uname -r) --allowerasing
  fi
else
  if ( ! cat /etc/dnf/dnf.conf | grep ^exclude | grep -q 6\\.12 ); then
    sudo sed -i '$aexclude=kernel6.12* kernel-headers-6.12* kernel-devel-6.12* kernel-modules-extra-common-6.12* kernel-modules-extra-6.12*' /etc/dnf/dnf.conf
  fi  
  sudo dnf install -y kernel-headers-$(uname -r) kernel-devel-$(uname -r) kernel-modules-extra-$(uname -r) kernel-modules-extra-common-$(uname -r)
fi

sudo dnf install -y nvidia-release
sudo dnf install -y nvidia-open
sudo dnf install -y nvidia-xconfig
sudo dnf install -y cuda-toolkit

sudo reboot

#!!!!!!!!!!!!!!!!!!!!!!!!! Reboot the instance after this step !!!!!!!!!!!!!!!!!!!!!!!!!!
export PATH=/usr/local/cuda/bin:$PATH
#export LD_LIBRARY_PATH=/usr/local/cuda/lib64:/usr/local/cuda/extras/CUPTI/lib64:$LD_LIBRARY_PATH

nvidia-smi -q | head

#GDR Copy
sudo yum -y install dkms rpm-build make check check-devel subunit subunit-devel
wget https://github.com/NVIDIA/gdrcopy/archive/refs/tags/v2.4.tar.gz \
&& tar xf v2.4.tar.gz ; cd gdrcopy-2.4/packages
CUDA=/usr/local/cuda ./build-rpm-packages.sh
sudo rpm -Uvh gdrcopy-kmod-2.4-1dkms.noarch*.rpm \
&& sudo rpm -Uvh gdrcopy-2.4-1.x86_64*.rpm \
&& sudo rpm -Uvh gdrcopy-devel-2.4-1.noarch*.rpm

#EFA
curl -O https://efa-installer.amazonaws.com/aws-efa-installer-1.43.2.tar.gz
tar -xf aws-efa-installer-1.43.2.tar.gz && cd aws-efa-installer
sudo ./efa_installer.sh -y --mpi=openmpi4
##!!!!!!!!! Disconnect and reconnect to the instance after this step ##

sudo yum install environment-modules -y

### UCX
git clone https://github.com/openucx/ucx.git
cd ucx
./autogen.sh
./configure --prefix=/opt/ucx --with-verbs --with-rc --with-ud --with-rdma --with-libfabric=/opt/amazon/efa/libfabric --with-cuda=/usr/local/cuda --with-gdrcopy=/usr
make -j$(nproc)
sudo make install
cd ~

### Charm++ ###

git clone https://github.com/charmplusplus/charm.git
cd charm
git checkout shrinkexpand-ucx-copy
./build charm++ ucx-linux-x86_64 openpmix cuda --with-production --enable-shrinkexpand --force --basedir=/opt/ucx/ --basedir=/opt/amazon/pmix -j$(nproc)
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
export PATH=/usr/local/cuda/bin:$PATH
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