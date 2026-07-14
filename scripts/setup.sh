#! /bin/bash

# set -uo pipefail
# set -x

typeset SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
typeset current_date_time="`date +%Y%m%d%H%M`"

function print_usage {
        echo "[usage] ./setup.sh [HOST/VMS/UNLOAD] EXP-SPECIFIC"
        echo "HOST: None"
        echo "VMS: HOST_NUM"
        echo "UNLOAD: HOST_NUM"
        echo "ADDKEY: HOST_NUM SSH_PUBLIC_KEY_FILE"
}

if [ $# -lt 1 ]; then
        print_usage
        exit -1
fi

typeset TASK_TYPE=$1

source $SCRIPT_DIR/utilities.sh

if [ $TASK_TYPE = "HOST" ]; then
        if [ $# != 1 ]; then
                print_usage
                exit -1
        fi

        sudo apt-get update || exit 1

        # tool chains
        sudo apt-get install -y \
                cmake gcc-12 g++-12 clang-15 clang++-15 lld-15 cargo \
                git curl zip unzip tar pkg-config || exit 1

        # libraries
        sudo apt-get install -y \
                libboost-all-dev libjemalloc-dev libgoogle-glog-dev libgtest-dev || exit 1

        # required by VM-based emulation
        sudo apt-get install -y \
                python3 python3-pip mkosi ovmf numactl qemu-system-x86 \
                libguestfs-tools daxctl pciutils || exit 1
        # Use sudo because the root user needs this package.
        sudo pip3 install pyroute2 || exit 1

        # Pin vcpkg so Folly and all transitive dependencies match the evaluation build.
        typeset REPO_ROOT
        REPO_ROOT=$(cd "$SCRIPT_DIR/.." && pwd) || exit 1
        typeset VCPKG_ROOT="$REPO_ROOT/.deps/vcpkg"
        typeset VCPKG_COMMIT="8fbf295ab5283313932f65a597a2c1f09a73fafd"
        typeset VCPKG_TRIPLET_DIR="$REPO_ROOT/cmake/triplets"

        mkdir -p "$REPO_ROOT/.deps" || exit 1
        if [ -e "$VCPKG_ROOT" ] && [ ! -d "$VCPKG_ROOT/.git" ]; then
                echo "Error: $VCPKG_ROOT exists but is not a vcpkg Git checkout."
                exit 1
        fi
        if [ ! -d "$VCPKG_ROOT/.git" ]; then
                git clone https://github.com/microsoft/vcpkg.git "$VCPKG_ROOT" || exit 1
        fi
        if ! git -C "$VCPKG_ROOT" cat-file -e "${VCPKG_COMMIT}^{commit}" 2>/dev/null; then
                git -C "$VCPKG_ROOT" fetch origin "$VCPKG_COMMIT" || exit 1
        fi
        if ! git -C "$VCPKG_ROOT" diff --quiet || ! git -C "$VCPKG_ROOT" diff --cached --quiet; then
                echo "Error: $VCPKG_ROOT has tracked local changes."
                exit 1
        fi
        git -C "$VCPKG_ROOT" checkout --detach "$VCPKG_COMMIT" || exit 1
        "$VCPKG_ROOT/bootstrap-vcpkg.sh" -disableMetrics || exit 1
        "$VCPKG_ROOT/vcpkg" install folly:x64-linux-native \
                --overlay-triplets="$VCPKG_TRIPLET_DIR" || exit 1

        # required by parsing and plotting
        pip3 install pandas matplotlib || exit 1
        sudo apt-get install -y msttcorefonts -qq || exit 1
        rm ~/.cache/matplotlib -rf           # remove cache

        # setup ssh key
        if [ ! -f "$HOME/.ssh/id_rsa" ]; then
                ssh-keygen -t rsa -N "" -f "$HOME/.ssh/id_rsa" || exit 1
        fi
        cat "$HOME/.ssh/id_rsa.pub" >> "$HOME/.ssh/authorized_keys" || exit 1

        exit 0
elif [ $TASK_TYPE = "VMS" ]; then
        if [ $# != 2 ]; then
                print_usage
                exit -1
        fi
        typeset HOST_NUM=$2
        echo "Setting up VMs..."

        # sync kernel module
        echo "Sync kernel module..."
        sync_files $SCRIPT_DIR/../dependencies/kernel_module/cxl_init /root/cxl_init $HOST_NUM
        sync_files $SCRIPT_DIR/../dependencies/kernel_module/cxl_recover_meta /root/cxl_recover_meta $HOST_NUM
        sync_files $SCRIPT_DIR/../dependencies/kernel_module/cxl_ivpci.ko /root/cxl_ivpci.ko $HOST_NUM

        # sync dependencies
        echo "Sync dependencies..."
        sync_files /lib/x86_64-linux-gnu/libjemalloc.so.2 /lib/x86_64-linux-gnu/libjemalloc.so.2 $HOST_NUM
        sync_files /lib/x86_64-linux-gnu/libjemalloc.so.2 /root/libjemalloc.so.2 $HOST_NUM
        sync_files /lib/x86_64-linux-gnu/libglog.so.0  /lib/x86_64-linux-gnu/libglog.so.0 $HOST_NUM
        sync_files /lib/x86_64-linux-gnu/libgflags.so.2.2 /lib/x86_64-linux-gnu/libgflags.so.2.2 $HOST_NUM

        # setup the VM(s)
        echo "Setting timezone to Asia/Shanghai (Beijing time)..."
        for (( i=0; i < $HOST_NUM; ++i ))
        do
                ssh_command "timedatectl set-timezone Asia/Shanghai" $i
        done

        echo "Loading kernel module..."
        for (( i=0; i < $HOST_NUM; ++i ))
        do
                ssh_command "rmmod cxl_ivpci 2>/dev/null" $i
                ssh_command "insmod ./cxl_ivpci.ko 2>/dev/null" $i
        done

        echo "Finished"
        exit 0
elif [ $TASK_TYPE = "UNLOAD" ]; then
        if [ $# != 2 ]; then
                print_usage
                exit -1
        fi
        typeset HOST_NUM=$2
        echo "Unloading kernel module from VMs..."

        for (( i=0; i < $HOST_NUM; ++i ))
        do
                echo "Unloading cxl_ivpci from VM $i..."
                ssh_command "rmmod cxl_ivpci 2>/dev/null" $i
        done

        echo "Finished"
        exit 0
elif [ $TASK_TYPE = "ADDKEY" ]; then
        if [ $# != 3 ]; then
                print_usage
                exit -1
        fi
        typeset HOST_NUM=$2
        typeset SSH_KEY_FILE=$3
        
        # Check if key file exists
        if [ ! -f "$SSH_KEY_FILE" ]; then
                echo "Error: SSH public key file '$SSH_KEY_FILE' not found."
                exit -1
        fi
        
        # Get key content
        typeset SSH_KEY=$(cat "$SSH_KEY_FILE")
        
        echo "Adding SSH public key to $HOST_NUM VMs..."
        
        for (( i=0; i < $HOST_NUM; ++i ))
        do
                echo "Adding key to VM $i..."
                # Create .ssh directory if it doesn't exist
                ssh_command "mkdir -p /root/.ssh" $i
                # Create authorized_keys file if it doesn't exist
                ssh_command "touch /root/.ssh/authorized_keys" $i
                # Set proper permissions
                ssh_command "chmod 700 /root/.ssh" $i
                ssh_command "chmod 600 /root/.ssh/authorized_keys" $i
                # Add the key, avoiding duplicates
                ssh_command "grep -q \"$SSH_KEY\" /root/.ssh/authorized_keys || echo \"$SSH_KEY\" >> /root/.ssh/authorized_keys" $i
        done
        
        echo "SSH key successfully added to all VMs!"
        exit 0
else
        print_usage
        exit -1
fi
