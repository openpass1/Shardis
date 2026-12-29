#!/bin/sh
# Only run as PID 1 inside the dedicated User Mode Linux guest.
set -eu
[ "$$" = 1 ] || exit 1
export PATH=/bin
trap 'busybox poweroff -f' EXIT
busybox mount -t devtmpfs devtmpfs /dev
exec >/dev/console 2>&1
busybox mount -t sysfs sys /sys
busybox mount -t proc proc /proc
busybox grep -q 'User Mode Linux' /proc/cpuinfo
[ "$(echo /sys/class/net/*)" = /sys/class/net/lo ]
busybox insmod /lib/sch_netem.ko
/bin/ip link set lo up mtu 1500
/bin/ethtool -K lo tso off gso off gro off
/bin/ethtool -k lo > /features
for kind in tcp-segmentation generic-segmentation generic-receive; do
    busybox grep "^$kind-offload: off" /features
done

run_pair() {
    delay=$1
    loss=$2
    # Probe the configured delay without advancing the loss generator.
    /bin/tc qdisc add dev lo root netem delay "${delay}ms"
    busybox ping -c 3 -i 0.25 127.0.0.1
    /bin/tc qdisc del dev lo root
    for seed in 8202 8203 8204; do
        protocols="tcp utp"
        if [ "$seed" = 8203 ]; then protocols="utp tcp"; fi
        for proto in $protocols; do
            echo "BEGIN,$delay,$loss,$seed,$proto"
            set -- netem limit 8192 delay "${delay}ms"
            if [ "$loss" != 0 ]; then set -- "$@" loss random "${loss}%" seed "$seed"; fi
            /bin/tc qdisc add dev lo root "$@"
            if ! busybox time -v /bin/transport_lab "$proto" 2 2>/time; then
                busybox cat /time
                echo "FAILED,$proto"
            fi
            busybox grep 'Maximum resident' /time
            busybox grep '^Udp:' /proc/net/snmp
            /bin/tc -s qdisc show dev lo
            /bin/tc qdisc del dev lo root
        done
    done
}

run_pair 0 0
run_pair 20 0
run_pair 40 0
run_pair 20 0.1
echo SHARDIS_LAB_DONE
