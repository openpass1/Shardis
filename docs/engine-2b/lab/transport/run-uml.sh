#!/bin/bash
# Linux x86_64. The host only assembles an initramfs and starts an unprivileged UML.
set -euo pipefail
if (( EUID == 0 )); then echo 'Run as a regular user' >&2; exit 1; fi
: "${NETEM:?Point NETEM to the sch_netem.ko matching linux.uml}"
base=$(mktemp -d)
trap 'rm -rf -- "$base"' EXIT
base=$(realpath "$base")
root=$base/root
mkdir -p "$base"/{tmp,home} "$root"/{bin,dev,lib,proc,sys,tmp}
cp "$(command -v busybox)" "$root/bin/busybox"  # busybox-static
ln -s busybox "$root/bin/sh"
cp "$NETEM" "$root/lib/sch_netem.ko"
cp target/release/examples/transport_lab "$root/bin/"
for cmd in tc ip ethtool; do
    cp "$(command -v "$cmd")" "$root/bin/"
done
for binary in "$root"/bin/{tc,ip,ethtool,transport_lab}; do
    libs=$(ldd "$binary" | awk '/=> \// { print $3 } $1 ~ /^\// { print $1 }')
    while read -r lib; do cp -L --parents "$lib" "$root"; done <<< "$libs"
done
cp "$(dirname "$0")"/guest-init.sh "$root/init"
chmod +x "$root/init"
(cd "$root"; find . -print0 | cpio --null -o -H newc --owner=0:0) > "$base/initrd"
# No hostfs mounts, TAP devices, or host networking.
TMPDIR=$base/tmp HOME=$base/home timeout -s KILL 600 linux.uml \
    mem=512M initrd="$base/initrd" root=/dev/ram con0=fd:0,fd:1 con=null ssl=null \
    panic=1 </dev/null | stdbuf -oL tr -d '\r' | tee "$base/log" >&2
grep -qx 'SHARDIS_LAB_DONE' "$base/log"
awk '
BEGIN {
    OFS=","
    print "delay_ms,loss_pct,run,ping_ms,transport,mib,total_us,mbps,mid_mbps,peak_requests,peak_disk_jobs,rss_kib,sent_pkts,drops,udp_rcvbuf_errors,ok"
}
/^round-trip/ { split($4, rtt, "/") }
/^BEGIN,/     { split($0, config, ","); sample = rss = ""; ok = 1 }
/^(Tcp|Utp),/ { sample = $0 }
/^FAILED,/     { sample = (config[5] == "utp" ? "Utp" : "Tcp") ",2,,,,,"; ok = 0; failed++ }
/Maximum resident/ { rss = $NF }
$1 == "Udp:" && $2 ~ /^[0-9]+$/ { udp = $6 - previous; previous = $6 }
$1 == "Sent" {
    if (sample == "" || !rss || !rtt[2] || $5 != "pkt" || $6 != "(dropped") exit 1
    print config[2], config[3], config[4], rtt[2], sample, rss, $4, int($7), udp, ok
    count++
}
END { if (count != 24 || failed) exit 1 }
' "$base/log"
