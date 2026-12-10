#!/usr/bin/env bash
# Sample a Logpond container's host-side resources during a soak.
#
# usage: soak-monitor.sh [-i SECONDS] [-c CONTAINER] [-u URL] DATA_DIR DEVICE IFACE >monitor.tsv
#
# Every interval it prints one tab-separated line with the time, the
# container's CPU (cores used since the last line) and memory (cgroup
# memory.current and memory.peak, which counts page cache too), the
# block device's read and write rates, the network interface's receive
# and transmit rates, free and used disk on DATA_DIR's filesystem, the
# size of segments/active, segments/sealed and the seal's spill files
# (*.tmp) under DATA_DIR, and, when -u is given, a few of Logpond's
# metrics: ingest events and 429 requests so far (all of them, and the
# disk_full ones on their own, which are not rate refusals), the ring
# buffer's fill ratio, the bytes held by in-flight ingest requests and
# the disk level (0 ok to 3 flood). Rates are
# MB/s (10^6 bytes), sizes MiB. Run it on the Logpond host, for example:
#
#   scripts/soak-monitor.sh -u http://localhost:8080 /mnt/vol/data sda eth1 >monitor.tsv &
#
# scripts/soak-analyze.py --monitor monitor.tsv summarises the file.
set -euo pipefail

interval=5 container=logpond url=""
while getopts "i:c:u:h" opt; do
  case $opt in
    i) interval=$OPTARG ;;
    c) container=$OPTARG ;;
    u) url=$OPTARG ;;
    *) sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
  esac
done
shift $((OPTIND - 1))
[[ $# -eq 3 ]] || { sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2; }
data=$1 dev=$2 iface=$3

cgroup() {
  local id
  id=$(docker inspect -f '{{.Id}}' "$container" 2>/dev/null) || return 1
  for d in "/sys/fs/cgroup/system.slice/docker-$id.scope" "/sys/fs/cgroup/docker/$id"; do
    [[ -d $d ]] && { echo "$d"; return 0; }
  done
  return 1
}

# Prints "sectors_read sectors_written" for the device.
disk() { awk -v d="$dev" '$3 == d { print $6, $10 }' /proc/diskstats; }
# Prints "rx_bytes tx_bytes" for the interface.
net() { awk -v i="$iface:" '$1 == i { print $2, $10 }' /proc/net/dev; }
# Paths that do not exist (no spill files yet) count as 0.
mib() { { du -sm "$@" 2>/dev/null || true; } | awk '{ s += $1 } END { print s + 0 }'; }
metric() { awk -v m="$1" 'index($0, m) == 1 { s += $NF } END { printf "%.0f", s }' <<<"$2"; }
gauge() { awk -v m="$1" 'index($0, m) == 1 { v = $NF } END { print v + 0 }' <<<"$2"; }

printf 'time\tcpu_cores\tmem_mib\tmem_peak_mib\tdisk_read_mbs\tdisk_write_mbs\tnet_rx_mbs\tnet_tx_mbs\tfs_used_gib\tfs_free_gib\tactive_mib\tsealed_mib\ttmp_mib\tevents\treq_429\treq_429_disk_full\tfill_ratio\tinflight_mib\tdisk_level\n'
read -r r0 w0 < <(disk)
read -r rx0 tx0 < <(net)
t0=$(date +%s.%N) cpu0=""
while :; do
  sleep "$interval"
  t=$(date +%s.%N)
  dt=$(awk -v a="$t0" -v b="$t" 'BEGIN { print b - a }')
  read -r r w < <(disk)
  read -r rx tx < <(net)
  cpu="" cores="" mem="" peak=""
  if cg=$(cgroup); then
    cpu=$(awk '$1 == "usage_usec" { print $2 }' "$cg/cpu.stat")
    mem=$(awk '{ printf "%.0f", $1 / 1048576 }' "$cg/memory.current")
    peak=$(awk '{ printf "%.0f", $1 / 1048576 }' "$cg/memory.peak" 2>/dev/null || true)
    [[ -n $cpu0 ]] && cores=$(awk -v a="$cpu0" -v b="$cpu" -v d="$dt" 'BEGIN { printf "%.2f", (b - a) / 1e6 / d }')
  fi
  read -r used free < <(df -B1 --output=used,avail "$data" | awk 'NR == 2 { printf "%.1f %.1f\n", $1 / 2^30, $2 / 2^30 }')
  active=$(mib "$data"/segments/active/*.duckdb "$data"/segments/active/*.duckdb.b "$data"/segments/active/*.wal)
  sealed=$(mib "$data"/segments/sealed)
  tmp=$(mib "$data"/segments/active/*.tmp)
  events="" r429="" r429disk="" fill="" inflight="" level=""
  if [[ -n $url ]] && body=$(curl -fsS --max-time 2 "$url/metrics" 2>/dev/null); then
    events=$(metric logpond_ingest_events_total "$body")
    r429=$(metric 'logpond_ingest_request_duration_seconds_count{code="429"}' "$body")
    r429disk=$(metric 'logpond_ingest_refused_total{reason="disk_full"}' "$body")
    fill=$(gauge logpond_ring_buffer_fill_ratio "$body")
    inflight=$(gauge logpond_ingest_inflight_bytes "$body" | awk '{ printf "%.1f", $1 / 1048576 }')
    level=$(gauge logpond_disk_level "$body")
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$cores" "$mem" "$peak" \
    "$(awk -v a="$r0" -v b="$r" -v d="$dt" 'BEGIN { printf "%.1f", (b - a) * 512 / 1e6 / d }')" \
    "$(awk -v a="$w0" -v b="$w" -v d="$dt" 'BEGIN { printf "%.1f", (b - a) * 512 / 1e6 / d }')" \
    "$(awk -v a="$rx0" -v b="$rx" -v d="$dt" 'BEGIN { printf "%.1f", (b - a) / 1e6 / d }')" \
    "$(awk -v a="$tx0" -v b="$tx" -v d="$dt" 'BEGIN { printf "%.1f", (b - a) / 1e6 / d }')" \
    "$used" "$free" "$active" "$sealed" "$tmp" "$events" "$r429" "$r429disk" "$fill" "$inflight" "$level"
  t0=$t r0=$r w0=$w rx0=$rx tx0=$tx cpu0=$cpu
done
