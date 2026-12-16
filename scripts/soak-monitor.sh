#!/usr/bin/env bash
# Sample a Logpond container's host-side resources during a soak.
#
# usage: soak-monitor.sh [-i SECONDS] [-c CONTAINER] [-u URL] [-t THREADS.tsv] DATA_DIR DEVICE IFACE >monitor.tsv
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
# MB/s (10^6 bytes), sizes MiB. Then, per interval (#228): the share of
# CFS periods the container was throttled in and the throttled time
# (ms per second), its CPU, memory and IO pressure stall time (PSI
# "some" and "full", ms per second), its page reclaim (pages scanned and
# stolen per second, the direct-reclaim part of each, and refaults), and
# the host's steal time (% of all CPU time). With -t, every interval
# also appends one line per thread of the container's main process to
# THREADS.tsv: the time, thread id, name, and its cumulative CPU time,
# run-queue wait (schedstat run_delay, which includes time throttled)
# and time slices, in ns. Run it on the Logpond host, for example:
#
#   scripts/soak-monitor.sh -u http://localhost:8080 /mnt/vol/data sda eth1 >monitor.tsv &
#
# scripts/soak-analyze.py --monitor monitor.tsv summarises the file.
set -euo pipefail

interval=5 container=logpond url="" threads=""
while getopts "i:c:u:t:h" opt; do
  case $opt in
    i) interval=$OPTARG ;;
    c) container=$OPTARG ;;
    u) url=$OPTARG ;;
    t) threads=$OPTARG ;;
    *) sed -n '2,30p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
  esac
done
shift $((OPTIND - 1))
[[ $# -eq 3 ]] || { sed -n '2,30p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2; }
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
# Prints the container's cumulative stall counters, space-separated:
# CFS periods, throttled periods and throttled usec (cpu.stat); PSI
# some and full total usec for cpu, memory and io; and pgscan, pgsteal,
# pgscan_direct, pgsteal_direct and workingset_refault_file
# (memory.stat). A missing counter prints 0.
stalls() {
  local cg=$1 f
  awk '$1 == "nr_periods" { p = $2 } $1 == "nr_throttled" { n = $2 } $1 == "throttled_usec" { u = $2 }
       END { printf "%d %d %d", p, n, u }' "$cg/cpu.stat"
  for f in cpu memory io; do
    if [[ -r $cg/$f.pressure ]]; then
      awk '{ for (i = 2; i <= NF; i++) if ($i ~ /^total=/) { sub(/total=/, "", $i); v[$1] = $i } }
           END { printf " %d %d", v["some"], v["full"] }' "$cg/$f.pressure"
    else
      printf ' 0 0'
    fi
  done
  awk '{ v[$1] = $2 } END { printf " %d %d %d %d %d\n", v["pgscan"], v["pgsteal"], v["pgscan_direct"], v["pgsteal_direct"], v["workingset_refault_file"] }' "$cg/memory.stat"
}
# Prints the host's "total steal" CPU jiffies.
steal() { awk '$1 == "cpu" { t = 0; for (i = 2; i <= NF; i++) t += $i; print t, $9 }' /proc/stat; }
# Appends one line per thread of the container's main process to the
# -t file: time, tid, comm, cpu_ns, run_delay_ns, slices.
thread_lines() {
  local pid now task comm
  pid=$(docker inspect -f '{{.State.Pid}}' "$container" 2>/dev/null) || return 0
  [[ $pid -gt 0 ]] || return 0
  now=$(date +%s.%N)
  for task in /proc/"$pid"/task/*; do
    read -r comm <"$task/comm" 2>/dev/null || continue
    read -r a b c <"$task/schedstat" 2>/dev/null || continue
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$now" "${task##*/}" "$comm" "$a" "$b" "$c"
  done >>"$threads"
}
metric() { awk -v m="$1" 'index($0, m) == 1 { s += $NF } END { printf "%.0f", s }' <<<"$2"; }
gauge() { awk -v m="$1" 'index($0, m) == 1 { v = $NF } END { print v + 0 }' <<<"$2"; }

printf 'time\tcpu_cores\tmem_mib\tmem_peak_mib\tdisk_read_mbs\tdisk_write_mbs\tnet_rx_mbs\tnet_tx_mbs\tfs_used_gib\tfs_free_gib\tactive_mib\tsealed_mib\ttmp_mib\tevents\treq_429\treq_429_disk_full\tfill_ratio\tinflight_mib\tdisk_level\tthrottled_pct\tthrottled_ms_s\tcpu_some_ms_s\tcpu_full_ms_s\tmem_some_ms_s\tmem_full_ms_s\tio_some_ms_s\tio_full_ms_s\tpgscan_s\tpgsteal_s\tpgscan_direct_s\tpgsteal_direct_s\trefault_s\tsteal_pct\n'
[[ -z $threads ]] || printf 'time\ttid\tcomm\tcpu_ns\trun_delay_ns\tslices\n' >>"$threads"
read -r r0 w0 < <(disk)
read -r rx0 tx0 < <(net)
read -r jt0 js0 < <(steal)
t0=$(date +%s.%N) cpu0="" st0=""
while :; do
  sleep "$interval"
  t=$(date +%s.%N)
  dt=$(awk -v a="$t0" -v b="$t" 'BEGIN { print b - a }')
  read -r r w < <(disk)
  read -r rx tx < <(net)
  cpu="" cores="" mem="" peak="" st="" stall_cols=""
  read -r jt js < <(steal)
  if cg=$(cgroup); then
    st=$(stalls "$cg")
    if [[ -n $st0 ]]; then
      # Per-interval rates from the cumulative counters (#228).
      stall_cols=$(awk -v a="$st0" -v b="$st" -v d="$dt" 'BEGIN {
        n = split(a, x, " "); split(b, y, " ")
        for (i = 1; i <= n; i++) z[i] = y[i] - x[i]
        printf "%.1f", (z[1] > 0 ? 100 * z[2] / z[1] : 0)
        printf "\t%.1f", z[3] / 1000 / d
        for (i = 4; i <= 9; i++) printf "\t%.1f", z[i] / 1000 / d
        for (i = 10; i <= 14; i++) printf "\t%.0f", z[i] / d
      }')
    fi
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
    "$used" "$free" "$active" "$sealed" "$tmp" "$events" "$r429" "$r429disk" "$fill" "$inflight" "$level" |
    tr -d '\n'
  if [[ -n $stall_cols ]]; then
    printf '\t%s' "$stall_cols"
  else
    printf '\t\t\t\t\t\t\t\t\t\t\t\t\t'
  fi
  awk -v a="$jt0" -v b="$jt" -v c="$js0" -v e="$js" 'BEGIN { printf "\t%.1f\n", (b > a ? 100 * (e - c) / (b - a) : 0) }'
  [[ -z $threads ]] || thread_lines
  t0=$t r0=$r w0=$w rx0=$rx tx0=$tx cpu0=$cpu st0=$st jt0=$jt js0=$js
done
