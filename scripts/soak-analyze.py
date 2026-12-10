#!/usr/bin/env python3
"""Summarise a soak run's memory from Logpond's log.

usage: soak-analyze.py <logpond log>... [--skip MINUTES] [--buckets] [--monitor TSV]

Reads the "soak sample" lines that a binary built with -tags soaksample
logs (see docs/soak-test.md) and the seal lines, and prints resident
memory (median, p95, max, samples over 256MiB, trend per hour), its
peaks between samples (rss_hwm_kib), the active segments'
duckdb_memory(), Go's heap and every seal with the peak while it ran.
Pass the
log files the run wrote (stdout and stderr, or `docker logs` output).

With --monitor, it also summarises a file scripts/soak-monitor.sh wrote:
the container's CPU, disk and network rates, how fast the disk filled,
the largest active, sealed and spill sizes, the ingest rate and 429s,
and the ring buffer and in-flight gauges. The log files are optional
then.
"""
import json
import statistics
import sys
from datetime import datetime


def pct(vals, p):
    s = sorted(vals)
    return s[min(len(s) - 1, int(len(s) * p))]


def stats(vals):
    if not vals:
        return "n/a"
    return f"min={min(vals):.0f} med={statistics.median(vals):.0f} p95={pct(vals, .95):.0f} max={max(vals):.0f}"


def monitor(fn, skip):
    """Summarise a soak-monitor.sh file."""
    rows = []
    with open(fn, errors="replace") as f:
        header = f.readline().rstrip("\n").split("\t")
        for line in f:
            vals = line.rstrip("\n").split("\t")
            # A restarted monitor appends its header again.
            if len(vals) != len(header) or vals[0] == "time":
                continue
            r = dict(zip(header, vals))
            r["_t"] = datetime.fromisoformat(r["time"].replace("Z", "+00:00"))
            rows.append(r)
    if not rows:
        print(f"{fn}: no monitor lines")
        return
    t0 = rows[0]["_t"]
    after = [r for r in rows if (r["_t"] - t0).total_seconds() >= skip * 60] or rows

    def col(name, rs=after):
        out = []
        for r in rs:
            try:
                out.append(float(r[name]))
            except (KeyError, ValueError):
                pass
        return out

    def fstats(vals, fmt=".1f"):
        if not vals:
            return "n/a"
        return f"med={statistics.median(vals):{fmt}} p95={pct(vals, .95):{fmt}} max={max(vals):{fmt}}"

    span = rows[-1]["_t"] - t0
    print(f"monitor {fn}: {len(rows)} lines over {span}, stats after {skip:g}min")
    print(f"  container cpu cores: {fstats(col('cpu_cores'), '.2f')}")
    print(f"  container memory MiB (with page cache): {fstats(col('mem_mib'), '.0f')}")
    print(f"  disk write MB/s: {fstats(col('disk_write_mbs'))}; read MB/s: {fstats(col('disk_read_mbs'))}")
    print(f"  network rx MB/s: {fstats(col('net_rx_mbs'))}; tx MB/s: {fstats(col('net_tx_mbs'))}")
    used = [(r["_t"], float(r["fs_used_gib"])) for r in after if r.get("fs_used_gib")]
    if len(used) > 1 and used[-1][0] > used[0][0]:
        hours = (used[-1][0] - used[0][0]).total_seconds() / 3600
        print(f"  disk used GiB: {used[0][1]:.1f} -> {used[-1][1]:.1f} ({(used[-1][1] - used[0][1]) / hours:+.1f}/hour), "
              f"least free {min(col('fs_free_gib', rows)):.1f}")
    for name in ("active_mib", "sealed_mib", "tmp_mib"):
        v = col(name, rows)
        if v:
            print(f"  {name.replace('_mib', '')} max {max(v) / 1024:.1f} GiB")
    # disk_full 429s (#144) are not rate refusals: they are counted apart
    # and left out of the 429 rate the no-429s budget is judged on.
    ev = [(r["_t"], float(r["events"]), float(r["req_429"]), float(r.get("req_429_disk_full") or 0))
          for r in after if r.get("events") and r.get("req_429")]
    rates, r429 = [], []
    for (ta, ea, ra, da), (tb, eb, rb, db) in zip(ev, ev[1:]):
        dt = (tb - ta).total_seconds()
        if dt > 0:
            rates.append((eb - ea) / dt)
            r429.append(((rb - db) - (ra - da)) / dt)
    if rates:
        print(f"  ingest events/s: {fstats(rates, '.0f')}; mean {statistics.mean(rates):.0f}")
        disk = ev[-1][3] - ev[0][3]
        print(f"  rate 429 requests/s: {fstats(r429)}; total {ev[-1][2] - ev[0][2] - disk:.0f}; disk_full 429s {disk:.0f}")
    levels = col("disk_level")
    if levels and max(levels) > 0:
        print(f"  disk level: max {max(levels):.0f} (1 low, 2 seal_short, 3 flood)")
    print(f"  ring buffer fill: {fstats(col('fill_ratio'), '.2f')}; in-flight MiB: {fstats(col('inflight_mib'))}")


def main(argv):
    skip, buckets, files, monitors = 5.0, False, [], []
    i = 0
    while i < len(argv):
        if argv[i] == "--skip":
            skip = float(argv[i + 1])
            i += 2
            continue
        if argv[i] == "--monitor":
            monitors.append(argv[i + 1])
            i += 2
            continue
        if argv[i] == "--buckets":
            buckets = True
        else:
            files.append(argv[i])
        i += 1
    if not files and not monitors:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    for fn in monitors:
        monitor(fn, skip)
    if not files:
        return 0

    samples, seals, ckpts = [], [], []
    for fn in files:
        with open(fn, errors="replace") as f:
            for line in f:
                if not line.startswith("{"):
                    continue
                try:
                    j = json.loads(line)
                except ValueError:
                    continue
                m = j.get("msg")
                if m == "soak sample":
                    j["_t"] = datetime.fromisoformat(j["time"].replace("Z", "+00:00"))
                    samples.append(j)
                elif m in ("sealed segment", "sealing segment failed", "sealing pass failed",
                           "checkpointing segment failed; its rows stay in the WAL",
                           "writing past the WAL cap; checkpoints are falling behind or failing"):
                    seals.append(j)
                elif m == "checkpointed segment" and isinstance(j.get("duration"), (int, float)):
                    # Background checkpoints (#204); logged at debug.
                    ckpts.append(j["duration"] / 1e9)
    if not samples:
        print("no soak sample lines; was the binary built with -tags soaksample?")
        return 1
    samples.sort(key=lambda j: j["_t"])
    t0 = samples[0]["_t"]

    def mins(j):
        return (j["_t"] - t0).total_seconds() / 60

    rss = [(mins(j), j.get("rss_kib", 0) / 1024) for j in samples if j.get("rss_kib")]
    if rss:
        allv = [v for _, v in rss]
        after = [v for m, v in rss if m >= skip]
        over = sum(1 for v in allv if v > 256)
        print(f"rss MiB, {len(allv)} samples over {samples[-1]['_t'] - t0}: {stats(allv)}; over 256: {over} ({100 * over / len(allv):.0f}%)")
        print(f"rss MiB after {skip:g}min: {stats(after)}")
        # The sampler resets VmHWM after each sample, so rss_hwm_kib is the
        # peak since the previous sample.
        peaks = [(mins(j), j.get("rss_hwm_kib", 0) / 1024) for j in samples if j.get("rss_hwm_kib")]
        pv = [v for m, v in peaks if m >= skip]
        if pv:
            pover = sum(1 for v in pv if v > 256)
            print(f"rss peak between samples MiB after {skip:g}min: {stats(pv)}; over 256: {pover} ({100 * pover / len(pv):.0f}%)")
        pts = [(m / 60, v) for m, v in rss if m > 10]
        if len(pts) > 2:
            mx = statistics.mean(x for x, _ in pts)
            my = statistics.mean(y for _, y in pts)
            den = sum((x - mx) ** 2 for x, _ in pts)
            if den:
                slope = sum((x - mx) * (y - my) for x, y in pts) / den
                print(f"trend after 10min: {slope:+.1f} MiB/hour")
        if buckets:
            b = {}
            for m, v in rss:
                b.setdefault(int(m // 20), []).append(v)
            for k in sorted(b):
                print(f"  {k * 20:>4}-{k * 20 + 20}min: {stats(b[k])}")
    else:
        print("no rss in the samples (they come from /proc, so Linux only)")

    duck = [j["duckdb_active_bytes"] / 2**20 for j in samples if j.get("duckdb_active_bytes", -1) >= 0]
    print(f"duckdb_memory() MiB, active segments: {stats(duck)}")
    print(f"go heap in use MiB: {stats([j['go_heap_inuse'] / 2**20 for j in samples])}; go sys max {max(j['go_sys'] for j in samples) / 2**20:.0f} MiB")
    if ckpts:
        print(f"background checkpoints, seconds: {stats(ckpts)}")
    for j in seals:
        extra = ""
        if j["msg"] == "sealed segment" and isinstance(j.get("duration"), (int, float)):
            end = datetime.fromisoformat(j["time"].replace("Z", "+00:00"))
            start = end.timestamp() - j["duration"] / 1e9
            during = [s.get("rss_hwm_kib", 0) / 1024 for s in samples if start <= s["_t"].timestamp() <= end.timestamp() + 2]
            if during:
                extra = f" peak={max(during):.0f}MiB seconds={j['duration'] / 1e9:.1f}"
        print(j["time"], j["msg"], {k: v for k, v in j.items() if k not in ("time", "level", "msg")}, extra)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
