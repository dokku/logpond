#!/usr/bin/env python3
"""Summarise a soak run's memory from Logpond's log.

usage: soak-analyze.py <logpond log>... [--skip MINUTES] [--buckets]

Reads the "soak sample" lines that a binary built with -tags soaksample
logs (see docs/soak-test.md) and the seal lines, and prints resident
memory (median, p95, max, samples over 256MiB, trend per hour), its
peaks between samples (rss_hwm_kib), the active segments'
duckdb_memory(), Go's heap and every seal with the peak while it ran.
Pass the
log files the run wrote (stdout and stderr, or `docker logs` output).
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


def main(argv):
    skip, buckets, files = 5.0, False, []
    i = 0
    while i < len(argv):
        if argv[i] == "--skip":
            skip = float(argv[i + 1])
            i += 2
            continue
        if argv[i] == "--buckets":
            buckets = True
        else:
            files.append(argv[i])
        i += 1
    if not files:
        print(__doc__.strip(), file=sys.stderr)
        return 2

    samples, seals = [], []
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
                elif m in ("sealed segment", "sealing segment failed", "sealing pass failed"):
                    seals.append(j)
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
