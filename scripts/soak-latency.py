#!/usr/bin/env python3
"""Split ingest request latency into its parts across a seal (#228).

usage: soak-latency.py --client LOADGEN.csv [--server REQTRACE.csv]
                       [--pcap CAPTURE.pcap|CAPTURE.txt] [--port 8080]
                       [--log LOGPOND.log]... [--monitor MONITOR.tsv]
                       [--seal-share 0.25] [--bootstrap 1000]

The bootstrap is pure Python and takes tens of seconds at 1,000 resamples
of a seal's 20,000 requests; --bootstrap 0 skips it.

Inputs, each optional but --client:
  --client   loadgen's -trace-file: one line per request with its
             connection and httptrace phases.
  --server   the soak build's LOGPOND_SOAK_REQTRACE file: Go's times
             for each request (first bytes read, handler start and end,
             last response write).
  --pcap     a capture of the server's side of the connection (on the
             container's veth), as a pcap file (read with tcpdump -nn -tt)
             or tcpdump -nn -tt text. --port is Logpond's port in it.
  --log      Logpond's log, for the seal windows ("sealed segment" lines:
             a seal runs from the line's time minus its duration).
  --monitor  scripts/soak-monitor.sh output, for throttling and stalls
             inside and outside the seals.

Requests are grouped as before the first seal, inside a seal, and after
it, and for each group it prints p50, p95, p99 and max of:
  client      loadgen's latency (client.Do to the response headers)
  c_wait      loadgen: request written to the first response byte
  wire        capture: the request's first packet in to the response's
              first packet out (the server's whole span, as the kernel
              saw it)
  pre_read    capture to Go: the request's first packet to Go's first
              read of it; a goroutine stopped by a CFS throttle or
              waiting to run shows here, not in Go's own times
  to_handler  Go: first read to the handler chain's start
  handler     Go: the handler chain (the body read included)
  write       Go: handler end to the response's last write
  outside     client minus wire: the network both ways and loadgen
The p99 inside seals also gets a bootstrap 95% interval, and the mix
of inside and outside requests at --seal-share (by default 25%, the
share of #225's run spent sealing) gives the p99 a whole soak would
report, from resampled requests rather than an average of p99s.

Joins: a capture connection is keyed by the client's port and its SYN
time, and a request by its position on the connection; loadgen's lines
are matched by local port and nearest SYN to their connect time, and
the server's by remote port and nearest SYN to their accept time.
Retransmitted segments are skipped (the first copy counts).
"""
import bisect
import csv
import json
import random
import re
import statistics
import subprocess
import sys
from collections import defaultdict
from datetime import datetime, timezone


def pct(vals, p):
    if not vals:
        return float("nan")
    s = sorted(vals)
    return s[min(len(s) - 1, int(len(s) * p))]


def fmt(vals):
    if not vals:
        return "n/a"
    return (f"n={len(vals)} p50={pct(vals, .5):.1f} p95={pct(vals, .95):.1f} "
            f"p99={pct(vals, .99):.1f} max={max(vals):.1f}")


def read_client(fn):
    """loadgen's trace: requests with their connection instance and seq."""
    rows = []
    with open(fn) as f:
        for r in csv.DictReader(f):
            start = int(r["start_unix_ns"])
            port = int(r["local_port"] or 0)
            rows.append({
                "start": start,
                "client_ms": int(r["latency_us"]) / 1000,
                "status": int(r["status"]),
                "port": port,
                "reused": r["reused"] == "1",
                "connect_ns": start + int(r["connect_start_us"]) * 1000 if int(r["connect_start_us"]) >= 0 else None,
                "wrote_us": int(r["wrote_request_us"]),
                "first_byte_us": int(r["first_byte_us"]),
            })
    rows.sort(key=lambda r: r["start"])
    # Sequence on each connection instance: a request that did not reuse
    # its connection starts a new one.
    seq, conn_start = {}, {}
    for r in rows:
        if not r["reused"] or r["port"] not in seq:
            seq[r["port"]] = 0
            conn_start[r["port"]] = r["connect_ns"] or r["start"]
        r["conn_start"] = conn_start[r["port"]]
        seq[r["port"]] += 1
        r["seq"] = seq[r["port"]]
        if r["wrote_us"] >= 0 and r["first_byte_us"] >= 0:
            r["c_wait_ms"] = (r["first_byte_us"] - r["wrote_us"]) / 1000
    return rows


def read_server(fn):
    rows = []
    accepted = {}
    with open(fn) as f:
        for r in csv.DictReader(f):
            if r["route"] != "ingest":
                continue
            d = {k: int(r[k]) for k in ("conn", "seq", "remote_port", "accepted_ns", "first_read_ns",
                                        "handler_start_ns", "handler_end_ns", "last_write_ns", "status")}
            if d["accepted_ns"]:
                accepted[d["conn"]] = d["accepted_ns"]
            rows.append(d)
    for d in rows:
        d["conn_start"] = accepted.get(d["conn"])
        d["to_handler_ms"] = (d["handler_start_ns"] - d["first_read_ns"]) / 1e6
        d["handler_ms"] = (d["handler_end_ns"] - d["handler_start_ns"]) / 1e6
        if d["last_write_ns"]:
            d["write_ms"] = (d["last_write_ns"] - d["handler_end_ns"]) / 1e6
    return rows


PKT = re.compile(r"^(\d+\.\d+) IP6? (\S+)\.(\d+) > (\S+)\.(\d+): Flags \[([^\]]*)\](?:, seq (\d+)(?::(\d+))?)?.*?length (\d+)")


def read_pcap(fn, port):
    """Requests from the capture: (client port, SYN ns) -> seq -> times."""
    if fn.endswith(".pcap") or fn.endswith(".pcapng"):
        out = subprocess.run(["tcpdump", "-r", fn, "-nn", "-tt", f"tcp port {port}"],
                             capture_output=True, text=True, check=True)
        lines = out.stdout.splitlines()
        sys.stderr.write(out.stderr)
    else:
        with open(fn) as f:
            lines = f.read().splitlines()
    conns = {}  # client port -> current instance
    reqs = {}   # (port, syn_ns) -> {seq: {...}}
    syns = defaultdict(list)  # port -> sorted SYN times
    for line in lines:
        m = PKT.match(line)
        if not m:
            continue
        ts = int(round(float(m.group(1)) * 1e9))
        sport, dport, flags, length = int(m.group(3)), int(m.group(5)), m.group(6), int(m.group(9))
        if dport == port:
            cport, from_client = sport, True
        elif sport == port:
            cport, from_client = dport, False
        else:
            continue
        if from_client and flags == "S":
            st = {"syn": ts, "seq": 0, "state": "idle", "cmax": 0, "smax": 0}
            conns[cport] = st
            reqs[(cport, ts)] = {}
            syns[cport].append(ts)
            continue
        st = conns.get(cport)
        if st is None or length == 0:
            continue
        end = int(m.group(8) or 0)
        if from_client:
            if end and end <= st["cmax"]:
                continue  # a retransmission
            st["cmax"] = max(st["cmax"], end)
            if st["state"] == "idle":
                st["seq"] += 1
                st["state"] = "req"
                reqs[(cport, st["syn"])][st["seq"]] = {"in": ts}
        else:
            if end and end <= st["smax"]:
                continue
            st["smax"] = max(st["smax"], end)
            if st["state"] == "req":
                st["state"] = "idle"
                reqs[(cport, st["syn"])][st["seq"]]["out"] = ts
    return reqs, syns


def nearest(sorted_vals, x):
    if not sorted_vals or x is None:
        return None
    i = bisect.bisect_left(sorted_vals, x)
    cands = [sorted_vals[j] for j in (i - 1, i) if 0 <= j < len(sorted_vals)]
    return min(cands, key=lambda v: abs(v - x))


def seal_windows(files):
    out = []
    for fn in files:
        with open(fn, errors="replace") as f:
            for line in f:
                if not line.startswith("{"):
                    continue
                try:
                    j = json.loads(line)
                except ValueError:
                    continue
                if j.get("msg") == "sealed segment" and isinstance(j.get("duration"), (int, float)):
                    end = datetime.fromisoformat(j["time"].replace("Z", "+00:00")).timestamp() * 1e9
                    out.append((end - j["duration"], end))
    return sorted(out)


def group(ns, windows):
    # Everything after the first seal starts and outside every seal is
    # "after", including the time between two seals; the runs here have
    # one seal each.
    if not windows:
        return "all"
    for a, b in windows:
        if a <= ns <= b:
            return "in_seal"
    return "before" if ns < windows[0][0] else "after"


def bootstrap_p99(vals, n, rng):
    if len(vals) < 100 or n <= 0:
        return None
    est = sorted(pct([rng.choice(vals) for _ in vals], .99) for _ in range(n))
    return est[int(n * .025)], est[int(n * .975)]


def monitor_summary(fn, windows):
    cols = ("cpu_cores", "throttled_pct", "throttled_ms_s", "cpu_some_ms_s", "mem_some_ms_s", "mem_full_ms_s",
            "io_some_ms_s", "pgscan_direct_s", "steal_pct")
    by = defaultdict(lambda: defaultdict(list))
    with open(fn, errors="replace") as f:
        header = f.readline().rstrip("\n").split("\t")
        for line in f:
            vals = line.rstrip("\n").split("\t")
            if len(vals) != len(header) or vals[0] == "time":
                continue
            r = dict(zip(header, vals))
            ns = datetime.fromisoformat(r["time"].replace("Z", "+00:00")).timestamp() * 1e9
            g = group(ns, windows)
            for c in cols:
                try:
                    by[g][c].append(float(r[c]))
                except (KeyError, ValueError):
                    pass
    for g in ("before", "in_seal", "after", "all"):
        if g not in by:
            continue
        parts = [f"{c} med={statistics.median(v):.1f} p95={pct(v, .95):.1f}" for c, v in by[g].items() if v]
        print(f"  monitor {g}: " + "; ".join(parts))


def throttle_check(fn, pre_reads):
    """How throttled the container was in the monitor intervals holding
    slow pre-read waits, against all intervals with requests."""
    rows = []
    with open(fn, errors="replace") as f:
        header = f.readline().rstrip("\n").split("\t")
        for line in f:
            vals = line.rstrip("\n").split("\t")
            if len(vals) != len(header) or vals[0] == "time":
                continue
            r = dict(zip(header, vals))
            try:
                rows.append((datetime.fromisoformat(r["time"].replace("Z", "+00:00")).timestamp() * 1e9,
                             float(r["throttled_ms_s"])))
            except (KeyError, ValueError):
                pass
    if not rows:
        return
    ends = [t for t, _ in rows]

    def throttled_at(ns):
        # A monitor line covers the interval that ends at its time.
        i = bisect.bisect_left(ends, ns)
        return rows[i][1] if i < len(rows) else None

    for limit in (10, 25):
        slow = [v for ns, pre in pre_reads if pre > limit and (v := throttled_at(ns)) is not None]
        every = [v for ns, _ in pre_reads if (v := throttled_at(ns)) is not None]
        if slow and every:
            zero = sum(1 for v in slow if v == 0)
            print(f"  pre_read over {limit}ms: {len(slow)} requests; throttled ms/s in their intervals "
                  f"med={statistics.median(slow):.0f} (all requests' intervals med={statistics.median(every):.0f}); "
                  f"{zero} in intervals with no throttling")


OPTIONS = {"--client", "--server", "--pcap", "--port", "--log", "--monitor", "--seal-share", "--bootstrap"}


def main(argv):
    args = {"--log": [], "--port": "8080", "--seal-share": "0.25", "--bootstrap": "1000"}
    i = 0
    while i < len(argv):
        k = argv[i]
        if k in ("-h", "--help") or i + 1 >= len(argv):
            print(__doc__)
            return 2
        if k not in OPTIONS:
            print(f"unknown option {k}", file=sys.stderr)
            return 2
        if k == "--log":
            args[k].append(argv[i + 1])
        else:
            args[k] = argv[i + 1]
        i += 2
    if "--client" not in args:
        print(__doc__)
        return 2
    rng = random.Random(228)
    client = read_client(args["--client"])
    windows = seal_windows(args["--log"])
    port = int(args["--port"])
    for a, b in windows:
        print(f"seal {datetime.fromtimestamp(a / 1e9, timezone.utc):%H:%M:%S} - {datetime.fromtimestamp(b / 1e9, timezone.utc):%H:%M:%S} UTC ({(b - a) / 1e9:.1f}s)")

    reqs, syns = ({}, {})
    if "--pcap" in args:
        reqs, syns = read_pcap(args["--pcap"], port)
    server = read_server(args["--server"]) if "--server" in args else []

    # Server rows keyed by capture connection and seq.
    srv_by = {}
    for d in server:
        syn = nearest(syns.get(d["remote_port"], []), d["conn_start"])
        srv_by[(d["remote_port"], syn, d["seq"])] = d

    groups = defaultdict(lambda: defaultdict(list))
    joined = unjoined = 0
    pre_reads = []  # (capture ns, pre_read ms), for the throttle check
    for r in client:
        if r["status"] != 202:
            continue
        g = group(r["start"], windows)
        row = groups[g]
        row["client"].append(r["client_ms"])
        if "c_wait_ms" in r:
            row["c_wait"].append(r["c_wait_ms"])
        if not reqs:
            continue
        syn = nearest(syns.get(r["port"], []), r["conn_start"])
        cap = reqs.get((r["port"], syn), {}).get(r["seq"])
        if not cap or "out" not in cap:
            unjoined += 1
            continue
        joined += 1
        wire = (cap["out"] - cap["in"]) / 1e6
        row["wire"].append(wire)
        row["outside"].append(r["client_ms"] - wire)
        d = srv_by.get((r["port"], syn, r["seq"]))
        if d:
            pre = (d["first_read_ns"] - cap["in"]) / 1e6
            row["pre_read"].append(pre)
            pre_reads.append((cap["in"], pre))
            row["to_handler"].append(d["to_handler_ms"])
            row["handler"].append(d["handler_ms"])
            if "write_ms" in d:
                row["write"].append(d["write_ms"])
    if not reqs and server:
        # No capture: the Go spans by themselves.
        for d in server:
            if d["status"] != 202:
                continue
            row = groups[group(d["handler_start_ns"], windows)]
            row["to_handler"].append(d["to_handler_ms"])
            row["handler"].append(d["handler_ms"])
            if "write_ms" in d:
                row["write"].append(d["write_ms"])
    if reqs:
        print(f"joined {joined} of {joined + unjoined} accepted requests to the capture")
        if joined < 0.95 * (joined + unjoined):
            print("WARNING: under 95% joined; was the capture started before loadgen, and did it drop packets?")

    for g in ("before", "in_seal", "after", "all"):
        if g not in groups:
            continue
        print(f"{g}:")
        for k in ("client", "c_wait", "wire", "pre_read", "to_handler", "handler", "write", "outside"):
            if groups[g][k]:
                print(f"  {k:<10} ms {fmt(groups[g][k])}")
    inside = groups.get("in_seal", {}).get("client", [])
    outside = groups.get("before", {}).get("client", []) + groups.get("after", {}).get("client", [])
    ci = bootstrap_p99(inside, int(args["--bootstrap"]), rng)
    if ci:
        print(f"client p99 inside seals, bootstrap 95%: {ci[0]:.1f}-{ci[1]:.1f}ms")
    share = float(args["--seal-share"])
    if inside and outside:
        n = 200_000
        mix = [rng.choice(inside) if rng.random() < share else rng.choice(outside) for _ in range(n)]
        print(f"client p99 of a soak with {share:.0%} of requests in seals: {pct(mix, .99):.1f}ms (p95 {pct(mix, .95):.1f}, p50 {pct(mix, .5):.1f})")
    if "--monitor" in args:
        monitor_summary(args["--monitor"], windows)
        if pre_reads:
            throttle_check(args["--monitor"], pre_reads)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
