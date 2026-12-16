# #228 perf: explain ingest p99 over budget after seals

## Setup

Main 830f9b3 plus this branch's instrumentation (the droplets built it as 523f92b; after the rebase onto 2d99b91 it is 7548fd7, with the same code), built as `logpond:s228` (`-tags soaksample`) on logpond-32kb-a and logpond-32kb-b (`s-4vcpu-8gb`, 4 cores, no SMT, kernel 7.0). The container is #204's, `--memory 2g --cpus 1`, plus `--cpuset-cpus 0,1` so Go and DuckDB see the two CPUs of #204's `s-2vcpu-4gb` (GOMAXPROCS 2, Logpond's derived CPUs 1, row groups 16,384, as the startup `limits` line shows). `GOMEMLIMIT=240MiB`, `LOGPOND_SOAK_SAMPLE=1s`, `LOGPOND_LOG_LEVEL=debug`, `LOGPOND_SOAK_RUNTIME=1`, `LOGPOND_SOAK_REQTRACE`, no config file. loadgen (`-rate 1000 -event-bytes 2048`, random filler) runs on the other droplet's CPU 3 and sends to the private address; tcpdump on the container's veth and `soak-monitor.sh` (2s, with `-t`) run on CPUs 2-3. a keeps Logpond's data on its volume, b on its root disk.

The sealed hour is prebuilt with `soakseg -span 60m -rate 1000 -message-bytes 1878 -filler random -method appender -row-group-rows 16384` (3.6M rows of about 2,048-byte lines, seed 42), copied in as the closed 12:00 window before each run. Each run starts a few minutes after the hour and ends before :55.

## Run 1: no seal (10 minutes)

| | a | b |
| --- | --- | --- |
| client p50 / p95 / p99 | 3.6 / 18.0 / 36.8ms | 3.7 / 13.9 / 50.5ms |
| server span on the wire, p99 | 33.2ms | 48.5ms |
| wait before Go reads the request, p99 | 30.1ms | 45.6ms |
| handler, p99 | 26.8ms | 10.5ms |
| outside the server (network and loadgen), p99 | 13.6ms | 14.4ms |

Every request joined to the capture, and tcpdump dropped no packets. 330 requests on a and 205 on b waited over 10ms before Go read them; the monitor intervals they fell in were throttled a median of 189ms a second, against 6-8ms for all requests' intervals.

## Run 2: the prebuilt hour sealing beside ingest

The seal starts about a minute after startup; loadgen runs 29 minutes, so each run has about a minute before the seal and 12-17 minutes after it.

| | a | b | #225 (a / b) |
| --- | --- | --- | --- |
| Seal | 903s | 671s | 1,019-1,091s |
| Container CPU in the seal, median | 1.0 | 1.0 | 0.99 |
| Periods throttled in the seal, median | 91% | 100% | not recorded |
| Throttled time in the seal, median | 688ms/s | 667ms/s | not recorded |
| Client p99 in the seal (bootstrap 95%) | 105.8ms (92-122) | 64.7ms (63-67) | |
| Server span on the wire, p99 in the seal | 86.7ms | 58.2ms | |
| Wait before Go reads the request, p95 / p99 in the seal | 13.0 / 64.8ms | 46.0 / 48.7ms | |
| Handler, p99 in the seal | 62.4ms | 35.8ms | 25-50ms bucket |
| Response write, p99 in the seal | 8.7ms | 4.3ms | |
| Outside the server, p99 in the seal | 18.8ms | 19.4ms | |
| Client p99 after the seal | 25.4ms | 49.5ms | |
| loadgen's cumulative final p99 | 75.1ms | 57.3ms | 57.1 / 57.7ms |

Every request joined to the capture (34,799 and 34,692), tcpdump dropped nothing and nothing was refused. Of the requests that waited over 25ms before Go read them (716 on a, 3,946 on b), none fell in a monitor interval without throttling; their intervals were throttled a median of 857 and 945ms a second.

b reproduces #225: its cumulative p99 is #225's, its handler p99 is under 50ms, and the client sees about 29ms more than the handler, nearly all of it before Go reads the request. That wait is spread evenly from 0 to about 50ms (p95 46.0ms, p99 48.7ms, largest 66ms), which is what a request arriving at a random moment in a 100ms CFS period whose quota runs out about halfway waits for. a passes the gate's first two criteria but its handler p99 is over 50ms too: its data is on a network volume, whose IO pressure in the seal was 68ms/s against b's 12ms/s, and its handler tail comes from that host. The conclusions below lean on b and flag where a disagrees.

### The repeat, and each host's noise band

| | a, run 2 | a, repeat | b, run 2 | b, repeat |
| --- | --- | --- | --- | --- |
| Seal | 903s | 983s | 671s | 767s |
| Client p99 in the seal (bootstrap 95%) | 105.8ms (92-122) | 149.0ms (127-164) | 64.7ms (63-67) | 73.8ms (66-82) |
| Wait before Go reads the request, p99 in the seal | 64.8ms | 78.1ms | 48.7ms | 34.8ms |
| Handler, p99 in the seal | 62.4ms | 65.6ms | 35.8ms | 29.2ms |
| Throttled time in the seal, median | 688ms/s | 687ms/s | 667ms/s | 708ms/s |
| Slow pre-reads (over 25ms) in intervals with no throttling | 0 of 716 | 2 of 1,092 | 0 of 3,946 | 6 of 4,564 |
| Client p99 with 25% of requests in seals | 64.7ms | 73.3ms | 54.6ms | 46.8ms |
| loadgen's cumulative final p99 | 75.1ms | 99.7ms | 57.3ms | 53.2ms |

The in-seal client p99 moved 9ms between b's two runs and 43ms between a's, so the noise bands (the larger of 5ms and twice the spread) are about 18ms on b and about 86ms on a. a is too noisy to settle anything by itself; its runs are read for direction only.

## Variants

Each variant ran on both hosts at the same time, crossed as before, for 22 minutes, which covers the seal. Each is read against its own host's run 2 pair.

### Two CPUs of quota (`--cpus 2 --cpuset-cpus 0,1`)

| | a | b |
| --- | --- | --- |
| Seal | 670s | 521s |
| Container CPU in the seal, median / p95 | 1.3 / 2.0 | 1.3 / 2.0 |
| Throttled time in the seal, median / p95 | 0 / 10ms/s | 0 / 1ms/s |
| Client p99 in the seal (bootstrap 95%) | 73.8ms (66-92) | 28.9ms (27-31) |
| Wait before Go reads the request, p99 in the seal | 50.6ms | 9.0ms |
| Handler, p99 in the seal | 19.6ms | 15.4ms |
| Client p99 with 25% of requests in seals | 29.2ms | 22.7ms |
| loadgen's cumulative final p99 | 40.6ms | 24.4ms |

With a second CPU of quota the container used a median 1.3 cores during the seal, so under `--cpus 1` the seal and its neighbours want about a third more CPU than they get. On b the throttling went away, and with it the wait before Go reads the request (p99 48.7 and 34.8ms down to 9.0ms); the in-seal client p99 fell from 65-74ms to 28.9ms, well outside the noise band. a's in-seal p99 also fell (106-149ms to 74ms) and its handler p99 fell from 62-66ms to 20ms, but it still had 209 slow pre-reads, 123 of them in intervals without any throttling, alongside IO pressure of 102ms/s: on a, something besides CPU quota (its network volume) delays requests too.

### A 10ms CFS period (`--cpu-period 10000 --cpu-quota 10000`, the same one CPU)

| | a | b |
| --- | --- | --- |
| Seal | 1,015s | 673s |
| Container CPU in the seal, median | 1.0 | 1.0 |
| Throttled time in the seal, median | 818ms/s | 648ms/s |
| Client p99 in the seal (bootstrap 95%) | 127.0ms (114-138) | 41.3ms (40-44) |
| Wait before Go reads the request, p99 in the seal | 66.4ms | 16.8ms |
| Handler, p99 in the seal | 48.1ms | 28.0ms |
| Client p99 with 25% of requests in seals | 47.3ms | 31.3ms |
| loadgen's cumulative final p99 | 101.3ms | 36.0ms |

The container is throttled as much as before; only the length of each stall changes. On b the wait before Go reads the request fell from p99 35-49ms to 16.8ms and the in-seal client p99 from 65-74ms to 41.3ms, inside the 50ms budget with the same CPU. The seal took no longer (673s against 671 and 767s). On a the in-seal p99 stayed within its noise band, and its handler and pre-read tails stayed long.

### One CPU by cpuset, no quota (`--cpuset-cpus 0`, `GOMAXPROCS=2`)

| | a | b |
| --- | --- | --- |
| Seal | 857s | 661s |
| Container CPU in the seal, median | 0.9 | 1.0 |
| Throttled time in the seal | 0 | 0 |
| CPU pressure (some) in the seal, median | 785ms/s | 686ms/s |
| Client p99 in the seal (bootstrap 95%) | 85.7ms (75-96) | 29.0ms (28-30) |
| Wait before Go reads the request, p99 in the seal | 53.8ms | 8.7ms |
| Handler, p99 in the seal | 26.8ms | 18.2ms |
| Client p99 with 25% of requests in seals | 36.4ms | 23.3ms |
| loadgen's cumulative final p99 | 60.0ms | 25.8ms |

This is the same one CPU as run 2, given as a whole core instead of a quota. The container was just as busy (CPU pressure about 700ms a second, against about 450-500ms under the quota), and the seal took as long, but on b the in-seal client p99 fell to 29.0ms, as low as with two CPUs of quota. A full core shared by the scheduler gives every runnable thread a turn within a few milliseconds; a quota that runs out stops all of them until the next period. So the gap is not that the seal needs more CPU than it has, but the way CFS bandwidth control takes it away. On a the 296 slow pre-reads all fell in intervals without throttling, with IO pressure of 123ms/s: a's remaining tail is its disk.

### Memory headroom: D4 at 8g (`--memory 8g --cpus 1 --cpuset-cpus 0,1`)

| | a | b |
| --- | --- | --- |
| Seal | 834s | 720s |
| Direct reclaim scans in the seal, median | 211 pages/s (run 2: 17-18k) | 199 pages/s (run 2: 22-25k) |
| Throttled time in the seal, median | 593ms/s | 593ms/s |
| Client p99 in the seal (bootstrap 95%) | 76.5ms (74-80) | 71.1ms (70-73) |
| Wait before Go reads the request, p99 in the seal | 52.7ms | 55.0ms |
| Handler, p99 in the seal | 60.1ms | 53.1ms |
| loadgen's cumulative final p99 | 70.7ms | 67.0ms |

With four times the memory, direct reclaim all but stopped, yet the throttling and the in-seal p99 on b stayed where run 2 had them (71.1ms against 64.7 and 73.8ms). Reclaim under the 2g cgroup (D4) is not the cause. This run is also D1's baseline.

### No background checkpoints during the seal: D1 at 8g (`LOGPOND_SOAK_HOLD_THRESHOLD=64GB`, against D4 at 8g)

| | a, D4 | a, D1 | b, D4 | b, D1 |
| --- | --- | --- | --- | --- |
| Checkpoints during the seal | 80 (447s busy) | 0 | 70 (382s busy) | 1 |
| Seal | 834s | 585s | 720s | 519s |
| Throttled time in the seal, median | 593ms/s | 178ms/s | 593ms/s | 251ms/s |
| CPU pressure (some) in the seal, median | 414ms/s | 142ms/s | 374ms/s | 174ms/s |
| Client p99 in the seal (bootstrap 95%) | 76.5ms (74-80) | 50.5ms (47-54) | 71.1ms (70-73) | 30.1ms (28-32) |
| Wait before Go reads the request, p99 in the seal | 52.7ms | 37.3ms | 55.0ms | 17.4ms |
| Handler, p99 in the seal | 60.1ms | 34.8ms | 53.1ms | 17.7ms |
| RSS in the seal, largest | 403MB | 295MB | 384MB | 302MB |
| Requests refused with 429 | 0 | 280 | 0 | 180 |
| loadgen's cumulative final p99 | 70.7ms | 45.2ms | 67.0ms | 27.5ms |

Only D1's in-seal figures count, per the plan. With the open segment's checkpoints held off for the whole seal, the seal ran alone on the quota: it finished about 200s sooner, throttling fell by more than half, and b's in-seal client p99 fell from 71.1ms to 30.1ms; a agrees (76.5 to 50.5ms). The background checkpoints beside the seal (D1) are what push the container's CPU demand past one CPU. Memory did not grow: the in-memory table and DuckDB's memory stayed where D4 had them, and RSS was lower.

The cost shows after the seal. The open segment's WAL grew to about 2GB on one file, its first checkpoint afterwards took 38.7s on b, and a write waited 20.7s at the WAL cap, during which ingest refused 180 requests on b and 280 on a with 429. The 64GB threshold is a diagnostic, not a design: a fix along these lines would need to pace the checkpoints rather than stop them.

### loadgen on the same host (b, to the container's bridge address)

loadgen ran on b's CPU 3 against the container on b, with the run 2 limits. The seal took 628s, throttling was as before (median 543ms/s in the seal), and the in-seal client p99 was 39.8ms (bootstrap 39-41ms), with the wait before Go reads the request at p99 30.8ms and the handler at 19.7ms. Against the crossed runs (65-74ms) the private network and the other host's loadgen add about 20-30ms at p99 in the seal; the throttling stalls are there either way. The cumulative final p99 was 36.2ms.

### Request trace and runtime sampler off

With `LOGPOND_SOAK_REQTRACE` and the runtime sampler off, b's in-seal client p99 was 76.3ms (bootstrap 73-80ms), against 64.7 and 73.8ms with them on, inside b's noise band, and its cumulative p99 66.5ms; a's was 79.1ms (75-85ms), inside its band. The instrumentation does not make the tail.

### GC (a, `GODEBUG=gctrace=1`)

The Go heap is small (about 10MB live, an 11MB goal), so the collector ran 3,032 times in 22 minutes, about 2.3 a second. The mean stop-the-world time was 3.0ms, but 142 cycles stopped the world for over 10ms and the longest for 197ms; those are pauses that a throttled period stretched, since a stop-the-world phase that starts as the quota runs out lasts until the next period. They add to the tail but are a consequence of the throttling, not a separate cause. (This run's in-seal p99 was 154.9ms, inside a's band; gctrace writes to stderr on every cycle.)

## What the runs show

On b, the host that reproduces #225, every variant that stops CFS bandwidth throttling during the seal brings the in-seal client p99 under the 50ms budget, and nothing else does:

| b, in the seal | Client p99 | Wait before Go reads, p99 | Throttled, median |
| --- | --- | --- | --- |
| Run 2 and repeat (`--cpus 1`) | 64.7 / 73.8ms | 48.7 / 34.8ms | 667 / 708ms/s |
| Trace off | 76.3ms | (no server trace) | 695ms/s |
| 8g memory (D4) | 71.1ms | 55.0ms | 593ms/s |
| loadgen on the same host | 39.8ms | 30.8ms | 543ms/s |
| 10ms CFS period | 41.3ms | 16.8ms | 648ms/s |
| No checkpoints during the seal (D1, 8g) | 30.1ms | 17.4ms | 251ms/s |
| One whole core by cpuset, no quota | 29.0ms | 8.7ms | 0 |
| `--cpus 2` | 28.9ms | 9.0ms | 0 |

The gap between loadgen and Logpond's histogram is time spent before Go reads the request: when the container's quota runs out, every thread in it stops until the next 100ms period, including the goroutines that would accept and read the next request, and the handler-only histogram never sees that wait. The seal and the open segment's background checkpoints together want about 1.3 CPUs (D1, `--cpus 2`), so under `--cpus 1` the quota runs out in nearly every period of the seal. Memory reclaim (D4), the instrumentation, and GC as a cause of its own are ruled out. a agrees in direction on every variant, but its network volume adds handler and pre-read stalls that are not throttling (they remain with no quota at all), so it is too noisy to set the bar.

## Decision

The user chose container guidance over a code change: `docs/configuration.md` ("CPU limits and ingest latency") recommends a whole core, two CPUs of quota or a 10ms quota period, with Dokku and Kubernetes equivalents, and troubleshooting has the symptom. The PRD's §8.1 target stays at the client and now names the container condition it holds under. `docs/soak-test.md` reads the soak's ingest p99 from loadgen only and records the container's CPU settings. Pacing the background checkpoints during a seal (D1 shows it would reach about 30ms on b, at the cost of a large WAL and `429`s after the seal unless paced) was not pursued. No validation run was needed: the variants above measured the recommended settings. The instrumentation stays as soak tooling.
