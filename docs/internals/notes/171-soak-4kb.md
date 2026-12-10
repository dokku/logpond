# #171 test: soak 4KB events against the standard budgets

**Setup.** Main at 5063143, built as `logpond:soak` (`-tags soaksample`) by `scripts/soak-provision.sh --ref origin/main` on `logpond-4kb-a` and `logpond-4kb-b` (`s-2vcpu-4gb`, a 250GiB volume each), with `loadgen` from the same commit on `logpond-loadgen-b` sending to their private addresses. Both ran at the same time as two runs of the same soak, for run-to-run noise. The standard soak container: `--memory 2g --cpus 1`, `GOMEMLIMIT=240MiB`, `LOGPOND_SOAK_SAMPLE=1s`, no config file (default config: 1h windows, `memory_limits.duckdb` 128MB, no retention), data on the volume. `loadgen -rate 1000 -event-bytes 4096 -duration 3h20m` with its default random-word filler, from 23:36 to 02:56 UTC, so the 00:00 and 01:00 windows are full hours and both sealed under load. `scripts/soak-monitor.sh` sampled the host every 5s. Because loadgen counts 429s without their code, a probe on the load generator sent one 50-event 4KB request every 10s and recorded the status and `error.code`; its accepted events are counted with loadgen's. After loadgen stopped, Logpond was restarted gracefully and the stored events counted with `/api/query/histogram` (exact, no cap) over the whole run. RSS figures are from the 1s soak samples after the first 5 minutes. "Peak" is the kernel high-water mark between samples. Seal windows run from the seal's start (its end minus its duration) to the `sealed segment` line.

## Results

| | a | b |
| --- | --- | --- |
| Accepted (loadgen + probe) | 9,764,550 + 48,900 | 9,930,000 + 51,000 |
| Stored, before and after a graceful restart | 9,813,450 | 9,981,000 |
| Accepted events/s, whole run / outside seals / during seals | 814 / 885 / 679 | 828 / 903 / 690 |
| 429 requests (share of 239,993) | 44,702 (18.6%) | 41,392 (17.2%) |
| Probe 429s | 224 of 1,202, all `buffer_full` | 183 of 1,203, all `buffer_full` |
| Ingest latency p50 / p95 / p99 | 7.8 / 47.7 / 69.8ms | 5.5 / 26.6 / 70.9ms |
| RSS median / p95 / max | 480 / 667 / 775MiB | 463 / 643 / 756MiB |
| RSS outside seals, median / p95 / max (peak max) | 424 / 565 / 666MiB (677) | 406 / 540 / 617MiB (641) |
| RSS during seals, median / p95 / max (peak max) | 568 / 720 / 775MiB (785) | 549 / 699 / 756MiB (767) |
| Container CPU cores, median outside / during seals | 0.71 / 0.99 | 0.68 / 0.98 |
| Volume write MB/s, median (p95) | 55.7 (111) | 57.3 (111) |

Every accepted event was stored, in both runs, and nothing was dropped; b's loadgen counted one request as an error, so it was not among the accepted. The 429s are all `buffer_full`: the ring buffer sat near empty (median fill 0.15) and filled to 0.99 in stalls, and `ingest_busy` never appeared. Even outside the seals Logpond took 885-903 events a second at 0.7 of a core, so the writer is not short of CPU between seals. It is the volume: 56MB/s written for 4MB/s of events, 14 times over, with the stalls the 32KB soak (#138) traced to checkpoints rewriting row groups. During the 30-minute seals the seal takes the core and ingest drops to about 680-690 a second.

## Seals

| Window | Rows (a / b) | Seal time (a / b) | Peak RSS (a / b) | Sealed Parquet (a / b) |
| --- | --- | --- | --- | --- |
| 23:00, from 23:36 | 1,321,150 / 1,303,650 | 770.6 / 1,002.6s | 666 / 664MiB | 3.70 / 3.63GB |
| 00:00 | 2,979,050 / 3,021,950 | 1,841.5 / 1,824.8s | 767 / 747MiB | 8.34 / 8.42GB |
| 01:00 | 2,864,050 / 2,917,150 | 1,837.9 / 1,694.2s | 785 / 767MiB | 8.02 / 8.13GB |

**Every seal ran out of memory at the 64MB seal limit.** Each first attempt failed with `failed to allocate data of size 8.0 MiB (54.4-55.5 MiB/61.0 MiB used)` 1-11s into the sort, after the sizing scan, so 53-79s (partial window) and 126-205s (full hours) went to an attempt that was thrown away. The retry at the configured 128MB succeeded every time. Of a full hour's retry, the sizing scan took 117-138s, the sort into the temporary table 501-566s, the Parquet copy 863-986s and hashing the file 58-76s. A full hour took 28-31 minutes against the 30s target. 1KB events took 84s on #145's host and 191-239s on the 1KB droplets (#129), so per row the 4KB seal is about ten times slower for four times the bytes.

**Seal memory.** During the seals `duckdb_memory()` for the open segments sat at its 114MiB median (the new segment holding its checkpoints, #116's hold at 256MB of WAL), and resident memory rose by about 150MiB over the outside-seal median. #161 (PR #182), stacked below this one, replaces that hold with a 32MB threshold and a 64MB limit on the open segments during a seal. These runs predate it, so seal-time memory, and possibly ingest during seals, may differ once it merges. The full-hour seal peaks were 747-785MiB. The 01:00 seal peaked 18-20MiB above the 00:00 seal on both droplets. Two hours are not enough to tell whether that is a trend.

**Where the steady memory goes.** Between seals (00:40-00:58) resident memory was 407-440MiB: 361-387MiB anonymous and 47-53MiB file-backed. `duckdb_memory()` accounts for 62-72MiB of the anonymous part and the Go heap for 40-54MiB, plus about 100MiB of Go runtime memory not yet returned (`go_sys` less `go_heap_released`), which leaves about 150-200MiB that neither accounts for. #145's 1KB soak had a median of 163MiB.

## Disk

| | 4KB, measured (about 820/s) | 4KB at 1,000/s (scaled) | 1KB (#145, fixed filler) |
| --- | --- | --- | --- |
| Active segment at the end of its hour | 19.8-20.1GiB (about 7.1KB an event) | about 24GiB | 3.25GB |
| Seal spill (`.tmp`), most | 29.2-30.8GiB | about 37GiB | about 1GB |
| Sealed per hour | 8.0-8.4GB (about 2,800 bytes an event) | about 10.1GB (9.4GiB) | 120MB |
| Sealed per day | | about 242GB (225GiB) | 2.9GB |
| Data directory, most, other than sealed segments | about 60-62GiB | about 75GiB | about 4.4GB |

The most the data directory held other than sealed segments was about 60-62GiB, at 02:28-02:31, with the closed hour sealing (about 20GiB), its spill (27-31GiB), the next hour's active file and the Parquet file being written. Random filler compresses to 68% of the line in Parquet, so the 1KB soak's sealed figures, made with one repeated filler, are no guide for real messages.

**`max_size` for a 7-day 4KB run on the 250GiB volume.** The volume has about 232GiB usable. Leaving about 75GiB for the active, closed and spilling segments at 1,000/s, plus about 15GiB of margin, gives `retention.max_size: 140GB` (Logpond's `GB` is 2^30 bytes). That keeps about 15 hours of sealed 4KB events, so a 7-day run deletes, or archives and deletes, by size from the first day on, and a `max_age` of 24h never triggers first. Keeping seven days locally would take about 1.5TiB of sealed segments.

## Budgets

| Budget | 4KB result | Verdict |
| --- | --- | --- |
| 1,000 events/s accepted, no 429s | 814-828/s, 17-19% of requests `buffer_full` | Over |
| Ingest p99 < 50ms | 70-71ms | Over |
| Resident memory < 256MB | median 463-480, peak 767-785MiB | Over |
| Proposed 4KB memory budget (below) | outside seals median 406-424, p95 540-565MiB; peak 767-785MiB | Within |
| Seal < 30s p95 for an hour | 1,694-1,842s | Over |
| CPU < 10% steady, < 50% during a seal | 0.68-0.71 and 0.98-0.99 cores | Over |
| Disk writes < 5MB/s | 56-57MB/s median | Over |
| Every accepted event stored | 9,813,450 and 9,981,000 of the same | Within |

**Proposed memory budget for 4KB events.** The user accepted a higher memory budget for 4KB events while keeping 1,000 events/s accepted with no 429s as a hard budget. From these runs, with headroom: resident memory outside seals at a median under 512MiB (measured 406-424, about 20% headroom) and a p95 under 640MiB (540-565, 13-18%), and under 1GiB at any moment, seals included (peaks 767-785MiB, about 30%). This fits the 2GB container and leaves `GOMEMLIMIT` at 240MiB, since the Go heap stayed under 182MiB. The steady-state memory is within it, so it needs no ticket of its own. The seal peaks grew from the 00:00 to the 01:00 hour, so a 7-day run should confirm the 1GiB peak.

## Suggested follow-ups (not filed)

- Seal 4KB events within the 64MB seal limit: every seal ran out of memory in the sort at 64MB and was redone at 128MB, wasting 2-3.5 minutes per full hour.
- Sustain 1,000 4KB events/s on one core with no 429s: the writer takes 885-903/s between seals with 14x write amplification and about 680/s during them, refusing 17-19% of requests with `buffer_full`.
- Seal time at 4KB: 28-31 minutes per hour, mostly the sort and the Parquet copy, which also holds ingest down for half of every hour, so it may belong with the throughput fix.
