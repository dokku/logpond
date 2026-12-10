# #170 test: soak 2KB events against the standard budgets

**Setup.** Main at 5063143, built as `logpond:soak` (`-tags soaksample`) by `scripts/soak-provision.sh --ref origin/main` on `logpond-2kb-a` and `logpond-2kb-b` (`s-2vcpu-4gb`, a 250GiB volume each), with `loadgen` from the same commit on `logpond-loadgen-a` sending to their private addresses. Both ran at the same time as two runs of the same soak, for run-to-run noise. The standard soak container: `--memory 2g --cpus 1`, `GOMEMLIMIT=240MiB`, `LOGPOND_SOAK_SAMPLE=1s`, no config file (default config: 1h windows, `memory_limits.duckdb` 128MB, no retention), data on the volume. `loadgen -rate 1000 -event-bytes 2048` with its default random-word filler ran twice: from 23:35:35 to 02:00:35 UTC, then from 02:14:43 to 04:24:43. The first run stopped just before the 01:00 window sealed, so that seal ran with no ingest; the second run was added so that a second full hour, 03:00, sealed under load. The 00:00 and 03:00 windows are full hours sealed beside 1,000 events/s; 01:00 is a full hour sealed alone; 23:00 (from 23:35) and 02:00 (from 02:14) are partial. `scripts/soak-monitor.sh` sampled the host every 5s and `/metrics` was scraped every minute. After loadgen stopped, Logpond was restarted gracefully and the stored events counted with `/api/query/histogram` (exact, no cap) over the whole run. RSS figures are from the 1s soak samples after the first 5 minutes. "Peak" is the kernel high-water mark between samples. Seal windows run from the seal's start (its end minus its duration) to the `sealed segment` line. These runs predate #161 (PR #182), which bounds the open segments' checkpoint hold during a seal at 32MB of WAL and a 64MB limit; here the hold was still #116's 256MB, so seal-time memory, and possibly the refusals during seals, may differ on current main.

There was no probe for `429` codes. Every refused request is `buffer_full`: `logpond_ingest_inflight_bytes` never went above 0.2MiB against the 32MiB in-flight limit, so `ingest_busy` could not have fired, and the ring buffer's fill reached 1.0 at each refusal.

## Results

| | a | b |
| --- | --- | --- |
| Accepted by loadgen (and counted by `logpond_ingest_events_total`) | 16,490,350 | 16,484,350 |
| Stored, after a graceful restart | 16,490,350 | 16,484,350 |
| Refused requests, `429 buffer_full` (share of 329,997 requests) | 188 (0.06%), all during the 00:00 seal | 309 (0.09%), during the 00:00 and 02:00 seals |
| Accepted events/s, outside / during seals | 1,006 / 1,003 | 1,005 / 999 |
| Ingest p99, Logpond's histogram | about 23ms | about 17ms |
| Ingest p50 / p95 / p99, loadgen, run 1 and run 2 | 3.8 / 26.3 / 42.5ms; 3.6 / 14.9 / 25.7ms | 3.5 / 12.5 / 24.3ms; 3.5 / 14.1 / 46.7ms |
| RSS median / p95 / max, whole run | 375 / 445 / 545MiB | 365 / 440 / 547MiB |
| RSS outside seals, median / p95 / max (peak max) | 367 / 423 / 464MiB (485) | 358 / 411 / 463MiB (467) |
| RSS during seals, median / p95 / max (peak max) | 415 / 485 / 545MiB (578) | 411 / 476 / 547MiB (565) |
| Container CPU cores, median (mean) outside seals / during seals | 0.33 (0.42) / 0.97 | 0.30 (0.38) / 0.98 |
| Volume write MB/s with ingest running, median (mean) | 14.4 (23.1) | 13.4 (22.8) |

Every accepted event was stored and none was dropped (`logpond_ingest_events_dropped_total` 0). loadgen counted one request on a as an error in each run, the request cut off when its duration ended; `logpond_ingest_events_total` matches the accepted count exactly, so neither was accepted.

**The refusals.** Logpond took 1,000 events a second between seals at about a third of a core, but during a seal the seal takes the core, flushes stall (259 of a's first 5,161 flushes took over 2.5s), and the 50MiB ring buffer, about 12s of 2KB events counted twice, filled to 1.0 for a few seconds at a time. The refusals came in bursts between 1 and 16 minutes into a seal: on a, 188 requests between 01:03 and 01:17, in the 00:00 seal; on b, 132 between 01:02 and 01:05, in the same seal, and 177 at 03:02-03:03, in the 02:00 seal. The 03:00 seal refused nothing on either droplet. So 2KB at 1,000/s misses the hard "no 429s" budget, by 9,400 and 15,450 events of 16.5M.

## Seals

| Window | Rows (a / b) | Ingest during the seal | Seal time (a / b) | Peak RSS (a / b) | Sealed Parquet (a / b) |
| --- | --- | --- | --- | --- | --- |
| 23:00, from 23:35 | 1,461,900 / 1,461,950 | 1,000/s | 358.0 / 293.5s | 485 / 467MiB | 2.00 / 1.99GB |
| 00:00 | 3,599,950 / 3,599,950 | 1,000/s | 1,004.6 / 785.3s | 571 / 534MiB | 4.92 / 4.90GB |
| 01:00 | 3,590,600 / 3,593,400 | none | 757.0 / 623.8s | 401 / 407MiB | 4.91 / 4.89GB |
| 02:00, from 02:14 | 2,754,600 / 2,754,550 | 1,000/s | 602.6 / 593.4s | 551 / 552MiB | 3.76 / 3.74GB |
| 03:00 | 3,599,950 / 3,591,150 | 1,000/s | 775.0 / 756.3s | 578 / 565MiB | 4.91 / 4.87GB |

No seal failed or fell back to the configured memory limit: every seal finished at the 64MB seal limit on its first attempt. A full hour beside 1,000 events/s sealed in 756-1,005s (12.6-16.8 minutes), and alone in 624-757s. Of a full hour under load, the sizing scan took 57-76s, the sort into the temporary table 242-352s, the Parquet copy 425-535s and hashing the file 26-35s. 1KB events took 84s on #145's host and 405-425s with random filler on the 1KB droplets (#161), so per row the 2KB seal costs about twice the 1KB one, in line with its bytes.

**Seal memory.** The seals that ran beside ingest peaked at 534-578MiB, 110-170MiB above the outside-seal p95, while the 01:00 seal, with no ingest, peaked at 401-407MiB. Most of the extra is the open segment holding its checkpoints for the whole seal (#116's hold): `duckdb_memory()` for the open segments rose to 118-140MiB (`IN_MEMORY_TABLE`) during the seals beside ingest. #161 caps that hold, which should lower these peaks.

**Where the steady memory goes.** Outside seals, after the first 5 minutes, resident memory had a median of 358-367MiB: 306-316MiB anonymous and 51MiB file-backed. `duckdb_memory()` for the open segments accounts for 102MiB (63MiB at 1KB in #145) and Go's memory not yet returned (`go_sys` less `go_heap_released`, the 14MiB heap included) for 27-28MiB, which leaves about 224-236MiB that neither accounts for. Memory rose through the first hour (outside-seal medians of 257-263MiB in the 23:00 hour, 318-322MiB in the 00:00 hour) and then held at 359-385MiB per hour through 04:00, with a trend of about +22MiB an hour over the whole run. It did not fall when ingest stopped between 02:00 and 02:14, which is inside the 02:00 hour's figures. Four hours are not enough to rule out a slow rise; a 7-day run should check it.

## Disk

| | 2KB, measured | 1KB (#145, fixed filler) | 4KB at 1,000/s (#171, scaled) |
| --- | --- | --- | --- |
| Active segment at the end of its hour | 10.2-10.4GiB, 10.9-11.2GB (about 3.1KB an event) | 3.25GB | about 24GiB |
| Seal spill (`.tmp`), most | 19.0-20.1GiB | about 1GB | about 37GiB |
| Sealed per full hour | 4.87-4.92GB (about 1,360 bytes an event) | 120MB | about 10.1GB |
| Sealed per day | about 118GB (110GiB) | 2.9GB | about 242GB |
| Data directory, most, other than sealed segments | about 36.8GiB | about 4.4GB | about 75GiB |

The most the data directory held other than sealed segments was 36.7-36.8GiB, near the end of a full-hour seal beside ingest: the closed hour (about 10.4GiB), its spill (19-20GiB), the next hour's active file and the Parquet file being written. Random filler compresses to 66-67% of the line in Parquet.

**`max_size` for a 7-day 2KB run on the 250GiB volume.** The volume has about 233GiB usable. Seven days of sealed 2KB events would be about 770GiB, so the volume holds under two days. Leaving about 37GiB for the active, closed and spilling segments, about 5GiB for the hour that seals between two retention passes (every 5 minutes) and about 15GiB of margin gives `retention.max_size: 175GB` (Logpond's `GB` is 2^30 bytes). That keeps about 38 hours of sealed 2KB events. With `max_age` at 24h, as the soak playbook asks, `max_age` triggers first and the data directory peaks at about 110GiB sealed plus 37GiB, about 147GiB; `max_size` is the safety net. Without `max_age`, retention deletes, or archives and deletes, by size from about the second day.

## Budgets

| Budget | 2KB result | Verdict |
| --- | --- | --- |
| Every accepted event stored | 16,490,350 and 16,484,350 of the same | Within |
| 1,000 events/s accepted, no 429s | 1,000/s outside seals, but 188 and 309 requests refused with `buffer_full` during seals | Over |
| Ingest p99 < 50ms | Logpond 17-23ms; loadgen 24-47ms | Within |
| Resident memory < 256MB | median 365-375, peak 565-578MiB | Over |
| Proposed 2KB memory budget (below) | outside seals median 358-367, p95 411-423MiB; peak 565-578MiB | Within |
| Seal: §8.1's < 30s p95 | 756-1,005s for a full hour beside ingest | Over |
| Seal: §8.6's budget at 2KB (a full window within 30 minutes beside ingest, and within the estimate plus 25%) | 12.6-16.8 minutes; estimate 854s, plus 25% 1,068s | Within |
| CPU < 10% steady, < 50% during a seal | median 0.30-0.33 and 0.97-0.98 cores | Over |
| Disk writes < 5MB/s | 13.4-14.4MB/s median | Over |

The seal is within the budget §8.6 sets for sizes §8.1 never covered: §8.6.2's seal budget is a full window within 30 minutes with ingest at the target rate throughout, and for a size with no standing budget, the estimate plus 25%. That makes the 2KB seal duration acceptable. The CPU and disk-write budgets are §8.1's 1KB figures, which §8.6 predicts 1KB misses too; at 2KB they are the model's estimates, below.

**Proposed memory budget for 2KB events.** The user accepted a higher memory budget for 2KB events while keeping 1,000 events/s accepted with no 429s as a hard budget. From these runs, with about 25% headroom: resident memory outside seals at a median under 448MiB (measured 358-367, 22-25% headroom) and a p95 under 512MiB (411-423, 21-25%), and under 720MiB at any moment, seals included (peaks 565-578MiB, 25-27%). This fits the 2GB container and leaves `GOMEMLIMIT` at 240MiB, since the Go heap stayed under 128MiB. The steady-state memory is within it, so it needs no ticket of its own. Seal peaks should fall once #161's bounded hold is measured at 2KB; the budget is sized on the runs before it.

## Against the scaling model (§8.6)

The 2KB rows of §8.6 were estimated from 1KB and 4KB. Following `docs/soak-test.md`'s "Reading a soak against the scaling model", at 2,048 bytes and 1,000/s (`B` = 2.05MB/s, `u_i` = 0.41, `W_s` = 504 CPU-seconds with random filler):

| Budget | Model | Measured | Off by |
| --- | --- | --- | --- |
| Ingest cores, outside seals | 0.41 | 0.30-0.33 median, 0.38-0.42 mean | median 20-27% under |
| Seal of a full hour beside ingest | 14-21 min; 854s from the rows | 756-1,005s | -11 to +18% |
| RSS median outside seals | 222MiB | 358-367MiB | 61-65% over |
| RSS p95 outside seals | about 255MiB (1.15 × median) | 411-423MiB | 61-66% over |
| Seal peak | 367MiB | 565-578MiB | 54-57% over |
| Ingest p99, loadgen | 34ms | 24-47ms (two runs of four at 43-47ms, both with seal refusals) | up to 37% over |
| Disk writes, median | 7.9x, 16MB/s | 6.5-7.0x, 13.4-14.4MB/s (mean 11x, 23MB/s) | 11-18% under |
| Active per hour | 12GB (`α` 1.6) | 10.9-11.2GB (`α` 1.5) | 7-9% under |
| Seal spill, most | 24GB | 20.4-21.5GB | 10-15% under |
| Sealed per hour | 4.8GB (`ψ` 0.65 × S) | 4.87-4.92GB (`ψ` 0.66) | 1-3% over |
| Data directory besides sealed, most | 41GB | 39.5GB | 4% under |

Disk, seal time and CPU agree with the model. With the measured mean, `c_e` is about 0.02-0.06ms, at the low end of §8.6.2's 0.055-0.24ms range, so 2KB at 1,000/s does fit one CPU on CPU alone. Memory is far over: of the 358-367MiB median, `D` (the open segments' `duckdb_memory()`) is 102MiB against the model's 67, `G` (Go's `Sys` less what it released, heap included) 27-28MiB against 42, and `N`, the rest, 224-236MiB against `43 + 34 × B` = 113MiB. #171 found `N` at about 200MiB at 4KB; `N` is about the same at 2KB and 4KB, so it does not scale with `B` the way the line through the 1KB and 4KB points assumes. The seal peak's excess is mostly #116's hold, which #161 changes. The loadgen p99 is within 25% except in the runs whose seals refused requests. And the row's "fits" assumes ingest keeps the target rate during a seal at `u_i` 0.41, which §8.6.2 marks as assumed: it nearly does, at 999-1,003 events/s averaged over the seals, but the writer's stalls during the seal fill the ring buffer and refuse requests. §8.6.3's derived ring buffer at 2KB and 1,000/s is the same 50MiB, so #192 alone does not remove the refusals.

## Suggested follow-ups (not filed)

- No `429`s at 2KB and 1,000 events/s during seals: flushes stall while a seal takes the core and the 50MiB ring buffer fills, refusing 0.06-0.09% of requests with `buffer_full` in the first minutes of most full-hour seals. This misses the hard budget; #161's bounded hold, a larger ring buffer, or a writer that does not stall behind the seal could each be the fix, and the first step is to repeat this soak on main after #161.
- The §8.6 memory model under-predicts 2KB by 55-65%: `N` measured 224-236MiB against 113MiB, close to #171's 4KB figure, and `D` 102MiB against 67. Refit `N` (and the 0.55 × `L_open` share for `D`) with the 2KB and 4KB points, or find what the 220-240MiB outside DuckDB's and Go's accounting is (it grew through the first hour and did not fall when ingest stopped).
