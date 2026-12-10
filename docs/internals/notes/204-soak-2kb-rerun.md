# #204 perf: no 429s at 2KB and 1,000/s during seals (first step: #170's soak after #161)

This is the ticket's first step only: #170's 2KB soak repeated on main after #161 (PR #182) bounded the open segments' checkpoint hold during seals, to see whether the refusals during seals remain. It changes no product code.

**Setup.** Main at 887b484, built as `logpond:soak` (`-tags soaksample`) by `scripts/soak-provision.sh --ref 887b484` on `logpond-2kb-a` and `logpond-2kb-b` (`s-2vcpu-4gb`, a 250GiB volume each), with `loadgen` from the same commit on `logpond-loadgen-a` sending to their private addresses, both droplets at the same time, as in #170. The same container as #170: `--memory 2g --cpus 1`, `GOMEMLIMIT=240MiB`, `LOGPOND_SOAK_SAMPLE=1s`, no config file (1h windows, `memory_limits.duckdb` 128MB, a 50MB ring buffer, no retention), data on the volume. One addition: `LOGPOND_LOG_LEVEL=debug`, whose only debug line on this path is `checkpointed segment` with its duration, to time the open segment's checkpoints during seals. `loadgen -rate 1000 -event-bytes 2048 -duration 3h15m -report-every 1m` with its default random filler ran from 05:17:02 to 08:32:02 UTC. The 05:00 window (from 05:17) is partial; 06:00 and 07:00 are full hours sealed beside 1,000 events/s. `scripts/soak-monitor.sh` sampled the host every 5s, `/metrics` was scraped every 15s, and `tcpdump` on the private interface recorded every ingest response that carried a body, so each `429`'s code and time could be read (#170 had no probe for the code). After loadgen stopped, Logpond was stopped with a 300s timeout and started again, and the stored events counted with `/api/query/histogram` over the run. RSS figures are from the 1s soak samples after the first 5 minutes; "peak" is the kernel high-water mark between samples. Seal windows run from the seal's start (its end minus its duration) to the `sealed segment` line.

## Results

| | a | b | #170 (a / b) |
| --- | --- | --- | --- |
| Accepted by loadgen (= `logpond_ingest_events_total`) | 11,608,200 | 11,684,700 | 16,490,350 / 16,484,350 |
| Stored, after a graceful restart | 11,608,200 | 11,684,700 | all |
| Refused requests, `429` (share of 233,999 requests) | 1,835 (0.78%) | 299 (0.13%) | 188 (0.06%) / 309 (0.09%) of 329,997 |
| Code of every refused request | `buffer_full` | `buffer_full` | `buffer_full` (inferred) |
| Accepted events/s over the run (loadgen) | 992 | 999 | about 1,000 |
| Ingest p50 / p95 / p99, loadgen | 3.9 / 19.5 / 43.4ms | 3.3 / 18.8 / 27.4ms | 3.5-3.8 / 12.5-26.3 / 24-47ms |
| RSS median / p95 / max, whole run | 365 / 455 / 534MiB | 344 / 428 / 506MiB | 375 / 445 / 545MiB; 365 / 440 / 547MiB |
| RSS outside seals, median / p95 / max (peak max) | 354 / 411 / 489MiB (493) | 338 / 389 / 439MiB (462) | 367 / 423 / 464MiB (485); 358 / 411 / 463MiB (467) |
| RSS during seals, median / p95 / max (peak max) | 411 / 482 / 534MiB (546) | 388 / 459 / 506MiB (529) | 415 / 485 / 545MiB (578); 411 / 476 / 547MiB (565) |
| Container CPU cores, median (mean) outside seals / median during seals | 0.32 (0.42) / 0.99 | 0.29 (0.37) / 0.99 | 0.33 (0.42) / 0.97; 0.30 (0.38) / 0.98 |
| Volume write MB/s with ingest running, median (mean) | 15.2 (25.0) | 16.0 (26.5) | 14.4 (23.1); 13.4 (22.8) |
| `logpond_ingest_inflight_bytes`, most | 0.2MiB | 0.2MiB | 0.2MiB |

Every accepted event was stored and none was dropped (`logpond_ingest_events_dropped_total` 0). The capture on a saw 1,836 `429` responses, one of them a TCP retransmission of another, so 1,835 as loadgen and Logpond counted; every one carried `buffer_full`, and in-flight request bytes never passed 0.2MiB of their 32MiB limit, so `ingest_busy` could not fire.

## The refusals, per seal

| Window | Seal time (a / b) | Refused (a / b) | When, minutes into the seal (a / b) | Events/s during the seal (a / b) | Ring buffer fill, most (a / b) |
| --- | --- | --- | --- | --- | --- |
| 05:00, from 05:17 | 841.9 / 732.4s | 599 / 37 | 0.3-13.4, in 11 bursts / 3.0-10.1, in 3 | 964 / 997 | 0.998 / 0.930 |
| 06:00 | 1,127.2 / 930.9s | 883 / 24 | 0.3-18.8, 626 of them from 2.2 to 7.1 / 2.2-6.3 | 961 / 999 | 0.998 / 0.981 |
| 07:00 | 1,006.1 / 938.7s | 354 / 238 | 0.4-16.2, in 7 bursts / 1.9-13.2, in 8 | 983 / 987 | 0.998 / 0.998 |

No request was refused outside a seal: between seals the ring buffer's fill had a median of 0.05 and never passed 0.49. All six seals refused requests, the partial ones included. #170's refused in three of its ten (the 00:00 seal on both droplets and the partial 02:00 on b), and its 03:00 full-hour seal beside ingest refused nothing on either droplet. So the refusals remain after #161, and on a they are 10 times #170's.

## Why: the open segment's checkpoints during a seal

The writer checkpoints the open segment inline, after it writes a flush to it (`Manager.insert`), so while a checkpoint runs nothing leaves the ring buffer. The ring buffer is 50MiB and counts each 2KB event's raw line and message, about 4MB a second, so it holds about 12s of ingest; a writer stall longer than that refuses requests until the writer catches up. During a seal, #161 has the open segment checkpoint once its WAL passes 32MB, under the 64MB seal memory limit instead of its own 122MiB. Timed from the `checkpointed segment` lines:

| | Checkpoints | Of 5s or more | Of 10s or more | Median / p95 / longest | Time in checkpoints (share of the seal) |
| --- | --- | --- | --- | --- | --- |
| a, outside seals | 1,716 | 101 | 0 | 0.81 / 5.1 / 6.6s | |
| a, 05:00 seal (partial) | 81 | 32 | 30 | 1.79 / 13.6 / 16.4s | 465s (55%) |
| a, 06:00 seal | 109 | 44 | 43 | 1.77 / 14.9 / 18.8s | 630s (56%) |
| a, 07:00 seal | 102 | 41 | 30 | 1.51 / 13.0 / 15.5s | 538s (54%) |
| b, outside seals | 1,798 | 27 | 1 | 0.69 / 4.4 / 10.8s | |
| b, 05:00 seal (partial) | 74 | 30 | 22 | 1.55 / 11.5 / 12.8s | 376s (51%) |
| b, 06:00 seal | 98 | 42 | 18 | 1.35 / 11.1 / 12.5s | 482s (52%) |
| b, 07:00 seal | 96 | 37 | 30 | 1.42 / 12.9 / 14.1s | 485s (52%) |

Outside seals a checkpoint took under a second at the median and never reached 10s on a. During every seal the open segment ran one long checkpoint of 10-19s every 20-30s, each followed by one or two of 1-3s, and the writer spent 51-56% of the seal checkpointing. The refusals line up with them exactly. Grouping the refused requests into bursts (no gap over 5s), every one of the 58 bursts on a and 17 on b started inside a checkpoint, 11.3-12.1s after it began, which is when the ring buffer holds 12s of events; the checkpoint went on for 11.6-18.8s, and the longer it ran past 12s the more requests the burst refused (1-45 for checkpoints of 11.6-13.9s, 49-146 for 14.1-18.8s). a, whose long checkpoints ran up to 15.5-18.8s per seal, refused 6 times as many requests as b, whose ran up to 12.5-14.1s. Flushes show the same thing (`logpond_segment_flush_duration_seconds`, which includes the checkpoint): outside seals they averaged 0.40-0.52s and 5-6% took over 2.5s; during the full-hour seals they averaged 1.18-1.46s, 12-16% took over 2.5s, and a 15s scrape interval held up to 25s of flush time.

What the long checkpoints are slow on, the CPU the seal holds (the container used 0.99 of its one core during every seal) or the 64MB limit evicting the open segment's cached blocks so the checkpoint reads them back, these runs do not separate. Before #161 the open segment held its checkpoints until the WAL passed 256MB, which at 2KB is about a minute of ingest, so #170's writer checkpointed less often during a seal but for longer each time; both stall the writer past the ring buffer's 12s.

**#161's hold, measured.** The open segment's un-checkpointed rows (`IN_MEMORY_TABLE` in `duckdb_memory()`) stayed at most 61MiB during every seal, against 118-140MiB in #170, and its `duckdb_memory()` total at most 80-116MiB. Full-hour seals peaked at 490-546MiB, against 534-578MiB in #170, the highest 32-36MiB lower (546 and 529MiB against 578 and 565MiB), and outside-seal memory was 13-20MiB lower at the median. Seals took longer: 931-1,127s for a full hour beside ingest, against 756-1,005s, in line with #161's 5-8% from the checkpoints that now run during a seal, on top of the run-to-run spread. a's 06:00 seal, at 1,127s, is over §8.6.2's 2KB seal budget of the estimate plus 25% (1,068s), though within its 30 minutes; #170's slowest was 1,005s.

## Disk

An active segment was 10.2-10.3GiB at the end of its full hour (10.2-10.4GiB in #170), the seal spill at most 18.5-18.6GiB (19.0-20.1GiB), and a full hour sealed to 4.87-4.89GB (4.87-4.92GB). Disk figures match #170's; `docs/soak-test.md`'s retention guidance stands.

## Budgets

| Budget | Result | Verdict |
| --- | --- | --- |
| Every accepted event stored | 11,608,200 and 11,684,700 of the same | Within |
| 1,000 events/s accepted, no 429s | 1,835 and 299 requests refused with `buffer_full`, in every seal | Over, by more than in #170 |
| 2KB memory: median < 448MiB, p95 < 512MiB outside seals | 338-354 / 389-411MiB | Within |
| 2KB memory: < 720MiB at any moment | peaks 529-546MiB | Within |
| Seal at 2KB (§8.6.2): within 30 minutes and the estimate plus 25% (1,068s) | 931-1,127s; a's 06:00 seal 1,127s | Within 30 minutes; a's 06:00 seal over the estimate plus 25% |
| Ingest p99 < 50ms, loadgen | 27-43ms | Within |

## Next step (a recommendation)

These runs predate #192 (PR #206), which merged while they ran. With the default config it derives the same limits as before (its default expected load is 1KB at 1,000/s), but with `expected_load.event_size: 2KB` it keeps the 50MiB ring buffer, halves the active row group to 8,192 rows and raises the seal limit to 67MB. The row group is what a checkpoint rewrites, so the next runs should be on main with #192, with and without `expected_load.event_size: 2KB`, and the 2KB setting may already shorten the checkpoints.

The refusals come from the writer stalling on the open segment's checkpoints during a seal, not from the ring buffer's size: each long checkpoint stops the writer for 10-19s and they repeat every 20-30s for the whole seal. A larger ring buffer would have to hold about 19s of ingest (about 80MiB at 2KB and 1,000/s, more with headroom) to cover a's longest one, and would grow with any slower checkpoint. Two runs with the soak build's overrides on this setup would show which part of #161's hold makes them slow: `LOGPOND_SOAK_HOLD_MEMORY=off` (32MB threshold, the open segment keeps its own limit), and `LOGPOND_SOAK_HOLD_THRESHOLD=256MB` with `LOGPOND_SOAK_HOLD_MEMORY=off` (the hold before #161). #170's runs, with the hold before #161, refused requests too, so the second is a reference rather than a fix. If the first does not remove the stalls, the fix is the issue's other option, a writer that does not wait on the checkpoint, for example by checkpointing the open segment off the flush path; a ring buffer sized to cover the longest stall is the fallback.
