# #204 perf: no 429s at 2KB and 1,000/s during seals (validation soak)

The soak after #204's two-file segments (PR #215), which take the open segment's checkpoints off the writer's path. It repeats [204-soak-2kb-rerun.md](204-soak-2kb-rerun.md) (PR #213), the measurement before the change. It changes no product code.

**Setup.** Main at 79e2f74, the merge of PR #215, built as `logpond:soak` (`-tags soaksample`) by `scripts/soak-provision.sh --ref 79e2f74` on `logpond-2kb-a` and `logpond-2kb-b`, with `loadgen` from the same commit on `logpond-loadgen-a` sending to their private addresses, both droplets at the same time. The container, config and probes are #213's: `--memory 2g --cpus 1`, `GOMEMLIMIT=240MiB`, `LOGPOND_SOAK_SAMPLE=1s`, `LOGPOND_LOG_LEVEL=debug`, no config file, data on the volume, `scripts/soak-monitor.sh` every 5s, a `/metrics` scrape every 15s, and `tcpdump` recording every ingest response with a body. `loadgen -rate 1000 -event-bytes 2048 -duration 3h15m -report-every 1m` with its default random filler ran from 19:17:00 to 22:32:00 UTC. The 19:00 window (from 19:17) is partial; 20:00 and 21:00 are full hours sealed beside 1,000 events/s. After loadgen stopped, Logpond was stopped with `docker stop -t 60` and started again, and the stored events counted with `/api/query/histogram`. RSS figures are from the 1s soak samples after 19:22; "peak" is the kernel high-water mark between samples. Seal windows run from the seal's start to the `sealed segment` line.

The soak ran on 79e2f74 throughout. Main moved to 170afcf with #219 (#144) while it ran; its code predates #219's fix for the checkpointer spinning on a frozen or broken segment, and its free-space reserve and `429 disk_full`.

## Criteria

| Criterion | a | b | Result |
| --- | --- | --- | --- |
| No `429` of any code, both full-hour seals included | 0 | 0 | passed |
| Every accepted event stored, after a graceful restart | 11,699,900 of 11,699,900 | 11,699,950 of 11,699,950 | passed |
| `logpond_segment_checkpoint_waits_total` | 0 | 0 | passed |
| `logpond_segment_checkpoint_over_cap_writes_total` | 0 | 0 | passed |
| Checkpoint errors (`logpond_segment_checkpoint_duration_seconds_count{result="error"}`) | 0 | 0 | passed |
| Reopen log lines | 0 | 0 | passed |
| RSS outside seals, median / p95 (budget 448 / 512MiB) | 346 / 401MiB | 342 / 402MiB | passed |
| RSS peak, any time (budget 720MiB) | 462MiB | 466MiB | passed |
| Open segment's spill (§8.6: about 190MB during a seal) | 111MiB outside seals | 109MiB outside seals | outside seals passed; during seals not measured separately (below) |
| `docker stop -t 60` | 0.89s, exit 0 | 4.34s, exit 0 | passed |

Logpond's and loadgen's counts agree: 233,998 and 233,999 requests answered `202` (`logpond_ingest_request_duration_seconds_count{code="202"}`), 50 events each, and `logpond_ingest_events_dropped_total` stayed 0. On b loadgen counted one request as an error, with no response; it was neither accepted nor refused, and its events are not in the counts above. No log line was a warning or an error besides the startup notice that sign-in is off, and no `held_read` warning appeared (`logpond_segment_held_read_waits_total` 0 on both).

**The spill during seals.** The monitor sums every `segments/active/*.tmp`, which during a seal holds the sealing segment's sort spill as well as the open segment's, so the open segment's share was not measured. What bounds it was: the WAL at the start of a checkpoint was at most 84.5MiB on a and 84.7MiB on b (median 34.6-34.8MiB during seals), under the 128MB cap during a seal, and no write went past the cap. §8.6's 190MB is twice the cap minus the 64MB limit, so the spill stayed under it if it was bounded as §8.6 says. The total spill during seals was at most 18.9GiB on a and 18.1GiB on b, under the 20-21.5GB of #170 and #213.

## Results

| | a | b | #213 (a / b) |
| --- | --- | --- | --- |
| Accepted by loadgen | 11,699,900 | 11,699,950 | 11,608,200 / 11,684,700 |
| Refused requests, `429` | 0 | 0 | 1,835 / 299, all `buffer_full` |
| Ingest p50 / p95 / p99, loadgen | 3.5 / 44.1 / 57.1ms | 3.3 / 49.9 / 57.7ms | 3.9 / 19.5 / 43.4ms; 3.3 / 18.8 / 27.4ms |
| Ingest p99, Logpond's histogram | 25-50ms bucket (98.9% under 25ms) | 25-50ms bucket (98.7% under 25ms) | not recorded |
| RSS median / p95 / max, whole run | 352 / 409 / 452MiB | 349 / 412 / 456MiB | 365 / 455 / 534MiB; 344 / 428 / 506MiB |
| RSS outside seals, median / p95 / max (peak) | 346 / 401 / 445MiB (453) | 342 / 402 / 442MiB (450) | 354 / 411 / 489MiB (493); 338 / 389 / 439MiB (462) |
| RSS during seals, median / p95 / max (peak) | 370 / 421 / 452MiB (462) | 370 / 426 / 456MiB (466) | 411 / 482 / 534MiB (546); 388 / 459 / 506MiB (529) |
| Container CPU cores, median (mean) outside seals / median during seals | 0.32 (0.43) / 0.99 | 0.33 (0.44) / 0.99 | 0.32 (0.42) / 0.99; 0.29 (0.37) / 0.99 |
| Volume write MB/s with ingest running, median (mean) | 13.2 (25.4) | 16.9 (27.4) | 15.2 (25.0); 16.0 (26.5) |
| Ring buffer fill, most | 0.114 | 0.089 | 0.998 / 0.998 |

The ring buffer never passed 0.12 of its 50MiB, against 0.93-0.998 in every seal of #213. On a, loadgen's p95 and p99 rose after the first seal began, from about 18 / 50-53ms in its first hour to about 43-44 / 53-59ms, and stayed there between seals. Its final p99, 57.1-57.7ms, is over the 50ms ingest budget, where #213's was 27-43ms; Logpond's own request histogram puts p99 just over 25ms. This is recorded, not explained; it was not one of this soak's criteria.

## Seals

| Window | Seal time (a / b) | Rows (a / b) | Parquet (a / b) | Active file before the seal (a / b) |
| --- | --- | --- | --- | --- |
| 19:00, from 19:17 | 768.7 / 784.7s | 2,579,700 / 2,579,700 | 3.48 / 3.50GB | 8.10 / 8.06GiB |
| 20:00 | 1,091.1 / 1,075.8s | 3,599,950 / 3,600,000 | 4.85 / 4.89GB | 10.81 / 10.96GiB |
| 21:00 | 1,027.3 / 1,018.9s | 3,600,000 / 3,600,000 | 4.85 / 4.89GB | 10.87 / 10.97GiB |

Every seal passed at the 64MB seal limit with no retry. The full hours sealed in 1,019-1,091s beside ingest, against #213's 931-1,127s, within 30 minutes; two of the four (20:00 on both) are over the scaling model's estimate (854s) plus 25%, 1,068s. The export's sort and copy took most of each seal, as before.

## Checkpoints

Every checkpoint ran on the background checkpointer, 2,019 on a and 2,025 on b, split evenly between the two files of each segment, and none failed.

| | Checkpoints (a / b) | Median / p95 / longest (a) | Median / p95 / longest (b) | Time in checkpoints, share of the seal (a / b) |
| --- | --- | --- | --- | --- |
| Outside seals | 1,696 / 1,708 | 0.79 / 5.6 / 10.1s | 0.75 / 5.0 / 11.4s | - |
| 19:00 seal | 70 / 70 | 2.23 / 18.5 / 19.9s | 2.45 / 19.2 / 21.7s | 61% / 60% |
| 20:00 seal | 99 / 95 | 2.45 / 17.5 / 21.4s | 2.27 / 17.3 / 20.3s | 59% / 58% |
| 21:00 seal | 96 / 93 | 2.12 / 17.1 / 19.7s | 1.96 / 16.6 / 19.0s | 59% / 57% |

The checkpoints during seals took as long as #213's, up to about 20s, longer than the 12s of 2KB events the ring buffer holds; the writer no longer waited on any of them. Flushes during seals averaged 0.28-0.32s against 0.11-0.13s between them, and the longest flush time in a 15s scrape was 8.9s.

**Held reads.** No read held a segment's old database past 30s (`logpond_segment_held_read_waits_total` 0), and no reopen happened, so no reopen waited on a read.

## Disk

An hour's active segment was 10.8-11.0GiB when its seal started, and the files of the open and the sealing segment together reached 14.0GiB during the seals. Sealed segments took about 1,350 bytes an event, 4.85-4.89GB an hour. All within §8.6's 2KB row.

## Restart

`docker stop -t 60` returned in 0.89s on a and 4.34s on b, exit code 0, not killed for memory, with the open segment of about 1.9M rows from 22:00. Logpond was ready again in 1.98s and 1.75s, and `/api/query/histogram` counted every accepted event, with three sealed and one active segment.
