# #193 Check the scaling model with soaks per size and rate

## What was run

#193 asked for soaks at each event size and rate the PRD's scaling model (§8.6) covers, compared budget by budget with the model. It also folded in the checkpoint-threshold sweep from #134, and the measurements the user asked for before filing anything on the first 1KB soak's standing budgets (2026-12-09).

Every run used main at b45abb3, built on the droplet as `logpond:g193-b45abb3` with `-tags soaksample` (`LOGPOND_SOAK_SAMPLE=1s`), with `expected_load` set to the run's size and rate, sign-in off and data on the droplet's volume unless said otherwise. loadgen ran from `logpond-loadgen-a` or `-b` against the private address, with random words filler, 50-line requests and `-concurrency 16 -idle-conns 16`, each loadgen pinned to one CPU. Neither loadgen droplet passed 20% of a CPU. Every run with seals started at :40, so it carried two full-hour seals beside ingest. Each run ended with loadgen stopped, a graceful restart and the histogram's exact total over the run, compared with loadgen's accepted count.

| Run | Droplet | Container | Size, rate | Length |
| --- | --- | --- | --- | --- |
| R1 | `logpond-2kb-b` | `--cpus 1 --memory 2g` | 1KB, 1,000/s | 2h26m, then a staged day for querybench |
| R2 | `logpond-2kb-a` | `--cpus 1 --memory 2g` | 2KB, 1,000/s | 2h33m |
| R3 | `logpond-4kb-a` | `--cpus 1 --memory 2g` | 4KB, 1,000/s | 2h44m |
| R4 | `logpond-32kb-a`, CPUs 0-1 | `--cpus 2 --memory 4g` | 8KB, 1,000/s | 3h00m, §8.6.4's Needs host |
| R6 | `logpond-32kb-a`, CPUs 0-1 | `--cpus 2 --memory 2g` | 1KB, 5,000/s | 3h01m, §8.6.4's Needs host |
| R7 | `logpond-32kb-b`, root disk | `--cpus 4 --memory 6g` | 4KB, 5,000/s | 40 minutes, no seal |
| R5b | `logpond-32kb-a` | `--cpus 4 --memory 6g` | 32KiB, 100/s | 2h33m, `t_s` 2 derived |
| R5 | `logpond-32kb-a` | `--cpus 4 --memory 7g` | 32KB, 1,000/s | 40 minutes, no seal |

R5 and R7 ran without seals because no droplet holds a 32KB hour at 1,000/s with its seal (about 283GB active plus up to 566GB of spill against a 492GB volume), and a 4KB hour at 5,000/s seals for longer than an hour on any core count. R5's load came from two loadgens at 500/s.

How each figure was read:

- **Memory:** medians and p95 are from the second full hour outside seals, as §8.6.2's checks are. Seal peaks are the higher of the 1s samples and the peak between them (`rss_hwm_kib`).
- **Disk writes:** the container's cgroup `io.stat` write bytes on the data device, over incoming bytes. They matched the device's written sectors to within 0.2% for one container, and within 0.5-0.9% for two arms summed.
- **CPU:** the container's cgroup usage.
- **Writes over a whole hour:** the hour after the first full one, which carries that hour's seal.

## Results against the model

Within the estimate plus 25% agrees. A hard line (no `429`s, every event stored, a full-hour seal within 1,800s where the verdict depends on it) is judged against the line.

| Run | Accepted, `429`s, stored | Ingest cores, steady (model) | Seal (model) | Median, second hour (model) | Full-hour seal peaks (model) | Writes, whole hour (model) | p99 (model) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| R1 1KB 1,000/s | 1,000/s, 0, exact | 0.14 (0.19) | 308s, 280s (312s) | 217.8MiB (253) | 256.1, 272.6MiB (397) | 9.19x, 9.4MB/s (8.3x) | 18.8ms (17ms) |
| R2 2KB 1,000/s | 1,000/s, 0, exact | 0.28 (0.23) | 758s, 743s (658s) | 260.3MiB (282) | 320.9, 331.9MiB (437) | 8.89x, 18.2MB/s (7.9x) | 56.5ms (34ms) |
| R3 4KB 1,000/s | 1,000/s, 0 until querybench, exact | 0.31 (0.32) | 1,395s, 1,357s (1,478s) | 303.9MiB (352) | 474.5, 516.5MiB (629) | 6.45x, 26.4MB/s (7.9x) | 57.9ms (68ms) |
| R4 8KB 1,000/s, 2 CPUs | 1,000/s, 0 until querybench, exact | 0.43 (0.49) | 2,307s, 2,316s (2,016s) | 356.5MiB (518) | 711.0, 721.9MiB (1,043) | 6.70x, 54.9MB/s (8.4x) | 34.6ms (136ms) |
| R6 1KB 5,000/s, 2 CPUs | 4,992/s, 0 until querybench, exact | 0.86 (0.96) | 2,277s, 2,375s (1,260s) | 376.5MiB (367) | 559.8, 646.4MiB (530) | 8.76x, 44.9MB/s (7.2x) | 32.7ms (17ms) |
| R7 4KB 5,000/s, 4 CPUs | 4,991/s, 0, exact | 1.08 (1.59) | none | 426.4MiB, first window (866) | none | 1.79x outside seals | 23.6ms (68ms) |
| R5b 32KiB 100/s, 4 CPUs | 100/s, 0, exact | 0.16 (0.15) | 702s, 720s (600s) | 205.5MiB (648) | 1,673, 1,684MiB (2,531) | 7.77x, 25.5MB/s | 56.4ms (680ms) |
| R5 32KB 1,000/s, 4 CPUs | 999/s, 34 in the first 3 minutes, exact | 1.53 (1.49) | none | 772.6MiB, first window (1.6GiB) | none | 5.23x outside seals (10.5x) | 113-117ms (544ms) |

"Exact" means the histogram's total after the graceful restart equalled loadgen's accepted count. Where loadgen reported one error at the stop, the store held 50 events more than accepted, the one request in flight.

What agrees and what doesn't:

- **CPU:** within 25% everywhere but R1 (26% under) and R7 (32% under, a 4-CPU host with no seal).
- **Seals:** within 25% on 1 CPU and at 8KB on 2 CPUs. R6 took 81-88% longer than the model, which is a miss. The seal-time section below explains it.
- **Memory medians:** within 25% at 1KB, 2KB, 4KB and 1KB at 5,000/s. The model is 31% high at 8KB and 68% high at 32KiB and 100/s.
- **Seal peaks:** the model's seal term is high by 18-33%, as §8.6.2 already says, except at 1KB and 5,000/s, where it is 22% low.
- **Writes over the whole hour:** within 25% everywhere.
- **p99:** R2's 56.5ms is over 50ms under the one-CPU quota, #228's known effect, with a median per-minute p99 of 16.0ms outside seals and 63.3ms in them. Everywhere else p99 is within max(50ms, 1.25 × the estimate). The model is far high at 8KB and 32KB, where its anchor was #138's overloaded runs.

`k` (N's MiB per GB of a window, `N = 113 + k × E_w`) from the second full hour: R1 N 105.0MiB, below the 113MiB constant (`k` about -2); R2 138.1MiB (`k` 3.4); R3 179.2MiB (`k` 4.5); R4 245.2MiB (`k` 4.5, on 2 CPUs); R5b 127.4MiB (`k` 1.2, on 4 CPUs). Every median the model gives with today's `k` is within 25% or high, so the model is left as it is. The proposed values went to the lead.

Other figures:

- **ψ** (Parquet over event bytes): 0.731 at 1KB, 0.779 at 2KB, 0.804 at 4KB, 0.817 at 8KB and 0.823 at 32KiB.
- **α** (the active segment over event bytes): the monitor reads the whole active directory, which at the hour holds the sealing segment as well as the new one, so α is only clean in the runs with no seal: 1.78 at 4KB (R7, model 1.73) and 1.98 at 32KB (R5, model 2.4).

## Checkpoints and the flusher

| Run | Threshold | Checkpoints per 10 minutes | Mean | Busy | Waits, over-cap writes | Flusher busy, median / p95 |
| --- | --- | --- | --- | --- | --- | --- |
| R1 | 16MiB | 64.5 | 1.20s | 12.8% | 0, 0 | 5.3% / 11.4% |
| R2 | 32.8MB | 66.9 | 2.35s | 26.2% | 0, 0 | 10.1% / 27.5% |
| R3 | 61MiB | 75.1 | 1.04s | 13.0% | 0, 0 before querybench | 15.5% / 35.5% |
| R4 | 61MiB | 150.2 | 0.44s | 11.0% | 0, 0 before querybench | 27.3% / 35.4% |
| R6 | 61MiB | 101.4 | 3.16s | 53.4% | 2, 0 before querybench | 36.2% / 67.5% |
| R7 | 61MiB | 0 | | | 0, 0 | 64.3% / 73.1% |
| R5b | 50MiB | 61.7 | 0.50s | 5.1% | 0, 0 | 9.7% / 16.8% |
| R5 | 128MiB | 153.8 | 2.52s | 64.5% | 2, 0 | 88.9% / 97.3% |

At 32KB and 1,000/s the flusher ran past §8.6.2's 0.7 line, and the open segment checkpointed 64% of the time with two waits. §8.6.4 marks the row unsupported; it is in #402. R7's flusher passed 0.7 at p95 without a `429`.

## Querybench

querybench ran from `logpond-loadgen-a` after each run's second full-hour seal, with ingest still running, never during a seal: 10 iterations of each 1h case and 5 of each 24h case.

| Case (p95) | §8.1 | 1KB, sealed hours of a day | 1KB, ending now (open hour) | 2KB | 4KB | 32KiB, 100/s |
| --- | --- | --- | --- | --- | --- | --- |
| `query_1h_core` | 500ms | 3.39s | 16.5s | 20.5s | 84.4s | 26.2s |
| `query_1h_core_with_histogram` | 500ms | 2.53s | 14.5s | 24.5s | 92.6s | 31.2s |
| `query_count_1h` | 100ms | 266ms | 8ms | 65ms | 11ms | 11ms |
| `histogram_1h` | 500ms | 4.5ms | 212ms | 204ms | 954ms | 115ms |
| `query_1h_page_bytes` | best effort | 4.18s | 1.16s | 3.49s | 4.04s | 326ms |
| `ui_query_1h_page` | best effort | 3.22s | 1.06s | 5.23s | 3.65s | 287ms |
| `event_fetch` | 500ms | 134ms | 9ms | 80ms | 49ms | 7ms |
| `query_24h_core` | 2s | 70-106s | 84-90s | 33.7s over 2.6h | 122s over 2.7h | 14.0s over 2.6h |
| `query_24h_core_with_histogram` | 2s | 84-99s | 59-67s | 34.0s over 2.6h | not run | 17.0s over 2.6h |
| `histogram_24h` | 2s | 6-9ms | 110-281ms | 69ms | 6.5ms | 41ms |

The 1KB columns are the staged day's two passes. The first ended at 19:00 (sealed hours only), with caches dropped first and 20 iterations of the 1h cases. The second ended at the time of the run, so the 1h cases read the open hour's 48 minutes, with 5 iterations. Each 24h case in the two passes ran as single iterations, 3-5 times.

At 4KB, 8KB and 1KB at 5,000/s, querybench made ingest refuse requests:

| Run | `429`s | Cores while querying | Checkpoint mean, before / during | Waits | Over-cap writes | Flusher busy, before / during |
| --- | --- | --- | --- | --- | --- | --- |
| R3 4KB | 9,781 | 1.00 | 1.0s / 19.7s | 36 | 13 | 0.16 / 0.73 |
| R4 8KB | 11,847 | 1.95 | 0.44s / 25s | 30 | 20 | 0.27 / 0.82 |
| R6 1KB 5,000/s | 1,561 | not split out | | | | |

At 8KB, 9 of the 10 `query_1h_core` requests failed with a DuckDB out-of-memory error on the open segment at its 128MB limit. querybench was stopped by PID on R4 after three cases and on R6 within two minutes, and on R3 before its last 24h case. Every accepted event was still stored. This is in #402.

## The checkpoint threshold sweep

Folded in from #134. The sweep compared candidate thresholds with 16MiB (the derived value at 1KB and 1,000/s) in two steps. First a paired screen: two arms on one droplet, each pinned to one CPU with `--cpus 1 --memory 2g`, both at 1KB and 1,000/s, on ports 8081 and 8082, with loadgen on `logpond-loadgen-b`. Round 2 swapped each pair's slots. Then a confirmation in the standard container.

To pass the screen, a candidate in both rounds wrote at least 10% less than its control outside seals, with the same sign, and its full-hour seal peaks were no more than max(10MiB, 3%) over the control's.

| Pair | Round | Candidate writes outside seals | Control (16MiB) | Change | Candidate seal peaks | Control seal peaks |
| --- | --- | --- | --- | --- | --- | --- |
| `logpond-2kb-a`, 8MiB | 1 | 8.50x | 6.72x | +26% | 282.0, 281.2MiB | 268.7, 272.5MiB |
| `logpond-2kb-a`, 8MiB | 2 | 8.21x | 6.71x | +22% | 303.9, 246.0MiB | 269.7, 255.2MiB |
| `logpond-4kb-a`, 32MiB | 1 | 5.84x | 6.73x | -13% | 248.4, 254.6MiB | 266.8, 265.9MiB |
| `logpond-4kb-a`, 32MiB | 2 | 5.83x | 6.72x | -13% | 263.3, 258.5MiB | 278.5, 282.2MiB |
| `logpond-32kb-b`, 64MB | 1 | 4.62x | 6.73x | -31% | 289.1, 295.6MiB | 293.1, 298.5MiB |
| `logpond-32kb-b`, 64MB | 2 | 4.58x | 6.73x | -32% | 290.4, 299.9MiB | 288.7, 292.2MiB |

The 64MB candidate is 64,000,000 bytes (61MiB), half the 128MB open limit and the derived cap at 1KB. In both rounds 8MiB failed the screen, and 32MiB and 64MB passed it.

Every arm in both rounds had no `429`s, no checkpoint waits or over-cap writes, and an exact count. Each arm's crash test killed it at 80% of its WAL cap, and start to `/healthz` took 0.29-1.01s.

Checkpoints every 10 minutes were 115, 64, 36 and 20 at 8MiB, 16MiB, 32MiB and 64MB.

`memory.events` counted `max` events on some arms (up to 100,706 in two hours on `logpond-32kb-b`, none on others), with no OOM kill and at most 20 major faults. These are page-cache reclaims against the cgroup limit.

The 16MiB controls pinned on `logpond-32kb-b` peaked over 280.1MiB in both rounds. The candidates were read against their own controls.

Confirmations ran in the standard container (`--cpus 1 --memory 2g`, unpinned) on `logpond-2kb-b` with loadgen pinned on `logpond-loadgen-a`, alone, for 2h27m, against R1:

| Run | Full-hour seal peaks | Seals | Writes outside seals | Writes, whole hours | Median | Steady cores | Checkpoints per 10 minutes, busy | p99 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| R1, 16MiB | 256.1, 272.6MiB | 308s, 280s | 6.74x | 7.52x, 9.19x | 217.8MiB | 0.14 | 64.5, 12.8% | 18.8ms |
| 32MiB | 279.6, 276.2MiB | 265s, 305s | 5.91x | 6.76x, 8.14x | 222.4MiB | 0.10 | 35.5, 9.4% | 30.4ms |
| 64MB | 273.5, 271.0MiB | 257s, 252s | 4.80x | 5.64x, 7.33x | 238.7MiB | 0.10 | 19.6, 7.0% | 20.3ms |

Both had no `429`s, no checkpoint waits or over-cap writes, and an exact count. Neither ran querybench. The 64MB run ran 06:40-09:07 UTC on 2026-12-25 and stored 8,787,700 events, all it accepted.

The user restated the 1KB full-hour seal ceiling from #193's medians as 295.8MiB, using #162's rule: the highest per-run median of the full-hour seal peaks across every 16MiB run. Those medians are:

- R1: 264.4MiB;
- the controls in round 1: 270.6, 266.4 and 295.8MiB;
- the controls in round 2: 262.5, 280.4 and 290.5MiB.

The highest, 295.8MiB, is the control pinned on `logpond-32kb-b`. Both confirmations passed against it, and against 280.1MiB for the record. 64MB wrote 29% less than R1 outside seals (4.80x against 6.74x) and 20-25% less over whole hours, with full-hour seal peaks of 273.5 and 271.0MiB. Its median in the second full hour, 238.7MiB, is 21MiB over R1's and within the 256MiB budget. As the user decided, 64MB (64,000,000 bytes, 61MiB) is now the derived floor of `storage.checkpoint_threshold`.

What the confirmation doesn't cover:

- **Searches at 64MB.** The 64MB run had no queries: every hour searched at 1KB and 1,000/s, sealed or open, was written at 16MiB. The one 1KB run searched at 64MB was R6, at 5,000/s, where searches refused ingest. An open segment can now hold about four times the rows waiting for a checkpoint under its 128MB limit, and up to about 61MiB of them when another hour's seal starts and lowers its limit to 64MB. A closed hour is checkpointed before its limit is lowered, so the floor doesn't add waiting rows there. #402 has to check searches at the new default.
- **32KiB at 100/s.** The floor also applies to larger events at low rates. R5b ran at 50MiB (52.4MB); the same load now derives 64MB, and 128MB instead of 104.9MB during a seal, beside the two-thread seal copy #401 covers. That setup wasn't measured.

During a seal the open segments still checkpoint at 32MiB at 500B to 2KB. At 1KB and 1,000/s that was twice the usual threshold and is now about half of it, so they checkpoint more often during a seal, not less. The 64MB run had this setup.

## R1's day

The 2026-12-09 decision asked for querybench against a full day at 1,000/s. The user accepted a staged day:

1. Logpond kept running R1's container and ingest at 1,000/s.
2. `soakseg -method appender` built 21 hours of 1KB random words events (3.6M rows each), one at a time on the droplet.
3. Each was placed in `segments/active/` with its WAL empty, and the running Logpond sealed it, in 231-329s each.

The staged hours match a live hour's layout. Parquet over event bytes was 0.744 against 0.731, with 832 row groups against 801, a 2.34MB footer against 2.29MB, and the same attributes chunk sizes.

The appender took 362-433s an hour, past the plan's 6 minutes; it was kept. Every staged hour used `soakseg`'s default seed 42, so the staged hours hold the same text.

With the day in place, ingest kept 1,000/s with no `429`s. The 568 errors loadgen counted came from the restarts and none were stored. The final count, 102,647,700, is 21 × 3.6M plus everything accepted.

Seal peaks were 269-324MiB, the live 23:00 hour's 323.7MiB, and the peak outside seals reached 311.8MiB. In R1's own window they were 256.1 and 272.6MiB, so with a day of data and after querybench they passed 280.1MiB, and at the top 295.8MiB. That growth is in #401.

## Misses and what was done

1. **Searches beside ingest refuse ingest.** At 4KB, 8KB and 1KB at 5,000/s, searches caused `429`s, checkpoint waits and over-cap writes. At 8KB they also ran out of memory on the open segment. #209 found a faceted search and an export running out of memory on a closed hour still on its writer at 1KB. These are in #402.
2. **Seals over 30 minutes.** At 8KB on 2 CPUs (#141's one-thread limit) and at 1KB and 5,000/s on 2 CPUs, full-hour seals took over 1,800s. At 1KB and 5,000/s the seal thread got about 0.65-0.68 of a core against checkpoints busy 53% of the time; the model gives it a whole one. #400 refits the model and shortens the seals.
3. **The 32KB two-thread seal copy.** It ran out of memory at the 1.07GB seal limit on both full-hour seals and copied again on one thread. This is in #401.
4. **1KB seal memory with a day of data:** see R1's day. This is in #401.
5. **The 32KB flusher** at 1,000/s, busy 89% against the 0.7 line. This is in #402.
6. **1KB's standing budgets**, predicted missed by §8.6.4 and measured here. CPU between seals was 0.14 cores against 10%, and 0.97 during a seal against 50%. Disk writes were 7.7-9.4MB/s against 5MB/s. The 1h search was 3.39s p95 over a sealed hour against 500ms, and the 24h search 70-106s against 2s. These are in #402.

The full-hour seal at 1KB took 280-308s against §8.1's 30s, which #131 and #132 cover; it gets no new ticket. R2's p99 over 50ms under `--cpus 1` is #228's and gets none.

## Divergences from the plan

- **Retention:** left unset rather than `max_age: 48h` with a large `max_size`. With no policy nothing is deleted either way, and archive-before-delete only acts on a delete.
- **Staged day:** the appender's 362-433s an hour was kept against the plan's 6 minutes. Every staged hour used seed 42.
- **Querybench stopped early:** on R3, R4 and R6, by PID, once it was refusing ingest, so later cases there weren't measured.
- **Ceiling:** R1's day passed the 1KB seal ceiling (above). The user restated the ceiling as 295.8MiB rather than keep 280.1MiB.
- **R4 and R6:** ran on 2 of `logpond-32kb-a`'s 4 CPUs by cpuset, so they could run on it one after the other with its volume.
- **The 4KB hard budget:** the done-when's "(4KB at 1,000 events/s needs 2 cores)" was dropped (user). Since #200, 4KB at 1,000/s fits one CPU, and R3 carried it with no `429`s through both seals.
- **The 30-minute seal decision:** that done-when line was met before #193, since §8.6.2 already states it.
- **Default checkpoint threshold:** the user decided that 64MB becomes the derived floor if its confirmation passes. It passed, and this PR makes the change.
