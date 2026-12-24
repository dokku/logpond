# #381 perf: cap the flusher's batch so overload holds capacity

## What changed

The PRD (§8.3) had the flusher drain everything buffered every second or at half capacity. Under overload that made one `InsertBatch` transaction the size of the ring buffer: at 4KB and 8,000/s about 37,000 events and up to the whole 304MiB buffer on a 3GiB host. The flusher now drains at most a `limits.FlushBatch`:

- events: `2 × RowGroupRows`
- bytes (`ingest.EventSize` units): `max(OpenRowsBytes, (RowGroupRows + 1) × (2S + 256))`

That is 32,768 events and 128MB at 1KB, 8,192 and 128MB at 4KB, and 4,096 and 256MiB at 32KB. The second bytes term matters only with an explicit `memory_limits.duckdb` too small for a row group of expected events (at 32KB under an explicit 128MB, 2,049 events), so a capped drain still goes past the row group; it counts lines without attributes, so attribute-heavy events can still put such a drain under the row group, on the WAL path, which works as before. With a large explicit `storage.active_row_group_rows` the cap is too large to matter: at 4KB and 122,880 rows it is 245,760 events and about 2GB, more than any derived ring buffer, so the flusher is effectively uncapped there, as before #381. A drain always takes at least the head event.

When a cap cut the drain short, the flusher signals itself and drains again at once, through `Run`'s select, so a stop or a wake is served within one batch. A drain that took everything does not signal, so a healthy 1s flush is not split. The journal's replay chunk is capped the same way (`JournalOptions.ChunkEvents` and `ChunkBytes`); before, it was a quarter of the ring buffer in bytes.

## DuckDB's WAL threshold

`internal/storage/duckdb/wal_threshold_test.go` pins DuckDB 1.4.1's behaviour. A commit of up to `ROW_GROUP_SIZE` rows goes to the WAL, and one of `ROW_GROUP_SIZE + 1` rows or more is written straight into the file (optimistic write), with no WAL and no checkpoint. A table's first commit always goes direct. The threshold follows the row group of each ATTACH, not the size the file was created with: after a reattach at a larger size, a commit between the two sizes is logged. The test fails if a DuckDB upgrade moves it.

## Choosing the formula

Two formulas were measured, both behind a probe env var that the final code dropped:

- WAL: `RowGroupRows - 1` events and `OpenRowsBytes / 4`, so every write goes through the WAL and the background checkpointer (#204).
- Direct: the formula above, so a backlog's writes skip the WAL.

The approved rule: compare mean accepted/s, and call a difference only when both runs agree in sign and differ by more than about 15%, with a tie going to WAL. At 1 CPU the chosen arm must be within 10% of the uncapped build.

### Laptop

`InsertBatch` alone, 4KB events, 128MB, row group 4,096, checkpoint threshold 61MiB:

| Batch | Insert ms/event | Process CPU ms/event | Checkpoints | Largest WAL |
| --- | --- | --- | --- | --- |
| 1k | 0.038 | 0.078 | 10 | 204MiB |
| 4k | 0.030 | 0.063 | 8 | 146MiB |
| 16k | 0.024 | 0.033 | 0 | 0 |
| 40k | 0.037 | 0.035 | 0 | 0 |
| 80k | 0.030 | 0.034 | 0 | 0 |

A harness feeding the real buffer and flusher, with a store that costs a fixed 0.2ms per event and allocates nothing, over 6 minutes: uncapped 5,264/s accepted with 1,752 GCs and a 1,360MiB live heap; WAL-capped (4,095 events, 32MB) 5,459/s with 83 GCs and a 721MiB live heap. So capping halves the live heap with throughput the same within noise; the laptop could not show the collapse, which needs DuckDB's write path.

### Droplet

logpond-2kb-a, a `--memory 3g` container with `--cpus` as listed, load from logpond-loadgen-a (`-batch-size 50 -concurrency 16`), 12 minutes per step, metrics from minute 2 to minute 12. Loadgen-a stayed at or under 34% CPU, #200's runs included. "No cap" is main at e141813.

2 CPUs, 4KB at 8,000/s (steps 4-6 also restarted gracefully at the end):

| Step | Arm | Accepted/s | 429s | p99 | Events/flush | Checkpoints | Checkpoint duty | Cores | GC % | Live max | Pressure |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| s01 | no cap | 5,775 | 25,608 | 309ms | 37,319 | 0 | 0 | 1.80 | 35 | 706MB | 17 (102s) |
| s02 | direct | 7,573 | 5,831 | 40ms | 8,201 | 0 | 0 | 1.42 | 2 | 433MB | 0 |
| s03 | WAL | 5,699 | 31,310 | 88ms | 3,752 | 295 | 0.79 | 1.73 | 2 | 398MB | 0 |
| s04 | no cap | 5,594 | 28,187 | 303ms | 37,354 | 0 | 0 | 1.81 | 34 | 709MB | 19 (120s) |
| s05 | direct | 7,363 | 7,834 | 52ms | 8,166 | 0 | 0 | 1.44 | 2 | 443MB | 0 |
| s06 | WAL | 5,955 | 29,193 | 74ms | 3,747 | 306 | 0.79 | 1.73 | 2 | 400MB | 0 |

Direct beats WAL by 33% and 24%, both runs the same sign, so direct wins at 2 CPUs. WAL ties the uncapped build: it checkpoints about every 2 seconds and spends 0.79 of the time checkpointing. Direct runs no checkpoints at all. Clean flusher capacity was about 6,500-7,000/s at 2 CPUs in #200's runs, so direct at 7,400-7,600/s is past it, and the collapse is gone.

The count check in the restart steps (s04-s06) failed with `time_range_too_large`: its window was 21 days, over `query.max_time_range`. Those steps count for throughput only. Their logs show the restart itself worked: s05's stop journalled 11,900 events and the next start replayed all of them. The confirmation block below has a real count check.

1 CPU, 4KB:

| Step | Arm | Rate | Accepted/s | 429s | p99 | Checkpoint duty | Live max | Pressure | Fill ≥ 0.9 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| s07 | no cap | 4,000 | 3,987 | 0 | 99ms | 0.51 | 372MB | 0 | 0% |
| s08 | direct | 4,000 | 3,990 | 0 | 126ms | 0.44 | 318MB | 0 | 0% |
| s09 | WAL | 4,000 | 3,642 | 4,106 | 163ms | 0.80 | 403MB | 0 | 58% |
| s12 | no cap | 5,000 | 4,132 | 5,557 | 593ms | 0.17 | 908MB | 8 (110s) | 19% |
| s13 | direct | 5,000 | 4,755 | 2,619 | 143ms | 0.13 | 532MB | 0 | 12% |
| s14 | WAL | 5,000 | 3,445 | 21,798 | 217ms | 0.78 | 518MB | 1 (5s) | 98% |

At 4,000/s nothing but WAL was overloaded, so the steps were rerun at 5,000/s. There the buffer was at fill ≥ 0.9 for only 19% (no cap) and 12% (direct) of the window, short of the plan's "most of the window", but all three arms answered 429s throughout, so they were overloaded and the steps count: the uncapped buffer sits about half full under its large batches, and the direct arm drains it quickly. Direct is 15% above the uncapped build, and WAL is 17% below, so direct passes the 1-CPU check and WAL would not have.

1 CPU, 1KB at 1,000/s (the defaults): no cap 999/s and WAL 998/s, both with 0 429s (p99 25ms and 16ms); at the defaults a flush holds about 1,000 events, under either cap.

Direct ships. At #200's 2-CPU row of 4KB at 4,000/s a 1s flush holds about 4,000 events, under 8,192, so the cap does not split it there.

## #200's side finding

#200 saw that in every collapsed step (and at 32KB at 2,000/s) no checkpoint ran and there were no WAL-cap waits or over-cap writes, and inferred that huge batches take DuckDB's direct row-group writes. The pinning test and the uncapped arms here agree: an uncapped flush of tens of thousands of rows skips the WAL. The collapse came from the size of one transaction (35% of the time in GC, a live heap near the 770MB Go limit, and the memory watchdog firing), not from checkpoints. For #200's model, the live heap at 4KB and 8,000/s on 2 CPUs was about 706MB uncapped against about 433MB with the direct cap.

## Rollback after a failed BEGIN

The restart steps showed a bug in `insertLocked` that predates this change. A store cancelled at a stop while its `BEGIN TRANSACTION` ran gets DuckDB's interrupt, which can land after the BEGIN took effect and leave the connection in an aborted transaction; the BEGIN error path did not roll back, so the retry failed with `Current transaction is aborted (please ROLLBACK)` and the batch went to the journal (nothing was lost). With the cap, the flusher is usually between batches when a stop under backlog cancels it, so this became likely at every such stop. A failed BEGIN now rolls back on a context that is not cancelled. `TestInsertBatch_StoreAfterInterruptedBegin` races cancels against BEGINs until three land in one, and fails without the fix.

## Confirmation

`logpond:381-final` (the final code, soak sampler build):

| Step | Load | Accepted/s | 429s | p99 | Events/flush | Checkpoints | Cores | GC % | Live max | Pressure |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| c01 | 2 CPUs, 4KB at 8,000/s | 6,967 | 12,864 | 64ms | 8,195 | 0 | 1.47 | 2 | 480MB | 0 |
| c03 | 2 CPUs, 4KB at 8,000/s, restarted | 7,590 | 6,330 | 43ms | 8,161 | 0 | 1.43 | 2 | 448MB | 0 |
| c02 | 1 CPU, 1KB at 1,000/s | 998 | 0 | 16ms | 1,000 | 67 | 0.20 | 0 | 6MB | 0 |

The `limits` lines show `flush_batch_events` 8192 and `flush_batch_bytes` 128000000 at 4KB, and 32768 and 128000000 at 1KB, the probe's direct values. At 2 CPUs the final build is within 7% of the direct arm's 7,468/s mean (c01 6.7% below, c03 1.6% above).

c01's count check used `/api/query/count`, which stops at 10,000, so it was rerun as c03, counted with the histogram's exact total after a graceful restart: 5,419,850 stored, equal to the 5,419,850 accepted, with no dead letters. The stop stored everything before exiting, without the journal.

During c02, loadgen-a's CPU passed 50% for two 10s samples (04:16:45 and 04:16:55). The cause was Ubuntu's `apt-daily.service`, which ran 04:16:36-04:16:54 and used 18.1s of CPU; the step held 1,000/s with no 429s, so it stands.
