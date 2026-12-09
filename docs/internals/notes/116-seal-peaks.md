# #116 perf: keep seal-time memory peaks under 256MB

**Where the peaks came from.** After #104, resident memory sat at a median of 170MB but went over PRD §8.2's 256MB for moments. Resetting the kernel's high-water mark (`VmHWM`, through `/proc/self/clear_refs`) after every 1s sample showed three separate causes, not one:

1. The seal. The sealing segment's database ran at its full 128MB `memory_limit` (sorted slices in a temporary table, then the Parquet writer) next to the new window's database. A full-hour seal peaked at 299MiB.
2. Active-segment checkpoints. DuckDB's default row group is 122,880 rows, over 60MB of these events, and every checkpoint that appends to the last, partly filled row group reads that row group back into memory to compress it again. At 1,000 events a second the row group fills about every two minutes, and the checkpoints near the end of each fill took resident memory to 280-290MiB, with or without a seal. These were the "late in the hour" peaks #104 saw; 30s samples only caught a few of them.
3. The closed segment before its seal. A segment stays open for the 60s seal grace and until the next seal pass, a minute or two after its window closes, next to the new window's segment, still caching up to about 90MB of blocks. A checkpoint of the new segment in that window peaked at 259MiB in the first soak attempt.

**The fix.** Four changes, all in `internal/storage/duckdb` and `internal/segments`:

- A segment seals under `SealMemoryLimit` (64MB) instead of its configured limit, when that is higher. The export already sorts one 16MB slice at a time and spills the rest, so it does not need more. A seal that runs out of memory at 64MB, which happens with events of about 8KB each, is retried under the configured limit and logged.
- Active segments are written in row groups of 16,384 rows (`ActiveRowGroupSize`, about 8MB). The row group size is an `ATTACH` option, not a setting, so `duckdb.Open` now attaches the file to an in-memory database (`ATTACH ... (ROW_GROUP_SIZE 16384)`, then `USE`) instead of opening it directly, and sets `temp_directory` to `<file>.tmp`, where DuckDB put spill files before. Files written before this change open as before; new rows go into the smaller row groups.
- At the first flush after a window closes, its segment is checkpointed, its cached blocks are dropped (by setting `memory_limit` to 1MB, which evicts them), and its limit is capped at the seal limit. Late events still go in, and queries still read it, loading blocks again as they need them. This took under a second in the runs below.
- While a segment seals, the open segments' `checkpoint_threshold` is raised to 256MB and reset to DuckDB's default afterwards, so the new segment does not checkpoint during the seal. With the three changes above, the highest peak left in a soak was a checkpoint of the new segment (about 45MB for a moment) during a seal, at 255MiB. The WAL grows by the seal's 20s of events instead, and the first flush after the seal checkpoints it.

**What the PRD said.** §8.2's table puts the DuckDB active segment at 80MB steady and 120MB peak under one 128MB `memory_limit`. The limit is still 128MB for the current segment; a closed or sealing segment now runs at 64MB. `memory_limits.duckdb` lower than 64MB applies to sealing as before.

**Measurements.** All runs use the real `logpond` binary built with `-tags soaksample`, in a Linux container limited to 1 CPU and 2GB with `GOMEMLIMIT=240MiB`, loadgen at 1,000 events/s with 300-byte messages, and 1s samples with the high-water mark reset after each. Seal runs copy a prebuilt 3.59M-row segment (10 minutes of loadgen at 6,000 events/s) into `segments/active/` as a window two hours back, so crash recovery reopens it and the first seal pass seals it beside live ingest; "peak" is the highest resident memory from the seal pass until 20s after it. Late-hour runs copy the same segment in as the current window and ingest into it for 6 minutes.

| Run | Sealing limit | Active row groups | Seal peak | Seal time |
| --- | ------------- | ----------------- | --------- | --------- |
| main | 128MB | 122,880 | 299MiB | 19.1s |
| | 64MB | 122,880 | 209MiB (191 during the seal, 209 at a checkpoint after it) | 18.0s |
| | 48MB | 122,880 | 219MiB | 21.4s |
| | 32MB | 122,880 | out of memory | - |
| | 128MB | 16,384 | 256MiB | 18.7s |
| | 64MB | 16,384 | 193MiB | 20.8s |
| two more runs | 64MB | 16,384 | 196MiB, 196MiB | 18.8s, 19.8s |

| Late-hour run, 6 minutes | Peak between samples | Median RSS |
| ------------------------ | -------------------- | ---------- |
| main | 286MiB | 142MiB |
| main with `checkpoint_threshold='4MB'` | 306MiB | 148MiB |
| 16,384-row row groups | 197MiB | 133MiB |

A smaller `checkpoint_threshold` checkpoints more often but each checkpoint still rewrites the whole last row group, so it did not help. With 16,384-row row groups the active file was 8% larger (1,027MB against 952MB for the same 3.59M events); sealed Parquet files are unchanged. A segment of 8KB events sealed at 128MB but ran out of memory at 64MB (2KB and 4KB events sealed at 64MB in about the same time as at 128MB), which is what the fallback covers.

**Soak attempts.** Each is the #104 setup: the branch build in a Linux container limited to 1 CPU and 2GB, `GOMEMLIMIT=240MiB`, default config (1h window, 128MB DuckDB), `loadgen -rate 1000 -message-bytes 300` in a second container, and 1s samples with the high-water mark reset after each. They ran 2h55m instead of 2h20m so that, starting a few minutes past the hour, they span two full-hour seals.

- With the seal limit and the row groups only, stopped after 51 minutes: no 1s sample over 256MiB, but two peaks between samples of 259 and 258MiB, both in the two minutes between the window closing and the seal. The closed segment still cached about 90MB (67MB of table blocks and 22MB of not yet checkpointed rows) next to the new segment, and the new segment checkpointed. That led to releasing a closed segment's memory.
- With the first three changes (10:13-13:08 UTC, 10,499,850 events, no 429s): resident memory median 170MiB, p95 186, max 210; peaks between samples median 173, p95 193, max 255MiB, none over 256. Seals: 2,847,800 rows (47 minutes) in 16.3s with a peak of 234MiB, then the two full hours (3,599,900 and 3,600,000 rows) in 20.3s and 19.5s with peaks of 249 and 255MiB. Releasing each closed segment's memory took 6-38ms. The three seal peaks were each a checkpoint of the new segment inside the seal, which led to holding checkpoints during a seal; with that, a 5-minute-window run sealing a 3.65M-row segment peaked at 217MiB, against 228-229MiB without it.

**Soak.** The branch build (all four changes, on main 2b45f4c) in the same setup ran 2h55m (13:13-16:08 UTC): loadgen sent 10,499,550 events at 1,000.0/s with no 429s or errors, ingest p50 2.3ms, p99 9.7ms. Resident memory over 10,505 samples: min 38MiB (startup), median 169, p95 187, max 215; 20-minute bucket medians 141, 153, 162, 171, 173, 173, 176, 178, 175MiB; linear fit after the first 10 minutes +10MiB/hour, from RSS rising with the active segment's size within each hour and dropping at each seal. The peaks between samples had a median of 173MiB, a p95 of 194 and a max of 226, none over 256; the max was the checkpoint that releases the closed segment's memory at 15:00:01, and the steady checkpoint peaks late in each hour were 215-225MiB. Three windows sealed: the first 47 minutes (2,827,400 rows) in 14.7s with a peak of 207MiB, and the two full hours (3,599,950 and 3,599,750 rows) in 19.0s and 19.4s with peaks of 213 and 220MiB. Releasing each closed segment's memory took 47, 216 and 72ms. DuckDB read all three Parquet files with those row counts, their windows' time ranges, and every row in timestamp order. Over the run `duckdb_memory()` for the open segments was median 78MiB (max 99), the Go heap median 16MiB and Go `Sys` at most 34MiB. Before (#104, main): median 170MiB, p95 195, max 306 at 30s samples, and, sampled every second in the runs above, peaks of up to 286MiB at checkpoints and 299MiB at a seal.

**Query latency.** `querybench` compared main (2b45f4c) with the branch in #104's setup: a Linux container limited to 1 CPU and 2GB, `GOMEMLIMIT=240MiB`, default config, 20 iterations. Each run seeded 24h with `demodata seed -per-minute 1000` (about 950k events in 24 sealed segments) and kept loadgen at 1,000 events/s running, with a 5-minute prefill, so the active segment held about 300k rows at the start of the bench and about 650k at its end and the 1h cases read the active segment. Two pairs ran in alternating order (main1 then branch1, branch2 then main2). p95 in ms:

| Case | main1 | main2 | branch1 | branch2 |
| ---- | ----- | ----- | ------- | ------- |
| query_1h_core | 229 | 238 | 223 | 190 |
| query_1h_attribute | 648 | 603 | 666 | 669 |
| query_1h_attr_eq | 327 | 318 | 306 | 359 |
| query_1h_core_with_histogram | 221 | 254 | 237 | 265 |
| histogram_1h | 14.7 | 14.1 | 12.5 | 16.0 |
| query_count_1h | 4.3 | 4.1 | 4.0 | 4.6 |
| search_suggest_value | 25 | 22 | 24 | 22 |
| search_suggest_attr_value | 65 | 62 | 82 | 65 |
| query_24h_core | 1566 | 1537 | 1644 | 1761 |
| query_24h_core_with_histogram | 2057 | 1877 | 2068 | 2137 |
| histogram_24h | 208 | 200 | 210 | 261 |
| query_24h_attr_eq | 3451 | 3646 | 3748 | 4114 |
| query_24h_attr_range | 3734 | 3646 | 3906 | 3945 |
| query_24h_attr_string | 3750 | 3786 | 4284 | 4068 |
| query_count_24h_attr | 559 | 547 | 685 | 566 |
| query_24h_attr_facets | 954 | 866 | 955 | 878 |

The 1h cases are within noise. The 24h cases were 5-10% slower on the branch in both pairs; the cause was not isolated between the active segment's smaller row groups and seed variation between runs. `query_24h_core_with_histogram` was already at its 2s p95 budget on main (2057ms in one run, 1877ms in the other) and was 2068 and 2137ms on the branch. The user accepted this.

**What was borrowed.** Bounding the unit a checkpoint recompresses follows how Grafana Loki bounds an ingester's memory by flushing chunks at `chunk_target_size` ([Loki best practices](https://grafana.com/docs/loki/latest/configure/bp-configure/)): the memory a flush needs is set by the size of the unit flushed, not by how much data the stream holds. DuckDB documents the `ROW_GROUP_SIZE` attach option for tuning row groups to a workload ([DuckDB blog, sorting for fast selective queries](https://duckdb.org/2025/05/14/sorting-for-fast-selective-queries.html)).
