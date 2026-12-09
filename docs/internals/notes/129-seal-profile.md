# #129 perf: measure seal time and the 24h query cost

**What was open.** #116 (PR #128) left two questions: where a full-hour seal's time goes, and whether the 24h queries' 5-10% slowdown in its `querybench` comparison came from the active segment's smaller row groups (16,384 rows against DuckDB's 122,880) or from seed variation between runs. This ticket measures both and changes no product behaviour.

**Instrumentation.** Builds with `-tags soaksample` now time every seal (`internal/segments/seal_trace.go`, `internal/storage/duckdb/seal_trace.go`); normal builds compile the calls to empty functions in `seal_trace_off.go`. A `soak seal steps` line times each step of `sealOne`, and a `soak seal export` line splits `ExportParquet` into `slices` (the `count`/`sum(strlen(...))` sizing scan and the `approx_quantile` boundaries), `sort` (one `INSERT INTO sealing SELECT ... ORDER BY "timestamp"` per slice), `check`, `copy` (the `COPY ... TO` Parquet) and `drop`. With `LOGPOND_SOAK_SEAL_PROFILE=1` it also turns on DuckDB's JSON profiler for the sealing connection and adds up, per step, each operator's `operator_timing`, the statements' `latency`, and the part of the latency no operator accounts for (`outside_operators`), which for the sorts is mostly `ORDER_BY` sorting what it collected: DuckDB's `operator_timing` for `ORDER_BY` only covers taking rows in. It also logs the largest `system_peak_temp_dir_size`. Profiling made no difference to seal times beyond run-to-run noise. `docs/soak-test.md` describes both lines.

**Builds.** Every seal figure below comes from main at e4201c7 plus this ticket's instrumentation, and the query comparison from 2b45f4c and e4201c7 themselves, all built with `-tags soaksample`. #167 (#165) merged afterwards and changes how open segments checkpoint, so its builds were not measured here.

**Seal setup.** The `logpond-1kb-a` and `logpond-1kb-b` droplets (`s-2vcpu-4gb`, DigitalOcean "Regular" vCPUs), with Logpond in `docker run --memory 2g --cpus 1 --cpuset-cpus 0`, `GOMEMLIMIT=240MiB`, the default 1h window and 128MB DuckDB limit, and `loadgen` pinned to the other CPU with `taskset -c 1`. Two segments were built once with `loadgen -rate 6000 -duration 10m -seed 1` into a fresh Logpond: `-message-bytes 300` (lines of about 470 bytes, as in #93, #104 and #116; 3,587,300 rows, an 866MB active file) and `-message-bytes 830` (lines of about 1,000 bytes; 3,571,550 rows, 3.0GB). Each run copies one into `segments/active/` as the window two hours back, starts Logpond, and keeps `loadgen -rate 1000` running into the current window, so the first seal pass seals a full hour beside live ingest, as in #116. Six runs per size alternated the profiler off and on, then two more profiled runs used the build that also records latency. Every seal used the 64MB seal limit.

| Events | Seal time, 8 runs | Parquet | Peak RSS during the seal |
| ------ | ----------------- | ------- | ------------------------ |
| ~470B | 80-98s (median 90s) | 99.5MB | 260-271MiB |
| ~1KB | 191-239s (median 205s) | 106.9MB | 321-339MiB |

These droplets seal 4-5 times slower than the machine #116 measured 19-20s on, and run the 24h queries four to five times slower (below), so the shares matter more than the seconds. The steps outside the export are small in every run: time range and sources together 0.1-0.9s, hashing the Parquet file 0.6-1.2s, fsync, rename, catalog and closing under 0.4s together.

**Where the export's time goes.** From the two profiled runs per size with latency recorded (79.3s and 82.0s for ~470B, 201.8s for ~1KB; a second ~1KB run, 237.9s, overlapped other work on the host and is left out), grouped into the parts the issue names:

| Part | What it is | ~470B | ~1KB |
| ---- | ---------- | ----- | ---- |
| Read | `slices` sizing scans, plus `TABLE_SCAN` of `events` in the sort step | 7.5 + 9.0 = 16.5s (20%) | 25.5 + 40.5 = 66.0s (33%) |
| Sort | `ORDER_BY` plus `outside_operators` in the sort step | 5.9 + 11.2 = 17.1s (21%) | 13.8 + 28.2 = 42.0s (21%) |
| Temporary table | `INSERT` into `sealing`, plus `TABLE_SCAN` of `sealing` in the copy | 8.9 + 8.0 = 16.9s (21%) | 17.4 + 17.7 = 35.1s (17%) |
| Encode and write | `PROJECTION` (the casts) plus `COPY_TO_FILE` (Parquet encoding, zstd and the file write) | 2.2 + 26.6 = 28.8s (36%) | 2.5 + 53.5 = 56.0s (28%) |
| Rest | gaps between statements, `drop`, hashing and the other seal steps | about 2s | about 4s |

The sorted temporary table does not stay in memory: under the 64MB limit DuckDB spills it, and the peak temp directory was 3.0-3.2GB for the ~470B hour and 4.5-5.1GB for the ~1KB hour, so every seal writes and reads back the whole hour uncompressed. Writing the 100MB Parquet file itself is a small part of `COPY_TO_FILE`: `dd ... conv=fsync` of 100MB took 0.35s on the same droplet, and hashing it 0.4s, so nearly all of `COPY_TO_FILE` is Parquet encoding and zstd compression.

The ~1KB hour reads disproportionately more. Its sizing scan reads three text columns of 3.6M rows (25s), and its 408 sort slices hold about 8,750 rows each, so each 16,384-row row group of `events` is decompressed by about two slices; the ~470B hour has 183 slices of about 19,600 rows.

**Seal memory.** Peaks over 256MiB came from #116's checkpoint hold, not the export. While a segment seals, the open segment's `checkpoint_threshold` is raised to 256MB, so its rows stay in memory (`IN_MEMORY_TABLE` in `duckdb_memory()`) for the whole seal; #116 sized that for a 20s seal. In a 470B run the new segment's `duckdb_memory()` grew from 24MB to 112MB over the 80s seal and resident memory with it, to 259MiB at the end of the seal, dropping to 130MiB within seconds of the seal finishing and the first checkpoint. With 1KB events and 200s seals the same growth reached 321-339MiB.

**Query cost of the smaller row groups.** `querybench` compared main before #128 (2b45f4c, "old") with main now (e4201c7, "new"), both built with `-tags soaksample`, on the same droplets with #128's setup otherwise: Logpond capped at 1 CPU and 2GB with `GOMEMLIMIT=240MiB` and the default config plus the `endpoint` and `status_code` facets the attribute-facet case needs, 24h of `demodata seed -per-minute 1000 -seed 42` (939k-950k events in 24 sealed segments), and `loadgen -rate 1000 -message-bytes 300` with a 5-minute prefill and kept running through the bench. Each hour one seed was made on `logpond-1kb-a` and copied byte for byte (checked by SHA-256) to every run in that hour, after removing the seed's own active segment, file and catalog row, so that each build wrote its active segment itself with its own row group size and the sealed segments were identical. On these hosts the bench ran 13-18 minutes, so the active segment held 300k rows at the start of the bench and 1.07M-1.35M at its end. `-iterations 10` rather than 20 kept two runs inside one hour window, since a seal in the middle of a bench would skew it.

Rounds 1 and 2 ran old and new side by side on the two droplets and then swapped them. They could not separate the builds: `logpond-1kb-b` ran the same build about 30% slower than `logpond-1kb-a` in the same minutes, so new/old was 1.37 in round 1 and 0.79 in round 2 for `query_24h_core` p95. Rounds 3 and 4 therefore ran old and new at the same time on the same droplet, one per CPU (`--cpuset-cpus 0` and `1`, each `--cpus 1`, with loadgen and querybench unpinned), on both droplets at once, with the CPUs swapped between the two rounds: four pairs that share the host, the minute and the seed. New/old ratios for those four pairs, then their geometric mean:

| Case | p50 ratios | p50 mean | p95 ratios | p95 mean |
| ---- | ---------- | -------- | ---------- | -------- |
| query_24h_core | 0.98, 1.03, 0.99, 1.02 | 1.00 | 0.97, 1.07, 0.86, 1.02 | 0.97 |
| query_24h_core_with_histogram | 1.03, 1.03, 1.02, 0.94 | 1.00 | 0.98, 1.01, 0.88, 0.91 | 0.94 |
| histogram_24h | 0.98, 0.94, 1.04, 1.02 | 1.00 | 0.37, 1.48, 1.16, 1.04 | 0.90 |
| query_24h_attr_eq | 1.06, 1.00, 0.95, 0.99 | 1.00 | 0.89, 0.89, 0.93, 0.93 | 0.91 |
| query_24h_attr_range | 1.00, 0.99, 1.02, 0.96 | 0.99 | 0.89, 0.95, 0.97, 0.99 | 0.95 |
| query_24h_attr_string | 0.96, 1.01, 0.94, 0.97 | 0.97 | 0.90, 0.86, 0.96, 0.95 | 0.92 |
| query_count_24h_attr | 1.04, 1.05, 0.97, 1.07 | 1.03 | 0.96, 0.79, 0.77, 0.86 | 0.84 |
| query_24h_attr_facets | 0.70, 1.03, 1.01, 0.99 | 0.92 | 0.70, 1.09, 1.15, 1.04 | 0.98 |
| query_1h_core | 0.96, 1.07, 1.02, 0.98 | 1.01 | 0.90, 1.09, 1.05, 1.22 | 1.06 |
| query_1h_attribute | 0.97, 0.99, 0.93, 1.00 | 0.97 | 1.14, 1.00, 1.01, 1.06 | 1.05 |
| query_1h_core_with_histogram | 0.86, 1.08, 0.90, 1.26 | 1.02 | 0.94, 1.10, 0.79, 1.41 | 1.04 |

The 24h cases' medians are within 3% of each other in every pair, with no direction, and their p95s, from 10 samples each, move by up to 15% either way, more often in the new build's favour. The cases under 100ms (suggest, count, parse, the 1h histogram) are dominated by scheduling noise at these sizes and are left out. So the 5-10% slowdown in #128's comparison was run-to-run variation, not a cost of the 16,384-row row groups or of anything else that changed between 2b45f4c and e4201c7. `query_24h_core_with_histogram` stays over its 2s target on these hosts with both builds (8.3-12.5s p95), as does `query_24h_core` (7.6-11.5s), because the droplets run these queries four to five times slower than #128's machine did, not because of either change.

To check the row groups alone, round 5 ran e4201c7 against the same commit with `ActiveRowGroupSize` set back to 122,880 (a local build, not pushed) in the same same-droplet way, one pair per droplet. The 122,880-row build over the 16,384-row build, p50 then p95: `query_24h_core` 1.02 and 1.02, then 1.07 and 1.04; `query_24h_core_with_histogram` 0.97 and 0.96, then 0.97 and 1.06; the attribute 24h cases 0.95-1.10 at p50. The smaller row groups cost nothing measurable in queries.

**Follow-ups suggested (not filed).** The row groups need no follow-up. Two things do:

- Bound the checkpoint hold during a seal. It is what takes a seal over 256MiB on hosts where seals take longer than 20s, and with 1KB events on any host. Raising `checkpoint_threshold` to 256MB for the whole seal trades a 40-50MB checkpoint peak for an open segment that grows by the seal's worth of events; a threshold sized in memory (for example 32MB) or a hold that ends after a fixed time would cap it. After #167 the hold sets Logpond's own checkpoint threshold instead of DuckDB's, still at 256MB.
- If seal time matters, in order of size: Parquet encoding (28-36%; compare zstd level 1 with level 3 and the file size it costs); the temporary table (17-21%; the sorted hour spills to disk uncompressed and is read back, so streaming each sorted slice straight into the Parquet writer would remove that round trip, if DuckDB keeps the order and the memory bound with one thread); the sizing scan (9-13%; it reads every message, raw and attributes value only to choose slice sizes, which a sample or the row count could estimate); the sort (21%; most ingest arrives nearly in order, so a slice already in order could skip it); and, for 1KB events, slices smaller than a row group, which make each row group decompress about twice.
