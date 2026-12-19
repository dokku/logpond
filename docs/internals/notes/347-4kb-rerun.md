# #347 test: rerun the 4KB cases a seal disturbed

#142 left fourteen 4KB query figures without a budget, because they probably ran while an hour was sealing or in a disturbed run (PRD §8.6.4, the cells marked †), and kept a budget on the open hour's attribute filter, whose last iterations may have overlapped a seal. This ticket rebuilt the seven 4KB hours and reran those cases with ingest at 1,000/s and no seal running, plus four cases that already had clean figures, to check the new figures can stand beside #142's. PRD §8.6.4 now has every 4KB cell measured, with a budget of the p95 plus 25% wherever §8.1's target is missed. The user accepted the 4KB budgets, #142's and these.

## Setup and how it differs from #142

- **Droplet.** `logpond-32kb-a` (4 vCPUs on 4 cores, 8GB, 500GiB volume), as in #142. `logpond-32kb-b`, #142's client host, no longer exists, and the other droplets were busy with #362. So loadgen and querybench ran on 32kb-a too, pinned off Logpond's CPUs, as #161 did on 1kb-a. The container had `--cpuset-cpus 0,1 --cpus 2 --memory 3g`, and the clients ran under `taskset -c 2,3`. They sent to the container's bridge address, not a published port, so no `docker-proxy` used CPU outside the pin. #142 gave the container a 2-CPU quota spread over 4 cores, and its clients reached it over the private network. The bridge's shorter round trip matters only for the millisecond cases (parse, field suggestion).
- **Derived limits.** These match #142's 4KB setup, so pinning derived the same values as the quota: `host_cpus` 2 and `memory_limits.sealed_reads` 361MB (360,710,144 bytes), with 2 sealed-read threads, 1 open thread and 1 seal thread. Also `memory_limits.duckdb` 128MB, `memory_limits.seal` 134MB, an 81.9MB ring buffer and `GOMEMLIMIT` 296MB. The config was one `default` source, `expected_load` at 4KB and 1,000/s, 1h windows and no retention, so nothing could delete the prebuilt hours.
- **Code.** The hours were sealed by main at 28bb852 and measured on main at 507497e, after #366. #366 changes a sealed read's grant only for a statement that reads a column only as a filter, and only when that column's two-page boundary peak is over its need. None of these cases has a free-text term or a `message`/`raw` filter. Their filter columns are `level` and the small `attributes` chunks, so #366 should not change their grants. The container logged no out-of-memory or retry warning during the runs. At 4KB, seals run on one thread on both commits (#322 derives two only from 32KB), so the sealed files are what 507497e would write.
- **The hours.** Seven hours, 08:00-15:00 on 18 December, each written with `soakseg -rate 1000 -span 1h -message-bytes 3914 -filler random -threads 2 -seed <42 + hour>` and sealed by Logpond in the container above. #142's soakseg flags were not recorded. Hour 08 was checked before the rest were sealed (DuckDB over its sealed Parquet; the output is kept with the run's raw files):

  | | Hour 08 | #142 |
  | --- | --- | --- |
  | Rows | 3,600,000 | 3,600,000 |
  | Sealed size | 16.70GB | 16.7GB |
  | Row groups | 1,729 (1,316-3,065 rows) | not recorded |
  | Raw line length | 4,081.7 bytes mean (4,074-4,083) | about 4KB |

  Every hour came to 3,600,000 rows and 16.70GB. The seals took 1,102-1,324s, but the first four ran while soakseg built the later hours on the other two CPUs, so they are not comparable with #142's 1,336-1,937s seals beside ingest. The prebuilt hours are random letters, as in #142. loadgen sends random words (its default), so the live hours sealed smaller: 11.86GB for about 3,598,500 rows.
- **Ingest.** `loadgen -rate 1000 -event-bytes 4096` ran from 03:00:00 to 06:00 UTC on 19 December. It accepted 10,628,450 events (987/s on average), with a p99 of 36.2ms over the run and 2,652 backpressure `429`s. All of the `429`s came from 05:40 to 05:59, while the open hour's attribute filter and core-column query ran late in the hour, where they read most. #142 recorded 2,519 `429`s under the same kind of searches.

## Keeping seals out

A live hour seals from a minute past the next hour: hour 03 sealed from 04:01:53 to 04:23:52 (1,319s) and hour 04 from 05:01:53 to 05:21:32 (1,179s). The schedule used three hours:

| Hour | Seal running | Cases |
| --- | --- | --- |
| 03:00 (H0), loadgen's first hour | none: the hour before had no live data, and the seven prebuilt hours were already sealed | 24h cases and the sealed-hour anchor, 03:05-03:22 |
| 04:00 (H1) | hour 03's, until 04:23:52 | open-hour cases, 04:24-04:26 and again 04:40-04:43 |
| 05:00 (H2) | hour 04's, until 05:21:32 | open-hour attribute filter and core-column anchor, 05:21-05:35 and again 05:36-05:58 |

A gate script ran one `querybench -only <case> -strict=false` at a time. It held each case back while a seal was running or pending: the previous window's file was still in `segments/active/`, the log had no `sealed segment` line for it yet, a `segment-*.parquet.tmp` or `*.spill` file was in `segments/tmp/`, or a seal was delayed for disk. It also held back any case that would not end before :58:30. It ignored the open segment's own `.duckdb.tmp` spill folder, which is not a seal. Afterwards, the end time minus the duration of every `sealed segment` line showed that no case overlapped a seal. No case had an error.

The volume's free space crossed Logpond's low watermark during hour 04's seal (05:01:54 to 05:21:36, about 194GB free against a 114GB watermark while the seal held 91GB) and logged a warning. No seal was delayed, and no case ran in that window.

## Results

p95 is querybench's value at index ⌊(n − 1) × 0.95⌋ of the sorted latencies, each timed to the last byte of its body: the 19th of 20, the 9th of 10 and the 4th of 5. No warm-up was dropped. The 24h estimates scale the seven hours by 24/7 (§8.6.2's per-row bound). The budget is the p95, or the estimate at 24h, plus 25% where the target is missed.

**Open hour, 1h.** For each case the second pass, later in the hour, gives the cell in §8.6.4, since the open hour holds more there. #142's clean open-hour batch also ran 31-48 minutes into its hour.

| Case | Target | Iterations | Minute | p50 | p95 | Budget | Earlier pass (minute, p95) | #142, † but the last row |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `query_count_1h` | 100ms | 20 | 40 | 10.1ms | 28.5ms | 100ms | 24, 13.5ms | 471ms |
| `histogram_1h` | 500ms | 20 | 40 | 545ms | 1.27s | 1.59s | 24, 840ms | 441ms |
| `search_suggest_field` | 100ms | 20 | 40 | 0.39ms | 7.1ms | 100ms | 24, 0.42ms | 6.6ms |
| `search_suggest_value` | 100ms | 20 | 40 | 696ms | 1.32s | 1.65s | 24, 1.23s | 3.22s |
| `search_suggest_attr_value` | 100ms | 20 | 41 | 4.35s | 4.81s | 6.02s | 25, 4.01s | 14.4s |
| `query_1h_attr_eq` | 2.5s | 20 | 40 | 2.07s | 2.95s | 3.69s | 24, 2.27s | 8.18s |
| `parse_query` | 5ms | 20 | 40 | 0.87ms | 2.3ms | 5ms | 24, 0.51ms | 1.5ms |
| `query_1h_attribute` | 2.5s | 10 | 36 | 68.7s | 75.7s | 94.6s | 21, 40.1s | 81.9s (20 iterations, not †) |

`query_1h_attribute` ran 10 iterations, not #142's 20: 20 iterations at about 75s each do not fit the time a window leaves after the previous hour's seal. §8.6.4 now says so.

**24h, over the seven prebuilt hours (`-end 2026-12-18T15:00:00Z`), 5 iterations, 03:05-03:13.**

| Case | Target | p50 | p95, 7 hours | Estimated, 24 hours | Budget | #142 †, 7 hours |
| --- | --- | --- | --- | --- | --- | --- |
| `histogram_24h` | 2s | 4.4ms | 4.4ms | 15.2ms | 2s | 7.2ms |
| `histogram_24h_all` | 2s | 3.1ms | 3.1ms | 10.8ms | 2s | 2.6ms |
| `query_24h_attr_range` | 10s | 18.9s | 19.7s | 67.6s | 84.6s | 87.8s |
| `query_count_24h_attr` | 500ms | 19.3s | 20.0s | 68.6s | 85.8s | 77.5s |
| `query_24h_attr_string` | 10s | 21.6s | 22.7s | 77.9s | 97.3s | 44.8s |
| `query_24h_core_with_histogram` | 2s | 13.4s | 13.6s | 46.5s | 58.1s | 16.6s |
| `query_24h_core_with_histogram_all` | 2s | 12.4s | 12.9s | 44.2s | 55.3s | 12.2s |

The 24h attribute cases match no rows on the prebuilt soakseg hours: they have no `http.status_code` or `http.endpoint`, and `duration_ms` never reaches 20,000. So they time a full scan, as they did in #142 on the same generator. The open hour's attribute filter (`@user_id:>500 @duration_ms:>1000`) does return rows.

**Anchors.** These are cases with clean #142 figures, rerun beside the others. The rule was within 25% of #142.

| Case | Iterations | Runs, p95 (p50) | #142 p95 | Against #142 |
| --- | --- | --- | --- | --- |
| `query_24h_core` | 5 | 17.8s (17.7s) | 19.4s | -8% |
| `query_24h_attr_eq` | 5 | 33.5s (32.9s) | 34.4s | -3% |
| `query_1h_core`, sealed hour | 20 | 4.11s (3.34s), 3.56s (2.85s), 3.15s (2.29s) | 3.18s | median +12% |
| `query_1h_core`, open hour | 10 | 61.2s (60.3s) at minute 48; 44.8s (41.0s) at minute 28 | 53.9s | +13% at minute 48 |

The sealed hour's first run was +29%. It was the first 1h read of that hour, after the 24h block. Two more runs a few minutes later in the same seal-free hour gave +12% and -1%. The user chose to read the anchor as within the rule, by the median of the three, so only the † cells change.

## Budgets

PRD §8.6.4's 4KB open-hour column and 24h column now carry the cells above. Where §8.1's target is met the budget is the target: count, field suggestion and parse on the open hour, and both 24h histograms. The other ten cells get the measured or estimated p95 plus 25%, in bold. The 24h core-column and attribute-equality rows keep #142's figures, which the anchors confirmed. The user accepted the 4KB budgets, those and #142's.
