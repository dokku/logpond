# #162 Seal a full hour of 1KB events within budget

## Done when: the seal's memory

The issue's done-when asked for a full-hour seal of 1KB events within the 256MiB budget. No variant measured got there on both fillers (see the soak below), so the user changed it ("Budget through seals"): 256MiB stays the steady budget for 1KB events, and a full-hour seal of 1KB events has a ceiling of 280.1MiB, the worst median of the build that shipped (random filler, an hour written in order). The PRD (§8.2, §8.6) and docs/soak-test.md state both.

## Runs found at seal time, then dropped

The plan's first draft tracked in-order runs as events were written. The user chose to detect them at seal time instead, so ingest stayed unchanged. The seal read the window's timestamps with their file and row position (`events_keyed`, `lp_file` and `lp_row`), found the runs of rows already stored in timestamp order, and copied a time slice run by run when a cost model said that was cheaper than sorting it.

Copying a slice's runs as one `SELECT ... UNION ALL SELECT ...` did not write the branches in order on DuckDB 1.4.1, even on one thread with `preserve_insertion_order=true`, so each run piece was written on its own.

On the soak droplets the run path peaked 27-42MiB higher than sorting every slice, and was about as fast (round B below). The user dropped it ("Drop it"): the seal sorts every slice. One hour was slower without runs: random filler written in order, 330.7s against the run path's 297.4s (11%), where the run path's own three runs took 290.4s, 297.4s and 332.7s.

## Ordered Parquet parts

Appending the sorted slices to a temporary table and exporting that, as before #162, held the seal over budget, and the table's spill was most of its time. The user chose intermediate files: each sorted slice is written with `COPY ... TO <spill folder>/logpond-seal-parts/<n>.parquet` (snappy, insertion order kept), and the sealed file is one `COPY` of `read_parquet([parts in order])`. The parts are removed when the seal ends, whether it succeeded or not, and the startup sweep removes a leftover `<id>.duckdb.tmp/logpond-seal-parts`. The parts count against the seal's spill cap; a seal whose parts pass it fails as a full disk, without the open-limit retry.

The final copy keeps insertion order. A copy without it (`LOGPOND_SOAK_SEAL_COPY=bytes`) relies on one thread reading the parts in order, which a footer check (`checkRowGroupOrder`, each row group's timestamp minimum at or after the previous group's maximum) confirms. Measured on the copy step, two runs and more a side, the two were within noise (sort-only at 48MB, in-order hours: 55.1s against 58.1s fixed, 154.2s against 151.1s random), so the tie-break keeps insertion order. Both write the same row groups, so the largest chunk and row group count are the same.

## Sizes DuckDB picks

- Slices are 8MB of rows, not 16MB: a sorted part (`COPY` with `ORDER BY`) ran out of memory at 64MB on a slice whose approximate bounds held about twice its share.
- While the run path counted each slice's rows, one `histogram` call with literal `TIMESTAMP` boundaries did it: with parameter boundaries DuckDB rebuilt the list for every row (15s on an hour), and `histogram` omits empty bins, so its counts had to be matched to slices by bin key. Filtering the run pieces with an `IN` list of hundreds of slices was slow too. Neither is needed without the run path.
- DuckDB 1.4.1 cuts a part's row groups at about 8MB whatever `ROW_GROUP_SIZE` says (about 250 rows at 32KB).
- Read back from the parts, chunks end where the parts' row groups do, short at each part's end, and the writer closes a row group at the first chunk that reaches `ROW_GROUP_SIZE`. Left to the writer's byte estimate, the sealed file's 1KB row groups grew 40% past their size when sealed from the table (largest `message` chunk 5.47MB against 3.65MB). The order-keeping writer cuts the parts only between chunks, so a part row group can't be made smaller than a chunk, and the sealed row groups can't be both exactly the old size and as few. Three counts were tried on the f60 and r15 fixtures:
  - One chunk short of the old cut, plus one: the largest chunk matched main's (3.646MB), but short chunks at part ends left 30-37% more row groups (1,201 against 879 on f60), and sealed reads were 7-25% slower on f60 and 9-13% on r15. A copy of main's file at zstd 1 with main's row groups read as fast as main, so the row groups, not the zstd level, cost the time.
  - The old cut (kept, the user's decision, "Full row count", then "Keep full row count"): 766 row groups on f60 and 181 on r15, fewer than main's 879 and 220, and a largest chunk up to twice main's (5.47MB, a nextpow2 of 8MiB instead of 4MiB). The fetch's footer need went from 41MiB to 49MiB on f60 and from 49MiB to 65MiB on r15. At the 109MB pool derived for 1KB, r15's fetch now gets `1 + (109 - 65) / 65` = 1 thread where main's got 2; f60's keeps 2. Medians of 10, two rounds, the same binary serving each file:

    | Query | f60 main | f60 #162 | r15 main | r15 #162 |
    | --- | --- | --- | --- | --- |
    | All events, 100 | 290-294ms | 256-266ms | 86-96ms | 77-81ms |
    | `level:error` | 243-253ms | 221-234ms | 76-86ms | 68-72ms |
    | `@user_id:>9990` | 955-967ms | 947-954ms | 374-380ms | 448-461ms |
    | Count `level:error` | 33-34ms | 30ms | 17ms | 16ms |
    | Histogram `level:error` | 55-56ms | 52-55ms | 21-22ms | 19ms |
    | Server peak RSS | 202MiB | 220-221MiB | 149-155MiB | 142-145MiB |

    No statement was skipped as too large, ran out of memory or was retried.
  - Wide rows (over 8MB/2,048) get 2,048 rows, so a row group holds 2,048 rows up to one part row group more, never fewer than before. A first version kept them at or under 2,048 rows, and `TestRead173_LargeEventsSizeTheLimit` caught the risk: its 32KB row group of 31.8MB rounded to a 32MiB need and the read ran out of memory, where the old 33.6MB rounded to 64MiB. `TestSealedReads_OneThreadFallback` now seals 2,600 rows instead of 2,100, since 2,100 rows of 32KB events can now fit one row group and the test needs two.

## zstd level 1

The user chose to seal at zstd level 1. The level is written to the footer as `logpond_zstd_level`, and the archive manifest reads `compression_level` from it; a file without the key was sealed at 3.

## Soak: round A

The hours were prebuilt on the `s-2vcpu-4gb` soak droplets with main (b4bc84f): loadgen at 6,000/s for 10 minutes into an open segment, at concurrency 1 (in order, `c1`) and 8 (`c8`), with fixed filler (`-message-bytes 830 -fixed-filler`, 3,451,850 rows at c1) and random filler (`-event-bytes 1024`, 3,414,300 rows at c1). Each run copies a prebuilt hour in as the window two hours back, starts Logpond (`--memory 2g --cpus 1`, `GOMEMLIMIT=240MiB`, the soak sampler at 1s) beside loadgen at 1,000/s, waits for the seal and keeps ingesting 150 seconds. The peak is the sampler's `rss_hwm_kib` during the seal; `anon` is its anonymous part. Main is 6a7e60b, the branch 3acd6ec, with the run path ("runs and sorts") and without it (`LOGPOND_SOAK_SEAL_PATH=sortonly`, "sort only", the build that shipped). One run each on the c1 hours; a run that retried at the open limit counts as failed.

| Fixed filler | Seal | Peak | anon | Sealed |
| --- | --- | --- | --- | --- |
| main | 161.4s | 267.6MiB | 197.3MiB | 103.3MB |
| runs and sorts | 147.7s | 288.6MiB | 226.0MiB | 96.0MB |
| the same, copy without insertion order | 137.6s | 284.2MiB | 218.3MiB | 96.0MB |
| sort only | 139.3s | 261.4MiB | 187.9MiB | 96.1MB |
| runs and sorts at 48MB | 130.9s | 276.3MiB | 199.6MiB | 95.8MB |
| sort only at 48MB | 149.6s | 239.6MiB | 172.2MiB | 95.8MB |
| sort only at 32MB | failed: the copy ran out of memory and retried | | | |

| Random filler | Seal | Peak | anon | Sealed |
| --- | --- | --- | --- | --- |
| main | 387.2s | 290.8MiB | 229.8MiB | 2,211MB |
| runs and sorts | 332.7s | 330.9MiB | 264.7MiB | 2,575MB |
| the same, copy without insertion order | 341.1s | 305.5MiB | 246.1MiB | 2,575MB |
| sort only | 354.2s | 280.1MiB | 222.6MiB | 2,576MB |
| runs and sorts at 48MB | 338.7s | 280.1MiB | 236.9MiB | 2,575MB |
| sort only at 48MB | 360.9s | 267.1MiB | 204.1MiB | 2,575MB |
| sort only at 32MB | failed: the copy ran out of memory and retried | | | |

The parts took 515MiB of disk at their largest on the fixed hour and 4,858MiB (4.74GiB) on the random one. Sealed files are 16.5% larger with random filler at zstd 1 and 7% smaller with fixed filler. No variant was under 256MiB on both fillers, so round B ran main and the two lowest peaks within 10% of the runs-and-sorts seal time: sort only, at 64MB and at 48MB.

## Soak: round B

Three runs of each build on the hour written in order (`c1`, round A's run counted) and the one written by 8 clients (`c8`), on both fillers; medians, with the gap to 256MiB. No run failed or retried at the open limit.

| Fixed filler | c1 seal | c1 peak | c8 seal | c8 peak |
| --- | --- | --- | --- | --- |
| main | 182.3s | 267.6MiB (+11.6) | 192.2s | 257.0MiB (+1.0) |
| runs and sorts | 147.7s | 288.5MiB (+32.5) | 153.9s | 296.3MiB (+40.3) |
| sort only (shipped) | 148.7s | 261.4MiB (+5.4) | 151.0s | 260.4MiB (+4.4) |
| sort only at 48MB | 155.3s | 241.0MiB (-15.0) | 158.8s | 242.3MiB (-13.7) |

| Random filler | c1 seal | c1 peak | c8 seal | c8 peak |
| --- | --- | --- | --- | --- |
| main | 411.7s | 290.8MiB (+34.8) | 397.4s | 293.7MiB (+37.7) |
| runs and sorts | 297.4s | 311.9MiB (+55.9) | 316.8s | 317.2MiB (+61.2) |
| sort only (shipped) | 330.7s | 280.1MiB (+24.1) | 313.1s | 275.1MiB (+19.1) |
| sort only at 48MB | 345.8s | 265.2MiB (+9.2) | 340.4s | 258.3MiB (+2.3) |

Peaks spread over the three runs by up to 21MiB for main, 28MiB for runs and sorts, 14MiB for sort only and 9MiB at 48MB. Against main, sort only is no worse (fixed c8 is 3.4MiB over main's median, inside the 8MiB margin, the others 6-19MiB lower) and seals 18-21% faster. The user kept the 64MB seal limit ("Keep 64MB"): 48MB peaked 15-20MiB lower and sealed 4-9% slower.

## Parts on disk in round B

The shipped build's parts peaked at 517MiB (in order) and 535MiB (8 clients) on the fixed hours, 5.6 times the 96-100MB sealed files, and at 4,859MiB and 5,005MiB on the random hours, about twice the 2,576-2,654MB sealed files. Snappy parts lose most to zstd on repetitive events.

## Review follow-ups

With a relative `data_dir` a segment's `temp_directory` is relative, and the first version then wrote the parts to the system temp folder, off the data volume and out of the startup sweep's reach. The parts now go to the connection's own spill folder whatever its form: `SpillDir` of a segment's path, or a private instance's `PrivateOptions.TempDir`; only a bare in-memory instance uses a new system temp folder. The parts cap is checked after each part, so while a part sorts or the final copy runs, the parts and DuckDB's spill can pass the cap by up to the parts' size; the doc comment says so rather than lowering DuckDB's cap before the copy, since the slices sort in memory and the copy streams.
