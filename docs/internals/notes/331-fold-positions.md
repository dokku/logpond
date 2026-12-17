# #331 perf: use matching positions in the fold's fallback

## What changed

The fold (#269) gives up on a segment when its `facet_scan` holds more than B matching rows, when a sealed try may not spill, when B is under 1, or when a try without a pool cannot read its memory limit. On a sealed segment the search then ran its own statement (full rows sorted for a body clause, else the keys query and the fetch), and the facets their path: the partial `facet_scan` again, then `facet_positions` (#329). A body search read the segment's bodies four times.

The fold now runs `fold_positions` (`internal/query/fold_positions.go`) in the same grant: `facet_positions` for the request's facets, with one more branch appended to its text that returns the page's keys as the fold's t 5 rows. The search's statement and the facets' path do not run on that segment: the page is fetched by position, as under B, and the facet rows fill the first pass for that sample index. A body search reads the bodies twice: the fold's partial `facet_scan` and `lp_bm`.

- **The keys branch.** `SELECT 5, k, NULL, <pos>, <file>, NULL FROM (SELECT row_number() OVER (ORDER BY <order>) ... FROM (SELECT <keys> FROM <rows> [AND (<places>)] ORDER BY <order> LIMIT <needed>))`, with the fold's own key columns, order and tie-break (`file_row_number` on a sealed file; the file and rowid on the open segment), cursor and bound clause, so the page's rows and their order are those of the fold under B and of today's search statement. `<rows>` is `src, lp_bm WHERE get_bit(lp_bm.lp_b, file_row_number::INTEGER) = 1` in the bitmap form and `src WHERE (<clause>)` otherwise, following `positionsBitmap` as `facet_positions` does. Being last in the text, its arguments come last. In the clause form a sealed file is read through `read_parquet(..., file_row_number = true)` in every pass, since the keys need the position; `facet_positions` reads plain `read_parquet` there.
- **The open segment.** `fold_positions` runs in the clause form over `events_keyed`, with insertion order on as `facet_positions` runs there (`QueryActive`), then the fold's fetch by file and rowid, with today's statement on a missing row. On the open segment `queryActive` was already keys first (`activeKeys`, then the fetch), so the saving there is the facets' partial `facet_scan` and a statement, not a read of the bodies.
- **The row bound.** A sealed file of more than `positionsMatchMaxRows` (4,194,304) rows takes today's path (`foldPositionsFits`, the one place it is read). Not measured here: #340 is diagnosing the cliff the bitmap passes hit on large hours (the `FROM src, lp_bm WHERE get_bit(...)` join, planned as a block-wise nested-loop join with the join-order pass off, whose cost grows with rows times the bitmap's size and with how sparse the matches are). The keys branch reads `lp_bm` the same way, so it carries that cost; whichever of #331 and #340 lands second moves the keys branch's `<rows>` (one line in `foldKeysSQL`) onto #340's form, and the gate onto whatever #340 keeps.
  #340 removed the bound (and `foldPositionsFits` with it): its fix reads the bitmap's rows through a semi join (`positionsRows`), the keys branch's included, and on hours of 3.9-10.9M rows `fold_positions` was 1.6-9x faster than today's path for body terms and within 1.5% of it for clause-form filters. Both of `execFoldPositions`' checks now read no row bound: `foldPositionsOn()` decides whether it runs, and the bitmap form alone whether it asks for the matches. See [340-facet-positions-cliff.md](340-facet-positions-cliff.md).
- **The cache.** In the bitmap form, on a file within the bound, `fold_positions` asks for the matches as `facet_positions` does (#332), so the entry is built one statement earlier, by the fold. In the clause form the fold already asked in its partial statement, so `found` stores "over", as the facets' path did. While another request is building the entry, `beginMatch` returns nil and the keys pass runs.
- **Matches already cached.** On a sort on `timestamp` alone with no bound, when the cache already holds the segment's rows (another request, or the same search within 60s), `fold_positions` runs without the keys branch and the fold answers "not folded": the search then reads its page from the entry (`matchSearch`, no body), and the facets still come from `fold_positions`.
- **Out of memory.** The fold marks the sample index (`facetRun.oom`): the search runs its statement, and the facets run today's separate statements under a grant of their own, without the partial `facet_scan` and a second `facet_positions` that would most likely run out of memory too. After the fold's partial `facet_scan` over B, the fold calls `mb.over()`, so the cache keeps today's "over" mark.
- **Toggles.** `facetPositionsOff` turns `fold_positions` off too; `SetFoldPositionsOffForTest` turns off only `fold_positions` (today's fallback).

## Measurements

### Executor level

`zz331_measure_test.go` (kept with the scratch files, not in the repo) ran `Executor.Run` with the six default facets on a copy of a seeded data dir (`demodata seed -span 12h -per-minute 1300`: 12 sealed hours and the open one, 663,965 events, 51,684 in the open hour), sealed reads on one thread at the pool derived for a 1-CPU, 2GB host (104MiB at 1KB, 280MiB at 8KB), the cache emptied before each request. Today's fallback (`SetFoldPositionsOffForTest`) and `fold_positions` alternated in one process, best of 9, three rounds; each cell is the median of the three bests in seconds with their low-high. Every response (events, cursor, facets), first and second pages, was the same both ways. Sorted on time, a page reads one segment (the newest, or for ascending order the oldest, so ascending runs from 04:00 to leave out the seed's short first hour); sorted on `service` it reads every hour, and 11 of the 12 fold over B. Second pages (the first page's cursor) were within a few milliseconds of the first.

| Form | Search, sort | 1KB today | 1KB new | 8KB today | 8KB new |
| --- | --- | --- | --- | --- | --- |
| bitmap | `-deadline`, time desc | 1.414 [1.407-1.422] | 1.344 [1.342-1.345] | 1.466 [1.447-1.487] | 1.372 [1.371-1.535] |
| bitmap | `-deadline`, time asc | 1.229 [1.228-1.231] | 1.201 [1.200-1.206] | 1.300 [1.300-1.310] | 1.280 [1.279-1.281] |
| bitmap | `-deadline`, service | 1.735 [1.724-1.822] | 1.298 [1.287-1.360] | 1.831 [1.828-1.891] | 1.376 [1.376-1.418] |
| clause | `level:info`, time desc | 0.821 [0.808-0.847] | 0.800 [0.794-0.829] | 0.867 [0.866-0.869] | 0.849 [0.847-0.850] |
| clause | `level:info`, time asc | 0.784 [0.784-0.785] | 0.769 [0.766-0.769] | 0.820 [0.819-0.823] | 0.804 [0.804-0.806] |
| clause | `level:info`, service | 1.026 [1.019-1.028] | 0.853 [0.849-0.855] | 1.117 [1.116-1.133] | 0.926 [0.920-0.927] |
| clause | `-@http.status_code:200`, time desc | 0.942 [0.941-0.943] | 0.920 [0.919-0.922] | 1.023 [1.018-1.034] | 1.002 [0.998-1.021] |
| clause | `-@http.status_code:200`, time asc | 0.901 [0.901-0.904] | 0.882 [0.880-0.883] | 0.949 [0.945-0.949] | 0.927 [0.924-0.928] |
| clause | `-@http.status_code:200`, service | 1.356 [1.344-1.360] | 1.124 [1.114-1.139] | 1.411 [1.407-1.412] | 1.165 [1.161-1.167] |
| under B | `deadline`, time desc | 0.403 [0.402-0.404] | 0.403 [0.402-0.403] | 0.422 [0.421-0.424] | 0.422 [0.421-0.423] |

The open hour alone (51,684 events at 1KB; at 8KB a temporary open hour of 10,000 events of demodata-like fields at the derived open limit):

| Search, time desc | 1KB today | 1KB new | 8KB today | 8KB new |
| --- | --- | --- | --- | --- |
| `-deadline` | 0.109 [0.107-0.113] | 0.100 [0.098-0.143] | 0.256 [0.251-0.259] | 0.220 [0.219-0.227] |
| `level:info` | 0.061 [0.060-0.061] | 0.055 [0.055-0.055] | 0.022 [0.022-0.023] | 0.018 [0.017-0.018] |
| `-@http.status_code:200` | 0.077 [0.076-0.077] | 0.070 [0.069-0.070] | 0.024 [0.024-0.024] | 0.019 [0.019-0.019] |

Ascending and `service` on the open hour gave the same picture. At 8KB the open hour's `level:info` and JSON cases take 18-24ms, so their 4-5ms differences are small in absolute terms; they say nothing about larger open hours.

The plan's Stage 1 (N2) asked to time the clause form's `facet_positions` over plain `read_parquet` against `parquetSource` (which adds `file_row_number`), so that column's cost would be known on its own. Stage 1 moved to executor-level `Run` timings, which include it in the clause form's "new" column, and that comparison was not run. No case of any form was slower than today by more than its own spread, so all three forms are adopted.

The 8KB sealed hours are the same files with `message` and `raw` each padded with a repeated md5 string to 16.3KB a row together, rewritten on one thread with insertion order on so the row order, and so the tie-break, the cursor and each row group's timestamps, stay the original's (checked by position). The padding compresses well, so these runs understate what decoding real 8KB bodies costs; both sides decode the same bodies.

Peak RSS of a process running only one side (macOS, where DuckDB runs without jemalloc and RSS is a high-water mark), the 8KB hours sorted on `service`, one sample each:

| Threads | `-deadline` today | new | `level:info` today | new |
| --- | --- | --- | --- | --- |
| 1 | 188MB | 200MB | 156MB | 168MB |
| 2 | 265MB | 283MB | 218MB | 245MB |
| 3 | 261MB | 270MB | 236MB | 224MB |
| 7 | 300MB | 303MB | 266MB | 269MB |

In that one sample the branch was higher in 7 of the 8 cells: +12MB for both searches at 1 thread (the 1-CPU host's case, at the top of the 6-13MB of headroom left), +18MB and +27MB at 2 threads, -12MB and +9MB at 3, +2MB and +3MB at 7. The 1KB server pairs below show nothing on Linux, but they do not test 8KB rows.

A second sample at 1 thread, on a new 8KB seed of the same shape, ran each side three times alternating and split the peak into the Go runtime's part (the heap in use, and what it holds from the OS, sampled every 2ms) and the rest, which is DuckDB's:

| 1 thread, `service` sort | today RSS | new RSS | today Go heap in use / held | new Go heap in use / held |
| --- | --- | --- | --- | --- |
| `-deadline` | 181MB [180-185] | 186MB [181-188] | 16MB / 25-26MB | 16-18MB / 26-29MB |
| `level:info` | 151MB [148-157] | 151MB [147-153] | 5MB / 13-14MB | 5MB / 13-14MB |

Here the difference is within each side's own spread (+4MB median for `-deadline`, none for `level:info`), and the Go runtime's part is the same on both sides: the same heap in use, and what it holds from the OS within a few MB. Whatever `fold_positions` adds, then, is DuckDB's: it holds `facet_positions`' state and the keys pass's top rows in one statement where today ran them apart, in the same grant, so it stays inside the grant's memory limit, which the sealed-read pool bounds. The first sample's +12MB at 1 thread did not repeat; the 2-thread cells were not resampled. The same runs timed `-deadline` at 2.33-2.41s today and 1.76-1.77s new, and `level:info` at 1.40-1.41s and 1.19-1.23s.

### Server

`page-docker.sh` (kept with the scratch files) ran main e518bff and the branch in a Linux container (`--cpus 1 -m 2g`, the default pool), each on a copy of a fresh seed with the current hour left open, both binaries within one clock hour, in two pairs: main then the branch, then the branch then main on a new seed. Each repetition is a page: the search with the default facets, its histogram, its count and one Load more, with its own range (`to` moves 1ms) so the cache starts empty, except "warm", which repeats one range. p50 of 11 after a warm-up. Every response (facets, page ids and cursor, histogram buckets and total, count, Load more ids and cursor) was the same, 480 of 480 in each pair.

| Search, sort | pair 1 main | pair 1 branch | pair 2 main | pair 2 branch |
| --- | --- | --- | --- | --- |
| `-deadline`, time desc | 1.891s | 1.878s | 1.932s | 1.909s |
| `level:info`, time desc | 1.203s | 1.184s | 1.223s | 1.200s |
| `-@http.status_code:200`, time desc | 1.350s | 1.344s | 1.383s | 1.368s |
| `deadline`, time desc (under B) | 0.645s | 0.663s | 0.652s | 0.651s |
| `-deadline`, time asc | 1.927s | 1.903s | 1.948s | 1.905s |
| `level:info`, time asc | 1.217s | 1.205s | 1.222s | 1.222s |
| `-@http.status_code:200`, time asc | 1.385s | 1.380s | 1.387s | 1.383s |
| `-deadline`, service | 2.707s | 1.978s | 2.726s | 2.031s |
| `-deadline`, time desc, warm | 1.794s | 1.777s | 1.803s | 1.815s |

A page sorted on time reads only the open hour, the one segment the fold reaches (the sealed hours' facets take #329's path as before), and those pages were unchanged within noise: the branch's differences there (0 to 43ms) are no larger than the gap between the two runs of the same binary (41ms for `-deadline` time desc on main) or the control under B, where nothing changed (+18ms in pair 1), and `level:info` ascending was not faster in pair 2. The 2-5% the executor shows on a time-sorted sealed hour is real at that level, but a server page whose newest hour is open does not reach it. Sorted on `service` every hour folds and the search is 27% faster in both pairs. The histogram, the count and Load more were unchanged. The warm path (the cache already holding a sealed hour's matches when the fold reaches it over B) does not arise on these pages and is not measured; `TestFoldPositions_WarmCache` covers it.

The process peak (VmHWM over the run) was 156.6MB and 163.7MB on main and 157.2MB and 161.1MB on the branch, within main's own spread: nothing measurable over main e518bff, which already spends 27-33MB of §8.2's 40MB query-execution headroom on #332's cache.

Not measured here: files near `positionsMatchMaxRows`, where the bitmap form's keys pass carries the `lp_bm` join cost #340 is diagnosing; these hours have at most about 78,000 rows (1,300 events a minute). #340 measured them after its fix, and removed the bound.

## Follow-ups

- Skipping the fold's partial `facet_scan` when the cache already marks the segment "over" (#329's list).
- The page's keys inside `lp_bm` itself (`min_by`/`max_by` with n, for a sort on time alone), which would drop the keys pass.
