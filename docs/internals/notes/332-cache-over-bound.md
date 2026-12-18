# #332 perf: cache matches for segments over the facet bound

## What changed

A sealed segment with more matching rows than `facet_scan`'s bound B used to get the match cache's "over" mark, so the histogram, the count and Load more of the same search read the segment's bodies again. Now `facet_positions` (#329), the statement that counts the facets there, also returns the matching rows when at most 131,072 rows match, and the segment gets an entry like any other. The readers (`matchHistogram`, `matchCount`, `matchSearch`) are unchanged apart from reading the packed rows.

- **Bitmap form only.** `facet_positions` returns the matches only when it uses the bitmap (`lp_bm`): a filter reading `message`, `raw`, or `attributes` as JSON that no facet reads. In that form the extra pass reads only `timestamp` and `file_row_number`, over every row of the file. In the other form (a JSON filter whose facets also read `attributes`, or a file over 1,000,000,000 rows), the pass evaluates the filter again. On the 10-CPU Mac that was +130ms over the 12 seeded hours for `NOT status_code = '200'`, against the 0.13s histogram and 14ms Load more it saves, so the page came out even and the search about 20% slower. The lead chose to leave that form as it was, with the "over" mark.
- **Two rows of text (until #349).** `lp_bm` also takes the first matching time (`MIN(epoch_ms("timestamp"))`). The statement adds a t 6 row, `string_agg` of each match's time less that first time, in position order, with `COUNT(*)`. It also adds a t 7 row, the bitmap's bytes in base64 (`to_base64(lp_b::BLOB)`), with its length in bits. Both are gated on `lp_bm.lp_n <= 131072`. The BLOB's first (8 - length % 8) % 8 bits are padding, which DuckDB sets to 0 (a 3,003-row file in the tests checks this). The parse walks the set bits: bit i after the padding is a match at position i, and it takes the next time. Together they fill the entry's preallocated slices. Nothing keeps the text after the parse. #349 dropped the t 7 row: t 6 now carries each match's position with its time (`position:time` pairs in position order), so the text grows with the matches rather than the file's rows; text rather than a row a match still holds for the reason below. See [349-matches-36m.md](349-matches-36m.md).
  - Why text, not a row a match: `facet_scan` returns one row a match, and handing a row to Go through `database/sql` costs about 400ns. Over 603,362 matches, a row a match made the statement 0.24s slower, against the 0.16s histogram it saves.
  - The first text version, one `"ms,pos"` pair a match at about 20 bytes each, cost 0.05s in a prototype (`scanFacetScan` included, best of 9, 2 threads, 128MB).
  - The bitmap as `'0'`/`'1'` text (v2) was a byte a file row, about 2 bytes of Go heap a file row after the driver's copies. The review measured 8.9MB of Go allocations on a 3,600,000-row file with 72,000 matches. In base64 the bitmap is a sixth of a byte a file row, and the same statement allocated 2.9MB: 1.2MB for the bitmap and 1.7MB for the times (below).
- **Only files of at most 4,194,304 rows.** `facet_positions` asks for the matches only on a file of at most 32 × 131,072 rows (`positionsMatchMaxRows`). The pass over the file's times grows with the file's rows, not its matches, and faster than the rows: like each of the statement's passes over the bitmap, it slows sharply between 4.3M and 6.5M rows. The prototype ran `facet_positions` for `deadline` on one thread with a 100MB limit on the seeded large hours (below), with the matches asked for and without, against the histogram's statement for the same file. Within the bound the bitmap is at most 512KiB, 700KB in base64.
  #340 found the cause and removed the bound: each pass over the bitmap, t 6's included, was a plain join with `lp_bm` that copied the bitmap once a matching row when few rows of a chunk matched, so its cost grew with how sparse the matches were times the bitmap's size, not with the file's rows. Through a semi join t 6 costs 13-27% of the histogram on hours of 3.9-10.9M rows. See [340-facet-positions-cliff.md](340-facet-positions-cliff.md).

| file rows | matches | without | with | the pass | histogram |
| --- | --- | --- | --- | --- | --- |
| 1,904,504 | 14,242 | 0.82s | 0.92s | +0.10s | 0.64s |
| 3,655,189 | 27,576 | 1.83s | 2.15s | +0.32s | 1.37s |
| 4,287,556 | 32,473 | 2.32s | 2.82s | +0.50s | 1.44s |
| 6,521,623 | 121,035 | 8.92s | 12.20s | +3.28s | 2.21s |

  At 6.5M rows the pass costs more than the histogram it saves. At 4.3M it costs a third of the histogram, and at the PRD's 3.6M an hour about a quarter. The bound sits between the two.
- **Entries are 8 bytes a row.** Every entry, under B too, holds a `uint32` position and an `int32` time in milliseconds from the segment's earliest match (`matchRows`), and it is charged 512 plus 8 bytes a row (`matchRowBytes`). It used to be two `int64`s at 16. The width the statements reserve for the rows they return (`matchScanRowBytes`) stays 16, since DuckDB returns BIGINTs. `facet_scan`'s rows are packed after its scan. Several cases pack nothing: a position past `uint32`, matches spanning more than 2^31 ms (about 24.8 days, which a sealed hour can't reach unless its times are odd), and an offset in `facet_positions`' text outside `int32`. The build is then marked "over", from either statement, since both asked for the rows, and today's statements run. The cache's limit is in bytes (L_read / 8), so halving the row holds twice the rows in the same bytes. On the page measured below the cache is full either way, so the halving shows as about 4MB less peak rather than half the entries' bytes.
- **A short or malformed text keeps nothing.** The statement keeps no matches (a debug line), the build is marked "over", and the facets stand, unless all of these hold: the bitmap is valid base64 of as many bytes as its length needs with no padding bit set, it holds exactly as many set bits as `COUNT(*)`, the times hold one number for each, and their count equals t 0's matching rows. A row whose `timestamp` is NULL is one way this fails: `string_agg` skips it. `facet_scan`'s rows would give such a row time 0, which now fails to pack against an hour's times. The schema doesn't allow NULL timestamps.
- **`facet_positions` replaces `facet_scan`'s mark.** The partial `facet_scan` over B still marks the build "over" (`mb.over()`). `found` then takes `facet_positions`' rows over it. If `facet_positions` runs out of memory, the mark stays, as before. `facet_positions` also asks on the paths where `facet_scan` does not run (a try that may not spill, B under 1), which used to store nothing.
- **The fold over B leaves no mark.** It used to store "over", which kept the facets' statement that follows on the same segment from building an entry. Now it stores nothing, and the facets' statement stores the entry, or "over" past 131,072 matches or in the clause form. This has two side effects. First, the facets' `facet_scan` now asks for matches on the fold's segments too, so its w is 16 bytes larger and its B a little smaller, and a few segments move from `facet_scan` to `facet_positions` (the JSON clause on the 1-CPU container: 13 segments over B a request instead of 12). Second, a histogram from another request, on a segment with more than 131,072 matches, now waits for the facets' build (up to what is left of its first wait) where it used to see "over" at once. The page sends the histogram after the search, so the page itself never hits this wait.
- **`facet_scan` asks only for rows it can use.** Over B its t 6 rows are thrown away, yet it returned up to B + 1 of them whenever B + 1 <= 131,072. It now gates t 6 on min(match, B), and `matched` is `rows <= min(match, B)`.
- Debug lines name each segment whose matches were kept or marked over, and each one a reader found taken back by the sealed-read pool.

## Measurements

`page.sh` and `page-docker.sh` (kept with the scratch files, not in the repo) ran the #329 seeded data (`demodata seed -span 12h -per-minute 1300`: 12 sealed hours, 603,362 events in range) with the six default facets. Each repetition is a page as the Search view sends it: the search with facets, then its histogram, its count and one Load more (`/ui/load-more` with the search's cursor). The range is 2026-12-16T00:00Z to 2026-12-17T02:59:59.9xx, so Load more lands on the 02:00 hour, over B. Each repetition has its own range (`to` moves 1ms), so it starts with no entries. Earlier repetitions' entries stay held for their 60s, as they would for a user's earlier searches. Times are the p50 of 11 after a warm-up, main 904dc3a against the branch, on a fresh copy of the data dir for each. Every response (facets, page ids and cursor, histogram buckets and total, count, Load more ids and cursor) was the same on main and the branch, 144 of 144 in every pair. Each run took its own `maker-check` lock.

The target host is a Linux container (`--cpus 1 -m 2g`, `host_cpus` 1, so sealed reads run on one thread) at the default 109MB pool. Memory is read 3s after each case's last request: `heap_alloc` and `heap_sys - heap_released` from `/metrics`, and VmRSS and VmHWM from `/proc/1/status` (VmHWM is the process's peak over the whole run).

`-deadline` (603,362 matches, every sealed hour over B and under 131,072), first pair:

| | search | histogram | count | Load more | page |
| --- | --- | --- | --- | --- | --- |
| main | 1.723s | 0.325s | 0.018s | 0.028s | 2.094s |
| branch | 1.726s | 0.007s | 0.002s | 0.015s | 1.750s |

The second pair: main 1.744s, 0.329s, 0.019s, 0.031s (2.123s); the branch 1.723s, 0.007s, 0.002s, 0.016s (1.748s). The branch kept 144 entries (12 a request), and no reader found one taken back. `-@http.status_code:200` (the clause form) is marked over on the branch and unchanged: search 1.294s against 1.239s, histogram 0.270s on both. `deadline` (under B, the control) is unchanged: 0.548s against 0.570s, and 0.554s on both in the second pair.

Memory after the `-deadline` case, first pair, with v1 (one-row pairs, 16-byte entries) and v2 (bitmap and offsets, 16-byte entries) from earlier runs:

| | heap_alloc | heap_sys - released | VmRSS | VmHWM | extra peak |
| --- | --- | --- | --- | --- | --- |
| main | 3.8MB | 7.0MB | 85MB | 116MB | |
| v1 | 22.4MB | 40.0MB | 125MB | 156MB | +39MB (+47MB in an earlier pair) |
| v2 | 22.3MB | 38.8MB | 120MB | 154MB | +36MB |
| v3 (8-byte entries) | 32.0MB | 39.5MB | 123MB | 152MB | +35.5MB |
| branch (v4, base64 bitmap and the row bound), its own pair | 28.9MB | 36.7MB | 122MB | 149MB | +33MB against main's 115.6MB |

In the second pair the branch peaked at 142MB against main's 115MB (+27MB), with `heap_sys - released` at 37.2MB against 7.7MB. Both pairs are inside §8.2's 40MB query-execution headroom. The extra is the Go heap: entries up to the cache's 13.6MB share, the GC's headroom over them (GOGC 100 puts the next collection at about twice the live heap), and each statement's text until it is collected. DuckDB and the allocator add about 5MB. The `heap_alloc` snapshot includes garbage not yet collected, so it moves between runs.

With v4 the small hours gave the branch 1.521s, 0.006s, 0.001s and 0.016s (1.54s) against main's 1.709s, 0.317s, 0.019s and 0.028s (2.07s), and every response was the same, 144 of 144. The search was faster than main's in that pair, which is noise: the machine's load changed between the runs.

Large hours: `demodata seed -span 4h -per-minute 170000` gave sealed hours of 1,904,504 (part of an hour), 3,655,189, 4,287,556 and 6,521,623 events (16.4M in range), with the same config and container. Each case ran 5 repetitions after a warm-up. For `deadline` (195,319 matches, 14,000-121,000 an hour, every hour over B), the two hours within the row bound kept entries and the other two were marked over:

| | search | histogram | count | Load more | page |
| --- | --- | --- | --- | --- | --- |
| main | 44.84s | 6.04s | 0.56s | 2.95s | 54.39s |
| branch (v4) | 46.34s | 4.45s | 0.54s | 2.77s | 54.10s |
| branch without the row bound | 54.26s | 0.004s | 0.001s | 0.03s | 54.30s |

Main took 47.16s for the same search in another run, so the search's run-to-run noise is about ±1.5s. The prototype puts the bound's cost at about 0.4s (the 1.9M and 3.66M hours). Without the bound, the 6.5M hour's pass made the search 7-9s slower, which the histogram, count and Load more won back. The count and Load more still read the hours that kept no entry. `-deadline` (16.2M matches, over 131,072 in every hour) asks for nothing and is unchanged: 31.31s and 6.75s against 31.70s and 6.83s. Every response was the same, 48 of 48. The process peak in these runs, 1.85GB on main and the branch alike, comes from the `deadline` search over these hours, not from the cache. Go's heap ended at 19-27MB `heap_sys` on both. That peak was DuckDB outside `memory_limit` in the plain join #340 replaced; on main after #340 the same search peaks at 164-168MB (see [341-search-memory.md](341-search-memory.md)).

The 10-CPU Mac at the default pool (v1, one pair): 144 entries kept, and 120 of the histogram's lookups found theirs taken back (#269's N2: later statements are granted nearly the whole pool). `-deadline` search 1.177s against 1.149s, histogram 0.156s against 0.121s, count and Load more unchanged. The +50ms the prototype measured for the search does not show above noise.

The 10-CPU Mac with `memory_limits.sealed_reads` at 1GB (v1, one pair): `-deadline` search 0.752s against 0.641s, histogram 0.070s against 0.005s, count 0.001s and Load more 0.013s on both, none taken back. At this pool the JSON clause is under B on every hour (0.361s against 0.362s).

## Follow-ups

- `facet_scan`'s own t 6 in the text form: under B it still returns up to 131,072 rows at about 400ns each, through int64 slices that are then packed.
- Entries taken back under load: at the default pool on a many-core host, every later statement is granted nearly the whole pool and takes the holds back (#269's N2), so large entries rarely reach the histogram.
- The cache's memory is its share (L_read / 8) plus the Go GC's headroom over it, whatever the row size. A smaller share on small pools would cut it, at the cost of entries leaving sooner.
- The bitmap's passes slow sharply on large files: `facet_positions` without the matches took 8.9s on the 6.5M-row hour against 2.3s at 4.3M, where the histogram's statement, which evaluates the clause, took 2.2s. Passing the bitmap differently, or the clause form past some size, may help #329's statement as well as this pass.
- #329's remaining follow-ups (`fold_positions`, skipping the partial `facet_scan` on a segment marked over, the bitmap for the second pass, `facet_positions` for filters on time alone) are unchanged.
