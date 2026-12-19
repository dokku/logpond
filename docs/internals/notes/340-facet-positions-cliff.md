# #340 perf: find facet_positions' cliff on large hours

## What changed

`facet_positions` (#329) in its bitmap form, and #331's `fold_positions` with it, slowed sharply on large sealed hours. #332 met this as a cliff "between 4.3M and 6.5M rows" and gated the matches on 4,194,304 rows (`positionsMatchMaxRows`), and #331 gated `fold_positions` on the same bound (`foldPositionsFits`).

- **The cause.** Each pass over the bitmap read `FROM src, lp_bm WHERE get_bit(lp_bm.lp_b, file_row_number::INTEGER) = 1`. With `join_order` off (#305), DuckDB plans it as a block-wise nested-loop join of the Parquet scan against the one-row CTE. A join output under 64 rows goes into DuckDB's caching operator, whose append flattens the one-row side, so each such row copies the whole BIT value. The cost is the number of matching rows that land in chunks producing few output rows, times the bitmap's size: sparse matches on a large file, not the file's rows. Larger outputs pass the BIT by reference, which is why a dense `-deadline` stayed fast. The copies are outside DuckDB's buffer manager, so the process reached 1.1-1.9GB with a 65MB grant and no spill. The review's synthetic measurement on 11M rows showed the shape: 1.2s at one match a 2,048-row chunk, 16.6s at 2.7% spread, 35.3s at 63 a chunk, 0.48s at 70 a chunk, 0.46s for 150,000 clustered matches and 0.57s dense. The 4,194,304-row gate never bounded it: a 3.9M-row hour with 2% spread matches ran the statement in 11.3s and 1.15GB.
- **The fix.** Every pass reads `src SEMI JOIN lp_bm ON get_bit(...) = 1` (`positionsRows`, used by `facetPositionsSQL` and `foldKeysSQL`). A semi join outputs only the scan's columns, so the bitmap is never copied. t 6 reads the first time and the count through scalar subqueries, as the semi join returns none of `lp_bm`'s columns; t 7 and `parseMatches` are unchanged. In `foldKeysSQL` the places (cursor and bound) follow the join as a `WHERE`, so filter pushdown still uses them.
- **Two statements instead.** The bitmap from its own statement, then bound into the passes as a parameter, was 1.2-7.5% faster than the semi join at statement level (best of 3, 65MB, one thread): 3.49s against 3.54s at 3.9M, 6.23s against 6.45s at 6.8M and 10.30s against 11.07s at 10.9M for `deadline`. That leaves out handing the bitmap to Go and back, and it gives up one statement and one snapshot, so the semi join was kept.
- **The match gate is gone.** `positionsMatchMaxRows` is removed: the bitmap form asks for the matches on any file, up to the cache's 131,072 matches. The rule was to keep the gate if the pass returning the matches (t 6) cost more than about a third of the histogram it saves, measured where matches come back. It cost 13-27% (below). The bitmap it returns is the file's rows / 8 bytes, 1.45MB at 11.6M rows, held while the entry is parsed; the process peak did not change (below). The measurements stop at 10.9M rows, and no limit is set for now (the lead files a follow-up): on the PRD model's 36M-row hour, t 7 would return a 4.5MB bitmap, about 6MB of base64 built in DuckDB, a 6MB Go string and 4.5MB decoded in `parseMatches`, roughly 15MB in Go a request plus DuckDB's copy, against §8.2's 20-40MB query-execution headroom. At 10.9M the statement's peak was already 27MB higher with t 6 and t 7 (166MB against 139MB), though the process peak did not move. A bound, if one is needed, would apply to t 7 alone (the bitmap's size against the pool), not to the passes. #349 measured the 36M-row hour: the bitmap took the search over 40MB outside the pool, and t 7 was replaced by `position:time` pairs in t 6 ([349-matches-36m.md](349-matches-36m.md)).
- **The fold's gate is gone.** `foldPositionsFits` is removed: `fold_positions` runs on any sealed file where `foldPositionsOn()`. The rule was to keep a separate bound if `fold_positions` was slower than #331's fallback on the large sparse cases; it was 1.6-9x faster on body terms, and within 1.5% on clause-form filters at 10.9M, where the two ran alternating (at 3.9M the clause-form rows were 5% slower than main's, measured at a different load). Both of `execFoldPositions`' checks now read no row bound: `foldPositionsOn()` decides whether it runs, and the bitmap form alone whether it asks for the matches, as in `execFacetPositions`.
- **Tests.** The row-bound cases of `TestFoldPositions_Today` and `TestMatchCacheOver_KeepsNone` went with `SetPositionsMatchMaxRowsForTest`: no bound is left to cross. `TestPositionsRows_NoCrossJoin` checks the text of every pass (facet_positions, t 6 and the keys branch, with and without places) for the semi join and for no join with `lp_bm` in a `FROM` list. `TestMatchCacheOver_SparseSpread` runs two sealed hours of 10,000 rows with every 33rd matching (about 62 a chunk) through `facet_positions` and `fold_positions`, against the separate statements and the cache-empty histogram, count and pages.

## Measurements

Three data dirs, each one sealed hour seeded with `demodata seed` and #332's six default facets: 3,931,933, 6,786,287 and 10,883,405 rows (footer estimates 4,222,428, 7,219,170 and 11,629,800, so every file was over the old bound). The instrumented server in a Linux container with `--cpus 1 -m 2g` and the default 109MB pool, the search with facets over the hour (limit 50), then its histogram, each repetition on its own range so the cache starts empty, the lower of 2 runs after a warm-up. Each run under the `maker-check` lock. The host was shared, with a load average of 33-76 during the runs, so the figures that decided a gate were run again alternating: 10.9M `declined` with and without the matches (three times each), and 10.9M `-@http.status_code:200` and `level:info` on main+#345 and the branch (twice each). Every search and histogram response of the branch was the same as the baseline's (84 compared on the large hours, 96 on the small ones): main+#345's where it was run (`deadline`, `refreshed` and `-deadline` at 3.9M, `deadline` at 6.8M, `declined` at 10.9M, and the small hours), main's elsewhere; 10.9M `refreshed` had no baseline. The measurement binaries were built on #345 before its last rebase, whose changes do not touch these statements.

Cases: `deadline` (body term, bitmap form, 1.3-1.4% of rows), `refreshed` (body term, 2% spread, the worst density), `declined` (0.7% at 10.9M, 75,956 matches: under the cache's cap, so t 6 and t 7 come back from a 1.45MB bitmap), `-deadline` (bitmap form, nearly every row), `-@http.status_code:200` and `level:info` (clause form).

Main+#345 on these hours: the logs show the fold, then the partial `facet_scan` and `facet_positions` without matches on every segment, since every file was over the bound, so it ran main's path.

Search with facets (s), before (main+#345, or main where marked) and after:

| Hour | `deadline` | `refreshed` | `declined` | `-deadline` | `-@http.status_code:200` | `level:info` |
| --- | --- | --- | --- | --- | --- | --- |
| 3.9M | 13.9 / 6.1 | 16.1 / 4.8 | | 11.3 / 7.3 | 6.1 (main) / 6.4 | 4.2 (main) / 4.4 |
| 6.8M | 27.8 / 9.7 | 34.5 (main) / 8.2 | | 22.4 (main) / 12.9 | 12.1 (main) / 11.1 | 8.8 (main) / 7.7 |
| 10.9M | 223.9 (main) / 14.4 | / 14.5 | 131.9 / 14.3 | 27.8 (main) / 21.4 | 16.9 / 16.9 | 11.7 / 11.8 |

The 10.9M clause-form pair was run alternating the two binaries twice (16.94 and 16.89s against 16.86 and 16.99s; 11.66 and 11.72s against 11.85 and 11.81s). The main numbers at 3.9M and 6.8M came from an earlier run at a different load. Where the matches came back, the histogram after the search took 0.003s instead of 1.9s, 3.2s and 5.2s on the three hours.

The match gate: the instrumented branch with a scratch switch that stops asking for the matches, `fold_positions`' time with and without them against the histogram's:

| Hour, term | with matches | without | t 6 and t 7 | histogram | share |
| --- | --- | --- | --- | --- | --- |
| 3.9M `deadline` (search) | 6.09s | 5.78s | 0.31s | 1.78s | 17% |
| 3.9M `refreshed` (search) | 4.80s | 4.57s | 0.23s | 1.82s | 13% |
| 6.8M `deadline` (statement, p50 of 3) | 8.32s | 7.46s | 0.86s | 3.20s | 27% |
| 10.9M `declined` (statement, alternating, quiet runs) | 13.3-13.7s | 12.3-12.7s | about 1.0s | 4.9s | 20% |
| 10.9M `declined` (statement level, best of 2) | 13.05s | 12.39s | 0.66s | 4.80s | 14% |

The first 10.9M runs on a loaded host gave 15.1-18.6s against 12.6-14.6s, so the pair was run again three times alternating. Over the cap (`refreshed` at 6.8M, 135,764 matches) asking costs nothing measurable.

Memory: the process peak (VmHWM) for `declined` at 10.9M was 159MB with the matches and 163MB without; the Go heap after the request was 7.5-10MB with the entry held and 2.5-3.9MB without. At statement level the statement peaked at 166MB with t 6 and t 7 and 139MB without, against 1.1-1.9GB for the plain join. The container's peak is not a fair measure here: it counts the file's page cache, which the first container to read the file pays (310MB for whichever ran first, about 105-120MB for the next).

Small hours: #332's page (search, histogram, count, Load more) over #329's 12 seeded hours of about 50,000 1KB events, main+#345 against the branch, 5 runs after a warm-up: the same responses, every step within 1%, and `facet_positions` on a segment 101/102ms for `-deadline`, 70/69ms for `-@http.status_code:200` and 63/63ms for `level:info`.

#360 later found that the semi join on the bitmap grew with the square of the rows at 36M rows, and replaced it with block bitmaps (see `360-fold-linear.md`).
