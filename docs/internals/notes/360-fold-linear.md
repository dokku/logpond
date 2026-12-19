# #360 perf: keep fold passes linear on 36M-row hours

On #349's 36M-row hour, a search with facets spent 7-9 minutes in `fold_positions`, while a pass over the same rows took about 40s. The passes over the bitmap's rows cost more than linear in the file's rows.

- **The cause.** Every pass of the bitmap form (ag, gs, the keys pass and t 6) read its rows as `src SEMI JOIN lp_bm ON get_bit(lp_bm.lp_b, file_row_number::INTEGER) = 1` (#340). DuckDB 1.4.1 plans that join as a `BLOCKWISE_NL_JOIN`: four of them in the statement's EXPLAIN, one a pass. For every 2,048-row chunk it copies the one-row side, so the whole bitmap (the file's rows / 8 bytes, 4.5MB at 36M rows) is copied once a chunk. A pass copies rows / 2,048 × rows / 8 = rows² / 16,384 bytes: 7.1GB at 10.8M rows, 79GB at 36M. This is #340's copy again, moved from the caching operator to the join itself, so it no longer depends on how the matches are spread.
- **The fix.** One bitmap a block of 131,072 (2^17) rows, joined on the block number, which DuckDB plans as a hash join, so each row meets its own block's 16KB bitmap by reference:
  - `lp_k AS MATERIALIZED (SELECT file_row_number >> 17 AS lp_k, bitstring_agg(file_row_number & 131071, 0, 131071) AS lp_b, COUNT(*) AS lp_kn[, MIN(epoch_ms("timestamp")) AS lp_kt0] FROM src WHERE <clause> GROUP BY lp_k)` is the one clause scan, one row a block that holds a match (at most 275 rows at 36M);
  - `lp_bm` is now `COALESCE(SUM(lp_kn), 0)::BIGINT AS lp_n[, MIN(lp_kt0) AS lp_t0] FROM lp_k`. The cast keeps the count a BIGINT: `sum(BIGINT)` is a HUGEINT, which would have made the whole result's `c` column one;
  - every pass reads `src JOIN lp_k ON lp_k.lp_k = file_row_number >> 17 WHERE get_bit(lp_k.lp_b, (file_row_number & 131071)::INTEGER) = 1` (`positionsRows`), and the keys pass ANDs its places onto that WHERE. `get_bit` goes in the WHERE. As a `SEMI JOIN` with `get_bit` in the ON next to the equality, DuckDB 1.4.1 plans a `BLOCKWISE_NL_JOIN` again (43s at 8M rows); in this inner join's ON it is lifted to a filter (the review saw three hash joins at 203, 1M and 8M rows), so the WHERE only says it plainly.
- **t 6 in ag.** With an approximate facet and `match > 0`, ag computes t 6 as it reads the matching rows: the same `string_agg`, count and first time, each with `FILTER (WHERE lp_gn <= match)`, where `lp_g` is lp_bm's one row cross joined into ag. Over the cap the FILTER keeps no row, as t 6's own pass returned none. That is one pass and one hash table fewer, which keeps the statement within the memory today's form needed (below). Without an approximate facet t 6 keeps its own pass, whose join's build side reads no block when more than match rows match, so DuckDB skips the scan.
- **Unchanged.** `positionsBitmap` still picks the form, `parseMatches`, the match cache, the clause form, the open segment and the out-of-memory fallbacks are untouched. `positionsMaxRows` stays at 1e9; it now stands for the match cache's 32-bit positions, since nothing casts the whole `file_row_number` to INTEGER any more. `facetPositionsSQL`, `buildFacetPositions` and `buildFoldPositions` lost their unused `rows` argument.
- **Tests.** `TestPositionsRows_BlockJoin` (was `NoCrossJoin`) checks every pass's join text, that lp_bm is read only in scalar subqueries or as `lp_g`, and that nothing cross joins lp_k. `TestPositionsPlan_HashJoin` walks the EXPLAIN tree in both shapes: three hash joins on the block, no nested loop join of any kind, and every cross product with one side that reads neither the file nor lp_k. That is looser than the plan's "one side reads only lp_bm": gs's `, ag` and the t 3/t 4 subqueries on ag are cross products with ag's one row, from before #360. `TestFacetPositions_Blocks` compares the bitmap form with `facet_scan` and the clause form at 8-row blocks and at the default, on 100-row groups, with matches in the first and last blocks, a partial last block, empty blocks, one match, none, a run and every row, a file with NULL times and messages, and the cap one under, at and over the count, with and without an approximate facet. `TestFacetPositionsSQL_Args`, `TestFacetPositionsSQL_Match` and `TestFoldKeysSQL` assert the new text. A `get_bit` moved into the inner join's ON is lifted to a filter and stays a hash join, so it is harmless; the semi join form is not, and the plan test has a negative control that rewrites the built SQL to `SEMI JOIN lp_k ON ... AND get_bit(` and asserts the walker reports a `BLOCKWISE_NL_JOIN` and fewer than three block hash joins. It also asserts that each block hash join's build side reads lp_k.

## Measurements, local

On an Apple M-series machine through go-duckdb v2.4.3 (DuckDB 1.4.1), `threads=1`, `preserve_insertion_order=true`, the sealed `disabled_optimizers`, no temp directory, running the statement text the code builds (five facets: service, level and source exact, `attributes.user_id` and `attributes.duration_ms` approximate; a body term's `contains(LOWER(message)) OR contains(LOWER(raw))` clause; the keys pass). The hours were written by `soakseg -method sql -message-bytes 32 -filler repeat` at 1,000, 3,000 and 10,000 events/s and sealed by the real seal; the 36M file is 812.9MB, like 4kb-a's.

**The pass is quadratic, the scan linear.** On a synthetic file with a match every 1,000 rows, one semi-join pass less the scan it needs took 0.023s at 2M rows, 0.066s at 4M, 0.24s at 8M, 0.98s at 16M and 4.46s at 36M; a plain scan of the same columns 0.010s to 0.174s. A bitmap four times wider (same rows and matches) took the pass from about 4.1s to 15.1s. Binding the bitmap as a constant (`getvariable`) was quadratic too, 0.02s at 2M to 1.9s at 36M, as was a cross product with an aggregate FILTER (10.5s at 36M).

**The statement, today and with the fix,** at a 63MB `memory_limit`; the branch's best of 3, today's one run (earlier sessions gave today's best of 3 within 1s of these). Every pair returned the same rows and the same t 6 pairs, count and first time.

| Hour | Term (matches) | Today | Branch |
| --- | --- | --- | --- |
| 3.6M | `23 filler` (36,000) | 2.73s | 2.52s |
| 10.8M | `123 filler` (10,800) | 9.03s | 7.29s |
| 10.8M | `seq=123` (11,111, clustered) | 8.80s | 7.26s |
| 10.8M | `23 filler` (108,000) | 8.67s | 7.49s |
| 10.8M | `3 filler` (1,080,000, over the cap) | 8.40s | 7.72s |
| 10.8M | `filler` (every row) | 13.58s | 13.49s |
| 36M | `123 filler` (36,000) | 42.09s | 24.23s |
| 36M | `seq=123` (111,111, clustered) | 41.75s | 24.90s |
| 36M | `23 filler` (360,000) | 37.61s | 24.81s |
| 36M | `3 filler` (3.6M) | 37.02s | 25.83s |
| 36M | `filler` (every row) | 54.33s | 45.02s |

So the branch grows 3.3× from 10.8M to 36M rows, as the rows do, where today's grew 4.6×. Today's extra over the branch, 1.7s at 10.8M and 17.9s at 36M, is about (36 / 10.8)² = 11 times larger.

**Memory.** The block form holds each block hash table's bitmaps, up to the file's rows / 8 bytes a table, where today's form held one bitmap and copied it a chunk. `duckdb_memory()` polled every 20ms at a 200MB limit on the 36M hour (without the external file cache): 33.0MB of HASH_TABLE at most, with 6.3MB on the clustered `seq=123`, against 1.6MB today. That is about 0.9 bytes a row of the file, so the form's memory grows with the file's rows, not the matches. At a 63MB grant a file of an estimated 55M rows or more (extrapolated, not measured) would run out and fall back to the separate statements, where today's form fit but was quadratic. Every branch case finished at a 52MB `memory_limit`, as today's did; before t 6 moved into ag the block form needed 56-63MB.

**Exact facets only** (service, level, source; t 6 in its own pass): 18.98s and 18.90s on the 36M hour for `123 filler` and `seq=123`, both fitting at 52MB, with HASH_TABLE at 22.8MB and 5.0MB.

**Threads.** At `threads=4` with a 252MB limit the 36M `123 filler` statement took 6.5s, with 34.1MB of HASH_TABLE, the same as on one thread. Its approximate facets' top lists differ from run to run at 4 threads, in today's form as in the branch's: approx_top_k merges thread states in no fixed order.

## Measurements on logpond-4kb-a

**Setup.** On 2026-12-19, as #349 ran them: `logpond-4kb-a` (s-2vcpu-4gb), a container a binary a case with `--cpus 1 -m 2g`, the default 109MB pool, the four built-in facets plus `attributes.user_id` and `attributes.duration_ms` (custom facets), `POST /api/query` (limit 50) then its histogram, each pair on its own range (`to` moves 1ms), warm-up plus 3 each, main then the branch for each case. Main was 507497e and the branch 7fece7e (its code is the same as the PR's 98317fe, which was only rebased onto docs), each built with the soak sampler (200ms) and a scratch hook, not merged, that logged each sealed statement's grant and start; the allocator setting was Logpond's default (`DUCKDB_JE_MALLOC_CONF=dirty_decay_ms:0,muzzy_decay_ms:0`) in both. The fold_positions time below runs from its start to the next statement's. Each range is the 3 runs after the warm-up. The sampler reports resident memory in KiB, so peaks and idle are in MiB; grants are logged in bytes.
- **The 36M-row hour** was #349's 813MB Parquet. The servers ran only on copies of `lp349/data`, one per binary, under `lp360/`. The sha256 of lp349's Parquet and catalog files was the same before the first run and after the last (the Parquet `10ced344...`), and the copies were deleted.
- **The 10.8M- and 3.6M-row hours** were written as #349's (`soakseg -method sql -rate 3000` and `-rate 1000`, `-span 1h -message-bytes 32 -filler repeat`) and sealed by the branch's server (88s and 26s); each binary read its own copy.
- **Responses.** Every search response was the same across main and the branch and across runs, case by case, and every histogram had the same total and buckets.

**The 36M hour.** Out of pool is the peak less the idle process at the container's start (50.1-51.0MiB) less the fold's grant, 66.3MB or 63.2MiB (#359's boundary peak; #349's runs had the same grant, written there as 63.2MB).

| Case | Binary | Search (s) | fold_positions (s) | Histogram after (s) | Peak (MiB) | Out of pool (MiB) |
| --- | --- | --- | --- | --- | --- | --- |
| `"123 filler"` (36,000) | main | 547.1-575.5 | 514.5-543.6 | 0.02-0.03 | 148.3-160.1 | 35-47 |
| `"123 filler"` | branch | 97.8-105.1 | 65.0-72.0 | 0.02-0.03 | 150.6-153.7 | 36-40 |
| `"seq=123"` (111,111) | main | 532.4-560.9 | 513.6-542.5 | 0.03 | 159.6-162.2 | 46-49 |
| `"seq=123"` | branch | 86.5-94.0 | 67.2-74.4 | 0.03 | 117.8-120.2 | 5-7 |
| `"seq=12"` (1,111,111, over the cap) | main | 407.1-417.4 | 404.9-415.2 | 43.9-49.0 | 149.2-155.4 | 36-42 |
| `"seq=12"` | branch | 72.4-74.6 | 70.1-72.4 | 43.2-48.8 | 126.5-129.5 | 13-16 |

So the search over the 36M hour went from 7-10 minutes to 72-105s, still far over §8.1's 500ms for an hour: the histogram, one clause scan of that hour, takes 43-49s there. The rest of a branch search is the fold's first try, `facet_scan`, which stops over B (about 33s).

**Exact facets only.** One branch run (98317fe plus the same scratch hook) on a fresh copy of `lp349/data` under `lp360/`, with the facets service, level and source (t 6 in its own pass), warm-up plus 3, at 06:45-06:54 UTC; the sha256 of lp349's files was again the same before and after, and the copy was deleted. `"seq=123"` took 59.2-61.6s, fold_positions 44.7-47.2s, peak 107.1-112.6MiB (within the grant: -7 to -1MiB out of pool). `"123 filler"` took 37.2-40.5s (peak 103.3-105.0MiB) without fold_positions: with three facets B is larger, and its 36,000 matches fit `facet_scan`. The events were the same as the six-facet runs' for both terms.

**Smaller hours.** `"123 filler"` and `"seq=123"` match fewer than B rows there, so both binaries run `facet_scan` and take the same time (10.8M: 14.4-17.9s; 3.6M: 4.5-7.9s). `"seq=12"` (111,111 matches) runs fold_positions:

| Hour | Binary | Search (s) | fold_positions (s) | Peak (MiB) |
| --- | --- | --- | --- | --- |
| 10.8M | main | 64.6-70.3 | 62.7-68.0 | 115.3-120.7 |
| 10.8M | branch | 22.3-23.6 | 20.1-21.5 | 106.1-114.8 |
| 3.6M | main | 12.7-13.4 | 10.8-11.2 | 105.4-112.7 |
| 3.6M | branch | 8.9-9.8 | 7.1-7.8 | 105.9-111.2 |

**#340's rule for t 6.** The statement alone, on one CPU, reading the Parquet read-only with a 66MB limit: on the 36M hour the branch's statement took 69.4s with t 6 and 65.5s without (`"123 filler"`), 64.9s and 61.3s (`"seq=123"`), so t 6 costs 3.6-3.9s against the 43-49s histogram it saves, about 9%. On the 10.8M hour, 23.2s and 19.3s. That is within the rule (at most about a third), so no row bound on t 6 was added, as the user decided beforehand.

**The allocator.** The same bench ran today's statement on the 10.8M hour twice each way: 26.3s and 28.8s with jemalloc's defaults, 63.0s and 63.3s with Logpond's `dirty_decay_ms:0,muzzy_decay_ms:0`. So on Linux the setting more than doubled the cost of the old form's per-chunk copies, which is why 4kb-a was so much slower than the laptop (414-575s against 42s). The block form makes no such copies. The setting is #362's ground; this only records the figure.

## Alternatives measured

- **Positions, else the clause.** The first scan kept at most 131,073 positions (`LIMIT`); under the cap every pass read them through a key-only hash semi join, over it every pass evaluated the clause. Fastest on clustered sparse matches (20.3s against 25.2s at 36M), but over the cap 64-72s against 25s, and out of memory at 63MB on 10.8M dense.
- **Positions, else blocks, in one statement** (two gated branches a pass, `UNION ALL`): out of memory at 63MB on 360,000-match, 3.6M-match and dense hours.
- **A join whose shift is read from lp_bm:** planned as a blockwise join, quadratic again.
- **The clause form above a row bound:** linear, but four clause evaluations (52-89s at 36M) and no t 6.
- **Other block sizes:** 2^11 and 2^14 ran out at 63MB where 2^17 fit, 2^20 too on the realistic file; 64-bit words keyed by `file_row_number >> 6` needed over 40MB a pass on dense matches.
- **The plain block form with t 6 as its own pass:** the same time, but 63MB on sparse and dense matches (60MB and 56MB with t 6's build side gated).
