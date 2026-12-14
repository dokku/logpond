# #269 perf: read a segment once for a search, its facets and its page

**What it cost.** After #240 a search with a term and the four built-in facets still read each sealed segment's bodies twice: the search's own statement (`full_row`) and the facets' first pass (`facet_scan`). The page then sent the histogram and, on scroll, Load more, and each read the bodies again. At 32KB in `attributes` the histogram, the count and three of the facets' statements also ran out of memory on their first try and ran again on one thread with the whole pool. On main a3f8676 (droplet logpond-32kb-a, container 4 CPUs and 7g, the scan-count probe below):

| Read | 8KB in message | 32KB in message | 32KB in attributes |
| --- | --- | --- | --- |
| search_term | 1.58s, 1 statement | 5.90s, 1 | 8.31s, 1 |
| facets_core | 2.92s, 3 | 11.40s, 3 | 30.37s, 14 (4 failed tries) |
| histogram | 1.63s, 1 | 6.57s, 1 | 6.68s, 2 (1 failed try) |
| count | 2.99s, 1 | 11.26s, 1 | 5.91s, 2 (1 failed try) |
| page_term | 8.65s, 10 | 33.24s, 10 | 41.23s, 22 |

`page_term` is what the Search view sends (review r1): the count on the typing range, the search with the four built-in facets, the histogram on the search's range and one Load more (no facets, the search's cursor). A statement here is a sealed statement the pool granted; the 32KB attributes fixture's term matches no row, so it has no Load more.

## What changed

Five commits in the plan's order, then the docs, then the review's tests and fixes.

**1. The need counts the lowered copy.** A term compiles to `LOWER(col) LIKE ...`, and `LOWER` makes a second vector of the column's strings, which #173's need left out. A statement whose every column is read only by a filter (k = 1: the count, the histogram, a term's facets and the fold) now adds two vectors of its widest such column instead of one vector of each; every other statement keeps #173's term. The full-row search keeps #173's, because two threads at 8KB and 32KB in `message` sat at the pool's edge (1,023 of 1,023MiB) and the new term would have dropped them to one. The need probe (the smallest `memory_limit` in 8MiB steps that reads the fixture, a fresh instance each try) on main a3f8676:

| Shape | Statement | 1 thread | 2 threads | 3 threads |
| --- | --- | --- | --- | --- |
| 32KB in attributes | match (a bare filter scan) | 328MiB | 648MiB | 968MiB |
| 32KB in attributes | histogram | 328MiB | 648MiB | 968MiB |
| 32KB in attributes | count | 328MiB | 624MiB | 936MiB |
| 32KB in attributes | full_row | 392MiB | 776MiB | 1,168MiB |
| 32KB in message | match | 456MiB | 904MiB | - |
| 32KB in message | histogram | 456MiB | 904MiB | - |
| 32KB in message | full_row | 456MiB | 904MiB | - |
| 8KB in message | match | 120MiB | 232MiB | 328MiB |
| 8KB in message | histogram | 120MiB | 232MiB | 320MiB |
| 8KB in message | full_row | 120MiB | 232MiB | 352MiB |

#173's need gave 272MiB for the 32KB attributes filter statements, under the 328MiB they take; with the lowered copy it gives 336MiB (and 1,008MiB on three threads against 968MiB). `TestSealedReadNeed_NoFewerThreads` checks that no statement form gets fewer threads than before in the 1KB, 8KB and 32KB pools, except where the old grant failed on the whole pool anyway: a 32KB attributes segment in the 8KB pool (280MiB), where the filter now needs more than the pool and the segment is skipped as too large instead of failing after its retry. Filters without `LOWER` (case-sensitive `contains`, `=`, `IN`, `LIKE`) are over-sized by one vector of the widest filter column, which changes no thread count at the measured shapes.

**2. The pair driver.** `measure173-pair.sh` started the second side only after the first's ssh returned, because the remote `nohup ... &` kept the session open. It now runs `cd / && { nohup ... & }`, and the dry-run test's stub ssh waits for the remote command as ssh does, so the test fails on the old driver.

**3. The fold.** On a segment of the facet sample that the search reads, the search's key columns go into `facet_scan`'s `m`, and an `s` CTE ranks the page's rows (`row_number() OVER (ORDER BY <the search's order>)` over a `TOP_N` of `m` with the cursor and the bound clause), returned as tagged rows `t = 5`. The page's rows are then fetched by position, as the keys-first search fetches them. Sealed: `read_parquet(..., file_row_number = true)`, the keys `timestamp`, the sort fields and `file_row_number`, and `fetchSealedRows` with the file the keys came from. Open: the keyed events view with the file and rowid, `activeKeys`' order with `NULLS LAST`, and `fetchActivePage`. The facets' rows go into the first pass for that sample index, which skips its own statement there. `EXPLAIN` shows one scan, a `TOP_N` under the window and one `STREAMING_LIMIT`, sealed and open (`TestFold_Explain`). B is #240's, with each key column's width added (16 for `timestamp` and a position, #240's width for a sort field).

The fold falls back to today's two statements where `facet_scan` would (a filter on time alone, a timestamp facet, a sealed try that may not spill, an open source without `QueryActiveUnordered`), and when more than B rows match, the statement runs out of memory or the insertion-order reset fails. On the open segment a row missing at the fetch runs today's search statement, which reads the keys again: up to three reads of the open segment where today has two. `FacetDurationMs` no longer includes the first pass on a folded segment, which runs inside the search's loop.

**4. The UI pin.** The histogram slot loads after the results and resolved a relative preset against the clock again, so its range was a little later than the results' (and later than the match cache's key). The results now render `hx-vals` with `pinned_from` and `pinned_to` (RFC 3339, UTC), and `handleHistogram` uses them for a preset range when both parse and `to` is after `from`; a custom range ignores them. Nothing visible changes. A stale pin (a page left open) draws the histogram of the results it sits above, which is the intent.

**5. The match cache.** On a sealed segment the fold and `facet_scan` also return each matching row's `file_row_number` and `epoch_ms("timestamp")` (`t = 6`) when `m` holds at most `matchRowsCap` (131,072) rows. The matches are kept per (segment, footer file key, compiled clause with its typed arguments), so only requests with the same filter, term and absolute range use them. The histogram buckets the times in Go, the count takes their number (at most its limit), and a search sorted on `timestamp` alone with no bound picks its candidates from the times (every row in the cursor's millisecond, then the first `limit` rows past it and their ties), reads only `timestamp` and `file_row_number` at those positions (`match_keys`, at most 4,096 candidates) for the exact order and cursor, and fetches the page. None of them reads a body.

The entries' bytes (16 a row plus 512) stay granted in the sealed-read pool: the statement that built them releases its grant less those bytes (`releaseKeeping`), at most L_read / 8 for the whole cache. Dispatch counts held bytes as free: a statement that needs them is granted the threads it would get with no cache and revokes holds, least recently used first, until it fits; a revoked entry is a miss. An entry goes when its segment is held for removal (and the segment's generation moves on release, so a build that started before stores nothing), when unused for 60s, and on `Executor.Close`. The histogram and the count check, with the segment held, that its row still names the entry's file; the search's statements check it through `sameFile`.

Waiting: the histogram and the search wait for a build in flight for the same key, up to what is left of the request's 30s first wait (its waits on builds summed over its segments), and a build that failed busy answers busy only to a waiter that has waited its cap and has had no grant yet (one that has had a grant waits on its context alone, as in the pool). A build ends when its statement does, so its waiters do not wait through the fold's fetch; the count, which a page sends first, does not wait, and a second builder runs its own statement without storing.

## Measurements

The branch was measured at 5f5849c and commit 1 at ec88ddd, before the rebase onto #297 (80b95ef), so neither hash is on the branch. Since 5f5849c `internal/query` differs only by a guard in `attemptSealed` (a statement that must wait again keeps no matches) and the review's fixes (the waiters of a build stop waiting before the fold's fetch, a granted request is not answered busy by a build), none of which changes a statement; the rest is #297's storage changes.

**M2, the probe.** The scan-count probe, a test kept out of the repo (build tags `measure173,measure269`) that reuses the #173 harness, on both trees, the kept #173 fixtures, container 4 CPUs and 7g, one repetition per tree on each droplet, with every read's results written out and compared. The results were byte-equal between main and the branch, with the cache and with it off, for every read (G6). On logpond-32kb-a (main 08:21-08:24 UTC, branch 08:26-08:28 UTC, 2026-12-14):

| Read | 8KB main / branch | 32KB message main / branch | 32KB attributes main / branch |
| --- | --- | --- | --- |
| search_term | 1.58 / 1.77 | 5.90 / 5.85 | 8.31 / 8.01 |
| facets_core | 2.92 / 1.89 | 11.40 / 8.46 | 30.37 / 1.94 |
| histogram | 1.63 / 1.37 | 6.57 / 5.71 | 6.68 / 2.38 |
| count | 2.99 / 2.58 | 11.26 / 10.20 | 5.91 / 6.31 |
| page_term | 8.65 / 4.64 | 33.24 / 18.79 | 41.23 / 7.93 |
| page_term without its count | 5.84 / 2.02 | 22.47 / 8.23 | 35.22 / 2.11 |

On logpond-32kb-b (branch 08:18-08:20 UTC, main 08:26-08:30 UTC) page_term without its count was 7.56 / 2.67, 27.01 / 9.55 and 42.93 / 2.32. With the cache off (the fold alone, on b) it was 5.13, 19.87 and 4.46.

The branch's page is count (bodies), the fold (bodies) and its fetch, the histogram (no statement), and Load more (`match_keys` and the fetch): two reads of the bodies where main has five. With the cache off the histogram and Load more read them as on main.

The 32KB attributes facets_core is faster than search_term there because the fold reads `attributes` only as a filter (336MiB, three threads) where the full-row search reads it as a select (656MiB, one thread), and the term matches nothing, so the fold has no fetch.

**M2, the harness.** The pair driver's A/A refused to compare: the two droplets differed by up to 17.7% on main (32KB attributes count; logpond-32kb-b is the slower). So each droplet ran `measure173.sh -f -n quick 32kb 4 7g` with main a3f8676 and the branch back to back (08:42-08:54 UTC, 2026-12-14), main first, and the comparisons below are within one droplet. Times in seconds, main / branch:

| Read | a: 8KB | a: 32KB message | a: 32KB attributes | b: 8KB | b: 32KB message | b: 32KB attributes |
| --- | --- | --- | --- | --- | --- | --- |
| search_term | 1.84 / 1.77 | 7.21 / 6.23 | 10.02 / 8.54 | 1.74 / 1.86 | 6.97 / 6.71 | 9.54 / 9.43 |
| facets_core | 3.42 / 2.02 | 12.89 / 7.65 | 32.54 / 2.21 | 3.36 / 2.53 | 13.05 / 8.44 | 33.14 / 2.30 |
| histogram | 1.74 / 1.78 | 6.27 / 5.50 | 7.44 / 1.95 | 1.61 / 1.68 | 6.72 / 6.29 | 7.95 / 2.40 |
| count | 3.50 / 2.70 | 11.77 / 10.33 | 6.20 / 5.89 | 2.83 / 3.25 | 12.69 / 12.48 | 6.88 / 6.35 |

Every other case (search_all, search_attr, facet_request_id, both exports, the sampler) is within 10% of main on a; on b one is over, the 8KB search_all at 0.25s against 0.19s, under the 5s floor. The harness reads each case in its own process, so its histogram and count find no cached matches: they gain from the need fix alone.

**Gates.** G2 and G6 hold. G3 holds at 32KB on both droplets. G4 (as revised in R6: the page without its count at most 0.5x main's) holds on both droplets: 0.35x / 0.37x / 0.06x on a and 0.35x / 0.35x / 0.05x on b. G1 (facets_core at most main's search_term on the same droplet plus 0.6s / 1.0s / 1.5s, and below #173's branch and pre-#173 main) holds in a's harness run (2.02, 7.65 and 2.21 against 2.44, 8.21 and 11.52) and at 32KB attributes everywhere; it misses in b's harness run at 8KB (2.53 against 2.34) and 32KB message (8.44 against 7.97), and in a's probe at 32KB message (8.46 against 6.90). At 32KB message the fold's statement takes about 6.5s on two threads and its fetch of the page's 51 rows 1.4s, against the full-row search's 5.9-7.2s alone. The user accepted these misses (decision on #269): facets_core is still 35-40% faster than main's there, and G4, the page's time, holds. Every facets_core is below #173's branch (6.53 / 25.32 / 29.16) and, at 8KB and 32KB message, below pre-#173 main (4.84 / 17.27). G5, as restated by the user's decision on #269: every read stays within the sealed-read pool, which is what bounds a read's memory. Every child's pool in use is 0 after `Close`. The plan's stricter form, peak RSS within main's plus L_read / 8 (134MB at 32KB), holds except the 32KB attributes facets, histogram and page: in a's harness run facets_core 768MiB against 550MiB and the histogram 746MiB against 521MiB, and in the probe the page 761MiB against 631MiB. Those statements now run on three threads with a 1,008MiB grant, where main's first try failed and the retry ran on one thread; they stay within the pool, and the extra memory is the statements', not the cache's (an entry of 512 bytes there, the term matching nothing).

**M1, the need fix alone.** Commit 1 (ec88ddd) in the same run on logpond-32kb-a, after the branch (08:54-09:00 UTC): every case within the gate. At 32KB in attributes the histogram took 2.38s against main's 7.44s, facets_core 11.61s against 32.54s and the count 7.35s against 6.20s; at 8KB and 32KB in message every case was as fast as main or faster, within 0.01s. The probe on commit 1 (09:00 UTC) ran no `try=1` statement for search_term, facets_core, the histogram or the count at any shape: facets_core at 32KB in attributes took 3 statements where main took 14.

**M2 at 1KB.** `measure173.sh -f -n quick 1kb 2 3g` on logpond-32kb-b, main then the branch (08:54-09:12 UTC; 109MB pool): every case within the gate. facets_core on the 1KB hour took 37.49s against 92.44s (main's search_term 49.05s, the branch's 36.86s), the histogram 38.55s against 47.35s, the count 20.11s against 22.68s, and the term page 18.64s against 35.83s on the 1h sample and 77.45s against 96.35s on the 24h demodata (G4 at 1KB). page_all and page_attr were 5-29% faster. The harness's page starts its reads together, so its histogram and count run beside the search rather than after it.

**N1, the cost of the match rows.** Measured locally (Apple M-series, 4 threads, a 4GB pool) on a sealed hour of 240,000 1KB events, facets_core with the rows asked for and with them off, 5 alternating runs each: 24,000 matches 0.155s against 0.147s (about 0.35µs a row, so the 131,072-row cap costs about 45ms), 240 matches 0.151s against 0.150s, and 160,000 matches, which are over B so the separate statements run, 0.907s against 0.879s (the extra columns in the try that finds `m` over B). The cap keeps an entry at most about 2MiB.

## Divergences from the plan

- The cache serves the histogram, the count and a search sorted on `timestamp` alone. The plan also had a later request's facets read their columns at the cached positions; that is not done, so a second search with facets within the minute (a refresh, or the same query sent again) reads the bodies again in its own fold, and the PRD says so. Serving it would take a statement that reads the facet columns at the cached positions; that is a possible follow-up.
- The search's reuse is narrower than the plan's semi-join of all the entry's positions: it covers a sort on `timestamp` alone with no bound (a search with a non-timestamp first key, or a timestamp sort with more keys, runs today's statement), picks its candidates by millisecond (every row in the cursor's millisecond, then the first `limit` rows past it and their ties), and takes at most 4,096 candidates. A page whose candidates are more, such as a deep page of a broad term with many rows in one millisecond, runs today's statement over the bodies.
- A second builder (another search with facets on the same key while a build is in flight) neither waits nor takes the build over, as the plan's Q5 had it: it runs its own statement, which it needs for its own facet rows, and stores nothing.
- When the fold's fetch skips the segment (another file under its ID), the fold's matches have already been stored when its statement ended, where the plan's Q8 said they would not be. This is harmless: the entry is keyed to the file the statement read, the removal or replacement that changed the file forgets the segment's entries (`HoldForRemoval`), and a consumer checks the row's file before using one.
- The need's new term applies only when every body column is read as a filter. The plan's Q6 listed the full-row search's `stepReads` too; it keeps #173's term (see 1.). So does any statement that reads JSON over `attributes`, for example the fold with the unpromoted `attributes.k` facet.
- The cache helps one page at a time (N2): under concurrent load, statements that can use more threads revoke its entries, and the page then reads the bodies as on main.
- There is no gate script (N4): the gates above are compared by hand from the probe's output and the pair reports.
- A revoked entry that a histogram or count is reading stays readable (its slices are Go memory) for that one use, so for that moment the pool counts its bytes as free.
