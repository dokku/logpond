# #359 perf: cut out-of-memory retries on 32KB sealed files

#322 found the 32KB hour sealed on one thread (174 row groups, 71MB chunks) slow on its heavy paths because their statements ran out of memory on their first try and were run again on one thread with the whole pool. This ticket found why and grants those statements what they take.

## Setup

- **Where.** `logpond-32kb-a` (`s-4vcpu-8gb`), #322's sealed files under `/mnt/logpond-32kb-a-data/s322/rc/`, each read alone by `TestMeasure173Child` in a `--cpus 4 --memory 8g` container under the derived 1,073,741,824-byte pool, the host's page cache dropped before each run, one container a run. Nothing of #322's was changed or deleted.
- **Files.** t1: sealed on one thread, 174 row groups of about 2,050 rows, `raw` chunks 63.3-71.3MB and `message` chunks 63.0-71.0MB uncompressed, 26-29.6MB compressed, a 511,216-byte footer. d2a: sealed on two threads in slices of `L_s / 16`, 352 row groups of 958-1,072 rows, 35.1MB chunks. d4c: a four-thread seal that fell back to one thread, 129 row groups of 987-3,098 rows, chunks of 100.0-100.5MB, compressed up to 42MB.
- **Diagnostic build.** A local branch, not merged, added a need knob (`LP359_NEED_ADD`, added to the first try's need), a line per statement with its time and DuckDB error, and the error in the retry warning. The after runs use this branch's own `LP173_STMT_LOG` lines (`M173STMT` before a statement, `M173DONE` after).
- **Pages.** Every page header of the three files was read (Thrift compact headers from each chunk's offset): t1's 348, d2a's 704 and d4c's 258 `message` and `raw` chunks are each one data page.

## Cause

Every retry on t1 was a statement that reads `message` and `raw` only as a filter (count, histogram, fold, facets, facet, facet_approx) whose first try was granted less than DuckDB takes at a row-group boundary.

**What DuckDB holds (1.4.1, `extension/parquet`).** A string column's reader decodes each page into a fresh buffer of `NextPowerOfTwo(page + 1)` bytes (`ColumnReader::PrepareRead` drops its block and allocates a new one), and reads the compressed page into a temporary buffer of the next power of two over its size, freed after decompression. PLAIN strings are not copied: the output vector references the page buffer (`StringColumnReader::Plain` -> `ReferenceBlock`). The writer starts a new page only past 100MiB uncompressed (`MAX_UNCOMPRESSED_PAGE_SIZE` = 104,857,600), so a sealed chunk under that is one page, and a chunk over 64MiB takes a 128MiB buffer. The previous row group's pages are still referenced when the scan allocates the next group's (most likely by the filter's output chunk; inferred from the source, not traced), so at each boundary a thread holds two pages of every filter column plus one compressed buffer: on t1 `2 x (128 + 128) + 32 = 544MiB`. The need had no term for the previous pages: 464MiB a thread (486,576,624 bytes).

**Measured on t1** (diagnostic build, cold, the 1,073MB pool):

| Statement | Threads, `memory_limit` | Result |
| --- | --- | --- |
| count | 1, 464.5MiB (main) | out of memory after 10.6s: `failed to allocate data of size 32.0 MiB (448.2 MiB/464.5 MiB used)`; retry 108.7s |
| count | 1, 480.5MiB | out after 60.3s: `128.0 MiB (384.2/480.5 used)` |
| count | 1, 496.5MiB | out after 62.4s: `128.0 MiB (384.2/496.5 used)` |
| count | 1, 528.5MiB | out after 60.7s: `32.0 MiB (512.2/528.5 used)`: four 128MiB pages live, then the compressed buffer |
| count | 1, 560.5MiB | read, 110.0s |
| count | 1, 592.5MiB | read, 102.4s |
| histogram | 2, 928.6MiB (main) | out after 29.6s: `128.0 MiB (800.6/928.5 used)`; retry on one thread 106.0s |
| histogram | 2, 960.5MiB | out after 59.9s: `32.0 MiB (928.6/960.5 used)` |
| histogram | 2, 992.6MiB | read, 69.3s |
| histogram | 2, 1,022.6MiB | read, 68.7s |
| histogram | 1, 560.5MiB | read, 103.0s |

On main, facets_core took 642.0s: the shared facet tries ran out after 29.8-38.6s each (99s in all) and their three one-thread retries took 121.7-125.5s each (372s). page_term took 1,935.5s (#322: 1,736s) with 9 retries: the failed tries took 229s and the retries 1,060s, 67% of the path; the rest was the 3 folds on two threads (161s), the 3 full-row page reads on one thread (382s, no retry) and the shared facets that fit (101s). A retry costs twice: the failed try, then the whole statement again on one thread, 2-3.6 times as long as on two.

On d2a the count's need is 244MiB and the boundary is 288MiB: at 244MiB it ran out after 122.3s (`64.0 MiB (192.2 MiB/244.0 MiB used)`) and its retry took 128.6s, 251.2s in all; at 289MiB it read in 134.3s. The earlier probes fit the same term: #173's 32KB probe failed at 320MiB and read at 384MiB, where the term gives 336MiB; #269's 32kb-msg probe failed at 448MiB, where it gives 464MiB.

**The `LOWER` copy.** #269 counts a filter's copy of its column (`contains(LOWER(col), LOWER(?))`) as two vectors in the need. These runs searched `needle173`, which compiles to an RE2 regexp with no `LOWER` (#321), so they made no copy. Where a long term or a `message`/`raw` field filter does use `LOWER`, the copy is a string heap, which #173 found DuckDB allocates outside `memory_limit`. The need keeps its vector term, and RSS can exceed a grant by such a copy, as before; with grants that now fit, DuckDB reaches them.

**How often two threads meet at the full peak.** On t1, `raw` is over 64MiB in 173 of 174 row groups and `message` in 31; both are over in 31 groups, and 11 of the 173 boundaries go from such a group to another (four 128MiB pages). The other boundaries peak at 3 x 128 + 64 + 32 = 480MiB or less. Two threads do sit in a boundary at once: the two-thread failures above show six and seven 128MiB pages live. The two-thread grant below, 1,008.5MiB, covers seven pages and two compressed buffers but not eight. A file whose chunks are all just over 64MiB would put every boundary at the full peak; d4c has every boundary at the full peak but gets one thread either way.

## What was done

- **The peak.** `footer.peak(reads)` is 16MiB plus, for each column read only as a filter, 2 x nextpow2(largest uncompressed chunk), plus the largest nextpow2(compressed chunk) among them once, plus the need's terms for selected (k = 2) and JSON (k = 4) columns, which already count two pages or more. It is 0 when the statement has no filter-only column or the peak is not over the need. The need is unchanged, and so is everything sized by it: too large, the retry's `memory_limit`, `L_read`, `logpond read`.
- **The grant.** With a peak, a statement's grant on t threads is `max(the grant before, peak + F + (t - 1) x (step - 16MiB))`: one thread at its boundary peak, each further thread at its usual need, the base counted once. The peak with the footer is clamped to the pool, and `sealedShape` drops threads until the grant fits the pool. On t1: the count 560.5MiB on one thread, the histogram, fold and facets 1,008.5MiB (1,057,513,184 bytes) on two. On d2a: the count 289MiB, the four-thread aggregations 975MiB as before. The PRD (§8.1 "Sealed reads") describes it.
- **Where the peak changes nothing.** A first round added the excess on top of the grant; review found it raised the 1KB hour's count over the 64MB aggregation floor (61.0MiB to 70.7MiB, where its peak is 50MiB), so the grant is the larger of the two instead, and that count stays at 61.0MiB. Full-row searches, fetches, exports and attribute-only reads have no filter-only column and keep their grants exactly: an earlier form that applied the peak term to every statement raised `search_term` on `32kb-msg-12rg` from 1,023.5 to 1,103.8MiB on two threads and cost it a thread.
- **A full-row search's further threads are left without the peak on purpose.** Its step reads `message` and `raw` only as filters, so its further threads could reach the two-page boundary too, but no full-row statement retried here or in #322, and giving them the peak would cost `search_term` a thread. A full-row search that later retries on two threads is likely this.
- **One grant function.** `poolShape.bytes(t)` replaces `grantBytes`; `poolWaiter` holds a `poolShape`, so the take, the release, `fitThreads`, reclaim, the no-wait `drop` shape, `runSealed`'s grant and `refooter`'s check all count the peak.
- **The vector room.** `execBounded` leaves the string vectors room under the pool (`footer.vectorRoom`) whenever a statement runs on one thread with the whole pool, not only on a retry, so that a first try whose peak was clamped to the pool would get it too. Its retry is skipped as before (it would be the same grant). On the measured files the room does not apply to such a first try: it applies only when the pool less the vectors is still over the need, and a clamped pool is under the peak, so it needs vectors smaller than the gap between the need and the peak. A vector is a whole chunk when a row group has at most 2,048 rows (every 8KB and 32KB seal), so on t1 the vectors are about 128MiB against a 96MiB gap, on d4c about 128MiB against about 64MiB, and on `TestSealedReads_BoundaryPeak`'s 32KB fixture also more than the gap. There a clamped first try runs at `memory_limit` equal to the pool, with the string heap on top, as before #359. The room applies only to files with row groups over 2,048 rows (1KB seals, about 4,096 rows), where the peak is rarely over the 64MB aggregation floor; `TestSealedReadVectorRoom` checks both cases on footers (t1, d4c, and a footer of 8,192-row groups with 40MB chunks where it applies), since no sealed fixture in the tests has a clamped peak with vectors under the gap.
- **The warnings.** Both out-of-memory warnings carry the first line of DuckDB's error (its text carries no query or data). Without it the cause was not in the server log.
- **A statement-done hook.** `SetSealedStmtDoneHookForTest` sees each statement after it ran (form, threads, `memory_limit`, try, time, error), and each shared facet query; nil in production. The read harness prints it as `M173DONE` with `LP173_STMT_LOG`, and `M173STMT` now has `peak=`.
- **Concurrency.** Larger grants mean fewer statements at once: on t1, page_term's count (560.5MiB) and histogram no longer fit together, so one waits instead of both failing.
- **Caveats.** The peak is an upper bound where a chunk is several pages (over 100MiB, events over about 48KB at 2,048 rows) and where a column is dictionary-encoded (1KB): there it over-counts, which at 1KB stays under the 64MB aggregation floor (peak 44-50MiB).

Not taken:
- **Raising the need itself** (the peak on every thread): t1's heavy statements would get one thread, d2a's histogram and facets would drop from four threads to three, and the 1KB pool's histogram and facets from two to one.
- **Remembering a file's failure** within a request: it still pays the first failure on every file and request, and the footer already says what the statement takes.
- **Changing the retry** (more threads or a larger `memory_limit`): with the first try fitting it should not run on these files, and the one-thread whole-pool retry stays the backstop.
- **Too large on the peak:** a file whose peak is over the pool but whose need fits would be skipped instead of read; no measured file is there.

## After

`query173.test` built from this branch (1afce62), on the same files and setup, `LP173_STMT_LOG=1`, 2026-12-18 21:41-22:14 UTC; main at 28bb852 (which has #349 and #364) on t1's three heavy paths right after, 22:15-22:57. No statement in any after run ran out of memory, and none was retried.

| File, path | Main 28bb852 | This branch | Statements (form, threads, `memory_limit`, time) |
| --- | --- | --- | --- |
| t1 count | 119.5s, 1 retry (diagnostic build at main's need) | 129.0s, 365MiB | count 1, 587,713,776, 128.8s |
| t1 histogram | 157.6s, 1 retry, 762MiB | 62.4s (56.6-72.9, 3 runs), 775-785MiB | histogram 2, 1,057,513,184, 62.2s, 56.3s, 72.7s |
| t1 facets_core | 592.3s, 3 retries, 741MiB | 74.2s (63.2-216.6, 3 runs), 594-635MiB | fold 2, 1,057,513,184, 61.4s, 55.9s, 72.4s; then a fetch (1.6s) in runs 1 and 3, a full_row 1, 688,966,896, 103.4s and the shared facets 2, 1,057,513,184, 57.0s in run 2 |
| t1 page_term | 1,731.8s, 9 retries, 26 statements, 746MiB | 592.6s, 9 statements, 793MiB | 3 folds 2, 67.3-70.3s; count 1, 125.4s; histogram 2, 69.6s; full_row 1, 126.2s; facets 2, 61.5s; 2 fetches |
| d2a count | 251.2s, 1 retry (diagnostic build; #322: 225.4s) | 132.6s, 213MiB | count 1, 303,024,035, 132.2s |
| d2a histogram | #322: 39.4s | 44.9s, 755MiB | histogram 4, 1,020,328,811 (unchanged), 44.5s |
| d2a facets_core | #322: 42.2s | 45.1s, 558MiB | fold 4, 1,020,328,811, 44.2s; fetch 3, 0.6s |
| d2a page_term | #322: 311.8s | 253.7s, 687MiB | 3 folds 4, 41.6-44.4s; histogram 2, 541,070,485, 69.9s; count 1, 303,024,035, 123.2s; 3 fetches |
| d4c count | | 119.7s, 488MiB | count 1, 621,136,006, 119.5s |
| d4c histogram | | 125.5s, 611MiB | histogram 1, 621,136,006, 125.3s |

- **t1's heavy paths no longer retry.** The histogram, fold and facets ran on two threads at 1,057,513,184 bytes three times each without running out, so two threads' boundaries did not meet at the full peak in these runs, and the per-thread fallback (the peak on every thread for chunks over 64MiB) was not needed. page_term is 2.9 times faster than main; facets_core 8 times in two runs of three, and 2.7 times in the third.
- **The count is no faster on t1.** It reads on one thread either way; the first try that ran out on main cost 10.6s, and this run's 129.0s is within the cold reads' spread (110.0s at the same limit in the diagnostic run).
- **facets_core's statements vary between runs.** In runs 1 and 3 the fold answered the facets and the page needed only a fetch; in run 2 the page read full rows on one thread and ran the shared facets. Main ran the second form. This is not from the grants (every statement ran at the bytes above) and was not looked into here.
- **d2a.** The count runs once, at 289MiB with the footer, and takes half main's time. The histogram and facets keep their four threads and bytes and are within 3-6s of #322. page_term overlaps its count with the histogram (two threads at 541MB) and is 58s faster than #322.
- **d4c.** Every boundary is at the full peak: the count and histogram read on one thread at 621,136,006 bytes (592MiB plus the footer), as before #359, when two threads did not fit either. Neither ran out.
- Raw outputs are on the droplet under `/root/s359/after/` and `/root/s359/main/`.
