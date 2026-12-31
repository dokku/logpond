# #304 Reuse sealed files' footers across reads

## What was measured first

Fixtures: #141's 8KB fixture (100,000 rows) rewritten with one row group a part, so only the layout differs. 1,755 groups make a 4.98MB footer (about today's full 8KB hour), 7,143 groups 20.2MB (#141's threaded full hour) and 14,286 groups 40.3MB.

- **On main a file with a footer over 16MB could not be read at all.** The executor's footer reader (`footerOf`) ran at a 16MB `memory_limit`, and DuckDB reads the whole footer into one buffer under `memory_limit`: every path on 7,143 and 14,286 groups failed with `could not allocate block of size 19.2 MiB` (38.4MiB). The sampler only reported a partial sample. The same buffer counts against each statement's grant, so a keys query (`n` = 16MiB) on a 20MB footer ran out and took the whole-pool retry.
- **A statement parsed the footer twice** without DuckDB's metadata cache (bind and scan init), about 5.5µs a group each time: 152ms at 14,286 groups to bind, 0.3ms with the cache warm.
- **The parsed footer is about 3.2-3.4 times the footer** (16MiB at 1,755 groups, 65MiB at 7,143, 129MiB at 14,286), outside `memory_limit`. The plan's later checks settled on 3.4.
- **Reusing footers takes back only part of the per-group cost.** With the footer cached, DuckDB still takes 234ms for the keys query and 448ms for a 50-row fetch by `file_row_number` at 7,143 groups (25ms and 50ms at 1,755): a fetch visits every group. That remaining cost is #305's (fetches that skip row groups), and #141 waits on it.
- **Reuse across requests was dropped.** Keeping instances between requests gained 0.02-0.07s over the per-request cache on light paths and nothing on exports, and each kept instance holds its parsed footers outside the pool with no way to evict one file short of closing the instance (DuckDB 1.4.1).

## Decisions and divergences

- **Only kept footers are counted (the user's decisions: "count the parsed size", then option g).** The plan first left `P` out of the pool as memory outside `memory_limit`, like the string vectors. The user asked for it to be counted. The first build counted `P` in the grant of every statement that parsed a file and moved it into a per-request reservation after the statement. Its gate failed on 9 of 27 paths: `P` cost threads on every first parse, even with no reuse after it, and at the 1KB pool a 20MB footer's 68MB reservation left every later statement of the request on one thread (g7300 page_term 7.4s to 21.2s, export 25.2s to 43.3s). Of three prototypes measured, the user chose (g). A statement that parses a file is granted `n + R`, and `P` is outside the pool while it runs, as before #304. After it, the request keeps the footer only if it can reserve `P` from the pool's free bytes with no statement waiting and within the budget. Otherwise, or after an out-of-memory error (its retry needs the whole pool), the instance closes (`not_kept`). So every parsed footer that outlives its statement is counted, in the request's reservation, which is not revocable: a request gives it back by closing its instance. The other two prototypes were (a), uncounted while statements wait, which bends "count the parsed size" and was slower idle at 1KB and in the throttled case, and (d), counted in the parsing statement only with no reservation, which kept most of the misses. A segment is too large only when `n + R` is over the pool (the user's decision: `P` is not in the check).
- **The raw footer stays counted (the user's decision).** `R` is read under `memory_limit`, so every statement's first thread adds it. Where it crosses a step it costs a thread against fix, which didn't count it (and ran out of memory and retried on 6 of 9 g14600 page reps for it). The gate accepts a miss whose only cause is `R`, and lists each one.
- **Holders and idle requests give back.** A request holding a reservation whose next statement can't be granted at once on as many threads as after dropping it closes its instance and waits like any statement (a no-wait try never asks others to give back). This drop is still needed with (g): a holder's own reservation can't be reclaimed for its own statement, so without it a holder whose statement needs more than the pool less its reservation, a whole-pool retry for one, would wait on itself. A waiting statement at the ring's head that would get more threads from idle reservations asks for them, least recently used first. An idle request (between statements, or an export whose client is slow) closes its instance and releases them; one in a brief lock is flagged, and its own unlock does it if a waiter still wants the bytes. That flag can also be set while the session runs a statement, which supersedes Revision 4's "running sessions aren't flagged": it is harmless, since the unlock that ends the statement gives back only if a waiter still wants the bytes, and otherwise just dispatches.
- **The budget** is `max(L_read / 8, 32MiB)` with a pool and 64MiB without one. With a pool a file whose parsed copy alone is over it is not kept, so 20MB footers (68MB parsed) are never kept at the 8KB pool (293MB) or below: they still parse once a statement instead of twice. At the 1KB pool (104MiB) 32MiB is 29% of the pool per request; the no-wait rule keeps it from blocking waiters.
- **A cached footer is never trusted across a file change.** DuckDB checks a cached footer only against the file's mtime in whole seconds (and only when it is more than 10 seconds old). `TestSession_FooterCacheNeedsKeyCheck` shows it reads a stale footer when a file is replaced within that window. So the session closes its instance whenever a statement's footer key (from the held row) differs from the one its instance parsed.
- **`footerOf`'s existing race** (it computes the key before taking the hold) is unchanged and outside #304; the per-instance check uses the held row's key, so it doesn't inherit it.
- **`logpond read`'s need adds `R` but not `P`.** `P` is outside `memory_limit`, and a `--memory-limit` the user set shouldn't fail for memory the limit doesn't bound. A group's footers are not summed: DuckDB holds at most one a thread while it opens files, and the limit counts one a thread (`TestReadLargeFooters` reads two 40MB footers in one group; corrected in #394, which also found the reader running on more threads than the limit allows for, see [143-body-storage.md](143-body-storage.md)).
- **`checkRowGroupOrder` stays on the sealing instance** (the lead's decision, since #141 will rework the seal). Its `parquet_metadata` statements need about 3 × footer + 4MiB: a 20MB footer checks at 268MB (`TestCheckRowGroupOrder_LargeFooter`), and a 40MB footer fails at 64MB. The check runs only for a final copy that doesn't keep insertion order, which production builds don't use.
- **Recovery's inspect reader** adds the footer to its first thread at startup, counts row groups at `max(64MB, 3 × footer + 16MiB)`, and runs its runtime checks at `max(64MB, footer + 32MiB)`. Note 255's line saying the footer is outside `memory_limit` is corrected: the parsed copy is, the raw footer is not.
- **Another footer reader is left as it is.** `segments/manifest.go` reads a sealed file's key-value metadata at the 64MB floor. It is not in #304's files; a footer near 64MB would fail there.
- **Left as is (code review).** An old generation's give-back can clear the flag a newer one set, when a close and a new reservation fall between a reclaim mark and its goroutine; every path dispatches afterwards, so a head is granted what fits rather than stalling, at worst on fewer threads than a give-back would have given. And `logpond read` with a `--memory-limit` set below a file's footer plus headroom fails with DuckDB's allocation error from its schema read rather than the "needs" error, as on main.
- **Test fixtures for large footers** pad the key-value metadata (`KV_METADATA {pad304: ...}`), which makes a footer of any size in a moment. That reproduces the raw buffer under `memory_limit`, not the 3 × footer that `parquet_metadata` statements need on real row groups, so the order check's figure above comes from the measurement fixtures.

## The gate

The plan's gate (Revisions 3-6) ran under maker-check against fix (main plus the footer reader fix, b844bf5), 5 warm reps a path after one cold one (9 for g14600 page_term, 3 for its export), each build's reps in one process, fix then branch per path. The plan had the builds take turns rep by rep; they took turns path by path instead, so each build's reps share one warm process.

Closing an instance after a statement that parsed 14,286 groups' footer takes 6.5ms (median of 5, at most 11.7ms), and 2ms with two 1,755-group footers, so the 50ms give-back limit stands.

**First build (the parsed copy in the grant): failed.** 9 of 27 paths missed. Wins at 8KB on single requests (g7300 page_term 6.21s to 4.38s), but at the 1KB pool g7300 ran every statement on one thread (page_term 7.4s to 21.2s), and concurrent pages dropped their reservations on almost every statement (m24-g880-1kb page_term 12.6s to 16.1s, 705 drops in 720 statements).

**Option g (as merged).** Warm medians, fix then branch, with the server's resident memory after the reps:

| Fixture | Pool | Path | fix | #304 | Memory, MiB |
| --- | --- | --- | --- | --- | --- |
| 14,286 groups | 8KB | page_term | 13.7s | 8.0s | 1,832 / 886 |
| 14,286 groups | 8KB | export_ndjson | 145s | 134s | 776 / 423 |
| 14,286 groups | 8KB | search_all | 2.49s | 2.34s | 479 / 350 |
| 14,286 groups | 8KB | facets_core | 3.45s | 3.31s | 719 / 634 |
| 7,143 groups | 8KB | page_term | 5.48s | 3.32s | 1,078 / 657 |
| 7,143 groups | 8KB | export_ndjson | 24.7s | 23.4s | 488 / 308 |
| 24 hours of 1,755 groups | 8KB | page_term | 44.5s | 40.9s | 1,445 / 630 |
| 24 hours of 1,755 groups | 8KB | search_all | 3.06s | 2.48s | 346 / 169 |
| 24 hours of 1,755 groups | 8KB | facet_request_id | 6.03s | 5.20s | 642 / 301 |
| 24 hours of 880 groups | 1KB | page_term | 12.64s | 12.64s | 746 / 173 |
| 7,143 groups | 1KB | page_term | 7.11s | 9.12s | 711 / 326 |
| 7,143 groups | 1KB | facets_core | 2.49s | 3.19s | 384 / 322 |
| 7,143 groups | 1KB | export_ndjson | 25.2s | 24.3s | 456 / 269 |
| 44 groups (today's 8KB hour) | 8KB | search_all | 0.030s | 0.029s | 81 / 80 |

Every other path passed within its tolerance. The misses accepted by cause (each statement's threads match the branch's shape formula, and `R` alone costs the threads):

- 7,143 groups at 1KB: page_term (9.12s against 7.11s) and facets_core (3.19s against 2.49s). The fold's first thread is `max(64MB, n) + R` = 84MB with a 20MB footer, 2 threads in the 109MB pool where fix gets 3.
- 14,286 groups at 8KB, a page beside a throttled export: 11.3s against 9.5s, with more pool wait (14.2s against 8.8s). The same case measured 12.4s against 12.5s in the run before the gate.
- 7,143 groups at 8KB page_term: more pool wait (4.4s against 2.0s), while the page took 3.3s against 5.5s.

The gate saw no give-backs under option g (one skipped for a held lock): with few footers kept, nothing was reclaimed. Reclaim, give-back and the unlock handshake are covered by the unit tests, which force each interleaving with hooks, not by load; the 50ms limit was met under load only in the first build's gate, which had 515 give-backs in one case, the slowest 40.6ms. No path ran out of memory on the branch; fix ran out and retried on 7 of 9 page reps at 14,286 groups and 2 of 5 beside the throttled export.

At these footers few parsed footers are kept: a 20MB footer's 68MB parsed copy is over the budget at the 8KB pool and below, and at the 1KB pool a statement's own grant rarely leaves room for one. Their statements still parse once instead of twice, which is most of the gain. 1,755-group hours (5MB footers) are kept at the 8KB pool by a request on its own, and recycled past the budget.

One path missed without `R` as its cause: 24 hours of 1,755 groups at 8KB, a page beside a throttled export, whose pool wait was 92.6s against 86.7s (time 47.7s against 49.1s). Rerun at 9 reps a build, it passed: 46.4s against 47.5s, wait 88.1s against 88.7s.

**After rebasing onto #130 (per-minute counts).** A histogram fill runs one statement on a session of its own, so it keeps no footer (`noKeep`); edge statements go through the normal path. The histogram on the rebased build took 12.9s on the 24 1,755-group hours at 8KB (fix 12.7s) and 2.87s on the 24 880-group hours at 1KB (fix 2.95s).
