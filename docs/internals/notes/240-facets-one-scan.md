# #240 perf: compute a search's facets in one scan

**What it cost.** Since #173 a request's facets scanned each sampled segment `1 + 2 × (approximate facets)` times: the exact set (`service`, `level`, `source` in one `GROUPING SETS`), then for every other field a first pass (`approx_count_distinct`, `approx_top_k`) and a second pass (the exact `GROUP BY`, or the candidates' counts). Every scan ran the search's filter again, and with a term that was the whole cost: each facet statement cost about what the search's own scan did. PRD §7.4.3 said "one statement per facet per segment (the earlier "single scan" never held)".

**What it does now.** When the search filters on more than time, a segment's first pass is one statement, `facet_scan` (`internal/query/facet_scan.go`):

```sql
WITH m AS MATERIALIZED (SELECT <each facet's value> FROM <src> WHERE <filter> LIMIT B + 1),
x  AS (<the exact set's GROUPING SETS, over m>),
aj AS MATERIALIZED (<approximate facet j's first pass, over m>),
gj AS (<j's exact counts of every value>, when (SELECT e FROM aj) <= ?),
kj AS (<j's exact counts of its own top list>, when (SELECT e FROM aj) > ?)
SELECT <tagged rows> FROM m UNION ALL x UNION ALL aj UNION ALL gj UNION ALL kj ...
```

The threshold (`facetExactMaxDistinct`) is bound as an argument, so tests that lower it agree with Go. Each part uses today's value and render expressions, NULL handling and grouping. The rows go into a fresh per-segment buffer and are merged into the facets only once the statement has succeeded, so a failed or retried try adds nothing.

After every segment's first pass the decision is today's (exact by estimate, or the scored and cut candidates). Each (facet, segment) records where its first pass came from: full (`gj` holds every value), top (`kj` holds its top list's counts), plain (today's first-pass statement) or none (skipped). Exact by estimate: full segments need nothing more, plain ones get today's exact statement. Approximate: full segments give the candidates' counts by lookup, a top segment does when its `kj` rows hold every candidate, and the rest get today's candidate statement. A sample of one segment needs one statement. Values from full segments are stored once per facet with their summed counts, and each full segment keeps the ids of the values it held (4 bytes a value): the same bound as today's exact-by-estimate path (about 23-24 × 10,000 values for one facet), more than today's approximate path keeps (top lists of at most 1,001 values a segment).

**When today's statements run instead.**

- The filter reads nothing but time: no search and no filter (`timeOnly`). The plan's wording was "base.reads adds nothing beyond timestamp", but `reads` only tracks body columns, so `service:api` would have counted as time-only; the routing test (none, `service:api`, `source:x`, a term, `@attr:x`) pins the intent. Without a body filter today's statements cost tens of milliseconds and the one statement gains nothing (open 20ms against 16ms, sealed 1KB 63ms against 60ms in the plan's prototype).
- More than B rows match: `m` comes back with B + 1 rows, which are thrown away, and today's statements run, on a sealed segment in the same grant and on the same connection. Logged at debug, counted nowhere.
- A sealed try that may not spill (`max_temp_directory_size` 0): decided per try from a new `sealedStmt.limits` callback, which `execBounded` calls with the try's `memory_limit` and spill cap. A try without a pool is not told, and uses the instance's own `memory_limit`.
- A facet on `timestamp`: its render is not text, so `facet_scan`'s tagged union would change its values. Rare, so the whole request runs today's statements.
- An active-segment source without `QueryActiveUnordered` (test fakes).

**The bound B.** B = floor(L / 8 / w). L is the statement's memory limit: on a sealed segment the try's `memory_limit`; on the open segment `current_setting('memory_limit')`, read through `QueryActive` just before the statement on a pooled connection and parsed (`parseDuckDBSize`; a size that does not parse or is 0 runs today's statements). The limit can change in between, for example when the closed-window instance moves to min(L_open, L_seal); the 2x margin below covers a change of up to a factor of two. w is the sum of the facets' widths, each 16 bytes (a `string_t` or a number) plus:

- sealed: the column's bytes a row from the footer (largest uncompressed chunk over its rows, the largest of the row groups, now read for every column in `readFooter`). An attribute read from the `attributes` text takes that column's figure, which bounds any value extracted from it; a promoted number or bool stored typed takes 0. A string column's figure is at least 32, the open segment's figure for a core column: the footer's uncompressed size is after dictionary encoding, so a column with few long values (a 46-character host with 4 values, a 30-character promoted string with 3) reads as 1 byte a row against the strings `m` holds (review of #295). Rerun with the floor, the sealed term cases still take one `facet_scan`: G4 (a) 0.56s against 3.76s for today's statements, and G2's sealed 1KB 1.78s, with equal facets and no spill.
- open (no footer): 32 for a core column, 4 × S for an attribute or promoted string (S the expected event size, 1KB without a pool), 0 for a promoted number or bool. The hard 4 × S bound shrinks B about fourfold for requests with attribute facets, and more of them take today's statements (G4 (c')). Events much larger than S already break #217's reader-thread model for any search that reads bodies.

On a sealed segment L / 8 comes on top of a grant that is sized for the scan's own vectors (t × n), and the spill absorbs the difference; `facet_scan` only runs with spill allowed. L / 8 is not free headroom inside the grant.

**Insertion order off.** With `preserve_insertion_order` on, DuckDB runs the LIMIT inside `m` in insertion order: serially (3-5 times slower), and its buffered batches lower the headroom. `facet_scan` runs with it off for that statement alone. On a sealed request's instance: `SET SESSION preserve_insertion_order=false`, the statement, then `RESET SESSION` on a context the request's cancellation does not end (5s timeout); no statement starts on an ended context. If the SET or the reset fails, the session's instance is closed with its lock held (`session.closeLocked`, which also removes the spill folder), the rows are thrown away, and `errFacetScanReset` makes today's statements run through a fresh `runSealed` on a new instance (one warning, with the SET's or reset's error and, when the statement had run out of memory first, that error too; not counted). Only the bare sentinel is returned, so its text can never be taken for out of memory and retried by `runSealed`. The test fails the reset after a facet_scan that would otherwise have succeeded, so a double merge would show as unequal facets, and reads `preserve_insertion_order` back as true on each of today's statements that follow. On the open segment, `Connection.QueryUnordered` (`internal/storage/duckdb/query_unordered.go`) is #241's `CountUnordered` returning rows: a pinned pool connection, set, the statement, `scan`, reset, and a connection whose SET or reset fails is closed instead of pooled. It goes through `readRetrying`, so `scan` can run once per try: each run replaces the buffer, and the merge happens after `QueryUnordered` returns nil. `Manager.QueryActiveUnordered` answers as `CountActive` does. The EXPLAIN test pins one scan of the source, `STREAMING_LIMIT` and `m`, `a0`, `a1` as CTEs.

**Out of memory.** A `facet_scan` that runs out of memory under the shared grant is not retried with the whole pool: today's first-pass statements run through today's `runFacetQueries`, with a fresh shared grant and today's retry and split. So a facet is never unavailable where it would not be today; the cost is the failed try. On the open segment, out of memory from the hook, the statement or the scan runs today's open statements. It is logged at warn and not counted in `logpond_sealed_read_out_of_memory_total`, whose `retried="true"` means "run again on one thread with the whole pool". The one path that counts more than today is a test hook forcing every try of the `facets` grant: there `facet_scan` gets `runSealed`'s own whole-pool retry, then today's statements get theirs (2 and 2, against today's 1 and 1).

**Behaviour changes.**

- A segment skipped in the first pass (no longer open, unavailable, removed) is not read in the second pass. Today the second pass loops over the whole sample and could read such a segment on the second try. Estimates and counts now come from the same segments.
- On the open segment, `gj` and `kj` counts come from the same snapshot as the estimates, where today's second pass read a later one. On a live segment counts can differ from main's by the rows appended between today's two passes.

**DuckDB 1.4.1 behaviour relied on** (measured by the plan's reviewer, go-duckdb v2.4.3): CTEs are materialized by default (written `MATERIALIZED` anyway, since `kj`'s IN list and the returned top list must come from one evaluation); the `(SELECT e FROM aj)` gate is planned as a cross product with the filter pushed into the subquery, and when it is false `gj` and `kj` stop after one chunk of `m` and build no hash table; a materialized CTE spills, and fails with spill 0 when it outgrows the limit; with insertion order on, a LIMIT above 10,000 rows is a one-thread `STREAMING_LIMIT` and at 10,000 or less a batch `LIMIT` that reads every row (#241). The plan's R3.1 put the lower headroom of the capped form down to parallel threads in general; it was the ordered limit's buffered batches.

**Calibrating the share** (plan R4.2). The capped statement with insertion order off and no spill (`max_temp_directory_size` 0), `m` holding exactly R rows, on the open 2KB fixture (600,000 rows) through `QueryActiveUnordered`, at 1, 3, 5 and 7 reader threads (the manager's `MaxThreads`, EventSize 1KB, 122MiB limit). Facets: `service`, `level`, `source` exact, `host` approximate, plus a unique attribute of 43 bytes or of 4,096 bytes (synthesized from `raw`), widths from the real values (16 bytes a value held inline, 16 + its length otherwise). Ratio = R × w / L. Rule: the largest of 1/4, 1/6 and 1/8 whose double passes at every thread count.

| Values | Threads | Largest passing | Smallest failing |
| --- | --- | --- | --- |
| built-ins | 1, 3, 5, 7 | 0.30 (the fixture's 600,000 rows) | none |
| + 43B attribute | 1, 3, 5 | 0.50 | none |
| + 43B attribute | 7 | 0.40 | 0.50 |
| + 4KB attribute | 1, 3 | 0.50 | none |
| + 4KB attribute | 5, 7 | 0.25 | 0.30 |

1/4's double (0.50) and 1/6's (0.33) fail with 4KB values at 5 and 7 threads; 1/8's (0.25) passes everywhere, so the share is L / 8. With 4KB values most of `gj`'s hash table is a second copy of the values, which is why they fail first. Go 1.26.3, DuckDB v1.4.1, Apple-silicon Mac with 10 CPUs, about 9GiB free disk.

**Measured** with `measure240` (`internal/query/measure240_test.go` and `measure240g4_test.go`, build tag `measure240`), best of 3 after a warm-up, same machine. A term (`needle217`, in 1% of rows) or no filter, limit 50, the four built-in facets (`service` cap 100, `level` 10, `host` 50, `source` 50). Main is 26f4e36.

| Data | Case | Search alone | With facets, main | With facets, after | Facet time, main | Facet time, after |
| --- | --- | --- | --- | --- | --- | --- |
| Open 2KB, 600,000 events, 3 threads, 122MiB | term | 1.11s | 3.84s (3.45x) | 2.16s (1.91x) | 2.73s | 1.01s, one `facet_scan` |
| same | no filter | 0.13s | 0.14s | 0.15s | 16ms | 17ms, today's statements |
| Sealed 2KB (the same rows), grant 173MiB/8 threads | term | 2.24s | 8.47s | 4.54s | 6.23s | 2.26s |
| same | no filter | 30ms | 64ms | 69ms | 33ms | 35ms |
| Sealed 1KB random words, 600,000 rows, unique host, grant 93MiB/3 threads | term | 1.78s | 7.00s | 3.63s | 5.22s | 1.80s |
| same | no filter | 29ms | 95ms | 96ms | 65ms | 66ms |

Grants and threads are main's. Facet results are byte for byte main's in every case but the unfiltered sealed 1KB `host`, whose 50 values all have count 1: which tied values `approx_top_k` lists varies between runs on main too, and the approximate flag, the estimate (633,636), the sample and every count match. That case runs today's statements both times.

**Gate G4**, each case run with `facet_scan` and with today's statements (`SetFacetScanOffForTest`, main's code for these), best of 3, the spill folder polled every 20ms. No case spilled, sealed or open.

| Case | Forms after | Facet time, today's / after | Facets |
| --- | --- | --- | --- |
| (a) sealed 1KB hour, 3.6M short rows, 1KB pool (99MiB/2 threads), four built-ins + `request_id` (36B, unique) + `url` (about 100B, 1,000 values) + promoted `status`, term in 0.5% | one `facet_scan` | 3.76s / 0.55s | equal (`request_id`'s tied values aside) |
| (a) same, unfiltered | today's | 3.58s / 3.81s, rerun 3.53s / 3.57s | equal |
| (b) (a)'s term with spill not allowed | today's | 3.81s / 3.81s | equal |
| (c) open hour, 3.6M short rows, S = 1KB, 7 threads, same facets but `status`, unfiltered | today's | 0.89s / 0.82s | equal |
| (c') same, term in 1%, four built-ins | one `facet_scan` | 0.16s / 0.06s | equal |
| (c') same, term in 1%, with the attribute facets | `facet_scan` over B, then today's | 0.58s / 0.59s | equal |
| (d) four 1KB-valued facets, 9,000 rows, unfiltered, 64MB pool | today's | 35ms / 31ms | equal (all four out of memory both ways, as on main) |
| (e) (c)'s hour, `level:info` (half the rows) | `facet_scan` over B, then today's | 22ms / 26ms | equal |
| (g) open 2KB fixture, three terms in `message` matching 95,794 rows (B = 83,285, reached about 87% through) | `facet_scan` over B, then today's | 3.28s / 4.29s; the search alone 1.30s | equal |

(a) unfiltered missed the plan's bound of main + 10ms: +229ms on the first run and +45ms on a rerun. The facet hook shows the same statements both ways (a filter on time alone always runs today's), so the difference is run-to-run noise on 3.5-3.8s of statements. The bound was meant for a change of statements, and the lead accepted the case as passing. (c') with attribute facets: B at 4 × S is about 1,900 rows against 36,000 matches, the price of the hard width. (g) is the accepted worst case: a body filter whose matches are spread evenly and just over B reads nearly every body before B + 1, then today's three statements follow, about one more scan than today (bound: today's facet time plus one search, 4.58s).

Probe (f), not a gate: 200,000 open events with 2KB attribute values, a term on half, S = 1KB, 7 threads: `facet_scan` reached B + 1 and today's statements ran, no spill; the long facet is out of memory both ways (6ms today, 21ms after).

`TestActiveSegment_LargeEventsWithinMemory` (200,000 events of 2KB, 16 CPUs, 128MB, with and without 20,000 waiting rows) now also asserts one `facet_scan` and every facet available for its term search, and today's statements for the unfiltered one.

**Test fakes.** Two API fakes embed `*segments.Manager` (`sealingManager`, `goneManager`) and would pick up `QueryActiveUnordered` for a segment they answer as sealing or gone; they get one with the same fault, as #241 did for `CountActive`, and so do the unavailable and reopening fakes, so facets take the production path.
