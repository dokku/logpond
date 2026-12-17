# #329 perf: scan a segment once in the facet fallback

## What changed

When `facet_scan`'s materialized CTE would hold more than B = L / 8 / w rows, a sealed try may not spill, or B is under 1, the facets used to run their separate statements: the exact set, one first pass per approximate facet and the second pass, each evaluating the filter again. With the seeded data's six default facets (service, level and source exact; host, `attributes.http.endpoint` and `attributes.http.status_code` approximate, all three exact by estimate) that is 7 statements a segment after the partial `facet_scan`.

They now run one statement, `facet_positions` (`internal/query/facet_positions.go`), in the same grant. It has two passes over the matching rows:

- `ag`, one aggregate: every approximate facet's first pass (`COUNT`, `approx_count_distinct`, `approx_top_k` with the FILTER `facet_scan` uses), and the matching rows' count.
- `gs`, one `GROUP BY GROUPING SETS`: every exact facet's counts, and each approximate facet's counts of every value when its estimate is at most 10,000, else of its top list (a join to `ag`).

Its rows are `facet_scan`'s (t 0-4, with t 3 or 4 chosen in SQL), so `scanFacetScan`, `merge`, the facets' states and the second pass are unchanged. The thresholds and K are written into the SQL as integers, so its arguments are the clause's alone, in text order.

The open segment runs it in the clause form over `events` in one statement (`QueryActive`), over B or with B under 1. A source without `QueryActiveUnordered` still takes today's statements before reaching it, as before: there `facet_scan` never runs, and `facet_positions` would be the only statement over the open segment that never had `facet_scan` run first. Out of memory runs today's statements: under a grant of their own on a sealed segment (`routeOOM`), as an out-of-memory `facet_scan` does, and as today on the open segment.

The match cache is unchanged: a sealed segment over B stores the "over" mark, and `facet_positions` returns no match rows. A filter on time alone still runs the separate statements. When few rows match, `facet_scan` still runs first, since `facet_positions` costs more there (`deadline`, 525 rows an hour: 0.27s against 0.34s over 12 hours).

## The bitmap or the clause in each pass

The matching rows reach each pass in one of two ways:

- the bitmap: `lp_bm` evaluates the clause once into `bitstring_agg(file_row_number, 0, rows - 1)`, and each pass reads `src, lp_bm WHERE get_bit(lp_b, file_row_number::INTEGER) = 1`;
- the clause in each pass: `src WHERE <clause>` in `ag` and in `gs`.

A positional read still decodes the facet columns over the whole file, so what counts is how many times each large column is decoded. The bitmap decodes the clause's columns once more (in `lp_bm`) and saves decoding them in each pass. The rule: the bitmap when the clause reads any of `message`, `raw` or `attributes` as JSON that no facet reads, on a sealed file of at most 1,000,000,000 rows; otherwise the clause in each pass. Facets never read `message` or `raw`, so every free-text or body clause takes the bitmap. A JSON clause takes it when no facet is an unpromoted attribute, and a body clause combined with a JSON clause takes it whatever the facets. The bound is DuckDB 1.4.1's: `bitstring_agg` refuses a range of 1,000,000,000 bits or more with an Out of Range error (999,999,999 works), and the footer gives the file's rows. The bitmap costs rows / 8 bytes a thread inside the statement: 9KB for the seeded hour, 125KB for a million rows. The open segment always uses the clause form: one statement is one snapshot, with no row range to bound.

Measured with the prototype statements over the 12 sealed hours of the seeded data (`demodata seed -span 12h -per-minute 1300`: 608,326 events, 72,570 in the largest hour), 2 threads and 128MB, summed over the hours, three rounds of best of 9 (low-high of the three bests) under maker-check:

| Clause | Facets | Bitmap | Clause in each pass | Today's 7 statements |
| --- | --- | --- | --- | --- |
| `-deadline` (body) | six | 0.556-0.584s | 0.663-0.672s | 1.52s |
| `level:info` (plain column) | six | 0.401-0.411s | 0.372-0.383s | 0.588s |
| `NOT coalesce(status_code = '200', false)` (JSON) | six (two read `attributes`) | 0.442-0.455s | 0.408-0.420s | 1.11s |
| `endpoint IS NOT NULL` (JSON) | six | 0.465-0.481s | 0.425-0.432s | 1.11s |

The first JSON clause with core facets only was measured in two runs. Under the lock, on the 8KB file below by mistake (one file, 25 rows): the bitmap 0.023-0.024s, the clause in each pass 0.034-0.036s. Unlocked, on the 12 hours: the bitmap 0.208-0.211s, the clause in each pass 0.315-0.323s. Both put the bitmap about a third ahead.

The bitmap form diverges from the issue's "collected the way the match cache already does" (a list of positions). A list with the facets over a semi-join took 1.11s for `-deadline` in round 1 of the prototypes, against 1.01s for a bitmap under `facet_scan`'s own CTEs and 0.556-0.584s for the final shape.

## The exact facets are grouping sets, not `histogram()`

An earlier shape counted the exact facets with `histogram()` in `ag`. At 128MB and 2 threads (29MB process baseline), `histogram` over 800,000 distinct values succeeded with a 217MB process peak, so its state is outside `memory_limit`; the grouping sets form ran out of memory there, as a `GROUP BY` should under the limit. At 3,000,000 values `histogram` ran out at a 420MB peak. With the exact facets in `gs` the statement cost the same (`-deadline` 0.556-0.584s against 0.566-0.580s with histograms).

## Memory

The 8KB check (macOS): the largest hour with `message` and `raw` padded to about 8KB, the executor's `facet_positions` for `-deadline` (bitmap form) against the clause alone (`COUNT(*)`), best of 3, peaks with the 29MB process baseline taken off:

| Threads, limit | Clause alone | Today's exact set (prototype) | `facet_positions` | Over its limit |
| --- | --- | --- | --- | --- |
| 1, 120MB | 0.62s, 102MB | out of memory | 0.70s, 155MB | 35MB |
| 2, 232MB | 0.32s, 172MB | out of memory | 0.48s, 254MB | 22MB |
| 3, 328MB | 0.21s, 243MB | out of memory | 0.25s, 315MB | none |
| 5, 520MB | out of memory | out of memory | out of memory | - |
| 7, 712MB | 0.11s, 517MB | out of memory | 0.13s, 652MB | none |

Most of the extra peak is the statement using its grant (the aggregates, `gs`'s hash table, more decoded columns). Only at 1-2 threads does it go past its limit, by 22-35MB. At 5 threads the prototype's run in round 2 fit (0.16s, 480MB net); this run ran out of memory, as the clause alone did both times. Today's exact set ran out of memory at every limit, and the executor then retries it on one thread with the whole pool.

With 1KB events at the default 109MB `memory_limits.sealed_reads`, the code review measured the server on Linux (DuckDB with jemalloc, as shipped; the seeded data, peak RSS reset before each case, 12 requests):

| Container | Search | main peak | branch peak | Delta | RSS 3s after, main / branch |
| --- | --- | --- | --- | --- | --- |
| `--cpus 1` (two runs) | `-deadline` | 110 / 110MB | 114 / 114MB | +4MB | 87-88 / 88-89MB |
| `--cpus 1` | `level:info` | 101-102MB | 114-116MB | +12-15MB | 79-87 / 89MB |
| `--cpus 1` | `-level:debug` | 93-100MB | 114MB | +14-21MB | 81-86 / 77-90MB |
| `--cpuset-cpus 0` (1 CPU) | `-deadline` | 106MB | 107MB | +1MB | 82 / 82MB |
| `--cpuset-cpus 0` | `level:info` | 96MB | 108MB | +12MB | 82 / 84MB |
| no limit (10 CPUs) | `-deadline` | 149MB | 157MB | +8MB | 105 / 108MB |
| no limit | `level:info` | 136MB | 159MB | +23MB | 107 / 112MB |

The extra peak is 1-23MB, largest for the clause form, and transient: RSS after the requests is within 0-5MB of main's. It is within PRD §8.2's 40MB peak headroom for query execution, and PRD §7.4.3 mentions it. At statement level on Linux (3 threads, 109MB), `facet_positions` peaks about 15MB over the clause alone, mostly the approximate facets' work (JSON-extracted strings, `approx_top_k` state, the grouping sets' hash tables); the bitmap adds nothing measurable. Splitting it into exact and approximate statements would save 3-10MB at 20-30% of the time, and fewer threads about 4MB at twice the time; neither is done.

On macOS, where DuckDB runs without jemalloc and the system allocator keeps freed pages resident, the server's RSS is a high-water mark that never falls after a statement: there the branch peaked at 267MB against 202MB for `-deadline` and 220MB against 164MB for `level:info`. The 8KB table above was also measured on macOS. The PRD §8 tables are #142's.

## After

maker-check `329-after`: the seeded data dir, a fresh copy for each binary, p50 of 11 after one warm-up, default facets, main 54a82c2 against the branch. Facets and events were the same as before, byte for byte, in every case.

| Search | Segments over B a request | Statements on them, main | Statements, branch | main | branch |
| --- | --- | --- | --- | --- | --- |
| `-deadline` | 12 | 84 | 12 | 2.48s | 1.11s |
| `level:error OR deadline` | 0 | - | - | 0.41s | 0.39s |
| `deadline` | 0 | - | - | 0.40s | 0.41s |
| `level:info` | 10 | 70 | 10 | 0.82s | 0.62s |
| `-level:debug` | 11 | 77 | 11 | 0.89s | 0.66s |
| `-deadline`, facets `["level"]` | 0 | - | - | 0.18s | 0.18s |

The segments over B are counted from the debug log's "over its row bound" lines (144, 120 and 132 over the 12 requests). Each such segment also ran the partial `facet_scan` first, on both. The statements on main are the 7 separate statements a segment; the branch ran one `facet_positions` and no second pass, since all three approximate facets are exact by estimate. `-deadline` with `["level"]` is under B on every hour (one narrow column), so it does not exercise the exact-only `facet_positions`; the tests do.

## Follow-ups

- `fold_positions`: the fold over its bound still runs the search's own statement, then the facets' path (the partial `facet_scan` and `facet_positions`). A fold statement over the matching rows with the page's keys would evaluate the clause once. Not measured.
- Match cache entries for segments over B with at most 131,072 matches: a t 6 pass gated on `lp_n` was measured in review at `lp_bm` 0.134s, gated off 0.140s, gated on with 603k rows 0.182s.
- Skipping the partial `facet_scan` on a segment the match cache already marks "over".
- The bitmap for the second pass, which evaluates the clause once per facet that needs it.
- `facet_positions` for filters on time alone.
- The clause form is the common path for field-only searches (`level:info` loses about 7% to the bitmap only on paper since it takes the clause form here); it is the one to watch in the PRD §8 numbers.
