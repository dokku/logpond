# #305 Fetch only the row groups a read needs

## What was measured first

Fixtures: #304's (100,000 8KB rows rewritten with 44, 1,755, 7,143 and 14,286 row groups).

- **DuckDB 1.4.1 can't read a chosen set of row groups.** `read_parquet` has no row-group parameter, and the reader hands every row group to a thread in turn (`ParquetReader::TryInitializeScan`). A group whose statistics rule it out is skipped but still visited: a count pruned by a time window to 4 groups costs 47ms at 7,143 groups and 92ms at 14,286, about 6µs a group. That floor stays with any fix outside DuckDB. Read from DuckDB's v1.4.1 source; v1.4.3, v1.4.4 and main have the same loops.
- **`file_row_number` filters do prune.** The PhysicalOperator log shows 7,139 of 7,143 groups skipped for a 50-row `file_row_number BETWEEN` fetch, the same as a time window. So the cost is not reading every group.
- **What costs is `file_row_number`'s offset, a loop over every earlier group.** `ParquetColumnSchema::Stats` for `file_row_number` sums `num_rows` over groups `0..i` for group `i`, and `ReadStatisticsInternal` merges every group's statistics, so the column's statistics cost O(G²). The optimizer asks for them in several passes. `RowNumberColumnReader::InitializeRead` loops over `0..i` too, once for each projected column that isn't a pruning filter, on pruned groups as well, so a scan that reads `file_row_number` costs O(columns × G²).
- **Two planner passes hold most of it.** `join_order` and `statistics_propagation` each re-read those statistics. With both off, planning takes under 1ms at every size: at 7,143 groups the keys query went from 246ms to 88ms and a 50-row fetch from 458ms to 161ms; at 14,286 from 845ms to 251ms and 1,586ms to 564ms. `filter_pushdown` also reads them, but must stay on: without it the fetch reads every group (702ms at 7,143). What is left is the scan-time loop, which can't be avoided from SQL in DuckDB 1.4.1.
- **Per path, on main**, keys, fetches and export windows were mostly planning: a search took 0.80s at 7,143 groups and 2.44s at 14,286, an export 25s and 142s. Paths that never read `file_row_number` (the sampler, the histogram, the count) didn't move with the passes off.

## Decisions and divergences

- **Every sealed statement runs with the two passes off (the lead's decision).** Not only those that read `file_row_number`: every statement was as fast or faster that way, the aggregation paths didn't slow down, and there is no list of forms to keep in step. Both passes only choose plans; results don't change. The executor sets `disabled_optimizers` once when a request's instance opens (`session.reader()`), beside `parquet_metadata_cache`, so it covers the pooled and no-pool paths and every reopen, rather than per statement as the first plan said. A failed setting closes the instance as the others there do. The setting is global-only, so it can't reach the open segments, the footer reader or the level evaluator, which use other instances. `logpond read` sets it with `SET GLOBAL` beside its other settings.
- **A sealed file a statement's own WHERE rules out is skipped (the user's decision, "every statement + skip ruled-out files").** Turning the passes off also turns off the plan-time folding that let main answer a filter no row of a file can match without reading it, so without the skip those reads would be slower than main. The compiler emits a three-valued rule beside each statement's SQL, from the same leaves; the footer reader's existing `parquet_metadata` statement gains aggregates of each column's statistics (min, max, null count, row count) over every row group, so nothing more is read per request. Right after a statement's footer is known (and again after either path that reads the footer again once the grant is taken), a ruled-out file is skipped before any grant or hold: its statement is answered as one that found no row does. `logpond read` evaluates the same rule once per file at `Open`, since its filter is fixed, and leaves a ruled-out file out of its reads. It reads a file's statistics, with a second `parquet_metadata` statement, only when the query could rule a file out, since otherwise they would only slow it down.
- **What the rule decides.** Only case-sensitive and case-insensitive equality and `in` on string columns, string ranges, time bounds and time equality on `timestamp`, double and bool equality, null tests, and the AND and OR of those. A negated group, `neq`, `not_in`, `contains`, `LIKE` and anything over JSON or `TRY_CAST` is unknown, and an unknown node never rules a file out. A case-insensitive equality is decided only for an ASCII value with no uppercase letter: a file is ruled out when its max is below the value in upper case, or, for a value with no `i` or `k` (whose lower case has non-ASCII forms), its min is above the value.
- **Column types come from the file.** Each node is decided only when the file's column has the type the node assumes, from the column's DuckDB type (`DESCRIBE`) and its Parquet physical type (`parquet_metadata`'s `type`): strings need `BYTE_ARRAY` read as `VARCHAR`, time nodes `INT64` read as a `TIMESTAMP` type (never `INT96`), bools `BOOLEAN`. The plan joined `parquet_schema` for the converted and logical types; the `DESCRIBE` type gives the same answer and is already read, so no second statement was added. A column missing from a file makes every node on it unknown.
- **Double nodes trust `created_by`.** They are decided only when the file's `created_by` is exactly the string Logpond's DuckDB writes, `DuckDB version v1.4.1 (build b390a7c376)`, because other writers order NaN differently in their statistics. This trusts a free-text field; imports are admin actions with a sha manifest, and DuckDB's own row-group pruning already trusts the same statistics on main.
- **Timestamp leaves the rule can't decide make the statement never skip (the lead's decision, replacing Revision 4's compile-time rejection).** A `timestamp` value that isn't RFC 3339, a value that isn't a string or time, a case-insensitive equality or `in`, `contains` and `starts_with` on `timestamp`, and any range whose value isn't a string, mark the whole statement never-skip. Rejecting such values at compile time broke inputs that work today (a naive time without a zone). With the flag, a DuckDB error such a value gives on main is still given whatever the files, and never depends on whether a file was skipped. A value with a comma before the fraction of a second is one of these: Go's RFC 3339 parser accepts it and DuckDB 1.4.1 rejects it. This holds for errors from filter values only: an error from a file's data, such as malformed attributes JSON in a foreign file, is not raised when that file is skipped.
- **Plain `TIMESTAMP` statistics are safe only because both sides cast the same way.** Files sealed before #86 store `timestamp` without a zone. The statements cast it to `TIMESTAMPTZ` under `TimeZone` UTC, and the statistics are read through the same cast, so the bounds compare as the rows do. Time values are compared in microseconds, floored, as DuckDB casts them; a value before 1970 is unknown. A time column whose statistics start before 1970 is not decided either: DuckDB floors a nanosecond statistic when it casts it, but truncates the row toward zero, so the bounds need not hold the rows.
- **The skip relies on the footer's key.** The statistics belong to the footer read for a file's key (its path, size and modification time). A skip checks the segment's catalog row again and skips only when its key is still the footer's, without taking a hold (an export already holds its segments, and a second hold could wait on itself). A file changed after the grant is checked again with its new footer.
- **Three deliberate differences from reading a ruled-out file.** A ruled-out file too large for the pool gives no `segment_too_large` warning, since nothing would be read from it. A ruled-out file a search with facets skips stores no match-cache entry, where main stored one with no positions. And an export takes no hold on a segment skipped before its grant.
- **arrow-go is a test-only dependency (the lead's approval).** The foreign-writer tests write Parquet files with arrow-go's writer (millisecond and nanosecond timestamps, `INT96`, a `BIGINT` service, no statistics). `go mod tidy` made `github.com/apache/arrow-go/v18` direct and added its indirect modules, and moved `golang.org/x/mod`, `x/sync`, `x/telemetry` and `x/tools` up a minor version. The plan said no module or version would change. None of these are in the server's or the CLI's build (`go list -deps ./cmd/...`).

## The gate

The plan's gate (R1.5) ran under maker-check against main at 830f9b3: per path, main then the branch, each build's reps in one process after one cold rep that isn't counted, warm medians compared. Pass: the branch's median at most main's × 1.05 + 10ms, its peak resident memory at most 10% over main's, and no out-of-memory error or whole-pool retry where main had none. A miss was rerun once at 9 reps. Every path passed after the changes below, and every speed target was met.

Warm medians at the 8KB pool unless named, main then #305:

| Fixture | Path | main | #305 |
| --- | --- | --- | --- |
| 14,286 groups | search_all | 2.42s | 0.79s |
| 14,286 groups | facets_core | 3.47s | 1.80s |
| 14,286 groups | page_term | 8.49s | 4.64s |
| 14,286 groups | page_term beside a throttled export | 11.4s | 6.0s |
| 14,286 groups | export_ndjson | 142.6s | 42.2s |
| 7,143 groups | search_all | 0.79s | 0.33s |
| 7,143 groups | search_attr | 0.90s | 0.41s |
| 7,143 groups | page_term | 3.93s | 2.94s |
| 7,143 groups | export_ndjson | 24.8s | 9.8s |
| 7,143 groups, 1KB pool | page_term | 9.6s | 8.2s |
| 1,755 groups | search_all | 0.115s | 0.071s |
| 1,755 groups | export_ndjson | 6.66s | 3.66s |
| 24 hours of 1,755 groups | search_all | 2.72s | 1.65s |
| 24 hours of 1,755 groups | page_term | 50.5s | 46.2s |
| 24 hours of 880 groups, 1KB pool | page_term | 12.5s | 11.5s |
| 44 groups (today's 8KB hour) | search_all | 0.026s | 0.025s |
| 14,286 groups, `level:error` ruled out | page_term | 3.65s | 0.001s |
| 24 hours of 1,755 groups, `level:error` ruled out | page_term | 5.87s | 0.005s |
| `logpond read`, 14,286 groups | 50 rows | 2.59s | 2.09s |
| `logpond read`, 14,286 groups, `level:error` | 50 rows | 4.42s | 1.71s |

The count, the histogram and the sampler moved by at most 2% on every fixture without a ruled-out filter, as expected: they never read `file_row_number`. A ruled-out filter answered every path in about a millisecond, with no statement.

Misses in the first run, and what was done:

- **The cold footer read** (once per file and process) was 27-31% slower: the typed statistics aggregates cast every column's statistics, strings included, because DuckDB evaluates a `FILTER` clause's aggregate on every row. With `CASE` it casts only the rows of its type, and the rerun at 9 reps was 2-5% slower (0.550s against 0.561s at 14,286 groups).
- **`logpond read` without a filter** was 35-54% slower: it read every file's statistics at inspect. It now reads them only for a query whose WHERE could rule a file out. In the rerun it was 1% slower at 1,755 groups, 3% over 24 hours of 1,755 groups, and faster at 7,143 and 14,286 groups. With the reader's planner setting left off, the 24-hour read took 3.64s against the branch's 3.66s, so the setting costs it nothing.
- **Peak resident memory** was 7-10MiB higher on many small paths. The branch's test binary also linked the arrow-go foreign-writer test, 37MB more, and idled at 24MiB against main's 16MiB. Rebuilt without it, the misses passed (44 groups search_all 80 against 82MiB, 1,755 groups sampler 86 against 92MiB), except the cold footer read at 1,755 groups, 82 against 92MiB in a process that reads one footer; main itself measured 82-94MiB there across the runs.

`logpond read` of every row ran out of memory at the reader's default limit on every fixture from 1,755 groups, on main and on the branch alike, so those rows were not compared.
