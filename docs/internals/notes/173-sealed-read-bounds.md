# #173 Bound sealed-segment reads with large events

Plan: revision 8, approved after eight review rounds. The rule, the decisions and the measurements are recorded here; the user-facing behaviour is in `docs/configuration.md` (`memory_limits.sealed_reads`), `docs/facets.md`, `docs/troubleshooting.md` and the PRD sections named in the plan (§7.4.3, §7.5, §8.2, §8.6.2-4, §13.4, §13.6, §13.17, §13.31.4).

## Decisions

- Every read of a sealed or rehydrated Parquet segment runs on the request's own in-memory DuckDB, with `memory_limit`, `threads` and `max_temp_directory_size` set before each statement from a grant out of one pool, `memory_limits.sealed_reads` (`L_read`).
- A statement's one-thread need `n` is read from the file's footer: 16MiB plus `k × (nextpow2(u) + nextpow2(0.75 × u))` for each of message, raw and attributes it reads, `u` the largest uncompressed chunk, `k` 1 for a filter, 2 for a select, 4 for JSON over attributes. A column read only by a filter adds one vector of its decoded strings, `u × min(1, 2,048 / rows a row group)` (the review's 32KB probe, below). Aggregations (facets, suggestions, histogram, count, and a keys query whose WHERE applies JSON) take `min(L_read, max(64MB, n))` for their first thread.
- A statement on `t` threads is granted `first + (t - 1) × step`: `first` is its one-thread need (an aggregation's at least the floor), `step` its need again, or for a full-row term search the scan's need without the select list, which DuckDB decodes only for the top rows; such a search's `first` is halfway between `n` and the scan's need when it runs on two threads or more, and on one thread it is granted `n` (review round 2), on more never less than `n` (review round 3) (the 32KB probe's term search read at 384MiB on one thread where `n` is 656MiB; step 0's 8KB term search ran out at 128MB where the scan's need is 111MiB). Whether a segment is too large is still judged by `n`. Threads are `min(CPUs, row groups, 1 + (L_read - first) / step)`, granted down to one by the pool. Requests are served round-robin, each request's statements in order; a head that does not fit blocks later waiters.
- A request's first statement that has waited 30s answers `sealed_reads_busy` only when more than 4 other requests with waiting statements are served before it in the ring (requests queued after it are not counted, so the oldest waiter is the last to be turned away; review round 2), and otherwise keeps waiting on the request's context, rechecking every second (the user's decision after the droplet runs: a page alone is 5 requests and never gets a 503, two pages queued do). Later statements wait on the request's context.
- A statement that runs out of memory although nothing was handed on is retried once on one thread with the whole pool, waiting for it like any grant, unless the first try already had that (the user's decision after the code review). The retry's `memory_limit` leaves its string vectors room within the pool. A second failure is `query_out_of_memory`.
- Unfiltered and attribute-only searches read keys first, then fetch the page's rows by `file_row_number` within the time window, re-checking the segment after the fetch's grant. Term searches and message or raw filters read full rows.
- Facets run segment by segment, a request's facet statements on a segment under one grant (form `facets`): service, level and source in one `GROUPING SETS` statement, every other field's approximate first pass (`approx_count_distinct`, `approx_top_k(K)`) , then for each such field an exact count when no segment estimates over 10,000 values, or the candidates' counts; message and raw are not faceted. A facet statement that runs out of memory under the shared grant is retried alone with the whole pool (not when the shared grant already was that on one thread), and a facet whose retry fails is unavailable on its own. An open segment's facet statements are not retried.
- The derived pool is `max(64MB, 32,768 × S, F(E_S))`, with `E_S = 4 × S` up to 4KB and `S + 4KB` above (the user's decision after review r7).

## The pool and its fit

`L_read = max(64MB, 32,768 × S, F(E_S))`, with `E_S = 4 × S` for S up to 4KB and `E_S = S + 4KB` above it (the user's decisions after reviews r5, r6 and r7). The pool fits the keys-first fetch of a segment whose events are up to `E_S`: 4× `event_size` up to 4KB, 4KB more than `event_size` above it. `F(E)` is the keys-first fetch's need from section 1's formula (all three bodies at `k = 2`) on the worst shape of a segment whose events are `E` bytes:
- rows a row group `R = max(2,048, 8MB / (2.1 × E + 1KB))`, since seal sizes row groups at 8MB and never under 2,048 rows. In the pool term `F` is only evaluated at `E_S ≥ 2KB`, where the second term is under 2,048, so `R` is 2,048 there, as the 8KB and 32KB footers show; nobody needs to tune it (review r6). The fit warning below also evaluates `F(S)` at smaller sizes, where `R` binds (3,857 rows at 500B, `F` = 52MiB; 2,520 at 1KB, 56MiB, matching the repro's 1KB fetch); both are under the 64MB minimum, so the warning can't fire there (review r7 nit 3);
- `message` about `E` and `raw` about `1.1 × E` (its JSON envelope), `attributes` about 1KB a row;
- base64-like filler that compresses to 0.75, as the repro's;
- so `u_c` is `R ×` the column's bytes a row, `z_c = 0.75 × u_c`, and `F(E) = 16MiB + 2 × Σ_c (nextpow2(u_c) + nextpow2(z_c))`. `u_c` is taken without Parquet's 4-byte length prefixes: a message of exactly `E` bytes plus its prefix would cross the power of two at 4KB (120MiB, not 104MiB), which real messages, `E` minus their envelope, do not (review r6 nit 4).

`F` covers every footer measured: part f's 4KB hour's fetch (96MiB, under `F(4KB)` = 104MiB), the repro's 8KB msg shape (176, under 184) and the 32KB shapes (528, and 656 at 12 row groups, under `F(32KB)` = 664). The derived values:

| `event_size` S | `E_S` | `F(E_S)` | `32,768 × S` | `L_read` on main | Revision 7 | Revision 8 |
| --- | --- | --- | --- | --- | --- | --- |
| 500B | 2,000B | 64MiB | 16MB | none (64MB in revisions 1-5) | 67MB | 67MB (64MiB) |
| 1KB | 4KB | 104MiB | 34MB | none (64MB) | 109MB | 109MB (104MiB) |
| 2KB | 8KB | 184MiB | 67MB | none (67MB) | 193MB | 193MB (184MiB) |
| 4KB | 16KB | 344MiB | 134MB | none (134MB) | 361MB | 361MB (344MiB) |
| 8KB | 12KB | 280MiB | 268MB | none (268MB) | 562MB | 294MB (280MiB) |
| 16KB | 20KB | 472MiB | 537MB | none (537MB) | 696MB | 537MB (512MiB, `32,768 × S`) |
| 32KB | 36KB | 792MiB | 1.07GB | none (1.07GB) | 1.10GB | 1.07GB (1,024MiB, `32,768 × S`) |

At 16KB and 32KB the `32,768 × S` term is larger than `F(S + 4KB)`, so the pool is the revisions 1-5 value and still covers the fetch for events up to `S + 4KB` (and `F(S)`, 664MiB at 32KB).

`F` is a function in `internal/limits` (`SealedFetchNeed(E)`), shared with `internal/query`'s need formula through `SealedReadOptions` rather than an import. Segments whose events are more than `E_S`, or whose shape is worse than `F`'s, can still need more than `L_read`; they are skipped as too large with the `segment_too_large` warning naming them (section 5), and `docs/troubleshooting.md` says to raise `event_size` or set `sealed_reads`. The explicit override stays, used as given. It is derived, with an explicit override, `reloadable:"false"`.

**Units (review r3 finding 8, review r4 finding 2).** The floor is DuckDB's decimal 64MB, like the other DuckDB floors (`MinSealLimitBytes = 64 * mb`, `MinOpenLimitBytes = 128 * mb`), so `sealed_reads: 64MB` is accepted. The constant is `config.MinSealedReadBytes` in `internal/config`, which validates explicit values without an import cycle (`internal/limits` imports `internal/config`, as #260 did with `MaxFacetCap`); `limits.SealedReadFloor` refers to it. An explicit `sealed_reads` under 64MB is refused at validation, naming 64MB. The executor does not import `internal/limits`: `SealedReadOptions` carries the floor. The footer need and other internal figures stay in MiB. A test asserts that the aggregation grant fits `L_read` for every derived size from 500B to 32KB and for an explicit 64MB. Where step 0 tables say "64MB" they mean the same decimal 64MB (61MiB).

The scope, restated in full and accepted by the lead:
- `config.MemoryLimits.SealedReads`: field, env var, validation with `ParseDuckDBSize`, and the reloadable tag.
- `limits.Overrides.SealedReadLimit` and `FromConfig`.
- `Result.SealedReads` (Limit), set in `Derive`.
- `capMemory`'s fixed term gains `L_read`. Like the other DuckDB limits, it is never lowered by the cap.
- `FitTerms.WorstMiB` and its callers take `L_read`.
- `compose` and `Recheck` messages name it.
- `limits.SealedReaderThreads(L_read, P_s, cpus)`.
- `cmd/logpond/main.go`: one call, `executor.SetSealedReads(...)`.
- `cmd/logpond/limits.go`: the startup log line.
- `logpond_limit_bytes{limit="sealed_reads"}`, following the existing label.

**Fit warning (finding 25, review r6 finding 2).** An explicit `sealed_reads` below `max(F(S), J(S))` warns at startup and reload, where `F(S)` is the keys-first fetch's need at the expected size (664MiB at 32KB) and `J(S) = 16MiB + 4 × (nextpow2(2,048 × S) + nextpow2(0.75 × 2,048 × S))` the one-thread need of a JSON statement (528MiB at 32KB). It names the size the limit fits, since without the warning every segment of that size would be too large for unfiltered and attribute-only search, the default page. Tested at 32KB with 600MB (572MiB), which warns, and with 700MB (668MiB, over `F(32KB)` = 664MiB), which does not (review r7 nit 3).

**PRD §8.6.4 changes.** The worst case becomes `N + L_open + 1.75 × L_seal + L_read + GOMEMLIMIT`. Computed with the real `Derive` and `PRD86` for every `table86` row, in the reviewer's copy (`scratchpad/r7rev/`, not the repo), with `limits.go` patched so that `capMemory`'s fixed term and the uncapped worst case behind `Needs` both add `L_read` (`r7rev/internal/limits/r7lread.go`, mode 8 for revision 8; mode 0 reproduces main), on no host, a 2GiB 1-CPU host and an 8GiB 4-CPU host. Every cell that changes against main:

| Row | Worst, main | Worst, revision 8 | RAM fits (worst ≤ 2,048MiB) | Needed RAM | 2GiB cap, main | 2GiB cap, revision 8 |
| --- | --- | --- | --- | --- | --- | --- |
| 2KB at 10,000/s | 1,881MiB | 2,065MiB | **fits to no** | 4GB, unchanged | lowered | lowered, unchanged |
| 4KB at 5,000/s | 1,993MiB | 2,337MiB | **fits to no** | 4GB, unchanged | lowered | **memory warning** |
| 8KB at 2,000/s | 1,927MiB | 2,207MiB | **fits to no** | 4GB, unchanged | lowered | **memory warning** |

No other row changes a verdict, a needed-RAM cell, its 2GiB cap outcome or its 8GiB cap outcome; their worst cases rise by `L_read` (64-1,024MiB). In particular:
- **8KB at 1,000/s** goes from 1,336 to 1,616MiB: it fits, needs 2GB, and runs on a 2GiB host with no lowering and no warning, as on main (revision 7 had moved it to 4GB and a warning).
- **32KB at 1,000/s** goes from 4,837 to 5,861MiB and stays at 8GB; on an 8GiB host it needs no lowering.
- Every row the 1-CPU, 2GB host supports still fits: 500B at 1,000 and 2,000/s (593-610MiB), 1KB at 1,000 and 2,000/s (651-686MiB), 2KB at 1,000/s (771MiB).
- All three rows whose verdicts change are already unsupported on CPU.

**The 2GiB-cap test's invariant (review r6 finding 1).** `capMemory` budgets `host / 1.25`; the RAM column has no headroom. A row whose worst case is between 1,638 and 2,048MiB fits by the column, but the cap must lower its limits, and if even the floors don't fit, it warns. Main already has rows that fit yet need 4GB (2KB at 10,000/s, 4KB at 5,000/s and 8KB at 2,000/s). Revision 8 leaves one row where the column and the cap disagree in the other direction: 2KB at 10,000/s, "no" by the column (2,065MiB), but lowered without a warning, because lowering its ring buffer and in-flight limits fits the budget. So `TestCapAt2GiBMatchesTable`'s `short == !ramOK` can't hold. **The invariant changes; the RAM column does not.** The table gets an explicit expected cap outcome per row (`ok`, `lowered` or `short`), and the test asserts each row's outcome and that every `short` row has `ramOK` false or is a listed gap row, and every `ramOK` false row is `short` or a listed gap row (2KB at 10,000/s). Why not the column: its criterion, "the worst case is at most 2GiB", is the one the PRD table and `TestTable86` already use, and it answers whether the model's worst case fits the host; the cap's 1.25 is a runtime safety margin answering what Logpond does at startup on that host. Folding the headroom into the column would flip every row between 1,638 and 2,048MiB, including main's three lowered rows that run without a warning. **The PRD note under the table (review r7 nit 4)** names 2KB at 10,000/s and says in one sentence why its cells look mixed: "RAM fits" compares the worst case with the host's memory with no headroom, while "needed RAM" and the startup check use the 1.25 headroom and can lower the ring buffer and in-flight limits to fit, so a row can be "no" yet start on a 2GiB host with lowered limits and no warning, as a row can be "fits" yet need 4GB.

`TestTable86`'s RAM column and needed-RAM cells and `TestCapAt2GiBMatchesTable`'s expected outcomes are updated to these. The cells, the reason and the formula go into the PRD, `docs/configuration.md`'s sizing text and the notes.

## Repro on main

Harness: `internal/query/sealed_bounds_repro_test.go` (env-gated, uncommitted; a copy is in the scratchpad). It builds one sealed segment per shape through the real manager and seal. It reads the footer, then runs each path in a child process so `ru_maxrss` is that path's own. There are two modes:

- `main` runs the real executor.
- `sql` runs the same SQL the executor emits, on a reader with a set `memory_limit` and `threads` (1 and 4), sweeping the limit from 64MB to 2GB.

It ran through the `maker-check` lock on an Apple Silicon Mac (10 CPUs, no jemalloc) with DuckDB 1.4.1. The filler is random base64. In the "msg" shapes, message is about S and raw is S. In the "attrs" shapes, `attributes.pad` is about S, raw is S and message is short. 1% of bodies hold the search term.

Footers. A sealed row group never has fewer than 2,048 rows:

| Shape | Rows a row group | Largest body chunk, uncompressed / compressed |
| --- | --- | --- |
| 1KB | 4,096 | raw 4.2 / 3.2MB, message 3.4 / 2.6MB |
| 8KB | 2,048 | raw 16.8 / 12.6MB, message or attributes 16.4 / 12.3MB |
| 32KB | 2,048 | raw 67.1 / 50.5MB, message or attributes 66.7 / 50.2MB |

**Main (unbounded, 10 CPUs), peak RSS of one request on one 6,144-row sealed segment (3 row groups):**

| Path | 1KB | 8KB msg | 8KB attrs | 32KB msg | 32KB attrs |
| --- | --- | --- | --- | --- | --- |
| search with a term | 136MiB | 270 | 217 | 969 | 758 |
| search, no filter | 138 | 245 | 271 | 972 | 971 |
| facet `service` with a term | 139 | 275 | 224 | 973 | 811 |
| facet `attributes.k`, no filter | 56 | 87 | 342 | 219 | 893 |
| histogram with a term | 131 | 268 | 168 | 953 | 564 |
| count with a term | 59 | 141 | 106 | 466 | 291 |
| export with a term | 139 | 281 | 168 | 982 | 564 |
| sampler (skips 8KB+ attrs) | 38 | 38 | 35 | 38 | 35 |

These segments have only 3 row groups, so at most 3 threads scan them. A full 32KB hour has about 1,750 row groups, so every core scans; at about 0.5GB a thread that is an estimated 5GB on 10 cores from one request.

**Smallest `memory_limit` that passes (DuckDB MB), one thread / four threads:**

| Path | 1KB | 8KB msg | 8KB attrs | 32KB msg | 32KB attrs |
| --- | --- | --- | --- | --- | --- |
| search with a term | 64 / 128 | 128 / 256 | 128 / 256 | 512 / 1GB | 512 / 1GB |
| search, no filter | 64 / 128 | 256 / 256 | 256 / 512 | 1GB / 1GB | 1GB / 2GB |
| search with a term, keys first | 64 / 128 | 128 / 256 | 128 / 256 | 512 / 1GB | 512 / 1GB |
| facet `service` with a term | 64 / 128 | 128 / 256 | 128 / 256 | 512 / 1GB | 512 / 1GB |
| facet `attributes.k` | 64 / 64 | 64 / 64 | 256 / 512 | 64 / 64 | 1GB / 2GB |
| histogram with a term | 64 / 128 | 128 / 256 | 128 / 256 | 512 / 1GB | 512 / 1GB |
| count with a term | 64 / 64 | 128 / 128 | 128 / 128 | 512 / 512 | 512 / 512 |
| sampler SQL (`attributes.user`) | 64 / 64 | 64 / 64 | 128 / 128 | 64 / 64 | 512 / 512 |

Failures are clean DuckDB `Out of Memory Error`s, never a crash.

On one thread against main's threads: a 32KB search with a term took 1.09s against 0.42s, and 1KB 0.13 against 0.04s.

DuckDB 1.4.1's writer cannot lower the floor:
- `ROW_GROUP_SIZE 256` and `512` still write 2,048-row row groups (65.5MB chunks at 32KB).
- There is no page-size option.
- Small-event files are untouched.

parquet-mr's roughly 1MB pages, ClickHouse's adaptive granularity and Loki's chunk target size all bound this on the write side; DuckDB's COPY has no equivalent.

## Step 0 results (on main, on the soak droplets)

Harness: `internal/query/sealed_step0_test.go`, env-gated, with SQL equal to main's and a grant pool emulated on one reader (`SET memory_limit`/`threads` per statement). Each part ran in a `golang:1.27-bookworm` container with jemalloc set to return memory at once. The fixtures were built outside the limits first. Commits: 0972e338b650 (main 9db60dc plus the harness) and 7aff5f9a1d66 (the same, with the keys-first fetch fixed: the first run never executed the fetch).

**(a) Keys first against full rows.** logpond-32kb-a, s-4vcpu-8gb, `--cpus 4 --memory 6g`, commit 7aff5f9a1d66. Fixtures have 12 row groups each. Keys first is the newest 101 keys, then a fetch of those rows by `file_row_number IN (...)` within the time window. Smallest passing `memory_limit`, peak RSS and time:

| Shape and search | Full row, 1 thread | Full row, 4 threads | Keys first, 1 thread | Keys first, 4 threads |
| --- | --- | --- | --- | --- |
| 8KB msg, unfiltered | 512MB, 249MiB, 1.7s | 1GB, about 590MiB | 256MB, 86MiB, 0.16s | 256MB, 87MiB, 0.15s |
| 32KB msg, unfiltered | 2GB, 866MiB, 8.0s | fails at 2GB | 512MB, 218MiB, 0.57s | 512MB, 219MiB, 0.57s |
| 32KB attrs, unfiltered | 2GB, 866MiB, 7.3s | fails at 2GB | 512MB, 218MiB, 0.7s | 512MB, 220MiB, 0.7s |
| 8KB msg, term | 256MB, 154MiB, 2.6s | 512MB, about 450MiB | 256MB, 153MiB, 3.4s | 512MB |
| 32KB msg, term | 512MB, 488MiB, 11.6s | 2GB, 1.7GiB, 3.4s | 512MB, 487MiB, 16.8s | 2GB |
| 32KB attrs, term | 512MB, 347MiB, 8.5s | 2GB, 1.1GiB | 512MB, 282MiB, 6.6s | 2GB |

At 256MB a 32KB keys-first fetch still fails: DuckDB allocates a 64MB block for each body chunk it decodes.

**(b) Exact facets on a full 1KB sealed hour.** logpond-1kb-a, s-2vcpu-4gb, `--cpus 1 --memory 2g`, commit 0972e338b650. The hour has 3.6M rows, about 2.5GB, with random-word bodies; `host` and `attributes.request_id` are unique on every row. Spill was capped at 1GiB under the data directory.

| Facet | 64MB | 128MB | 256MB, 1 thread | 256MB, 4 threads |
| --- | --- | --- | --- | --- |
| `service` (5 values) | passes, 74MiB, 0.4s | passes | passes | passes |
| `host` | fails | fails | passes, 324MiB, 6.4s, no spill | fails |
| `attributes.request_id` | fails | fails | passes, 320MiB, 10.5s, 8MiB spill | fails |
| `message` | fails | fails | fails | fails |

Spill does not rescue them: the failures are "could not allocate block" and "failed to pin block".

**(e) The approximate path.** Same droplet, size, commit and fixture. A pass of `approx_count_distinct(v)` and `approx_top_k(v, 200)`, then exact counts of those 200 values with `IN`. Exact top-N fails at 64MB and 128MB for all three.

| Facet | 64MB, 1 thread | 64MB, 4 threads | 128MB, 1 or 4 threads |
| --- | --- | --- | --- |
| `host` | 70MiB, 2.0s | 69MiB, 2.2s | 70-85MiB, 1.7-2.0s |
| `attributes.request_id` | 71MiB, 10.1s | 76MiB, 11.5s | 76-79MiB, 9.3-11.4s |
| `message` | 80MiB, 19.2s | fails | 97-112MiB, 18-22s |

The estimate was within 10% of the true 3.6M (3.85M, 3.96M, 3.74M). With every value unique the top 200 is arbitrary, so this shows the memory bound, not useful values.

**(c) Concurrent page loads (partial).** Same droplet, size and commit, one CPU. A page is a search with a term and the four built-in facets over a 24-segment sample, a histogram, a count and 2 `host` suggests, all started together, 10 runs each. The pool emulation was plain FIFO, not section 3's round-robin, and grants were the footer need only. The run was stopped after 3.5 hours, so 256MB with two pages and the 24h demodata shape were not measured.

| Mode | 1 page | 2 pages at once |
| --- | --- | --- |
| main, unbounded | p50 7m43s, peak RSS 1,341MiB | peak 2,044MiB, then the 2g container killed it |
| 64MB pool | p50 1m28s, 170MiB, 26/50 first waits over 30s, 10/10 pages failed | p50 3m03s, 233MiB, 68/100 over 30s, 20/20 failed |
| 128MB pool | p50 1m41s, 188MiB, 11/50 over 30s, 10/10 failed | p50 3m34s, 284MiB, 49/100 over 30s, 20/20 failed |
| 256MB pool | p50 1m48s, 238MiB, 0/50 over 30s, 10/10 failed | not measured |

Every pooled page failed on the `host` facet and suggests (exact `GROUP BY` over unique values in a 16-32MiB grant) or on the histogram (in a 72MiB grant over 2 threads). The footer need covers body reads, not aggregation state; that is the user's decision 2. The one-CPU droplet makes a full 3.6M-row hour minutes per page even unbounded, so the latency gate is measured again after implementation (section 12).

**(f) Full rows against keys first at real row-group counts (review r3 finding 2).** logpond-1kb-a, s-2vcpu-4gb, `--cpus 1 --memory 2g`, commit 5aa82655ec56, 15 minutes a run. The 1KB hour is (b)'s, 879 row groups. The 4KB hour has 614k rows of about 4KB word filler, 300 row groups. Attribute-only is `json_extract_string(attributes, '$.user') = 'u7'`. "Need" is the formula's one-thread figure for the full-row statement. Cells: pass or fail, peak RSS, time.

| Shape, path | Need | Threads | Floor (64MB at 1KB, 134MB at 4KB) | Next | Next | Largest |
| --- | --- | --- | --- | --- | --- | --- |
| 1KB, full row, unfiltered | 56MiB | 1 | fail | 128MB: 142MiB, 45s | 256MB: 142MiB, 46s | 512MB: 143MiB, 43s |
| 1KB, full row, unfiltered | | 4 | fail | 128MB: fail | 256MB: 246MiB, 51s | 512MB: 243MiB, 50s |
| 1KB, keys first, unfiltered | | 1 | 73MiB, 2.1s | 72MiB, 1.5s | 72MiB, 1.7s | 89MiB, 1.6s |
| 1KB, keys first, unfiltered | | 4 | 74MiB, 1.3s | 74MiB, 1.4s | 74MiB, 1.6s | 74MiB, 1.4s |
| 1KB, full row, attribute-only | 57MiB | 1 | 102MiB, 36s | 131MiB, 32s | 131MiB, 37s | 131MiB, 37s |
| 1KB, full row, attribute-only | | 4 | fail | fail | 188MiB, 43s | 181MiB, 42s |
| 1KB, keys first, attribute-only | | 1 | 88MiB, 4.8s | 88MiB, 3.8s | 88MiB, 3.5s | 88MiB, 3.8s |
| 1KB, keys first, attribute-only | | 4 | fail | fail | 140MiB, 4.4s | 154MiB, 4.9s |
| 4KB, full row, unfiltered | 96MiB | 1 | fail | 256MB: 170MiB, 25s | 512MB: 170MiB, 25s | 1GB: 170MiB, 30s |
| 4KB, full row, unfiltered | | 4 | fail | fail | fail | 423MiB, 35s |
| 4KB, keys first, unfiltered | | 1 | 71MiB, 0.87s | 71MiB, 0.55s | 71MiB, 0.51s | 71MiB, 0.55s |
| 4KB, keys first, unfiltered | | 4 | 75MiB, 0.86s | 75MiB, 0.70s | 70MiB, 0.52s | 72MiB, 0.51s |
| 4KB, full row, attribute-only | 96MiB | 1 | 105MiB, 25s | 105MiB, 23s | 108MiB, 24s | 105MiB, 22s |
| 4KB, full row, attribute-only | | 4 | fail | fail | 201MiB, 27s | 208MiB, 26s |
| 4KB, keys first, attribute-only | | 1 | 90MiB, 3.7s | 90MiB, 3.6s | 90MiB, 4.0s | 90MiB, 3.8s |
| 4KB, keys first, attribute-only | | 4 | fail | fail | 195MiB, 4.6s | 197MiB, 5.8s |

The 1KB columns are 64MB, 128MB, 256MB and 512MB; the 4KB columns 134MB, 256MB, 512MB and 1GB. Full-row unfiltered search runs out at the derived floor on one thread at both sizes, above the formula's need. Keys first fits the floor and is 17-45x faster unfiltered and 6-9x faster attribute-only. Part f set one `memory_limit` and thread count for the keys query and the fetch together, so its keys-first rows describe the pair, not either statement (review r4 finding 6). Attribute-only keys first failed on 4 threads at the floor; which of the two statements ran out is not known. Section 4 gives the JSON keys query the aggregation floor, so at a 64MB pool it runs on one thread, the shape part f measured passing; on larger pools it can run on more (section 4). The user decided keys first for every unfiltered and attribute-only search on these figures.

**(d) SET timing.** The probe statement ran out of memory at its own 128MB, so there is no droplet figure. The user's decision: not rerun; the local measurement stands.

## Divergences from the plan

- **Export fetches.** The plan moved `Export.fetchGroup`'s IN path onto the new executor-level `fetchSealedRows`. The export keeps its own fetch statements (`fetchGroupSealed`) under the pool instead: they select only the columns the pass needs (attributes for the CSV's first pass) and keep the `BETWEEN` path for sorted runs, which `fetchSealedRows` does not have. Both buffer inside the grant and hand rows on after its release.
- **Streamed export runs.** A streamed run reads sub-runs of a whole window (`exportWindowBytes`, 16MB) under each grant, buffers them and hands them on after the release; a sub-run stops once its rows' actual bytes pass that, and the next starts from the next key with the corrected row-size estimate. The first implementation read a quarter window, which made the 1KB exports 3-5 times slower than main; a whole window raises `TestExport_MemoryBounded`'s heap growth to about the window, so its bound goes from 16MiB to 24MiB (the review's request). `TestExport_WideRowsKeepTheWindowBound`'s streamed case expects 8 fetch queries for 40 rows of 200KB at its 1MB window, against 6 on main: the first sub-run stops at 6 rows once their bytes pass the window, and the rest go 5 a query. The CSV's attributes pass reads groups of about a window's attributes, from a per-segment estimate of a row's attributes that starts at 64KB and is corrected after each group (the first implementation's 1,024 keys a statement took the 32KB attributes CSV to 1,926MiB with whole groups, and was slow with small ones). A buffered window is one statement. An export fetch whose rows are not contiguous adds the export's filter, so its reads include the filter's (an unpromoted attribute filter reads attributes as JSON), and the check before the first byte counts them (finding 2).
- **Phase A threads.** The cut test runs phase A on one thread, through the pool's `MaxThreads: 1`, rather than a per-statement cap: on several threads `approx_top_k` merges per-thread lists, which the fixture does not depend on but the plan asked to rule out.
- **Value suggestions** for message and raw return no values before running anything, so they do not count in `logpond_facet_unavailable_total` on every keystroke.
- **The reserve's spill term** is added on top of the 1GiB floor (`max(1GiB, F) + 1GiB`), which gives the plan's "from 1GiB to about 2GiB" at the default load; added inside the floor it would leave the default at 1GiB.
- **Test 2's too-large segments.** The first implementation's fixture gave raw and attributes the same string, which Parquet dictionary-encoded, so its 8KB hour fit the 1KB pool and the test used 32KB events only. With distinct raw and attributes (`sizedEvent`), the 8KB hour is too large for a search and an export at the 1KB pool as the plan has it, and the 32KB hour is kept as a second case.
- **The sampler** takes the aggregation floor (64MB) like other statements that parse JSON, as a precaution that costs little: it runs one sample at a time on one thread. The dictionary-encoded fixture's sampler ran out at 64MB as well as 128MB, so the floor is not what fixes that case; the whole-pool retry does.
- **Dictionary-encoded columns (a known limit).** A footer's uncompressed chunk size is after Parquet's dictionary encoding. A column of few distinct large values (the test fixture's attributes had 50 distinct 16KB values over 2,100 rows) shows a chunk of 0.8MB that decodes to 32MB a vector, so `n` is far under what the statement takes; the statement runs out of memory and is retried once on one thread with the whole pool, which is enough for a segment that fits the pool at all: `TestSealedReads_DictionaryRetry` searches 2,100 copies of the same 32KB stack trace at the 32KB pool. A segment that the whole pool does not hold fails with `query_out_of_memory`. The other test fixtures add a per-row attribute so their values are distinct.
- **Tests 17, 24 and 25 are narrower than the plan's.** Test 24 uses a 2-row-group 32KB segment and a pool of 1.5 times the fetch need read from its first run, rather than the 12-row-group fixture at 1GB, to keep it within the test suite's time. Test 25 checks that a statement waiting for its grant does not hold its segment; a segment removed or replaced between the keys query and the fetch is covered by the re-check's code path but has no test of its own. Test 17's walk is recovery's over a populated `query-tmp`; the sweeps and the retention pass only walk `segments/` and were checked by reading them.
- **The vector term.** A probe on logpond-32kb-a (4 CPUs) of the measurement fixture's 32KB hour (12 row groups of 2,048 rows; message and raw chunks 62.5MiB uncompressed, 32.9MiB compressed) ran each statement at rising `memory_limit`s. A term histogram, the core facets and a term search ran out at 320MiB and read at 384MiB on one thread, ran out at 640MiB and read at 704MiB on two, and read at 960-1,024MiB on three; on four nothing read at 1,280MiB but the approximate host facet. The footer formula gave 272MiB a thread, so every first try at 32KB ran out and was retried on one thread with the whole pool, which made the 32KB facets and histogram 3-4 times slower than main and, because DuckDB allocates a vector's strings outside its `memory_limit`, took their peak RSS to 1,154 and 1,129MiB against the 1,023MiB pool. A filter column's need now adds a vector of its strings: 397MiB a thread here, so two threads at 794MiB. The 1KB probe (400,000 rows, 98 row groups) read on two threads at 72MiB, and the 1KB pool still gives aggregations and term searches two threads (61MiB + 40MiB). `TestSealedReadNeed` checks the formula against every measured row: the repro's, step 0's, part f's and the probe's.
- **JSON keys at 8KB attributes.** A keys query whose filter parses 2,100 distinct 8KB attributes (`TestSealedReads_ExportFilterPrechecked`'s first fixture) ran out at its 84MB need and again at a 92MB pool, so the JSON term (`k = 4`) can be short on wide distinct attributes; the whole-pool retry covers it where the pool has room. Not changed here: no measured row had it.
- **The aggregation floor applies to the first thread only.** The plan, after review r3, had the 64MB floor per thread, so a 2-thread aggregation reserved at least 128MB. An aggregation now takes `max(64MB, n)` for its first thread and `n` for each further one, which at the 1KB pool gives histograms and facet sets two threads (about 61 + 40MiB). Step 0 (c)'s histogram ran out at 72MiB over two threads; the 2-thread grant at 1KB is about 101MiB, and the 1KB droplet run's histogram and facets passed, though the harness did not record whether on the first try. The user signed off on this after review round 2. Out-of-memory retries are counted in `logpond_sealed_read_out_of_memory_total{retried="true"}` (`TestSealedReads_OutOfMemoryCounted` asserts it); the next soak should watch it, since each whole-pool retry holds the head of the ring until the pool drains.
- **The exact facet set.** Service, level and source share one `GROUPING SETS` statement. When it runs out of memory under the shared grant and again alone with the whole pool, each field is retried on its own, so only a field that runs out alone is unavailable (`TestSealedFacets_ExactSetSplits`).
- **Busy rule.** The plan's 30s cap answered `sealed_reads_busy` to any first statement that waited it out. On the full 1KB hour one statement takes 30-60s, and a page's 5 requests queue behind each other, so a single page got a 503. The user's decision: past 30s a first statement answers busy only when more than 4 other requests are queued ahead of it; otherwise it keeps waiting on its context, rechecking every second. The first implementation counted requests queued behind it too, so in the 1KB run's two-page case the busy answer came 444s in and could go to the older page; it now counts only the requests served before it (`TestGrantPool_BusyCountsOnlyAhead`).
- **Test 9** runs on an hour of 14,000 rows (the fixture's hour holds 14,400), with the exact threshold lowered to 1,000 so the approximate form runs; the plan's fixture was larger than an hour of `sealedEnv` holds.
- **Test 22's open-segment case** forces the out-of-memory error through the facet hook, since an open segment has no pool to shrink.
- **`logpond read`.** A set `--memory-limit` too small for one thread fails with a `MemoryError` (exit 1) naming the file and the need, rather than an input error.

## Measurements

Run with the harness from the first measurement (`TestMeasure173`), main (a191c08) and the branch back to back on each droplet, each path in its own child process, peak RSS sampled from the process. The 32KB droplet ran the branch at 2eaccbe (the 8KB exports of an earlier run of b87f5f6 are noted in the table); the 1KB droplet ran b87f5f6 with the retry `memory_limit` fix but without the halfway first grant for term searches, which at the 1KB pool gives the same two threads. The gate is the plan's: within 20% of main's latency. Times are seconds; RSS is MiB.

**logpond-32kb-a** (s-4vcpu-8gb, 4 CPUs, container `--cpus 4 --memory 7g`), fixtures of 12 row groups of 2,048 rows; pools 293MB at 8KB and 1,073MB at 32KB.

| Fixture | Path | Main t / RSS | Branch t / RSS | Gate |
|---|---|---|---|---|
| 8KB message | search_term | 1.06 / 452 | 1.96 / 262 | fail |
| 8KB message | search_all | 0.55 / 328 | 0.22 / 95 | pass |
| 8KB message | search_attr | 0.54 / 323 | 0.25 / 96 | pass |
| 8KB message | facets_core | 4.84 / 471 | 6.53 / 264 | fail |
| 8KB message | facet_request_id | 0.56 / 332 | 0.20 / 95 | pass |
| 8KB message | histogram | 1.01 / 468 | 1.87 / 264 | fail |
| 8KB message | count | 3.32 / 155 | 3.42 / 157 | pass |
| 8KB message | export_ndjson | 5.79 / 146 | 9.08 / 170 | fail (b87f5f6 run: 5.00 / 6.07) |
| 8KB message | export_csv | 6.04 / 146 | 8.02 / 169 | fail (b87f5f6 run: 5.14 / 6.35) |
| 8KB message | sampler | 0.05 / 51 | 0.12 / 52 | fail on paper (0.07s) |
| 32KB message | search_term | 3.51 / 1,656 | 6.80 / 898 | fail |
| 32KB message | search_all | 1.61 / 1,251 | 0.56 / 227 | pass |
| 32KB message | search_attr | 1.67 / 1,165 | 0.60 / 228 | pass |
| 32KB message | facets_core | 17.27 / 1,745 | 25.32 / 926 | fail |
| 32KB message | facet_request_id | 1.85 / 1,203 | 0.52 / 227 | pass |
| 32KB message | histogram | 3.55 / 1,748 | 6.00 / 911 | fail |
| 32KB message | count | 14.09 / 479 | 12.59 / 481 | pass |
| 32KB message | export_ndjson | 62.50 / 261 | 49.85 / 267 | pass |
| 32KB message | export_csv | 58.43 / 262 | 48.94 / 268 | pass |
| 32KB message | sampler | 0.06 / 51 | 0.08 / 52 | pass |
| 32KB attributes | search_term | 2.87 / 1,238 | 9.18 / 355 | fail |
| 32KB attributes | search_all | 1.99 / 1,259 | 0.54 / 227 | pass |
| 32KB attributes | search_attr | 2.17 / 1,481 | 5.43 / 227 | fail |
| 32KB attributes | facets_core | 10.28 / 1,164 | 29.16 / 535 | fail |
| 32KB attributes | facet_request_id | 3.37 / 1,204 | 9.26 / 309 | fail |
| 32KB attributes | histogram | 1.95 / 929 | 6.27 / 522 | fail |
| 32KB attributes | count | 6.27 / 288 | 6.07 / 293 | pass |
| 32KB attributes | export_ndjson | 57.94 / 246 | 51.16 / 266 | pass |
| 32KB attributes | export_csv | 60.96 / 1,245 | 68.30 / 307 | fail (12% over main, 8% over the gate) |
| 32KB attributes | sampler | 0.04 / 47 (partial) | 1.17 / 187 (2,000 values) | main read no values |

Every branch peak is within the pool plus the process's baseline; on b87f5f6 the 32KB facets and histogram, then retried on one thread with the whole pool on every segment, peaked at 919 and 895MiB and ran 29.8s and 6.3s. The failing rows can't reach the gate inside the pool: main runs them on four threads at 1.2-1.75GiB, while the probe above needs about 1,024MiB for three threads and failed at 1,280MiB on four, so the branch runs them on two (927MiB) at the probe's two-thread speed (the histogram's 6.7s against main's 3.2s on four). facets_core also scans the hour once per statement, four times at 32KB (the search, the grouping sets, host's first pass and its exact pass, about 6.8s each); #269 follows that up. The user's decision (on #173): accept the 8KB and 32KB slowdowns and keep the memory bounds.

**logpond-1kb-a** (s-2vcpu-4gb, 2 CPUs, container `--cpus 2 --memory 3g`), the 1KB hour of 3.6 million rows (879 row groups) and the 24-hour demodata fixture; pool 109MB.

| Fixture | Path | Main t / RSS | Branch t / RSS | Gate |
|---|---|---|---|---|
| 1KB hour | search_term | 39.05 / 154 | 32.47 / 137 | pass |
| 1KB hour | search_all | 19.88 / 178 | 0.93 / 80 | pass |
| 1KB hour | search_attr | 19.59 / 186 | 2.01 / 84 | pass |
| 1KB hour | facets_core | 193.56 / 161 | 110.97 / 157 | pass |
| 1KB hour | facet_request_id | 36.94 / 544 | 6.17 / 83 | pass |
| 1KB hour | histogram | 35.19 / 130 | 33.23 / 134 | pass |
| 1KB hour | count | 19.58 / 89 | 15.93 / 92 | pass |
| 1KB hour | export_ndjson | 2.73 / 157 | 3.10 / 143 | pass (14%) |
| 1KB hour | export_csv | 3.07 / 164 | 3.87 / 152 | fail (26%) |
| 1KB hour | sampler | 0.33 / 73 | 0.33 / 76 | pass |
| 24h demodata | page_term, 1 page | 125.13 / 267 | 120.02 / 150 | pass |
| 24h demodata | page_term, 2 pages | 255.04 / 500 | 254.92 / 199 | pass |
| 24h demodata | page_all, 1 page | 12.74 / 127 | 5.14 / 118 | pass |
| 24h demodata | page_all, 2 pages | 23.58 / 180 | 9.46 / 171 | pass |
| 24h demodata | page_attr, 1 page | 13.53 / 118 | 11.36 / 112 | pass |
| 24h demodata | page_attr, 2 pages | 25.38 / 191 | 20.23 / 155 | pass |
| 1KB hour | page_term, 1 page | 450.07 / 412 | 311.31 / 202 | pass, no 503 |
| 1KB hour | page_term, 2 pages | 783.74 / 748 | `sealed_reads_busy` after 444s / 257 | busy, as the rule intends |
| 1KB hour | page_all, 1 page | 59.31 / 1,372 | 6.45 / 136 | pass |
| 1KB hour | page_all, 2 pages | 117.70 / 2,735 | 10.97 / 160 | pass |
| 1KB hour | page_attr, 1 page | 37.90 / 331 | 16.93 / 148 | pass |
| 1KB hour | page_attr, 2 pages | 77.09 / 616 | 32.66 / 224 | pass |

At 1KB every gate passes but the CSV export (3.07s to 3.87s; its attributes pass reads each sealed run's attributes in groups of about a window, a statement each, under the pool), which the user accepted with the large-event slowdowns. A single page of the full hour's term search now finishes (311s; the first implementation answered `sealed_reads_busy` after 64s), and two pages of it at once get `sealed_reads_busy`, as the busy rule has it.
