# #322 perf: derive seal threads at 32KB after a full-hour read

#141 left `duckdb.seal_threads` off by default until a full hour of 32KB events, sealed on several threads, was read within #141's gate. This ticket ran that check. 8MB slices failed it; slices of `L_s / 16` passed it under the gate rules the user settled, and held on 2 threads in 5 seals of 5 but fell back on 4 threads in 3 of 5. So `t_s` is now derived as 2, with slices of `L_s / 16`, where it was measured: events of 32KB or more, a window of at most the measured hour's bytes, and enough CPUs and seal memory.

## Setup

- **Where.** `logpond-32kb-a` (`s-4vcpu-8gb`, the 500GiB volume), Logpond from main at 4835e42 built with `soaksample`, in the `--cpus 4 --memory 8g` container, `expected_load` 32KB at 100/s (seal limit and `L_read` both 1.07GB), no ingest (the lead's decision: the question is the reads). `logpond-32kb-b` was not used.
- **The hour.** `soakseg -filler words -attrs m173 -message-bytes 32576 -rate 100 -span 1h`: 360,000 rows of about 32,756-byte lines, a 23.8GB active file, under a window two hours back. `-attrs m173` is new: it adds the read harness's `k` and `request_id` attributes and `needle173` in 1% of messages, so search_attr, facet_request_id, the sampler and the term paths match rows. #141's 8KB hour had none of them, so its light paths matched nothing; this fixture differs from #141's there.
- **Seals.** Each from a copy of the prebuilt file in a fresh data dir, one after another: one thread (derived), `duckdb.seal_threads` 2 and 4, and with `LOGPOND_SOAK_SEAL_SLICE_DIV=16` five seals each at 2 and 4.
- **Reads.** Each sealed file registered alone in a fresh `catalog.db`, read by `TestMeasure173Child` (`query173.test` built from this branch) in a `--cpus 4 --memory 8g` container under the derived 1,073MB pool, one container per run, the host's page cache dropped before each. Light paths and exports ran 3 rounds first, files rotated each round, then each heavy path once. Peak RSS is `/usr/bin/time -v`'s.
- **#205 does not change what was measured.** The seal limit (`sealVectorBytes × S`) and `L_read` (`DeriveSealedReads(S)`) depend only on the event size, and the host cap lowers only the ring buffer and the in-flight limit.
- **Footer counters.** `measure173_test.go` now adds `stmts=`, `footer_first=`, `footer_hits=`, `retries=`, `footer_bytes=` and `closes=` to every result, from the existing statement and close hooks. The footer cache is per request (#304), so the counts of one run are the production figures.

## Seals

| | one thread | 2 threads | 4 threads |
| --- | --- | --- | --- |
| Seal | 1,072s | 820s | 688s |
| Parts / copy / hash | 595 / 427 / 48s | 545 / 223 / 50s | 516 / 127 / 43s |
| Copy speed against one thread | 1 | 1.91 | 3.37 |
| Container CPU in the copy, median | 0.85 | 1.65 | 3.00 |
| Peak RSS (idle base 113-114MiB) | 1,160MiB | 1,164MiB | 1,166MiB |
| Row groups (rows a group) | 174 (1,932-2,176) | 2,809 (100-145) | 2,809 (100-145) |
| Parts | 2,809 | 2,809 | 2,809 |
| Footer | 0.51MB | 8.25MB | 8.25MB |
| Largest `raw` chunk, uncompressed | 71.3MB | 4.75MB | 4.75MB |

No copy fell back to one thread. The 2- and 4-thread files are the same bytes: one row group a part whatever the thread count. A seal's peak is in the parts step, which runs on one thread, and the threaded copies peaked under the one-thread copy (1,132 and 1,071MiB against 1,150MiB), so threads need no memory term at 32KB, as at 8KB. The one-thread seal took 1,072s, inside #141's estimate of 806-1,152s.

## Reads, 8MB slices

Medians of 3 cold runs (min-max) for light paths and exports, one run for heavy paths. The gate (#141's): no failure, light paths no more than 0.5s slower than the one-thread file, exports no more than 1.5 times, RSS no more than 64MiB above.

| Path | one thread | 2 threads | 4 threads | Gate, 2 / 4 threads |
| --- | --- | --- | --- | --- |
| search_all | 0.78s (0.78-0.94), 213MiB | 2.26s (1.78-2.52), 123MiB | 2.46s (2.05-2.54), 122MiB | miss: +1.48 / +1.68s |
| search_attr | 1.18s (1.03-1.56), 215MiB | 3.81s (3.61-3.85), 155MiB | 4.03s (3.71-5.20), 152MiB | miss: +2.63 / +2.85s |
| facet_request_id | 1.29s (1.19-1.32), 213MiB | 3.77s (3.52-5.33), 132MiB | 3.37s (3.30-4.58), 132MiB | miss: +2.48 / +2.08s |
| sampler | 0.18s (0.17-0.19), 68MiB | 1.07s (0.95-1.10), 99MiB | 1.08s (0.97-1.16), 99MiB | miss: +0.89 / +0.90s |
| page_api | 0.69s (0.66-0.87), 213MiB | 2.25s (2.00-2.84), 121MiB | 2.08s (1.89-2.60), 120MiB | miss: +1.56 / +1.39s |
| page_ui | 0.54s (0.48-0.74), 152MiB | 2.10s (1.89-3.45), 116MiB | 2.06s (1.87-3.04), 116MiB | miss: +1.56 / +1.52s |
| event_fetch (20 fetches) | 8.36s (7.43-9.04), 220MiB | 6.90s (6.02-8.10), 141MiB | 6.74s (6.52-8.57), 140MiB | pass |
| export_ndjson | 108.3s (108.2-121.8), 428MiB | 64.6s (60.6-78.1), 215MiB | 64.4s (63.0-77.3), 213MiB | pass: 0.60 / 0.59 times |
| export_csv | 112.4s (108.6-129.8), 425MiB | 58.3s (55.5-70.2), 215MiB | 66.9s (59.9-73.2), 220MiB | pass: 0.52 / 0.60 times |
| count | 108.8s, 368MiB | 118.6s, 147MiB | 129.0s, 147MiB | pass |
| search_term | 122.7s, 476MiB | 38.0s, 442MiB | 36.5s, 445MiB | pass |
| facets_core | 639.9s, 791MiB | 39.2s, 259MiB | 37.1s, 261MiB | pass |
| histogram | 167.6s, 759MiB | 34.7s, 427MiB | 34.6s, 424MiB | pass |
| page_term | 1,634s, 785MiB | 199.3s, 944MiB | 193.9s, 920MiB | miss: +159 / +135MiB |
| page_all | 1.66s, 229MiB | failed, 4 of 4 | failed, 4 of 4 | fail |
| page_attr | 2.16s, 241MiB | 4.55s, 498MiB | 4.59s, 502MiB | miss: +257 / +261MiB |

The threaded files fail: every light path but the event fetch is 0.9-2.9s slower, about 0.35-1.0ms for each of the 2,635 extra row groups (#141 measured 0.36-1.24ms at 8KB); the three Search page loads use 132-261MiB more; and page_all fails in every run with `reading segment schema: Out of Memory Error: failed to pin block of size 7.8 MiB (7.8 MiB/15.2 MiB used)`, from the 16MB footer reader on an 8.25MB footer (#355). The heavy paths, on the other hand, are 3-17 times faster on the threaded files and use far less memory, and exports take 0.52-0.60 of the time with half the memory: the one-thread file's 2,048-row groups of 32KB events (71MB of `raw` a chunk) take whole-pool retries (count 1, facets_core 3, histogram 1, page_term 9, with `not_kept` closes), where the threaded files' small groups take none.

Every request parsed the footer once and reused it afterwards (footer_hits 1-3 on light paths, 196-199 on exports), so the light paths' extra time is the per-group work of each statement, not footers parsed again.

## Reads, slices of `L_s / 16`

With `LOGPOND_SOAK_SEAL_SLICE_DIV=16` a threaded seal cuts 67MB slices: 352 row groups of 958-1,072 rows, a 1.03MB footer, and a largest `raw` chunk of 35.1MB uncompressed (35.0MB `message`), over the 32MiB grant edge #162 ran out of memory at. Five seals each:

| Seal | Fallback | Seal time | Parts / copy | Peak RSS | Copy step's RSS, peak / median | Container CPU in the copy |
| --- | --- | --- | --- | --- | --- | --- |
| 2 threads, a | no | 643s | 328 / 256s | 1,166MiB | 1,014 / 764MiB | 1.45 |
| 2 threads, b | no | 633s | 323 / 250s | 1,168MiB | 1,023 / 753MiB | 1.48 |
| 2 threads, c | no | 588s | 263 / 268s | 1,169MiB | 1,065 / 721MiB | 1.42 |
| 2 threads, d | no | 681s | 346 / 273s | 1,166MiB | 1,042 / 780MiB | 1.43 |
| 2 threads, e | no | 620s | 304 / 255s | 1,134MiB | 1,071 / 736MiB | 1.48 |
| 4 threads, a | no | 564s | 299 / 215s | 1,170MiB | 1,011 / 803MiB | 1.75 |
| 4 threads, b | no | 583s | 318 / 220s | 1,166MiB | 1,148 / 816MiB | 1.77 |
| 4 threads, c | yes | 963s | 302 / 260s on 4, then 353s on one | 1,207MiB | 1,207MiB on 4 threads | 0.95 |
| 4 threads, d | yes | 972s | 290 / 215s on 4, then 404s on one | 1,131MiB | 1,107MiB on 4 threads | 0.95 |
| 4 threads, e | yes | 683s | 253 / 3s on 4, then 369s on one | 1,133MiB | 1,129MiB on 4 threads | 0.92 |

- **2 threads: 0 fallbacks in 5.** That bounds the fallback rate under about 45% at 95% confidence, not more: showing 5% or less would need about 59 clean seals. The copy step peaked at 1,014-1,071MiB, under the parts step's peak.
- **4 threads: 3 fallbacks in 5**, as two of three did with the same slices at 8KB in #141. Each 4-thread copy ran out of memory with the process at 1,107-1,207MiB, about the 1,024MiB seal limit over the 113MiB idle base, anywhere from 3s to 260s into the copy, and copied again on one thread, so those seals were slower than one thread's. Production logs no DuckDB error for a fallback (the warning carries the id and the threads), and the soak sampler does not see the sealing instance's DuckDB memory, so the copy step's RSS just before it is the cause recorded.
- **A fallback writes a layout of its own**, from the larger parts: 129 row groups of about 3,066 rows, with a largest `raw` chunk of 101.5MB, more than the one-thread file's 71MB. It was not read; going by the one-thread file's 71MB chunks it would read worse than that file.
- **Checksums.** Every 2- and 4-thread file that did not fall back is the same bytes, and so are the three fallback files. Larger slices also shortened the parts step (352 slices instead of 2,809).

The first file of each thread count (they are the same bytes) against the one-thread file, read again in the same rounds:

| Path | one thread | 2 threads | 4 threads | Gate, 2 / 4 threads |
| --- | --- | --- | --- | --- |
| search_all | 0.83s (0.74-0.99), 213MiB | 0.90s (0.69-0.98), 145MiB | 0.81s (0.67-0.87), 145MiB | pass |
| search_attr | 1.54s (1.12-1.74), 215MiB | 1.42s (1.11-2.04), 147MiB | 1.48s (1.01-1.59), 148MiB | pass |
| facet_request_id | 1.81s (1.31-1.89), 213MiB | 1.80s (1.21-2.49), 145MiB | 1.59s (1.15-1.88), 145MiB | pass |
| sampler | 0.20s (0.20-0.25), 68MiB | 0.25s (0.22-0.31), 71MiB | 0.26s (0.21-0.28), 71MiB | pass |
| page_api | 0.83s (0.70-0.84), 213MiB | 0.71s (0.63-1.00), 146MiB | 0.64s (0.63-0.86), 145MiB | pass |
| page_ui | 0.74s (0.61-0.74), 152MiB | 0.75s (0.65-0.86), 114MiB | 0.68s (0.47-0.77), 114MiB | pass |
| event_fetch (20 fetches) | 9.65s, 220MiB | 6.07s, 154MiB | 5.85s, 152MiB | pass |
| export_ndjson | 112.9s, 421MiB | 73.1s, 276MiB | 73.8s, 288MiB | pass: 0.65 times |
| export_csv | 128.5s, 426MiB | 73.4s, 277MiB | 74.8s, 281MiB | pass: 0.57 / 0.58 times |
| count | 108.8s, 368MiB | 225.4s, 222MiB | 244.3s, 228MiB | one retry each (the one-thread file's too) |
| search_term | 122.7s, 476MiB | 39.8s, 773MiB | 42.0s, 780MiB | miss: +297 / +304MiB |
| facets_core | 639.9s, 791MiB | 42.2s, 567MiB | 40.9s, 579MiB | pass |
| histogram | 167.6s, 759MiB | 39.4s, 770MiB | 37.1s, 764MiB | pass |
| page_term | 1,634s, 785MiB | 311.8s, 810MiB | 307.4s, 702MiB | one retry each (nine on the one-thread file) |
| page_all | 1.66s, 229MiB | 1.53s, 234MiB | 1.77s, 228MiB | pass |
| page_attr | 2.16s, 241MiB | 2.34s, 195MiB | 2.04s, 208MiB | pass |

The heavy paths' one-thread figures are phase 1's run. Every light path and export passes, and page_all reads (its 1.03MB footer is under what #355 needs to fail). Against the gate as first written it missed: search_term used about 300MiB more than on the one-thread file, and count and page_term each took one whole-pool retry. The gate rules were then settled by the user (below), and under them the reads pass.

## Where the memory and the retries go

`LP173_STMT_LOG=1` (the harness, build tag only) prints each sealed statement's grant. One cold run each:

| File | search_term threads, grant, per-thread need | Peak RSS | Time |
| --- | --- | --- | --- |
| one thread | 1, 657MiB, 657MiB | 476MiB | 99s |
| 8MB slices | 4, 194MiB, 56MiB | 442MiB | 28s |
| `L_s / 16`, 2 and 4 threads | 4, 1,020MiB, 336MiB (291MiB the first thread, 243MiB each further one) | 767-803MiB | 28-29s |

- At `L_s / 16` the extra memory is the pool at work: the 35MB chunks fit four threads in the grant, and RSS less the child's base (about 60MiB) is well inside it. The one-thread file's 71MB chunks fit one thread, which is why it is 3.5 times slower and uses less.
- At 8MB slices search_term's RSS was about 190MiB over its 194MiB grant beyond the base: memory outside `memory_limit` that the parsed 8.25MB footer (about 28MB) does not account for. Recorded as an observation; not looked into further.
- Every retry is a one-thread `count`, `histogram`, `facet` or `facet_approx` statement first granted its derived need (465 or 929MiB on the one-thread file, 244MiB at `L_s / 16`) and run again at the whole pool; `full_row` and `fetch` statements never retried. At `L_s / 16` count's and page_term's single retry is the same count statement. The one-thread file retries more: page_term's 26 statements took 9 retries (1 count, 1 histogram, 3 facet, 4 facet_approx) and 1,736s, filed as #359.

## The gate rules the user settled

- Retries: "Relative to one thread". A read's out-of-memory retries count against a threaded file only when they exceed the one-thread file's on the same path.
- Memory: "Yes, within the grant". A read's peak RSS more than 64MiB above the one-thread file's is acceptable when it stays inside that read's own grant from the pool.

## Decision

The user chose "Derive 2 threads at L_s/16": only where it was measured.

- **Derived `t_s`.** With `duckdb.seal_threads` unset, `t_s` is 2 when the expected event size is at least 32KB, the window's event bytes (`R × window × S`) are at most 11,796,480,000 (32KB at 100/s for an hour, `SealThreadsWindowBytes`), the seal limit `L_s` is at least 1GB and `floor(c − u_i)` is at least 2 (`c` the host's CPUs, `u_i` the ingest cores of §8.6.2); 1 otherwise, and 1 on unknown CPUs. 4 is never derived. The seal-limit condition is the user's "Require L_s >= 1GB", chosen in review over the first rule's `floor(L_s / 128MB)` of at least 2, so derived threads never get 8MB slices, the layout that failed the read check.
- **Slices.** A seal whose `t_s` is derived as more than one cuts slices of `L_s / 16` (`SealThreadsSliceDiv`) instead of 8MB. An explicit `duckdb.seal_threads` keeps 8MB slices and behaves as before.
- **Why 2 and not 4.** 4 threads fell back in 3 seals of 5, and a fallback is slower than one thread's seal and writes the 101MB-chunk layout. 2 threads held in 5 of 5, which bounds its fallback rate under about 45%, not lower; a fallback on 2 threads would write the same layout, which was not read.
- **What it buys** at 32KB and 100/s: a seal of 588-681s against 1,072s, the copy 250-273s against 427s, and heavy reads 2.9-15.6 times faster, except count, 2.07-2.25 times slower (225-244s against the one-thread file's 108.8s), under the user's gate rules.
- **Keyed on the event size, not the seal limit** (a divergence below). An explicit 1GiB `memory_limits.seal` at 8KB stays at 1.
- **Extrapolated cases.** Events over 32KB (for example 64KB at 50/s: a 2GiB seal limit, 134MB slices, `raw` chunks of about 67MB) and an explicit seal limit above 1GiB at 32KB also derive 2 with `L_s / 16` slices. Neither was measured; the chunks grow with the pool, so the ratio of chunk to pool stays about the same.
- **No seal was measured beside ingest** at 32KB; the window bound stays the measured hour's bytes until a wider window or a seal beside ingest is measured.

## Divergences

- **Keyed on the event size and the window's bytes, not the seal limit.** The issue asked for the seal limits where it passed, but the seal limit depends only on the event size, so it can't tell 100/s (352 row groups at `L_s / 16`) from 1,000/s (ten times as many, and a larger footer). The window-bytes bound does.

- **The 1,000/s window was not run.** Read literally, the same bytes at 1,000/s (360,000 rows in 6 minutes) give the same row groups and footer as the 100/s hour, since slices are cut by bytes and the one-thread copy by rows. A 20-minute window at 1,000/s was to be a second phase only if 100/s passed (the lead's decision). 8MB slices did not pass, and `L_s / 16` passed only under the gate rules settled later; the user chose to derive at the measured window rather than measure a wider one, so the bound stays the 100/s hour's bytes.
- **Seals ran without ingest** (the lead's decision); #141 measured ingest beside a threaded copy at 8KB. No 32KB seal on 2 threads was measured beside ingest; `floor(c − u_i)` leaves the ingest its cores.
- **No extra one-thread seals in the `L_s / 16` arm.** `LOGPOND_SOAK_SEAL_SLICE_DIV` applies only to copies on several threads, so a one-thread seal with it set is the one-thread seal above.
