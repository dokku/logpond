# #138 test: soak 32KB events at 1k-10k events/s

**Setup.** Logpond is main at e4201c7 (after #135's byte-bounded ring buffer and #136's in-flight limit), built as `logpond:soak` with `-tags soaksample` by `scripts/soak-provision.sh`, on the Terraform droplets from #151 in `nyc3`: `logpond-32kb-a` and `-b` (`s-4vcpu-8gb`, a 500GiB volume each, 467GB free after formatting), with `loadgen` on `logpond-loadgen-a` and `-b` (`s-2vcpu-4gb`) sending to the private addresses. Every run uses the documented container, `--memory 2g --cpus 1`, `GOMEMLIMIT=240MiB`, `LOGPOND_SOAK_SAMPLE=1s`, the default config (1h windows, `memory_limits.duckdb` 128MB, `ring_buffer` 50MB, `ingest_requests` 32MB) and the data on the volume. The droplets' loadgen is e4201c7's, from before #145's `-event-bytes` and random filler: `loadgen -message-bytes 32576` makes lines of 32,756-32,760 bytes (a 50-line request is 1.64MB) that all repeat one filler, as `-fixed-filler` does now. No segment from those runs sealed, so the filler did not change any number below; the sealed sizes come from `soakseg -filler random`. `scripts/soak-monitor.sh` sampled the container's CPU, the volume's read and write rates, the private interface, the data directory and a few metrics every 5s; `soak-analyze.py --monitor` summarises it. Because loadgen counts 429s without their reason, a probe on the load generator sent one 50-line request every 2s and recorded the error code. RSS figures are from the 1s soak samples after the first minute or two; "peak" is the kernel high-water mark between samples.

The volume writes 243MB/s sequentially (`dd` with `oflag=direct`, 8GB) against 433MB/s on the droplet's own disk, and copies a 40GB file onto itself in 3m43s.

**Each event is stored twice.** The extractor keeps the line in `raw` and the decoded message in `message`, and DuckDB writes strings this long to overflow blocks without compressing them, so a 32KB event takes 68KB in an active segment written in one pass (`soakseg`) and 80KB in one Logpond wrote under load, where checkpoints rewrite row groups. A full hour at 1,000 events/s is 245-290GB of active segment, not the umbrella's ~115GB. A 128KB event takes 271KB.

## 1,000 events/s

| Run | Accepted/s | 429s (share of requests) | RSS median / p95 / max | Peak between samples, max | CPU cores, median | Volume write / read MB/s, median (p95) |
| --- | --- | --- | --- | --- | --- | --- |
| a, 15 min | 162 | 15,073 (84%), all `buffer_full` | 491 / 614 / 639MiB | 639MiB | 0.91 | 100 (220) / 47 (163) |
| a, `--cpus 4`, 8 min | 198 | 7,699 (80%) | 464 / 587 / 618MiB | 618MiB | 1.66 | 134 (257) / 77 (208) |
| a, `memory_limits.duckdb: 1GB`, 8 min | 208 | 7,600 (79%) | 921 / 1,454 / 1,480MiB | 1,480MiB | 0.93 | 76 (178) / 23 (173) |
| a and b side by side, 15 min, a | 162 | 15,058 (84%) | 486 / 611 / 646MiB | 646MiB | 0.94 | 113 (211) / 104 (170) |
| a and b side by side, 15 min, b | 177 | 14,811 (82%) | 475 / 600 / 624MiB | 633MiB | 0.90 | 99 (236) / 23 (172) |

Logpond takes about 160-200 of the 1,000 events a second whatever the CPU or DuckDB limit, and the rest get `429 buffer_full`; no request was refused with `ingest_busy` at this rate. The writer is the bottleneck: the ring buffer sat at its 0.94 fill for the whole run, the 209 flushes in the first run took 878s of its 900s (4.2s each on average), and `logpond_ingest_events_total` stood still for 30-60s at a time while the volume read 100-200MB/s and the spill directory grew to 1-1.8GB. The stalls look like checkpoints: #116's 16,384-row row groups are about 1.1GB at 32KB, so a checkpoint that adds to the last row group reads up to 1.1GB back and writes it out again, spilling past the 128MB limit. A 3-minute check (49,700 events accepted at 276/s) found all 49,700 in the segment, so at 32KB the stalls slow ingest but lose nothing. The volume wrote 100MB/s for about 13MB/s of events kept, eight times over. Giving the container four cores used 1.7 of them and gained 20%; raising DuckDB's limit to 1GB gained 28% and took resident memory to 1.5GB.

Resident memory never fell to the PRD's 256MB: the median was 490MiB and every sample after the first minute was over 256MiB. `duckdb_memory()` sat at its 122MiB ceiling and the Go heap at a median of 143MiB (228 at most), the ring buffer's 50MB plus the batch being flushed and the requests being parsed, with `GOMEMLIMIT` at 240MiB. Nothing was killed: the 2GB container limit leaves room, and its memory use (2,045MiB median) is mostly page cache.

The disk grew 40GiB an hour at 162 events/s. Ingest latency on the client was p50 22ms, p95 164ms and p99 505ms.

## 5,000 and 10,000 events/s

Both ran on `logpond-32kb-a` right after the 1,000/s runs, with the segment from 19:00 (21GB) still open. With loadgen's default 8 workers and about 110ms a request, loadgen offered only 54 requests a second (2,700 events/s), so these runs use `-concurrency 64` and `-concurrency 128`.

| Rate | Offered requests/s | Accepted/s | 429s (share) | Probe 429s, `buffer_full` / `ingest_busy` | Network in, median (max) | In-flight MiB, median | RSS median / max | Client p50 / p99 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 5,000, 7 min | 99 | 91 | 41,022 (98%) | 114 / 103 | 99 (129)MB/s | 28 | 497 / 635MiB | 300ms / 1.5s |
| 10,000, 5 min | 193 | 71 | 57,435 (99%) | 22 / 102 | 92 (130)MB/s | 30 | 507 / 639MiB | 311ms / 1.7s |

What fails first is the same writer: Logpond keeps under 100 events/s, fewer than at 1,000/s, because its one core (1.00 for the whole run) now also reads and refuses about 100-190 requests a second. `ingest_busy` appears once the in-flight limit fills (28-31 of 32MiB), so refused requests stop costing the server their bodies: the network carried 92-130MB/s against 164-328MB/s offered. Neither the network nor the load generator limited these runs: the load generator's two cores were about 80% idle at 5,000/s and 50% idle at 10,000/s, and the private network carried up to 130MB/s. Memory stayed where it was at 1,000/s (the Go heap rose to a median of 209MiB with more requests being parsed), so memory is not what fails first.

## Seals

**A segment of 32KB events does not seal at the default limits.** At 20:01 the 19:00 window from the runs above (21.4GB, about 270,000 events, written by Logpond) failed its seal in 8s: the 64MB seal limit ran out of memory, the retry at the configured 128MB ran out of memory too, and the sealing loop tried again every pass. A prebuilt 10-minute segment (600,000 events, 40.6GB) failed the same way at both limits within a second. Both failed in the first query of the seal, `sealSlices`' `sum(strlen(raw) + ...)`: DuckDB works on 2,048-row vectors, and 2,048 rows of two 32KB strings are about 134MB, more than either limit can hold. The same floor is about 540MB at 128KB and about 1.1GB at 256KB.

**With `memory_limits.duckdb: 1GB` the 10-minute segment sealed, in 31 minutes.** The 64MB attempt failed and the 1GB retry ran 1,863.6s with no load, resident memory at a median of 914MiB and a peak of 1,100MiB. The seal's sort copies the whole table into a temporary table, which spilled to the segment's `.tmp` directory: the spill peaked at 81.1GiB, twice the segment, and free space on the volume fell to 288GB. The Parquet file is 22.8GB, 56% of the active file, because `soakseg -filler random` gives every row different text; loadgen repeats one filler, so its data would compress far more and would understate sealed size. The volume read at a median of 73MB/s and wrote at 64MB/s; the Parquet write (from 19:51 to 20:07) was bound by one core compressing.

Scaled to a full hour at 1,000 events/s, the seal would take about three hours, so seals could not keep up even at the lowest rate, and it would need about 245GB of active file plus about 490GB of spill plus the Parquet file, more than the 500GiB volume.

## Queries

`querybench -iterations 3` against `logpond-32kb-a` at 20:07, with a 21GB unsealed 19:00 segment and the current one: every case that returns rows from an active segment (`query_1h_core`, `query_24h_core`, `query_1h_attribute`, `query_24h_attr_range`, `query_24h_attr_facets`, and both `with_histogram` cases) failed with DuckDB out of memory at 128MB, for the same 2,048-row reason. Counts, histograms, search suggestions, `query_1h_attr_eq`, `query_24h_attr_eq` and `query_24h_attr_string` passed within their budgets.

## Stretch sizes

Short runs only, on the same setup.

**Accepted events are lost at 128KB and 256KB.** `loadgen -rate 1000 -message-bytes 130880` (128KB lines) for 5 minutes: loadgen got 202s for 12,350 events (41/s; 429s split 66 `buffer_full` to 59 `ingest_busy` in the probe, the in-flight limit holding about four 6.6MB requests), but the segment held 1,050 events, exact by `/api/query/count`, also after a restart. Eleven flushes failed with `Failed to create checkpoint because of error: failed to pin block of size 256.0 KiB (122.0 MiB/122.0 MiB used) ... appended and not yet flushed data has been invalidated`, and the flusher drops a batch whose flush fails, but those 1,650 events do not account for the other 9,850, written by flushes that reported success. At 256KB (`-message-bytes 261952`, 3 minutes) loadgen got 202s for 4,950 events (28/s) and 450 were stored, with 10 failed flushes. At 32KB no flush failed and a 3-minute run stored all 49,700 accepted events. Resident memory was 394-433MiB median and 645-698MiB at most in both runs.

**128KB seals fail even at 1GB.** A prebuilt minute of 128KB events (60,000 rows, 16.2GB; `soakseg` wrote 160 rows/s) ran out of memory in `sealSlices` at 64MB and 128MB, and again with `memory_limits.duckdb: 1GB` (944.8 of 953.6MiB used). 256KB seals were not tried; they would need more still.

## The tools

`cmd/soakseg` writes the prebuilt segment the ticket asks for: an active segment file of loadgen-shaped events for a chosen window, rate and message size, opened with `duckdb.Open` so its format and row groups match Logpond's. Its default `-method sql` fills it with `INSERT ... SELECT` over `range()` at 1,650-1,830 rows/s of 32KB on these droplets (10 minutes of 1,000/s in 6.5 minutes; a full hour in about 35 minutes), limited by one core inside DuckDB; more threads and turning off insertion order did not help. `-method appender` sends every line through the ingest `Extractor` and `InsertBatch`, as the ingest path does, at about 570 rows/s. `-filler repeat` uses loadgen's one filler; `-filler random` gives each row different text (the SQL method picks each row's from 4,096) for realistic compression. `soak-provision.sh` builds it on the droplets with a volume; it needs cgo, unlike loadgen. The prebuilt files were built once on the volume and copied into `segments/active/` of a stopped instance under a window at least two hours back; startup recovery registers it and the first seal pass seals it.

`scripts/soak-monitor.sh` is the host-side sampler, since the soak sampler sees only the process: CPU and memory from the container's cgroup, the volume's and the network's rates from `/proc`, disk free and the size of the active, sealed and spill files, and the ingest, 429, ring buffer and in-flight metrics.

The 429 reason split comes from a probe because loadgen does not record the error code, and loadgen only pads the message, so events with large attributes were not tested; both are left for loadgen.

## What the baseline means for #139-#144

- Not covered by a sub-issue: at 128KB and 256KB, events Logpond answered 202 for are lost when checkpoints run out of memory (about 92% of them in these runs). This needs its own bug fix before any large-event soak can be trusted.
- #139 (bound active row groups by bytes): the first limit at 32KB. Checkpoints rewriting 1.1GB row groups hold ingest at 160-200 events/s with 8x write amplification, whatever the CPU or memory limit.
- #140 (seal large events within memory): seals fail outright at 32KB at 64MB and 128MB, because a 2,048-row vector of the body columns is about 134MB; with 1GB they complete at a 1.1GB peak, and at 128KB they fail even at 1GB. A fix has to avoid scanning `raw` and `message` together in full vectors, for example sorting row ids and timestamps only.
- #141 (seal on several threads): 10 minutes of 32KB events took 31 minutes to seal on one core, so a full hour would take about three; seals cannot keep up even at 1,000/s, and the write is bound by compression on one core.
- #142 (queries and UI): every query that returns rows from an active segment fails out of memory at 128MB.
- #143 (bodies outside segments): every event is stored twice (`raw` and `message`), uncompressed in the active file, so 32KB events take 68-80KB; dropping one copy or moving bodies out would halve the active file, the write rate and the vector size above.
- #144 (disk guard): a seal spills twice the segment's size next to it, so sealing a 10-minute 32KB segment needed about 3.5 times its size free; a full hour at 1,000/s would need about 900GB.
