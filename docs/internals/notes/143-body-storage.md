# #143 feat: store event bodies once or outside segments

This is the design note and measurement the issue asks for before any implementation. It compares three ways to store an event's body, gives PRD §8.6's estimates for each at 1KB, 4KB and 32KB, and ends with a recommendation and the questions the user must decide. Nothing in Logpond changed. The measurement harness is `internal/measure143`, a test that builds only with the `measure143` tag.

## What is stored today

Every event's text is stored twice (PRD §7.1, §7.2). `raw` holds the NDJSON line as received. `message` holds the decoded value of the line's message field, which for a log event is most of the line. `attributes` holds the line's other fields as JSON, and the core fields have their own columns. So `raw` is a second copy of everything the other columns hold, in the sender's own bytes.

What reads each copy:

- **Free-text search** matches each term against `message` or `raw` (§7.3.4), in SQL as `regexp_matches(message, ?) OR regexp_matches(raw, ?)` and in the live tail on the in-memory event. A term found only in an attribute's name or value, or in the line's JSON syntax, matches through `raw`.
- **Result pages** show the start of `message`; the Search view reads `message` alone (#142). The expanded row shows the raw line, and `logpond read` prints it for an event with no message.
- **The event fetch** (§13.32) returns the whole event, and `?part=raw` the line. A time id is built from the first bytes of `md5(raw)`, and a place id from the first 1,024 bytes of `message`.
- **Exports** put `raw` in every NDJSON object; CSV has no `raw` column (§13.27).
- **`logpond read`, import and rehydration** require all eight columns, `raw` included (`schema_version` 1, §10.3).
- **Search results never highlight matches**, so no option changes highlighting.

The cost is in PRD §8.6 wherever a formula says "both bodies" or carries a 2: the WAL term of the disk writes, `α` and `ψ` (the active and sealed bytes for each incoming byte), the row group, the open, seal and sealed-read limits, the ring buffer, and the per-KiB constants of ingest CPU and seal work. Above about 4KB DuckDB stores long strings in the active file without compressing them, so a 32KB event takes 68-80KB there (#138).

## The options

**1. Two copies (today).** No change.

**2. Each body once.** Three ways to do it, which differ in what is kept:

- **2a, `raw` only.** The `message` column is dropped from the active segment and the message is read back out of `raw` with the source's message path, for the rows a page shows and for filters on `message`.
- **2b, `message` plus the rest of the line.** `message` stays as it is. `raw` is replaced by the line with the message value cut out (its start, its end and where the value sat). The line is rebuilt by putting the message back, JSON-encoded. When encoding the message again does not give the sender's bytes (the sender escaped a character it did not have to, for example `\u00e9` or `\/`), that event keeps its whole line as today.
- **2c, `message` and `attributes` only.** `raw` is dropped and a line is rebuilt from the columns when one is asked for. It is the same event but not the sender's bytes: key order, spacing, number formatting and duplicate keys are lost, and extracted fields come back under their column names.

**3. Bodies over a set size out of line.** An event whose line is over a threshold (16KB in the issue) keeps a preview in the segment (the first 4KiB of `message`, the size `query.result_body_limit` already cuts to) and a reference in place of `raw`; its line goes to a bodies file beside the segment. Events under the threshold are stored as today, or as in option 2 if both are taken.

## Measurement

**What was built.** `internal/measure143` stores the same events in each layout and seals them, with the code Logpond runs: every line goes through the ingest `Extractor`, into a segment opened with `duckdb.OpenWith` at the row group, open limit and checkpoint threshold `limits.Derive` gives for the event size at 1,000/s, through `InsertBatch` in 500-row batches with the background checkpoints, then `CheckpointAll`, then `ExportParquetWith` at the derived seal limit on one thread. Lines are loadgen's shape with its random-word filler (§8.6.1's "random filler"), padded to exactly the event size, from one seed, so every layout stores the same events. The layouts:

- **both**: today's row.
- **raw only**: the row with `message` left NULL. This is option 2a's storage.
- **message only**: the row with `raw` left empty. This is option 2c's storage, and 2b's less the rest of the line, which for these events is 14% of the line at 1KB, 3% at 4KB and 0.4% at 32KB before compression (the keys, the core fields and the two numeric attributes).
- **preview** (32KB only): the first 4KiB of `message`, a reference of about 50 bytes in `raw`, and the line appended to a bodies file as one zstd stream at level 1. At 1KB and 4KB no line is over 16KB, so this layout is the same as both.

The single-copy layouts ran under today's limits for the event size, not the lower ones one copy would allow, so they show what one copy does to bytes and CPU but not to memory.

**Where.** `logpond-1kb-a` (`s-2vcpu-4gb`, the reference host of §8.6.1), on its root disk, in a `--cpus 1` container with `--memory 2g` at 1KB and 4KB and `--memory 3g` at 32KB, one run at a time, each run's files removed before the next. The lead moved the run from the laptop to the droplet because the laptop had 13GB free. 32KB ran at 3g because the model's 32KB seal peak is over 2GiB; the runs peaked at 1.13-1.17GiB resident, so 2g would have held. The data is on the droplet's own disk, not a block volume, so wall times are not comparable with the soaks'.

**Rows.** 1KB: 3,600,000 rows, a full hour at 1,000/s (3.69GB of events). 4KB: 900,000 rows, 15 minutes at 1,000/s (3.69GB); a full hour needs about 80GB with its seal spill, and the disk had 29GB free. 32KB: 80,000 rows, 80 seconds at 1,000/s (2.62GB), for the same reason. Every sealed file has many row groups (21 to 765). The sizes are ratios to the incoming bytes, which do not depend on the row count once a file has many row groups; the CPU figures are per event and per KiB.

**Results.** Sizes are bytes on disk for each incoming byte. Store CPU is the process's CPU inside `InsertBatch`, background checkpoints included. Seal CPU is the CPU of `ExportParquetWith`. The 1KB layouts ran twice, and both runs are given where they differ; that spread, up to 3% on store CPU and 8% on seal CPU, is the error bar for the single runs at 4KB and 32KB.

| Size | Layout | WAL | Active file | Sealed Parquet | Seal spill, most, of the active file | Store CPU, ms an event | Seal CPU, ms per KiB | Sealed row groups |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1KB | both | 1.94 | 1.48, 1.47 | 0.74 | 1.00 | 0.082, 0.082 | 0.052, 0.052 | 765, 772 |
| 1KB | raw only | 1.08 | 0.77 | 0.39 | 0.95 | 0.038, 0.037 | 0.028, 0.027 | 484 |
| 1KB | message only | 0.94 | 0.70, 0.72 | 0.36 | 1.08, 1.06 | 0.052, 0.050 | 0.027, 0.024 | 394 |
| 4KB | both | 1.98 | 1.80 | 0.81 | 1.01 | 0.126 | 0.051 | 366 |
| 4KB | raw only | 1.02 | 1.03 | 0.41 | 0.90 | 0.063 | 0.025 | 331 |
| 4KB | message only | 0.98 | 0.77 | 0.40 | 1.16 | 0.074 | 0.026 | 347 |
| 32KB | both | 2.00 | 2.09 | 0.83 | 0.89 | 0.879 | 0.046 | 38 |
| 32KB | raw only | 1.00 | 1.01 | 0.41 | 0.93 | 0.325 | 0.023 | 37 |
| 32KB | message only | 1.00 | 1.00 | 0.41 | 0.92 | 0.326 | 0.022 | 38 |
| 32KB | preview | 0.13 | 0.13, plus the bodies file | 0.05, plus the bodies file at 0.36 | 0.89 | 0.057, plus the body's write | 0.003 | 21 |

**How much the active file shrinks with one copy.** By about half at every size:

| Size | Events | Active file, both | raw only | message only | Sealed Parquet, both | raw only | message only |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1KB, 3.6M rows | 3.69GB | 5.46GB | 2.84GB (-48%) | 2.59GB (-53%) | 2.73GB | 1.42GB | 1.33GB |
| 4KB, 900k rows | 3.69GB | 6.63GB | 3.79GB (-43%) | 2.85GB (-57%) | 2.97GB | 1.50GB | 1.48GB |
| 32KB, 80k rows | 2.62GB | 5.48GB | 2.64GB (-52%) | 2.62GB (-52%) | 2.16GB | 1.08GB | 1.08GB |

The 32KB preview layout's active file is 0.35GB and its sealed Parquet 0.14GB, beside a bodies file of 0.95GB with zstd-1 (2.62GB uncompressed).

**What else the runs show.**

- The WAL halves with the bodies: it holds every byte stored, 1.94-2.00 times the incoming bytes today and 0.94-1.08 with one copy.
- In today's sealed file `message` and `raw` are about the same size (0.35 and 0.38 of the incoming bytes at 1KB, 0.41 each at 32KB), so dropping either halves it.
- At 4KB the raw-only active file is larger than the message-only one (1.03 against 0.77). The line is exactly 4,096 bytes, the length from which DuckDB stores a string whole in the active file without compressing it, while the message inside it is about 3,950 bytes and still compresses. From 32KB both are stored whole and the two layouts are the same size.
- Store CPU falls by more than the bytes at 32KB (to 37%) and by 37-55% at 1KB and 4KB. At 1KB and 4KB raw only costs less to store than message only (0.037-0.038 against 0.050-0.052ms at 1KB, in both runs), though it holds more bytes; why was not looked into.
- Seal CPU halves at every size (47-55% of today's).
- The seal's spill peaked at 0.9-1.2 times the active file in every run, and the data directory during the seal at 3.7-4.8 times the incoming bytes with two copies and 1.8-2.4 times with one.
- Writing a 32KB body to the bodies file cost 0.35-0.36ms of CPU with zstd-1 and 0.024ms uncompressed (three runs of 20,000 lines on the same droplet and container limits).
- Peak resident memory was 195-230MiB at 1KB and 4KB in every layout, and at 32KB 1,128-1,173MiB with the body in the segment and 493MiB with the preview. This is the harness, not Logpond, and the single-copy runs kept today's limits.

**Against §8.6's constants, for #193.** The two-copy runs agree with §8.6 on the WAL (2) and `α` (1.48 against 1.5 at 1KB, 1.80 against 1.73 at 4KB, 2.09 against 2.0-2.4 at 32KB). Two differ. The sealed file is 0.74-0.83 times the incoming bytes against `ψ` = 0.65, 14-27% more. And the seal's spill peaked at about the active file's size, against "up to twice". Neither was looked into here, and the estimates below keep §8.6's values.

## Behaviour by option

### Search

| | 1. Two copies | 2a. `raw` only | 2b. `message` plus the rest | 2c. `message` and `attributes` | 3. Over the threshold |
| --- | --- | --- | --- | --- | --- |
| Free text reads | `message` and `raw` | `raw` | `message` and the rest of the line | `message` and `attributes` | the preview, and `attributes` |
| Bytes a term reads per event | about `2 × S` | about `S` | about `S` | about `S` | at most the preview |
| What stops matching | nothing | text of the message that JSON escapes: a phrase across a `"`, a `\`, a line break or a tab, and any character the sender wrote as `\u....` | a term that spans the edge between the message and the JSON around it, and a term that matched only the message's escaped spelling | the same as 2b, plus the names and JSON syntax of extracted fields (`"level":"error"`) | everything past the preview of a large event |
| Filters on `message` | the column | the message extracted from `raw` for every row read | the column | the column | the preview |
| Filters on attributes and core fields | unchanged | unchanged | unchanged | unchanged | unchanged while `attributes` stays whole in the segment |
| Result rows | start of `message` | start of the extracted message | as today | as today | as today, from the preview |
| Whole event and raw line | as stored | as stored | rebuilt, the sender's bytes | rebuilt, not the sender's bytes | read from the bodies file |
| Live tail | in memory, unchanged | unchanged | unchanged | unchanged | matches the whole event, so it can match where a search does not |

Matching and case rules (§7.3.4) stay the same in every option; what changes is the text they run over.

Notes on each:

- **2a.** A term over the JSON text could also accept the escaped spelling of a quote, a backslash, a line break and a tab, which covers stack traces; it cannot cover every `\u....` a sender may write. A filter on `message` parses the line for every row it reads, which is new work on the scan. The message path comes from the source's `extract` config, which reloads, so either the path used is stored with each event or an old event's message follows the new config. A variant keeps today's sealed format: one copy in the active segment, and the `message` column computed at the seal, the way promoted columns are (§7.2). That halves the active file and the WAL but not the sealed segments, and moves the extraction into the seal.
- **2b.** Finding where the message value sits in the line and checking that it encodes back to the same bytes is new work at ingest, about one more pass over the line. It was not measured. Event ids keep working: a time id's `md5(raw)` is taken over the rebuilt line, which is the same bytes.
- **2c.** §7.1 says the full line is preserved in `raw` so no data is lost; this option gives that up. A time id's `md5(raw)` needs a new id version.
- **3.** Search, counts, the histogram, facets, alerts, exports and `logpond read` all follow SQL, so they agree with each other and miss the same text. The search could also read `attributes` for large events, so their fields stay findable as text. An event can be large because of an attribute and not its message; then either `attributes` stays whole in the segment and the segment does not shrink, or long attribute values are cut too and filters on them see only the cut. A slower full search over the bodies file is possible, with the live tail's matchers, at the cost of decompressing every body in range.

### Retention

- **1.** As today.
- **2.** Sealed segments are about half the size, so `max_size` keeps about twice the hours. Age, the protected window and the order of deletion do not change. Segments sealed before the change keep both copies and are counted at their real size.
- **3.** The bodies file is part of its segment: counted in `max_size`, deleted with the Parquet through the same tombstone (#144), and covered by the free-space check before a seal and the disk reserve (§8.3). Startup recovery has one more file to reconcile for each segment, each late segment and each leftover. Bodies are written and synced before the rows that refer to them commit, so a crash leaves at worst bytes no row refers to.

### Archival

- **1.** As today.
- **2.** One Parquet and one manifest, as today, about half the bytes to upload. The columns change (2a without `message`, 2b with the rest-of-line column in place of `raw`, 2c without `raw`), so new segments are `schema_version` 2. The archive keeps version 1 files for good, so every reader keeps reading version 1. 2a's variant that computes `message` at the seal stays on version 1.
- **3.** A second object for each segment. The manifest names it with its own sha256, the upload order becomes Parquet and bodies, then verify, then manifest, and the verify endpoint checks both. The script backend's contract gains a second file, which is a breaking change for existing scripts: a script that does not know about bodies must fail the archive, not drop them.

### Rehydration and import

- **1.** As today.
- **2.** Rehydrated and imported segments of both schema versions sit side by side, and `logpond read` reads both. A Logpond from before the change refuses version 2 files, so a downgrade cannot read segments sealed after the change. The bug review of 689d1ab ran the downgrade against v0.1.4, the last release: started inside a window this change has sealed, v0.1.4 seals its own file over that window's Parquet (100 events gone, no error), and started after the window has ended it keeps the hour; on an open segment of this change it answers `202`, logs `invalid column count: expected 13, got 8` and drops the batch (30 of 130 events); and it marks sealed late segments (`<id>-late-<n>`) lost, which they stay after the next upgrade while their Parquet stays on disk. The release note's steps are written for v0.1.4. A downgrade to main at 3d9022e was tested sound.
- **3.** A rehydrate fetches both objects. A segment whose bodies are missing can still be searched, but its large events cannot be opened, so it needs a state the UI can show. Import's upload and the watched directory take the bodies file with the Parquet, and `logpond read` needs it beside the Parquet to print a large event whole.

### Export

- **1.** As today: NDJSON carries `raw`, CSV does not (§13.27).
- **2a.** `raw` as stored; `message` extracted for each exported row.
- **2b.** `raw` rebuilt for each exported row, the sender's bytes.
- **2c.** `raw` is either dropped from NDJSON or rebuilt and no longer the sender's bytes. Either is an API change.
- **3.** Each large event in an export is one read from the bodies file, up to 10,000 of them, in no particular order. The file must be readable from a reference without decompressing what is before it, so bodies are compressed one by one or in small blocks. The other choice is to export the preview with the `truncated` field API pages already have.

## PRD §8.6's estimates for each option

**How the estimates are made.** The "today" column is §8.6's model as it stands, at 1,000 events/s on the reference host. The other columns take the same formulas and change only what the measurement changes:

- **Sizes.** Each of today's constants is multiplied by the measured ratio of the layout to the two-copy run at the same size: the WAL term `2 → 2 × ρ_w`, `α → α × ρ_α` and `ψ → ψ × ρ_ψ`. Using ratios keeps the "today" column equal to §8.6 where this run's own figures differ from it (below).
- **Ingest CPU.** `u_i' = R × (c_e + c_k × S_KB) − R × Δ`, where `Δ` is the store CPU per event the layout saved against the two-copy run (`InsertBatch` and the background checkpoints, measured on the reference host). The rest of `u_i` (reading the request, parsing, extraction) is taken as unchanged. Option 3 adds the measured cost of writing a body to the bodies file.
- **Seal work.** `W_s' = 3,600 × R × S_KB × s_b × ρ_s`, with `s_b` = 0.07ms and `ρ_s` the measured ratio of seal CPU. The seal's time on one CPU is `T = W_s' / (1 − u_i')`, and the cores needed are `max(u_i' / 0.7, u_i' + W_s' / 1,800)` as in §8.6.4.
- **Limits.** §8.6.3's formulas with one body where they count two: the row group `clamp(32MiB / S, 2,048, 16,384)`, the open limit `max(128MB, 2 × rows × S, 8,192 × S)`, the seal limit `max(64MB, 16,384 × S)`, the sealed-read pool `max(64MB, 16,384 × S, F)` with one body column in `F`, the checkpoint threshold from the new open limit, and the ring buffer `max(50MiB, 10s × S × R)`, which assumes the event in memory also holds one copy. `GOMEMLIMIT` follows the ring buffer.
- **Memory.** `N + D + G` with `D = 0.79 × L_open` from the new limit. `N` and `G` are left as today's: `N` follows a window's bytes through glibc (#205) and would probably fall with half the stored bytes, but nothing here measured it, so the memory rows are upper bounds. The seal peak is `1.15 × median + 1.75 × L_seal` and the worst case `N + L_open + 1.75 × L_seal + L_read + GOMEMLIMIT`.
- **Disk writes.** `W = w + α + r + σ` with `r = rows × α × S / C` and `σ = 1.75 × α + ψ`, all with the new values.
- **Disk space.** An hour's active segment `3,600 × R × α × S`, the seal spill at most twice that, an hour sealed `3,600 × R × ψ`, and the data directory besides sealed segments at about 3.5 times the active hour.

Option 2's column is given as a range over the two single-copy layouts. Ingest p99 and query latency are not estimated: the measurement ran no requests and no queries.

Every figure below is at 1,000 events/s. Figures marked "same" equal today's. Option 3 changes nothing at 1KB and 4KB, where no event is over the threshold, so it has a column at 32KB only.

**1KB.**

| Budget | Today (§8.6) | One copy (option 2) |
| --- | --- | --- |
| Ingest CPU, cores | 0.19 | 0.15-0.16 |
| Flusher time per event | `(f_e + f_k × S_KB) × φ` | 0.49-0.64 of today's |
| Seal work, full hour | 252 CPU-s | 123-135 CPU-s |
| Seal on 1 CPU | 5-7 min | 2.5-4 min |
| Row group / open limit / seal limit | 16,384 rows / 128MB / 64MB | same |
| Sealed-read pool | 109MB | 64-76MB |
| Checkpoint / ring buffer / `GOMEMLIMIT` | 16MiB / 50MiB / 240MiB | same |
| RSS median / seal peak | 253 / 397MiB | same, as an upper bound |
| Worst case | 711MiB | 668-679MiB |
| Disk writes | 8.3x, 8MB/s | 4.0-4.4x, 4.1-4.5MB/s |
| Active segment per hour | 5.5GB | 2.7-2.9GB |
| Seal spill, most | 11GB | 5.3-5.8GB |
| Sealed per hour / per day | 2.4GB / 58GB | 1.2GB / 28-30GB |
| Data directory besides sealed, most | 19GB | 9-10GB |

At 1KB the limits are already at their floors, so one copy changes no limit but the sealed-read pool. It would bring disk writes under §8.1's 5MB/s, which §8.6.4 lists as missed.

**4KB.**

| Budget | Today (§8.6) | One copy (option 2) |
| --- | --- | --- |
| Ingest CPU, cores | 0.32 | 0.26-0.27 |
| Flusher time per event | `(f_e + f_k × S_KB) × φ` | 0.55-0.60 of today's |
| Seal work, full hour | 1,008 CPU-s | 493-520 CPU-s |
| Seal on 1 CPU | 25-35 min | 11-17 min |
| Highest rate whose hour seals within 30 minutes | 1,340-1,490/s | about 2,600-3,000/s |
| Row group / open limit / seal limit | 4,096 rows / 128MB / 134MB | 8,192 rows / 128MB / 67MB |
| Sealed-read pool | 361MB | 159-226MB |
| Checkpoint / ring buffer / `GOMEMLIMIT` | 61MiB / 78MiB / 282MiB | 61MiB / 50MiB / 240MiB |
| RSS median / seal peak | 352 / 629MiB | 352 / 517MiB, as upper bounds |
| Worst case | 1,200MiB | 854-918MiB |
| Disk writes | 7.9x, 32MB/s | 3.8-4.6x, 15-19MB/s |
| Active segment per hour | 26GB | 11-15GB |
| Seal spill, most | 51GB | 22-29GB |
| Sealed per hour / per day | 9.6GB / 230GB | 4.8GB / 114-116GB |
| Data directory besides sealed, most | 89GB | 38-51GB |

4KB at 1,000/s fits the 1-CPU host today with a seal that takes 25-35 minutes of the hour, at the edge of the 30-minute budget (§8.6.4: one of #367's took 1,879s). With one copy the seal is well inside it.

**32KB.** Option 3 has two figures where it matters whether the body is compressed as it is written (first) or written whole and compressed at the seal (second).

| Budget | Today (§8.6) | One copy (option 2) | Preview and bodies file (option 3) |
| --- | --- | --- | --- |
| Ingest CPU, cores | 1.49 | 0.94 | 1.03 / 0.70 |
| Flusher time per event | `(f_e + f_k × S_KB) × φ` | 0.41-0.42 of today's | 0.07 of today's, plus the body's write |
| Seal work, full hour | 8,064 CPU-s | 3,910-3,930 CPU-s | 533 / about 1,830 CPU-s |
| A full hour's seal on one thread with no ingest | 134 min | 65 min | 9 / 31 min |
| Cores needed (§8.6.4's rule) | 8 | 4 | 2 |
| Row group / open limit / seal limit | 2,048 rows / 537MB / 1.07GB | 2,048 rows / 268MB / 537MB | 6,144 rows / 128MB / 70MB |
| Sealed-read pool | 1.07GB | 537MB | about 134MB |
| Checkpoint / ring buffer / `GOMEMLIMIT` | 128MiB / 625MiB / 1.3GiB | 64MiB / 312MiB / 751MiB | 61MiB / 312MiB / 751MiB |
| RSS median / seal peak | 1.6 / 3.6GiB | 1.5 / 2.5GiB, as upper bounds | 1.3 / 1.7GiB, as upper bounds |
| Worst case, and RAM needed | 5.7GiB, 8GB | 3.5GiB, 8GB | 2.2GiB, 4GB |
| Disk writes | 10.5x, 342MB/s | 5.6-5.7x, 184-186MB/s | 1.4x, 46MB/s / 2.4x, 79MB/s |
| Active segment per hour | 283GB | 135-136GB | 18GB, plus 43 / 118GB of bodies |
| Seal spill, most | 566GB | 271-273GB | 36GB |
| Sealed per hour / per day | 77GB / 1,840GB | 38GB / 920GB | 38GB / 920GB, bodies included |
| Data directory besides sealed, most | 991GB | 474-477GB | about 150 / 300GB |

Notes on the 32KB table:

- No option fits 32KB at 1,000/s on the 1-CPU host: ingest alone takes 0.70 of the core or more.
- A seal runs its sort on one thread, so today a full 32KB hour at 1,000/s cannot seal within 30 minutes on any number of cores, and with one copy it still cannot (65 minutes on one thread; #141's copy threads shorten the copy's share only). On one thread a full hour seals within 30 minutes up to about 220/s today, about 460/s with one copy and about 3,400/s with option 3 compressing as it writes.
- Option 3's limits are the ones §8.6.3 gives a one-copy event of about 4.3KB, the preview plus the reference and attributes, except the ring buffer and `GOMEMLIMIT`, which still hold whole events until they are stored. Its sealed-read pool assumes a search reads the preview only; opening an event reads one body from the bodies file.
- Option 3's sealed bytes are the same as one copy's: the preview's Parquet is 6% of today's and the bodies file 44%.
- Option 3's memory rows keep today's `N`, which follows the bytes DuckDB holds for a window (#205). Those fall to about 6% here, so the rows probably overstate it by the most of any column.

## How Datadog, Loki and Elastic do it

- **Datadog** accepts a log of up to 1MB over its HTTP API and recommends keeping a log under 25KB; its Agent splits a log at 900KB. It stores one JSON event with `message` as one of its attributes, not a second raw copy. For indexed logs it cuts `message` to 75KiB and other fields to 25KiB for grouped queries only: the full text stays stored and shows in the list. So its answer to large bodies is a size limit plus a cut that applies to some uses, with one copy stored. ([Log collection](https://docs.datadoghq.com/logs/log_collection/))
- **Grafana Loki** stores each log line once, compressed in chunks, and indexes only labels; a search reads the chunks. `max_line_size` is 256KB by default and a longer line is refused, or cut when `max_line_size_truncate` is on. It has no out-of-line store for large lines: a line is in its chunk or it is not stored. ([Configuration](https://grafana.com/docs/loki/latest/configure/))
- **Elastic** keeps the document's original JSON in `_source`, stored and not indexed, next to the indexed fields, which is close to Logpond's `raw` beside its columns. Its answer to the cost is synthetic `_source`: the original is not stored and the document is rebuilt from the fields when read, which "saves a lot of storage space" and is slower to read, and the rebuilt document "undergoes some modifications compared to the original JSON". That is option 2c. ECS also has `event.original`, the raw text of the whole event, which is not indexed and cannot be searched. Strings longer than a keyword field's `ignore_above` are not indexed, so they are stored but not found by that field, which is option 3's trade for long values. ([`_source`](https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/mapping-source-field), [ECS event fields](https://www.elastic.co/docs/reference/ecs/ecs-event), [`ignore_above`](https://www.elastic.co/docs/reference/elasticsearch/mapping-reference/ignore-above))

None of the three stores a body twice by default, and none moves large bodies to a separate store with a reference. They store once, and bound large values with a size limit or a cut.

## Recommendation

**Store each body once, as option 2b: `message` plus the rest of the line.** One copy halves what today's two copies cost at every size, the small ones included: the active file, the WAL, the sealed segment and the seal's work all fall to about half, and the store's CPU by a third or more. It is what Datadog, Loki and Elastic do. Of the three ways to do it, 2b keeps the most of today's behaviour: the `message` column, filters on it, result rows and event ids are untouched, the sender's bytes are kept, and free text loses only terms that span the edge of the message or that matched its escaped spelling. 2a is less work at ingest but changes what free text matches inside any message with a quote, a backslash or a line break, and makes filters on `message` parse JSON on the scan. 2c is what Elastic's synthetic `_source` does and is the least to store, but it gives up §7.1's promise that the line as received is kept.

**Leave option 3 until 32KB has been soaked with one copy.** It is the only option that takes a large body out of DuckDB's way: at 32KB the segment, its WAL and its seal fall to about 6% of today's, and the limits to about the 4KB row's. By the model it is also the only one under which a full 32KB hour at 1,000/s seals within 30 minutes: one copy leaves that seal at about 65 minutes on one thread, so the 32KB target needs option 3 or a faster seal on top of one copy. But the body is still written once, so the sealed bytes are the same as with one copy, it changes nothing at 1KB and 4KB, and it costs the most elsewhere: text past the preview is not searchable, a search and a live tail can disagree, and a second file runs through retention, the archive backends (a breaking change to the script contract), rehydration, import, `logpond read` and exports. None of the three products above does it; they bound large values with a limit or a cut. The soak with one copy will show how far the model's 32KB figures hold. If 32KB then still needs more hardware or longer seals than the user accepts, option 3 can be added for events over the threshold, behind a setting that is off by default.

Either change needs a soak before PRD §8.6's constants move, as the issue says, and §8 belongs to #193 while it runs.

## Questions for the user

1. **Take option 2?** It needs `schema_version` 2 for segments sealed after the change. Old segments and archives stay readable; a Logpond from before the change cannot read new ones.
2. **Which way: 2a, 2b or 2c?** 2b is recommended. 2a is simpler at ingest and changes free-text matches on escaped text. 2a also has a variant that keeps today's sealed format by computing `message` at the seal, which saves the active file, the WAL and ingest CPU but not sealed disk or seal work. 2c stores the least and no longer keeps the line as received.
3. **Are the search changes of that choice acceptable?** For 2b: a term that spans the edge between the message and the JSON around it, or that matched only the message's escaped spelling in `raw`, stops matching.
4. **A setting, or the only format?** The issue asks for a setting where behaviour changes. The choices are one format for every new segment, or a setting that keeps two copies available, which means keeping both write paths and both sets of derived limits tested.
5. **Option 3: now, later or never?** The recommendation is later, after a 32KB soak with one copy. If now or later, these also need deciding: the threshold (16KB in the issue) and the preview size (4KiB here); whether text past the preview must stay searchable through a slower scan of the bodies file; whether a breaking change to the script archive backend is acceptable; and what happens to an event that is large because of an attribute.
6. **Which sizes to soak for the new constants, and when?** After #193's grid, on its droplets: 1KB and 4KB at 1,000/s to refit `c_k`, `s_b`, `α`, `ψ` and `k`, and 32KB at the rate the droplets carry.

## Decisions

The user decided on 2026-12-24, recorded on the issue:

- Each body is stored once, as 2b: `message` stays and `raw` is replaced by the rest of the line, so the sender's bytes can be rebuilt. The search changes that come with 2b are accepted.
- It is the only format for new sealed segments (`schema_version` 2), not a setting. Old segments and archives stay readable.
- Option 3 is done now, not later as recommended above: bodies over 16KB go to a separate bodies file, with a 4KiB preview kept in the segment.
- Text past the preview stays searchable through a slower scan of the bodies file.
- The script archive backend's contract may break, as a new contract version with a clear error for old scripts.
- An event that is over the threshold because of an attribute is split too: large attribute values also go to the bodies file.
- The soaks that set the new §8.6 constants run after #193's grid, on its droplets: 1KB and 4KB at 1,000/s, and 32KB at the rate they carry.

Nothing is implemented yet. The implementation touches `internal/segments` and `internal/storage/duckdb`, which #209 is changing, so it waits for that to merge.

## Decisions made while writing this

- The measurement ran on `logpond-1kb-a`, not the laptop, on the lead's instruction, with a full hour at 1KB, 15 minutes at 4KB and 80 seconds at 32KB, sized to the droplet's free disk.
- Option 2 was split into 2a, 2b and 2c, since "store each body once" does not say which copy stays; the two storage shapes behind them were both measured.
- The estimates scale §8.6's constants by measured ratios instead of replacing them with this run's own figures, so the "today" column stays §8.6's. PRD §8 was not edited.
- The harness is a test under the `measure143` build tag in its own package, `internal/measure143`, so no product code and no other ticket's package is touched.

## Implementation

### PR 1 (#393): read schema version 2 segments

The read side lands first, so no commit on main writes a version 2 row before main can read it. A running Logpond behaves as before: the active table, every seal and every manifest it writes are version 1.

- **A file's version comes from its columns.** A file with `rest` and no `raw` is version 2. `query.Layout`, the per-file map the compiler already takes for promoted columns, carries the version under a reserved key that no column can have, so every place that compiles per layout got the version without a signature change.
- **Free text and the `raw` leaf compile per version.** `newSegmentWhere` takes the search text instead of a compiled tail, and caches one clause per row schema version when the filter names no promoted field. An open segment's layout is version 1 until PR 2 changes the active table.
- **One scanner.** `storedRow` in `internal/query/event_form.go` replaces `scanFetched`'s body, the two scanners in `export.go` and the one in `reader.window`. Both versions select the same list; a version 1 file's `raw` stands in for `rest` with no offset.
- **The sealed need.** A read set and a footer's chunks keep naming the line column `raw` whatever the file calls it, so the need formula and its fitted tables are unchanged.
- **Time ids.** `TimeSum` in Go and `Layout.timeSumSQL` in SQL give the sums of PRD §13.32.
- **The file set.** `segments.LocalFiles` names a local segment's Parquet and manifest; retention's two deletes, the evictor, `settle.go`'s cleanups, the three import paths and the script backend's retrieve cleanup use it.
- **Version 2 files in tests** come from `internal/schema2test`, which rewrites a version 1 Parquet. `testdata/main-487c411` there is a data directory written by main at 487c411 (a sealed segment with its manifest, an active pair with its WAL, the catalog and an ingest journal), which the tests read with the new code.

Divergences from the plan and decisions made while implementing:

- **A manifest without `schema_version` is version 1.** The plan said to validate `schema_version` in {1, 2}. The field was never checked before, and a hand-written manifest may leave it out, so 0 reads as 1; any other value is refused.
- **A manifest that names a bodies file is refused** until the code that reads one lands (#395), rather than imported with its large events missing.
- **This build writes `manifest_version` 1 for everything it seals.** An imported segment is `rehydrated` and every archive path needs `sealed`, so an imported version 2 segment is never archived. A version 2 Parquet becomes `sealed` here only through recovery: a file in `segments/sealed/` with no catalog row, or one placed beside an `active` row (a crash or a full disk between the seal's rename and its catalog write). Both paths record the version the columns tell and log a warning when they cannot read it. An archive does not rely on the row: `manifestFor` reads the version from the Parquet's columns, which also covers rows registered before this change, and falls back to the row with a warning only when the footer's schema cannot be read.
- **The schema version of a file Logpond did not write comes from its footer, read in Go.** `segments.ParquetSchemaVersion` reads the column names from the first megabyte of the footer with a small Thrift reader, so the three import paths, which open no DuckDB instance today, still open none and the memory bounds of #304 are untouched. Recovery already has an instance open on the file and could have used a DESCRIBE; it uses the same reader so there is one rule in one place. A footer that names more than 100,000 schema elements is refused. Import refuses a manifest whose `schema_version` disagrees with the columns; a footer that cannot be read is not checked.
- **A stored `message_at` below 0 is a whole-line row** in SQL and in Go alike. Only a file Logpond did not write can hold one.
- **`ingest.Event` keeps `Raw`** until #394 replaces it with `Rest` and `MessageAt`. `RawLine()` exists and the journal, the store, the dead letter file, the live tail's id and its frame use it.
- **A message with a NUL byte does not split.** go-duckdb (v2.4.3, `setBytes`) appends a Go string through a C string, so `message` is stored cut at its first NUL; `raw` is intact because its NUL is escaped. The same happens to service, level, host and source, on main too, and has its own ticket. The split rule therefore compares the line with the message as stored (PRD §7.2): #394 must do the same, or a split row would rebuild without the bytes after the NUL and its live tail id would never resolve.


Read benchmarks, on the droplet `bench-a` (`s-2vcpu-4gb`): 300,000 events of 1KB and 100,000 of 4KB in one sealed hour, main at 3ba0cb0 against this branch at 2385979 on the same version 1 file and against a version 2 rewrite of it. Medians of 20 rounds with the order rotated, in ms. An earlier run on the laptop was too noisy to read and is not kept here.

| Action | 1KB main | 1KB branch | 1KB delta | 1KB version 2 | 4KB main | 4KB branch | 4KB delta | 4KB version 2 |
|---|---|---|---|---|---|---|---|---|
| Page, UI form | 101.19 | 102.52 | +1.3% | -3.9% | 100.52 | 101.09 | +0.6% | -14.6% |
| Page, API form | 111.25 | 112.76 | +1.4% | -7.4% | 144.17 | 147.68 | +2.4% | -37.5% |
| Page, full form | 108.41 | 110.17 | +1.6% | -6.7% | 146.12 | 148.48 | +1.6% | -40.8% |
| Page with a term | 1669.69 | 1663.69 | -0.4% | -43.9% | 1975.37 | 1995.97 | +1.0% | -46.7% |
| Page with an attribute | 247.81 | 249.98 | +0.9% | -2.2% | 152.17 | 153.02 | +0.6% | -9.3% |
| Count with a term | 3086.91 | 3107.42 | +0.7% | -43.7% | 3623.32 | 3812.71 | +5.2% | -47.4% |
| Count with an attribute | 98.13 | 100.40 | +2.3% | +1.2% | 91.50 | 99.78 | +9.1% | +2.5% |
| Histogram with a term | 1662.38 | 1613.68 | -2.9% | -45.2% | 1951.66 | 2036.35 | +4.3% | -46.7% |
| Facets with a term | 1764.83 | 1798.18 | +1.9% | -40.0% | 2112.66 | 2207.14 | +4.5% | -44.6% |
| Event fetch | 3206.09 | 3171.16 | -1.1% | -16.7% | 5373.47 | 5502.37 | +2.4% | -24.2% |
| Export with a term | 3490.82 | 3410.48 | -2.3% | -43.9% | 4174.03 | 4231.00 | +1.4% | -47.7% |
| Export, everything | 435.38 | 447.90 | +2.9% | -7.3% | 1127.65 | 1164.01 | +3.2% | -14.0% |
| Open segment page | 18.12 | 17.94 | -1.0% | +1.9% | 13.46 | 14.86 | +10.4% | +4.2% |
| Open segment page, API form | 16.55 | 16.54 | -0.0% | -0.0% | 15.52 | 16.18 | +4.3% | +2.1% |
| Open segment count with a term | 101.81 | 101.73 | -0.1% | +1.1% | 105.16 | 106.53 | +1.3% | +1.4% |

The delta columns are the branch against main on the version 1 file; the version 2 columns are the branch on the version 2 file against main on the version 1 file.

- **1KB: every action is within the plan's 5% of main on version 1 files.**
- **4KB: three actions are over 5% on version 1 files**: the open segment's page +10.4% (13.46 to 14.86ms, slower in 17 of 20 rounds), a count with an attribute +9.1% (91.5 to 99.8ms) and a count with a term +5.2% (3.62 to 3.81s). The user accepted the three and chose to merge.
- **Version 2 files: every action is within 5% of main or faster**, and free text searches are 40% to 47% faster.
- **Version 2 files were about half the size** in the laptop's build of the same shapes: 210MB to 110MB at 1KB, 264MB to 134MB at 4KB.

### PR 2 (#394): store each event body once

The writer. The extractor splits an event, the active table and every seal are row schema version 2, and a segment sealed from here on has `manifest_version` 2.

- **The split** is `internal/ingest/split.go`. It walks the stored line once to the value at the message's path and cuts it out when its bytes are the canonical encoding of the message. A wrong walk can only leave an event whole, because the bytes cut out are compared with the encoding.
- **`ingest.Event`** holds `Message`, `Rest` and `MessageAt`. `RawLine()` rebuilds the line; the journal, the dead-letter file and the tail's `raw` use it, so the journal's format is unchanged and a replayed event is a whole-line event.
- **The active table** is `duckdb.SchemaSQL` with all five new columns. `body_offset`, `body_length` and `body_cuts` are NULL in every row until #395.
- **Files from before the upgrade** keep their table. `openDB` reads which table each file has from `duckdb_columns()` and builds the views from a projection per file, so a new file's side of each view is still `SELECT *`. The sealing reader gets the same flags from the writer, and the late seal looks at the file it attaches.
- **An open segment's layout is version 2** (`openLayout`), whatever its files, since the views give every row the version 2 columns.
- **Real shipper lines.** `internal/ingest/testdata/shippers` holds the output of Vector 0.54.0 and Fluent Bit 4.2 for the same 1,000 application log lines (`gen.py`, half of them JSON, with quotes, backslashes, tabs, line breaks and non-ASCII text), captured on `bench-a` with the configs beside them. All 1,000 of Vector's lines split. 860 of Fluent Bit's split; the 140 that do not are the lines whose message holds a non-ASCII character, which Fluent Bit writes as `\uXXXX`.

Divergences from the plan and decisions made while implementing:

- **`MessageAt` is above 0 for a split event, and 0 or less is a whole-line event.** The plan had -1 for whole-line. With 0 the zero `Event` is a whole-line event, so the many places that build one with only a line stay right. An offset of 0 cannot split in any case: a JSON object's first byte is `{`. `SplitAt()` gives the -1 form to `TimeSum` and `RebuildLine`, and the stored `message_at` is NULL for a whole-line row.
- **`InsertBatch` marks what it stored.** After its commit, an insert into an old file turns its events into whole-line events in the slice it was given, and `Manager.Flush` copies that back to the flusher's batch and to `FlushError.Stored`, including the copies it makes for late events and rerouted groups. The flusher publishes that batch, so the tail's id is the stored row's.
- **A split event is charged its whole line.** `EventSize` first charged a split event one copy of its message, so the ring buffer held about twice the events while the journal, which writes the line and the message for every event, kept its cap of twice the ring buffer plus a segment; a stop with a full buffer then dropped events at the cap (review of b693d46). An event is now charged as before the split, which is at least its journal record, so the format, the cap and the disk reserve stay. The memory the split saves in the buffer is not spent on more events.
- **A search page read whole takes a split row's sum in Go**, from the line and the offset, as a whole-line row's always was. PR 1 had SQL compute it for every version 2 row of an open segment, which would have added an `md5` a row to exports of the open hour.
- **`LOGPOND_MANIFEST_VERSION` with no manifest.** Archive gives the manifest's own version and retrieve the version of the segment's row. A verify or a probe has no manifest and gets 2, the newest Logpond writes.
- **The one-time check's marker is a general table**, `startup_checks(name, done_at)`, migration 16, so a later check needs no migration. #321's table has `CHECK (id = 1)` and could not take a second row. The check reads a saved query's `q`, its raw `search` and the search leaves of its `filter` and `filters`. An alert is on a saved query, so the line says whether the query has an enabled one.
- **The whole-line metric counts at accept**, in the ingest handler, by source. An event replayed from the journal is not counted again.
- **`soakseg` writes split rows in SQL.** Its messages hold no character a JSON string escapes, so each is its own canonical encoding.
- **`measure143`'s layouts** are now `split` (what Logpond writes), `whole` (every event forced whole-line, the layout before this PR), and the experiment's `raw`, `message` and `preview`.
- **The `measure200` writer harness** appends whole-line rows to the new table, so it still runs; it was not rerun.
- **The split's scan is tuned for the common line.** The first droplet round had the handler slower than main by more than the store saved at 480B. A string with no backslash now ends at the next quote found by `strings.IndexByte`, a message with nothing to escape is compared as bytes, and a valid line is scanned in place, so a split event never copies the whole line.
- **A late seal's row has `schema_version` 2.** The late Parquet is a version 2 file like any other, and its manifest's version comes from the row.
- **A filter on `raw` matches the line as sent** (the security review of b693d46, and the user's decision). PR 1 had the leaf read `rest`, on the plan's view that only the filter tree could express it; the search bar accepts `raw:...` too, so `raw:*panic*` would have stopped finding a message and `-raw:*panic*` started to. The first version (0000a9b) rebuilt the line in SQL, the message's escapes by a chain of `replace` calls. Both re-checks refused it: DuckDB keeps each call's result for a vector of rows outside `memory_limit`, so four 8MB messages of control characters took 1GB, and a message with something to escape made the filter 10 to 200 times slower than main. The second version (689d1ab) rebuilt a line with a Go function that returned it to SQL, `logpond_line`, behind SQL that answered what it could from the stored columns for each operator. Its reviews blocked three rounds in a row, the last two for memory: DuckDB keeps every text a function returns for a vector of rows outside `memory_limit`, and it copies a call's arguments when they are a dictionary or a selection of a vector, so on an hour of large messages that repeat one search took over 1GB and some ended a 2GB container. The user chose a new compare function, and that a search of very large messages may fail under memory pressure as long as it fails cleanly and a setting can be raised (2026-12-30). Now `logpond_raw_mask`, a Go scalar function registered on every instance `internal/storage/duckdb` opens, answers every condition on `raw` of a statement in one call a row and returns a character a condition, so SQL never holds a line (PRD §7.3.4, `internal/query/line_mask.go`). The driver runs it once a vector on DuckDB's threads; it borrows `message` and `rest` where DuckDB holds them, and builds a split row's line in one buffer a thread, sized before it is filled. `to_json` was the other one-pass candidate for the first version: it writes the canonical encoding except for upper-case hex digits, which a colour code's `\u001b` has. `TestRawLeaf394_MatchesTheLineAsSent` holds the open segment, the sealed version 2 file, that file without `line_bytes` and the same file as version 1 to a `raw` column's answers and to the tail's matcher for about 3,000 filters, with lines made for the shortcuts' edges, and a file with forged columns to not failing. `TestRawMask394_EveryStatementForm` holds pages, later pages, another sort, facets, the histogram, the count and exports with a filter on `raw` to the same with a filter on other columns that keeps the same rows. `TestRawLeaf394_MemoryOfRawFilters` reads the peak memory of a process that counts or reads a page with a filter on `raw`, on hours of long lines, of one message or one rest in every row, of split and whole rows by turns, of one long line and of control characters. For #395: a row with a body outside the segment has only a preview of its message in the Parquet, so the function will need the whole line from the bodies file for every such row it cannot answer from the preview, the cost §6.2 gives a free-text term over bodies; `eq` still answers most rows from `line_bytes` alone.
- **`logpond_raw_mask` is registered through the driver's own connector.** #443's connector wraps the driver's connections, and the driver registers a scalar function only through a connection of its own type, so the function is registered through a pool of the driver's connector on the same instance, closed right after. A request's sealed reads open an in-memory instance each, and that instance gets the function only when a statement filters on `raw` in a version 2 file (`OpenOptions.LazyFunctions`, `lineFunction` in `sealed_read.go`): registered at every open, it cost each request with a sealed read, on a version 1 file too.
- **A page's rows are read from the file's own table**, with the columns that table has, as before this PR: the statement for a file from before the upgrade is the one main runs. The views stay for the statements that read both files.
- **A seal sizes a split row by its whole line** (`sealRowBytes` counts `line_bytes`), so a slice and a row group hold as many rows as before the split. Sized by what is stored, the sealed file of 100,000 events of 4KB had 26 row groups with up to 15.8MB of message each where main's has 34 with up to 12.2MB, and a page of results read from it was slower (below). DuckDB 1.5.6 still refuses `ROW_GROUP_SIZE_BYTES` while insertion order is kept ("ROW_GROUP_SIZE_BYTES does not work while preserving insertion order"), so the parts' row groups cannot be capped in bytes.
- **The sealed read estimate counts one line and the function's result** for a filter on `raw` in a version 2 file, beside `message` and `rest` read as filters (`footer.rebuilt`): the buffer of the file's longest line (`footer.lineLimit`, the largest `line_bytes` of the footer's statistics, bounded by what a chunk of `rest` and `message` can hold) and 16 bytes and a byte a condition for each row of a vector, for each thread. There is no margin for copies of the columns, since the function is given none. The function is held to that limit: a line longer than the footer says fails the statement (`duckdb.ErrLineTooLong`), the statement is run once more, and the segment is then left out as unreadable with "a line is longer than its footer says", so a file with a false footer takes no memory that was not counted. `logpond read` and the import check size a file for the most conditions a filter can have (`SealedNeed`, `MaxConditions`).
- **A short range on `raw` is answered from `rest`'s statistics** (the user's decision of 2026-12-28, "Fix short values first"). On a full hour a count with a range on `raw` took 29 to 55 times as long as main, because DuckDB answers `raw >= ?` for a row group from the column's statistics and reads no line, while the branch read `rest` for every row. Now the footer read keeps the smallest `message_at` of the file's split rows (`footer.splitFrom`), the layout of a file Logpond sealed carries it (`Layout.splitFrom`), and a range whose value is shorter than it compiles as the same range on `rest` alone, which DuckDB decides the same way. The offset must be past the value's end, not at it: a line that ends where its message starts has a `rest` equal to the value and a line longer than it. The footer is believed only for a file written by a DuckDB Logpond seals with (`trustedNumbers`, as #305 decided for number statistics), with `message_at` as INT32 and a smallest offset in every row group that has a split row, and only when the segment is not rehydrated: a file from elsewhere can hold an offset past its `rest`'s end, where the rebuilt line differs from `rest` before the value ends, and no statistics show that. The open hour keeps the row by row form, and so does `logpond read`. A clause with a range on `raw` is compiled once per version 2 segment. The range that rebuilds every line (a value longer than the part of the line before the message) stays as it was, which the user was told. The bug review of 689d1ab ran the rule on files with row groups that lack statistics and with truncated statistics and found it sound; neither has a test in the tree.
- **A `raw` filter needs little more sealed-read memory than a filter on `message`.** 689d1ab counted two vectors of rebuilt lines, so with default limits a count with a filter on `raw` over a sealed hour of about 8KB events was refused with `segment_too_large` where main answers. The need is now the columns and one line.
- **A statement whose only filter is `raw` is charged what was measured** (`maskNeed`; the user's decision of 2026-12-30 that the estimate for mixed hours is lowered before the merge). The estimate above charged the mixed 8KB hour with different messages 113MB, over the default pool of 109MB, and charged a mixed 16KB hour about 205MB and an hour with 4MB messages about 400MB, less than DuckDB takes: both ran out of memory in a pool between the charge and the real need. On bench-a the smallest `memory_limit` that answers a count on one thread was found to 1MiB for each set, with a bench build that charges the base only: 53.33MB on mixed 4KB events, 105.56MB on mixed 8KB (107.65MB for the UI page), 206.87MB on mixed 16KB (207.92MB), 109.74MB on mixed 8KB events that do not compress (111.82 to 118.09MB for the page), 219.41MB on 16KB of those, 411.59MB on an hour with 4MB messages and 76.31MB on 8KB whole lines, with 1 condition and with 200. That is two uncompressed pages of each filter column, each rounded up to a power of two, and the compressed page of the column read last, plus 0.2 to 1.35MB. The statement's limit is therefore `2 × Σ pow2(u) + pow2(z) + 2MiB` (`maskMargin`), where `z` is `rest`'s compressed page when `rest` is read and the file stores it after `message` (`footer.restLast`, read from the column order; Logpond's files do) and the largest of the columns otherwise. The process takes a different amount, so the charge is the larger of that limit and `needBase + Σ(2u + z)` plus 40 bytes a row of a vector for each condition (`maskResults`): with the limit alone a mixed 4KB count took 54MiB over idle under a charge of 55.4MB, and 67MiB with 200 conditions. The function's part (`rebuilt`) is added to either. A first form that charged one vector of each column answered the 8KB hour but let the 16KB count in at pools of 190.8MB and 199.2MB, where it failed with the out of memory error, and was dropped. The rule is for a statement whose filter holds conditions on `raw` only, all answered by the function, with no free text (`colMaskOnly`); a filter with any other leaf keeps the estimate above.
- **One call a row answers every condition on `raw`, and a condition's column is named by its content.** The compiler gives each condition (`maskCond`: operator, case, values) a column `__logpond_raw_<sha256 of its JSON>`, all 64 hex digits, and the clause reads that column. The statement's source (`maskSource`) calls the function once for all of the clause's conditions and splits its result into the columns. Two clauses that hold the same condition share a column. `CombineAnd` is the only place two clauses become one and joins their conditions; where two conditions would get one name it compares their content, and with different content under one name the second is kept marked and the function refuses the statement when DuckDB binds it ("two conditions on raw have one column name"). It is no panic: searches, exports, alerts and the live tail compile on goroutines that recover from none. The match cache's key holds the conditions. A statement that reads its rows from anything but `Layout.Masked` or `Layout.filtered` fails in DuckDB, since no stored column has such a name.
- **No stored column may have the function's names.** An imported or rehydrated file with a column named `__logpond_raw_mask` or starting `__logpond_raw_`, in any case, is left out as having wrong columns (`ReservedColumn`), so a file cannot answer a filter on `raw` for itself. A file Logpond sealed is not checked: Logpond wrote its columns.
- **The function is volatile, and what DuckDB promises about that.** DuckDB documents of a volatile function that it runs for every row and that this limits optimisation, no more. What follows from the meaning of a volatile function is that a column it makes has one value a row however often it is read, so DuckDB cannot write the call into the clause: registered as not volatile, the plan of a clause with ten conditions on `raw` has ten calls in its filter, behind the clause's other conditions (`TestRawMask394_OneCallARow` fails then). What DuckDB 1.5.6 does besides is observed, not promised. Conditions it can hand to the scan run below the function: the time range, positions, comparisons and `contains` on a stored column. A condition that can fail, as one on an attribute can, runs above it. The arguments go through `coalesce`, which hands the texts on where the scan put them; given a bare column, DuckDB copies every text of a vector that is a dictionary or a selection for the call, outside `memory_limit`, and it removes a `coalesce` it can prove unneeded unless `statistics_propagation` is off, as it is for sealed reads. `TestRawLeaf394_MemoryOfRawFilters` fails with bare columns (+143 to 146MB on an hour of 64KB messages that repeat) and with `statistics_propagation` on (+140 to 143MB), and `TestRuledOut_SettingApplied` fails when the setting is gone. The memory tests pass with the function not volatile too: it is the plan test that holds DuckDB to the placement. A DuckDB upgrade has to pass all three. An earlier form fenced the call with `OFFSET 0` and ran such statements on one thread; the volatile form needs neither, and its pages are faster (next point).
- **A page with a filter on `raw` picks its rows first.** A page with a term or a filter on `message` reads the full rows in one statement, since DuckDB decodes the select list for the top rows only behind a filter of its own. Behind the function's projection it decodes it for every row, so such a page picks the rows by their keys and then fetches them (`querySealed`), as an unfiltered page does. When the hour's file is evicted or replaced between the two statements, the hour's rows are left out and the hour is not named in `Unavailable`, as on a page filtered on another column, on main too (`TestRawMask394_PagesPickRowsFirst` runs both). First figures on bench-a (s-2vcpu-4gb, DuckDB 1.5.6, a full sealed hour, median of 3 in one run, ms; main 3d9022e, 689d1ab, and a61269e of this change): a UI page with `starts_with` at 1KB 48,567, 33,935 and 4,519, and at 4KB 16,094, 9,360 and 1,131; a UI page with `contains` at 1KB 63,787, 28,560 and 17,399, and at 4KB 52,562, 24,322 and 15,424; an API page with `starts_with` at 4KB 46,328, 25,686 and 1,384; a count with `starts_with` at 1KB 16,562, 10,442 and 3,185, and with `contains` at 1KB 10,126, 13,482 and 9,826 and at 4KB 28,286, 47,751 and 27,778. With the fence and one thread but keys first, the UI pages took 6,706 and 1,767 (`starts_with`) and 32,058 and 25,508 (`contains`).
- **The open hour and large events.** DuckDB counts 16MiB buffers against `memory_limit` for a statement that filters on two large text columns, where it reads a single one uncounted (on main, 8 searches at once over 2,048 open events of 32KB took 324 to 517MB of the process under a 128MB limit, and none failed). 689d1ab and the fenced form of the function filtered on `message` and `rest` that way: with limits derived for 1KB events, 7 of 8 `raw` counts at once failed on that hour, as free-text searches do (6 of 8 here, 8 of 8 on main; none with limits derived for 32KB), and the user accepted that on 2026-12-30. With the function volatile and in a projection of its own it no longer happens: 0 of 8 failed in every round, for `contains`, a `contains` value with a quote and an OR with ten conditions, on an hour of distinct messages and on one of the same message, and the process took 332 to 334MB, outside the 128MB limit as on main (513MB there). So a filter on `raw` on the open hour uses memory DuckDB's limit does not see, less than on main in this case; nothing shows that it cannot run out. `statistics_propagation` is not involved.
- **An open hour's out-of-memory error has a code** (`OutOfMemoryError.Open`): searches, counts, histograms, exports and event fetches answer `500 query_out_of_memory` with the limit and the setting, where they answered `500 internal_error`. A facet that runs out of memory still only loses its own values, and an ingest error of the same DuckDB type keeps its own text.
- **`raw` contains values count toward the 256KiB pattern limit** of #416, with the free-text words.
- **Replay memory (#443) is unchanged by version 2.** Measured on bench-a on DuckDB 1.4.1 and again on 1.5.6 with the same result, each try in its own process, at a share of the WAL's largest transaction plus 8MiB: split 4KB and 1KB rows replay from 50%, the lowest tried; split 32KB rows from 75% (13MB transactions) and 110% (53MB), the same as whole-line 32KB rows; one event of 2MB of `<` from 140% and one of 8MB from 175%, split or whole. `limits.ReplayNeed` and `limits.ReplayRoom` cover each.
- **What the reviews of cc9666b changed** (a bug review and a security review; the security review had no finding that blocked).
  - *The need counts what the conditions read.* `segmentWhere.reads` compiles the clause for the file's layout and takes the columns from it, so the statement and the need have one source. A filter on `raw` reads no `message` on a file of whole lines only, nor when every condition is decided by the bytes of `rest` before any message starts (`maskReadsMessage`), and the line buffer is charged only when `message` is read. cc9666b charged every `raw` filter a message and a line, and refused hours of whole lines that main answers. Still refused where main answers: an hour that mixes whole and split rows of very large events with a filter that reads messages, and `logpond read` with an explicit `--memory-limit` below the need, which grows by one longest line whatever the query.
  - *Lengths are trusted only in files Logpond sealed.* A footer of a file that is not rehydrated or imported carries `logpond.own_rows`, and the open segment's layout has it too (`Layout.ownLengths`). Without it `eq` and `in` on `raw` compare every line instead of skipping rows by `line_bytes`, and a search page takes a row's size as the larger of `line_bytes` and the line it built. A rehydrated file counts as foreign, since its bytes came from the archive.
  - *Free text does not join the two parts of the line.* A quoted text or a wildcard that could match across the message's place (`termStraddles`) is searched in `rest` before the offset and after it separately, in SQL (`searchSplitSQL`) and in the live tail (`plainInRest`). In a foreign file the slices go through `try()`, since an offset inside a character makes text that is no UTF-8.
  - *A sealing segment's error names no setting that does not apply.* `OutOfMemoryError.Sealing` says to try again once the segment is sealed. The reader builds no line longer than one thread's grant (`ReaderOptions.LineLimit`), so its line buffer is bounded by the grant it has.
  - *The `segment_too_large` warning's event size* comes from the chunk sizes of `rest` and `message` over the rows, capped by the longest line, where it took a 26KB event for 24 bytes.
  - *A statement holds the function once.* On a sealed file, facets and fold positions run as separate statements when the clause form would hold `raw` conditions in more than one pass (`linesHeldOften`). On the open hour the same statements run over row positions (`openForm`: the file number and `rowid` of the open table stand for `file_row_number`), so the function is called once a row; cc9666b's clause form made 900 calls on 300 rows.
  - *A `contains` found in the rest of the line builds no line* (`MatchParts`). The two parts of `rest` are in the line as they are, between the quotes of the message's encoding, so a value found in one of them is in the line. A value found in neither may be in the message or across an edge, and the line is built as before. After 32 rows in a row that the parts did not answer, the rest of the vector is not tried (`partsGiveUp`), so a value that is in no `rest` is not searched for twice.
  - *The open hour's line buffers are bounded* (`lineBudget`, the user's rule that a search may fail but never ends the process). A statement on an open segment has no grant and its line buffer is outside `memory_limit`. Buffers of over 1MB (`lineFree`) are counted for each open database against the memory limit it was opened with; one that has no room fails its statement with `ErrLineBuffers`, which reads as an out of memory error and so names `memory_limits.duckdb`. Nothing waits, so there is no lock order. A counted buffer is let go when its vector of rows is done, on every way out. Lines of up to 1MB are never counted.
- **What the re-check of c766132 changed** (a bug re-check with two blocking findings and a low one; the security re-check had none).
  - *A file from elsewhere that holds whole lines only is read as one.* The lengths and offsets of a rehydrated or imported file are not trusted, so every `raw` filter on one read its messages, and such an hour of 8KB whole lines was left out at the default limits where main answers it. A version 2 file from elsewhere whose footer says that every row group of `message_at` is all NULL now counts as holding whole lines only (`footer.wholeClaim`, `logpond.whole_lines_claimed` in its layout). The need counts no message for it (`maskReadsMessage`), and `maskSource` gives the function the offset `CASE WHEN message_at IS NULL OR message_at < 0 THEN -1 ELSE` the smallest 64-bit integer `END`, which reads no message. The footer can be false, so the function fails the statement on a row whose offset is 0 or more (`duckdb.ErrRowSplit`). `judgeRead` then keeps the footer as refuted (`wholeRefuted`) with a layout that lacks the key (and, since the re-check of 90ce6a5, with its line limit worked out again), forgets the segment's cached matches, logs it, and the statement runs again once, reading the messages (`sealedStmt.resplit`); later statements on the file read them from the start. No row goes missing and no message is read that was not counted. A statement that has sent rows is not run again and fails; an export's statement that picks its rows meets the split row before any row is sent. A split file from elsewhere is handled as before.
  - *A prefix of a line is built no longer than the prefix.* The path that builds only the start of a line for a starts-with (`buildLine` with a prefix) encoded up to the whole message, passed no limit to `grow` and did not check the length, so a long case-insensitive starts-with could take more than its limit (18MB against 16.8MB in the review's test). It now encodes no more of the message than the prefix needs, also where escapes make the encoding up to six times as long, fails with `ErrLineTooLong` when what it builds is over the reader's limit, and passes the limit to `grow`. The error's translation and the open hour's budget are unchanged. The sealed charge covers the path: `rebuilt` counts the buffer of the file's longest line, and a prefix is never longer than its line.
  - *`TestMaskFunction_LineBudget` tests the cleanup with a counted buffer.* For the panic the counted row comes first, and for the cancellation the test waits until the budget's counter is above zero, cancels, and checks for the cancellation error and the counter back at its start, without sleeping.
- **What the re-check of 90ce6a5 changed** (two blocking findings, the first by both reviews).
  - *A refuted footer lowers nothing.* The statistics that make a file from elsewhere count as whole lines (`footer.wholeClaim`) also set `footer.splitNone`, which holds the file's lines to a byte and charges no line buffer. `judgeRead` dropped the claim and kept `splitNone`, so the statement that was run again failed on its first split row with "a line is longer than its footer says", and every search left the hour out as unreadable for an hour. The tests missed it because their helper set the claim without `splitNone`. The refuted footer (`footer.splitFound`) now has neither, and its line limit is worked out again from the chunks, so the statement that runs again is held to, and charged, that line and the real event size. `ClaimWholeLinesForTest` sets what `readFooter` sets, and a test rewrites the statistics in a file's footer on disk, imported and rehydrated, over count, histogram, page and export, first and second search.
  - *A file from elsewhere that is not read as whole lines ignores those statistics.* With `message_at` as a BIGINT, or a column cast or added, the file is not claimed, so no statement on it could be run again, but `splitNone` still set its limit to a byte and its first split row had the hour left out (reproduced with a BIGINT offset; already so on c766132). That commit had `footerOf` clear `splitNone` for such a file, which left valid files out; the re-check of 8c01f0c below replaced it.
  - *Leaves that hold one condition on `raw` are one column.* The rule for `maskNeed` compared a filter's leaves on `raw` with the clause's distinct conditions, so `A OR A` fell back to the older estimate and a mixed 8KB hour was left out at the defaults where `A` is answered. The compiler now counts the references to the function's columns (`Compiled.maskRefs`), the rule asks for one from every leaf, and the distinct columns are charged as before. A leaf on `raw` that the clause compares with `rest` is no reference, so a filter with one keeps the older estimate. A statement with a single condition is charged what it was.
- **What the re-check of 8c01f0c changed** (one blocking finding and a low one).
  - *Every file from elsewhere whose footer says it holds whole lines only is read as one.* The claim was made for an INTEGER `message_at` alone, and any other file was charged the messages and a line's buffer: an import of 2,048 whole lines of 5KB with a BIGINT was left out at the defaults (142.8MB against 109MB), where version 1 and main answer it. The claim now takes every integer type an import accepts, and files with other columns cast or added, since the check of each row and the second run after a split row do not depend on either. So `splitNone` and `wholeClaim` are one for a foreign file, and `footerOf` clears nothing. `splitFrom` is as it was: INTEGER stored as INT32, nothing cast, a writer Logpond trusts, a file it sealed.
  - *Two more valid files had the same mistake.* A `message_at` without a type, as pyarrow writes a column that is always null, has no null count in the footer, so nothing claimed it: DuckDB is asked for the type (`untyped`) when the column has no statistics at all. And `message_at`, `line_bytes` and the order of `message` and `rest` were looked up by their exact names, where an import takes them in any case.
  - *A `message` or `rest` that is cast keeps the older estimate* (`footer.converts`), when the statement reads it: the cast makes texts of its own, which `maskNeed` was not measured with. An import refuses such a file, and a rehydrated one is compared with its manifest's hash, so only an archive whose manifest was changed too has one.
  - *`logpond read` takes from the rows whether a file holds whole lines only* (`wholeLinesOnly`), when its footer says so. The reader has no limit on a line and does not run a statement again, so on a false footer its estimate lacked the longest line (110 bytes in the review's test). It now reads the `message_at` column before it sizes the file. Charging every such file by its footer was not an option: a whole-line file has no `line_bytes`, so its buffer would be six times its largest message chunk. An honest file's need is unchanged.
  - *Offsets below 0 count as whole lines for the claim too* (the user's decision after a5d6c67). They were read as whole lines, but such a file was charged in full, so the 5KB hour was left out at the defaults; main at 3d9022e answers it (run once, contains and starts-with, INTEGER and BIGINT, 2,048 rows each). The claim now asks of every row group that it is all NULL or has a largest value below 0, so a group whose largest value is missing gives none. The check of each row (`wholeAtSQL`) and `wholeLinesOnly` go by the same rule on the stored value, before any cast; 0 is a split row.
- **What the review of 08da224 changed** (one blocking finding; the security review had none). *The statistics of `message_at` and `line_bytes` are those of the column a statement reads.* An import may have further columns, and one of them may repeat a name in another case or the same one. DuckDB gives the name to the first and renames the others, but since a5d6c67 the line limit was the largest value of every column of that name: a `line_bytes` without statistics and a `LINE_BYTES` of ones held each line to a byte, and searches left the hour out as damaged. The footer's query groups by the column's place in the file and `readFooter` takes the first of each name; the spelling alone does not tell two of the same case apart. Without statistics of that column there is no limit from `line_bytes`, and the chunks bound the line. `message_at` had needed every column of the name to say whole lines, which was safe, but a further column with offsets had a whole-line file charged in full. What the other names give, with a further column in either case or the same (`TestRawForeign394_ColumnsOfOneName`):

| Column | What is used | Main |
| --- | --- | --- |
| `line_bytes` | The first column's statistics, when every row group that can hold a value has a largest one | Not looked at |
| `message_at` | The first column's statistics | Not looked at |
| `message`, `rest` or `raw`, `attributes` | The chunks of the first column, all its leaves if it holds others | The chunks of all columns of the name added up |
| `service` and the other columns a facet counts | The bytes a row of the first column | Those of all columns of the name added up |
| `message` before `rest` (`restLast`), casts | The first column, by the names DuckDB gives | Not used; casts the same |
| `timestamp` | The row count of a row group, one for all its columns | The same |

- **What the last two checks of an import's footer changed.** *`line_bytes` gives a line limit only when its statistics cover the file.* With statistics in some row groups only, the limit was the largest of those, and a longer line in another row group had searches leave out an hour with nothing wrong in it. A row group known to be all NULL holds whole lines and counts as covered; otherwise the chunks bound the line (`TestRawForeign394_LineBytesOfSomeRowGroups`). `message_at` with statistics in some row groups gives neither whole lines nor where the split rows start, as before (`TestRawForeign394_OffsetsOfSomeRowGroups`). *A column is charged by the chunks of the one that is read.* An import with a large further `MESSAGE` was charged for both, so a `raw` filter, which reads the message here and not on main, left the hour out at the default limits. No statement reads a further column: with its values overwritten, a count, a histogram, a page with facets, an export and `logpond read` all give the hour's rows (`TestRawForeign394_SizesOfTheColumnThatIsRead`). Two nested columns of one name that follow each other are told apart by `parquet_schema` (`TestSealedNeed394_NestedColumnsOfOneName`). The charges of a file Logpond sealed are the same as before.
- **`logpond read` kept no thread count, and the PR read footers more often** (`TestReadLargeFooters` failed in 16 of 150 runs on main and 30 of 150 on the branch, on a laptop with 10 CPUs; the user had the old problem fixed here too). *The cause is Logpond's.* The reader sets two threads, but `SetMemoryLimit` on a connection without an expected event size runs `RESET threads`, so a file that raised the limit was read on a thread per CPU against a limit for two. DuckDB opens as many files ahead as it has threads (`TryOpenNextFile`) and holds each one's raw footer in a buffer under `memory_limit` while it reads it, and each thread has buffers of its own. Six files with 40MB footers failed 30 times out of 30 with 10 threads, 8 of 8 with 4, and 0 of 8 with one. `applyLimit` sets the threads again after each limit (`TestReadLargeFooters_KeepTheThreads`). The derived limits are as before: two threads' need and footers, 114MB for the 40MB footers of the test. Such a file is now read on two threads instead of all CPUs. *What is left is DuckDB's.* With two threads, five and six files with 40MB footers still failed in 9 of 60 runs, with 42MiB of 108MiB in use. The metadata cache counts each cached footer under `memory_limit` until it is evicted, and a thread that needs room and finds that another has just emptied the cache fails without looking at the usage again (`BufferPool::EvictObjectCacheEntries` in 1.5.6). With the cache off it was 0 of 60, and with one thread 0 of 16. It is left as it is. *The PR's own share* was two more reads of a new-format file's footer: the statistics of `message_at` and `line_bytes` are now in the one metadata query, and `logpond read` asks who wrote the file only where main does, for promoted number columns, and no longer for the server's range on `raw`. The server asks once a file, and keeps the answer with the footer.
- **Which column a leaf's statistics and sizes belong to is known by its place, not by its name** (the reviews of ffe442b and a014a32). The footer names a leaf by its path, which is only text: `attributes."a` holding `b"` reads as `attributes."a, b"`, and a leaf can also read as the name DuckDB makes up for the second of two columns that differ in case (`attributes."a, b".x_1`). A filter on such a field skipped an hour of matching rows without a warning; on main too in the second case, and for `attributes.X`, `attributes.x` and `attributes.x_1`. Rules about names each left another case open. DuckDB 1.5.6 goes by position: `ParquetReader::ParseSchemaRecursive` takes the schema's top-level elements in order and renames the later ones of a name in place, `BindOptions` puts `filename` and a hive folder's columns after them, as `BindSchema` does `file_row_number`, and a column's data is found by the count of leaves before it, which is the `column_id` of `parquet_metadata`. `leafColumns` does the same, so each column has its own statistics and sizes, and a column that holds others has no statistics (`TestLeafColumns394_DuckDBsOrder`). It replaces `firstLeaves` and the rules about names. *A file is plain* when each column is one leaf, a value or a list of them, and has the column's name. Its leaves are its columns, and nothing more is read: any file Logpond sealed is one, whose `body_cuts` is a list (`TestLeafColumns394_PlainFilesNeedNoSchema`). Only for another one does it read `parquet_schema`. If that doesn't fit the columns, no statistics are used. `logpond read` goes through the same code. `TestRuleRandom394` makes files of such columns and checks every filter with file skipping on and off.

Every combination of where a version 2 file comes from, the type of `message_at` and its statistics. The rows on a wrong "all NULL" are those since DuckDB 2.0.1 (#453), which does not read a column chunk whose statistics say that every value is NULL. With 1.5.6 the values were read, so the claim was noticed and the rows were complete; the entries above on a refuted footer describe that, and still hold for a footer that wrongly says "below 0". "Small" is `rest` alone (38MB for 2,048 whole lines of 5KB), "full" is `message`, `rest` and the line's buffer (143MB for the same lines without statistics, where no `line_bytes` bounds the buffer). The import check reads no lines and sizes nothing.

| Origin | `message_at` | Statistics | Rows of a `raw` filter | Charged | Test |
| --- | --- | --- | --- | --- | --- |
| Sealed here | INTEGER, the only type Logpond writes | Right | Complete | Small for whole lines, or when the start of every line decides; full otherwise | `TestRawReview394_NeedCountsWhatTheConditionsRead` |
| Sealed here | INTEGER | Wrong | Not checked: Logpond wrote the footer itself | As the footer says | None |
| Rehydrated | INTEGER, since it was sealed by Logpond | Right | Complete | Small for whole lines, full otherwise | `TestRawForeign394_WholeLineHoursAtTheDefaultLimits` |
| Rehydrated or imported | INTEGER | Wrong: below 0 over split rows | Complete, the first statement runs twice | Small, then full | `TestRawForeign394_FooterOnDiskThatSaysWholeLines` |
| Rehydrated or imported | INTEGER | Wrong: all NULL over split rows | As if the offsets were NULL: split rows are searched without their message, with no warning (#453) | Small | `TestRawForeign394_FooterOnDiskThatSaysWholeLines` |
| Imported | Any of the 8 integer types | Right, whole lines | Complete | Small | `TestRawForeign394_WholeLinesOfEveryOffsetType` |
| Imported | INTEGER or BIGINT, below 0, alone or mixed with NULL | Right, whole lines | Complete | Small | `TestRawForeign394_OffsetsBelowZero`, `TestRawForeign394_WholeLinesOfEveryOffsetType` |
| Imported | INTEGER or BIGINT, split rows, offset 0 included | Wrong: below 0 | Complete, the first statement runs twice | Small, then full | `TestRawForeign394_OffsetsBelowZero` |
| Imported | INTEGER or BIGINT, below 0 | The largest value missing in a row group | Complete when it fits | Full | `TestRawForeign394_OffsetsBelowZero` |
| Imported | BIGINT or UINTEGER, a value over int32, read as whole lines | Right | Complete when it fits | Full | `TestRawForeign394_OffsetsBelowZero` |
| Imported | Any of the 8 integer types | Right, split rows | Complete | Full | `TestRawForeign394_OffsetTypes` |
| Imported | Any of the 8 integer types | Wrong: all NULL over split rows | As if the offsets were NULL, with no warning (#453) | Small | `TestRawForeign394_OffsetTypes` |
| Imported | No type, so always NULL | None, as pyarrow writes it | Complete | Small | `TestRawForeign394_WholeLinesOfEveryOffsetType` |
| Imported | BIGINT, whole lines | None | Complete when it fits; the 5KB hour is left out at the defaults | Full, since nothing says that no row is split | `TestRawForeign394_WholeLinesOfEveryOffsetType` |
| Imported, names in another case | BIGINT, whole lines | Right | Complete | Small | `TestRawForeign394_WholeLinesOfEveryOffsetType` |
| Stored, another column cast or missing | INTEGER | Right, whole lines, or wrong: below 0 | Complete | Small, and then full if wrong | Both of the above |
| Stored, `rest` cast | INTEGER, whole lines | Right | Complete | `rest` by the older estimate (55MB) | The same, and `TestMaskNeed_CastColumns` |
| Any but sealed here | Text, or missing | Any | None: an import refuses the file, and a search skips the segment and names it | Nothing | `TestWrongColumns_Version2` |
| `logpond read` | Any of the 8 integer types | Right | Complete | Every body column, and the longest line if a row is split | `TestSealedNeed394_FalseOffsetStatistics` |
| `logpond read` | INTEGER or BIGINT | Wrong for `message_at`: below 0 | Complete | The same | `TestSealedNeed394_FalseOffsetStatistics` |
| `logpond read` | Any of the 8 integer types | Wrong for `line_bytes`: all NULL | Complete | The same, the line bounded by the chunks | `TestSealedNeed394_FalseOffsetStatistics` |
| `logpond read` | Any of the 8 integer types | Wrong for `message_at`: all NULL | Split rows come without their message (#453) | Every body column and no line | `TestSealedNeed394_FalseOffsetStatistics` |
| `logpond read` | No type | None | Whole lines, not run | Every body column and no line | `TestSealedNeed394_FalseOffsetStatistics` (the estimate) |

What stays as it is: a whole-line import without statistics for a `message_at` that has a type is charged in full, so a large one can be left out at the defaults where main answers it, which the user accepted on 2026-12-31; one whose statistics wrongly give it offsets is charged in full too; and `line_bytes` statistics that are too small leave the hour out with a warning (`TestRawMask394_FalseFooter`), while `logpond read` gives the rows and estimates the line too small.

The read gate on DuckDB 1.5.6 (#449), main 3d9022e against the branch, on bench-a (s-2vcpu-4gb), on the branch's own directory and on main's (version 1 sealed files and an active file from before the upgrade). Limits and sealed read pool are what a server derives at 1,000 events a second (open 128MB, sealed reads 109MB at 1KB and 361MB at 4KB). Two lists, order rotated, no failed run: every action in 4 rounds of 2 timed passes (8 passes), and the page actions again in 9 rounds of 7 timed passes (63 passes), where main's directory was read by the branch without the slice change, which changes seals only. Median ms. The gate was first run on DuckDB 1.4.1 before #449; those numbers are superseded by these and are not kept.

300,000 events of 1KB:

| Action | Main | Branch | | Branch on main's directory | | Main, 63 passes | Branch | Main's directory |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| page ui | 104.8 | 118.5 | +13.0% | 116.0 | +10.7% | 111.9 | -0.9% | +0.2% |
| page api | 118.5 | 120.3 | +1.5% | 128.9 | +8.8% | 122.4 | -3.2% | -1.3% |
| page full | 122.8 | 123.1 | +0.2% | 125.0 | +1.8% | 122.1 | -2.9% | +1.0% |
| page term | 1,762 | 1,053 | -40.2% | 1,788 | +1.5% | | | |
| page attr | 284.1 | 289.3 | +1.9% | 286.4 | +0.8% | 277.1 | -3.6% | -1.4% |
| count term | 3,470 | 2,036 | -41.3% | 3,138 | -9.6% | | | |
| count attr | 93.7 | 105.0 | +12.1% | 100.1 | +6.9% | 101.3 | -4.7% | -3.2% |
| histogram term | 1,740 | 1,044 | -40.0% | 1,783 | +2.5% | | | |
| facets term | 1,919 | 1,257 | -34.5% | 1,972 | +2.8% | | | |
| event fetch (300 events) | 3,543 | 3,171 | -10.5% | 3,585 | +1.2% | | | |
| export term | 5,219 | 2,260 | -56.7% | 5,289 | +1.3% | | | |
| export all | 460.7 | 387.5 | -15.9% | 504.0 | +9.4% | 485.0 | -25.7% | -0.2% |
| raw contains | 2,836 | 4,162 | +46.8% | 2,758 | -2.7% | | | |
| raw eq | 2,515 | 2,743 | +9.1% | 2,582 | +2.7% | | | |
| raw starts | 1,352 | 906.1 | -33.0% | 1,362 | +0.8% | | | |
| raw gte, value shorter than the line's start | 106.5 | 845.1 | +693.6% | 120.5 | +13.1% | | | |
| raw gte that rebuilds every line | 113.3 | 2,168 | +1813.5% | 121.7 | +7.4% | | | |
| raw contains `"level":"info"` | 220.1 | 548.3 | +149.1% | 248.7 | +13.0% | | | |
| UI page with raw contains | 2,171 | 2,390 | +10.1% | 2,184 | +0.6% | | | |
| x8 page ui | 914.0 | 930.8 | +1.8% | 881.3 | -3.6% | 868.0 | +0.9% | +0.9% |
| x8 page term | 13,415 | 8,282 | -38.3% | 13,551 | +1.0% | | | |
| x8 raw contains | 22,097 | 33,493 | +51.6% | 22,466 | +1.7% | | | |
| x8 raw eq | 18,887 | 21,376 | +13.2% | 21,269 | +12.6% | | | |
| open raw contains | 23.2 | 37.3 | +60.7% | 32.1 | +38.2% | | | |
| open page | 14.3 | 14.1 | -0.9% | 14.6 | +2.6% | 16.4 | -7.9% | +1.2% |
| open page api | 15.3 | 14.6 | -5.0% | 18.2 | +18.5% | 15.2 | -6.4% | +2.6% |
| open count term | 26.3 | 18.8 | -28.5% | 28.1 | +7.0% | 24.3 | -27.0% | +3.1% |

100,000 events of 4KB:

| Action | Main | Branch | | Branch on main's directory | | Main, 63 passes | Branch | Main's directory |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| page ui | 100.4 | 101.1 | +0.8% | 103.3 | +3.0% | 96.3 | +4.6% | +1.5% |
| page api | 123.7 | 98.8 | -20.1% | 133.8 | +8.1% | 123.2 | -15.2% | +9.8% |
| page full | 123.0 | 101.0 | -17.9% | 132.5 | +7.7% | 126.3 | -18.2% | +4.0% |
| page term | 1,995 | 1,053 | -47.2% | 2,199 | +10.2% | | | |
| page attr | 158.6 | 157.7 | -0.6% | 158.2 | -0.2% | 149.7 | +5.5% | +2.4% |
| count term | 3,865 | 2,077 | -46.3% | 3,797 | -1.7% | | | |
| count attr | 94.7 | 99.9 | +5.4% | 89.8 | -5.2% | 91.5 | +3.6% | +1.9% |
| histogram term | 2,185 | 1,095 | -49.9% | 2,056 | -5.9% | | | |
| facets term | 2,309 | 1,264 | -45.3% | 2,063 | -10.6% | | | |
| event fetch (300 events) | 6,074 | 4,024 | -33.7% | 5,890 | -3.0% | | | |
| export term | 4,190 | 2,298 | -45.2% | 4,224 | +0.8% | | | |
| export all | 1,142 | 767.5 | -32.8% | 1,126 | -1.4% | 1,064 | -25.7% | +1.0% |
| raw contains | 3,180 | 4,968 | +56.2% | 3,410 | +7.2% | | | |
| raw eq | 2,968 | 3,284 | +10.7% | 2,815 | -5.2% | | | |
| raw starts | 1,809 | 1,007 | -44.3% | 1,805 | -0.2% | | | |
| raw gte, value shorter than the line's start | 272.4 | 964.2 | +254.0% | 279.3 | +2.5% | | | |
| raw gte that rebuilds every line | 264.4 | 2,605 | +885.4% | 265.3 | +0.3% | | | |
| raw contains `"level":"info"` | 647.0 | 1,582 | +144.6% | 612.4 | -5.3% | | | |
| UI page with raw contains | 2,497 | 2,696 | +8.0% | 2,681 | +7.4% | | | |
| x8 page ui | 653.0 | 659.3 | +1.0% | 663.2 | +1.6% | 659.3 | +4.0% | +1.5% |
| x8 page term | 16,365 | 8,973 | -45.2% | 16,996 | +3.9% | | | |
| x8 raw contains | 14,109 | 21,143 | +49.9% | 13,972 | -1.0% | | | |
| x8 raw eq | 12,511 | 14,510 | +16.0% | 12,227 | -2.3% | | | |
| open raw contains | 23.8 | 37.0 | +55.9% | 34.2 | +44.0% | | | |
| open page | 11.7 | 12.4 | +5.7% | 11.6 | -0.9% | 10.3 | +16.9% | +8.7% |
| open page api | 14.5 | 14.3 | -1.0% | 14.0 | -3.0% | 12.9 | +6.1% | +3.5% |
| open count term | 28.1 | 16.6 | -40.9% | 26.2 | -6.8% | 24.8 | -34.1% | +4.3% |

Where the two lists disagree, the 63 passes are the better figure. For the UI page at 1KB (+13.0% in 8 passes, -0.9% in 63) the rounds overlap in both lists: main's four rounds are 96.7 to 124.1ms and the branch's 106.0 to 120.4ms. For the attribute count at 1KB (+12.1% against -4.7%) the four rounds of the short list do not overlap (main 89.5 to 96.2ms, the branch 96.2 to 114.6ms) while the nine of the long list do (85.4 to 107.8ms and 92.1 to 108.6ms); that difference between the lists is unexplained.

The branch reads main's own 4KB sealed files a few percent slower as an API or a full page (+8.1% and +7.7% in 8 passes, +9.8% and +4.0% in 63), and this is unexplained: the statement and its memory need are main's for a version 1 file, and a CPU profile of 60 passes of each (main 121.8 and 116.4ms, the branch 125.2 and 121.1ms for the API page) has the same shape on both. It concerns hours sealed before the upgrade.

Each of the three read path changes on its own, 4KB, 63 passes, against main: with none, a UI page is +32.0%, a page with an attribute filter +23.9%, 8 UI pages at once +13.5%, the open page +20.4% and the open page of a file from before the upgrade +30.2%. With the function registered only for `raw` filters: +26.3%, +20.4%, and the open page +16.4% and +27.1%. With a page's rows read from the file's own table as well: +29.9%, +20.3%, +15.2% and +8.7%. With slices sized by the whole line as well (the branch): +4.6%, +5.5%, 8 at once +4.0%, and the open page +16.9%. The sealed file of the 4KB set has 34 row groups on main, 26 without the slice change and 34 with it; the 1KB set's has 85, 45 and 89.

The user decided on 2026-12-27, from these figures:

- **Slow `raw` filters are accepted.** `raw` contains takes about 1.5 times as long (1KB: 2,836 to 4,162ms; 4KB: 3,180 to 4,968ms), a range 3.5 to 7.9 times, a range that rebuilds every line 9.9 to 19.1 times (1KB: 113.3 to 2,168ms), and a contains value with a quote that is in most lines 2.4 to 2.5 times. `raw` starts-with is 33.0 to 44.3% faster and a search with a term 40.2 to 47.2% faster. `docs/search-syntax.md` says which filters are slow.
- **The open page is accepted**, with no further work on the open statement: on a new file of 4KB events it takes 1.7ms longer (10.3 to 12.0ms, 63 passes; 11.7 to 12.4ms in 8), at 1KB it is not slower, and on a file that was open during the upgrade it takes about 0.9ms longer at 4KB (10.3 to 11.2ms) until that hour seals.
- **Merge, hold releases.** This PR merges when its reviews and CI are clean, and no release is made until #395 is done or the user decides otherwise.

The same filters on full hours (a sealed hour of 3.6M events of 1KB, one of 900,000 events of 4KB, and a 1KB hour in which one message in ten holds colour codes; derived limits, each action in a process of its own, 3 timed passes, no failed run). The gate's sets are a twelfth of an hour, and these showed what they could not: main answers a count with a range on `raw` from the row groups' statistics in a time that does not grow with the hour, so the ratio does. Two rounds each, ms, main, the branch before the range on `rest`, and the branch:

| Action | 1KB main | before | branch | 4KB main | before | branch | Mixed 1KB main | before | branch |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| count, `raw` gte, short value | 149, 166 | 8,525, 7,759 | 109, 126 | 222, 198 | 6,957, 5,963 | 71, 57 | 154, 150 | 7,746, 7,998 | 124, 116 |
| UI page, `raw` gte, short value | 23,086, 22,459 | 11,921, 11,652 | 8,111, 7,526 | 18,024, 17,070 | 8,421, 7,926 | 4,368, 4,247 | 24,276, 25,999 | 12,311, 12,157 | 8,006, 8,668 |
| count, `raw` gte that rebuilds every line | 160, 185 | 28,693, 21,846 | 21,560, 24,276 | 224, 271 | 18,501, 17,766 | 18,073, 18,149 | 134, 143 | 21,077, 22,993 | 20,079, 23,393 |
| UI page, unfiltered | 709, 655 | 745, 775 | 738, 736 | 252, 224 | 199, 243 | 270, 221 | 700, 682 | 667, 673 | 700, 680 |
| count with a term | 10,656, 10,361 | 6,323, 5,855 | 6,525, 5,508 | 32,828, 35,382 | 16,448, 16,341 | 16,066, 16,018 | 10,040, 11,207 | 6,462, 6,020 | 5,205, 6,303 |
| count, `raw` contains | 9,499, 8,745 | 14,989, 12,723 | 14,671, 12,866 | 27,685, 29,358 | 42,056, 43,046 | 41,348, 44,534 | 9,314, 9,046 | 12,730, 13,501 | 14,420, 13,800 |
| count, `raw` starts with | 14,432, 14,065 | 9,336, 8,984 | 10,997, 8,614 | 12,587, 13,631 | 7,366, 8,102 | 7,733, 7,874 | 15,332, 15,270 | 8,761, 9,620 | 8,507, 8,877 |
| count, `raw` gte, open hour | 208, 198 | 214, 198 | 211, 206 | 694, 710 | 655, 878 | 744, 743 | 223, 202 | 211, 230 | 211, 247 |

On the open hour of the same sets (a tenth of the sealed hour's events), counts with a filter on `raw`, two rounds, against main: at 4KB contains 1.78 times (1,883 and 1,677ms to 3,595 and 2,731ms), eq 1.26 times (1,642 and 1,741ms to 2,413 and 1,846ms) and a range with a short value 1.54 times (517 and 488ms to 891 and 661ms); at 1KB contains 1.58 times, eq 1.02 and the range 1.09. The open hour has no footer, so its ranges keep the row by row form.

The first page of the open hour of the 4KB set takes 27.1ms against main's 22.9ms (second fastest of 20 passes, median of 5 runs each), and 27.7ms against 24.4ms as the median of 60 passes. The time is in the first of the page's two statements, the one that picks the 51 newest rows' keys from both of the hour's files: run in turn 60 times, in two runs, it takes 20.0 and 20.5ms where main takes 17.2 and 18.5ms, and the row fetch 6.2 and 6.8ms against 5.4 and 6.2ms. The plans are the same on both sides, and the branch reading main's own files is 0.6 to 2.3ms slower than main (both statements in turn 24.9 and 26.1ms against 22.9 and 25.5ms, the page 26.7ms against 24.4ms) where on its own files it is 2.1 to 3.5ms slower. Of that, planning the statement takes 0.3ms longer on the branch's files and 0.6ms longer on a file from before the upgrade (3.5ms to 3.8 and 4.1ms). The rest of the difference between the two sets is, as far as the row counts show, where the rows sit; this is inferred and was not tested by changing the placement. A file is written until its checkpoint is due, by bytes, so the branch's smaller rows fall into the two files in other runs: in main's set the first file ends at 12:58:39 and in the branch's at 12:53:19, and DuckDB reads 10,000 rows of the second file before its top-N filter stops the scan where it reads 2,000 on main (58,000 rows against 50,000 in all). The 1KB set shows the same: 210,848 rows read against 192,000, and the statement takes 18.8 and 21.0ms in turn against 17.3 and 17.6ms, which the faster row fetch (6.3 and 6.9ms against 10.3 and 10.6ms) makes up for. The 4.2ms on a 1KB file from before the upgrade showed as 0.5 to 2.6ms (the page 29.8ms against 29.3ms, both statements in turn 30.2 and 29.7ms against 27.6 and 28.5ms). The statement itself costs more than its parts on both sides: each file alone answers in 2.6 to 6.4ms and both together in 17.5 to 20.5ms. Nothing was changed for this, and the part on main's own files beyond planning is unexplained. The user accepted on 2026-12-28 that the first page of the open hour stays about 2 to 4ms slower at 4KB on a full hour ("Accept and push").

A page of one event with one facet on the open hour of the same sets, `raw` contains, after the fixes for the reviews of cc9666b, against main (each figure the median of 3 passes; main three rounds, the branch two, main's rounds 30 to 40 minutes earlier):

| events | rows that match | main, ms | branch, ms |
|---|---|---|---|
| 1KB | every row, a value with a quote | 1,938, 2,058, 2,100 | 1,103, 1,351 |
| 1KB | every row, a plain value | 2,469, 2,366, 2,191 | 1,146, 1,198 |
| 1KB | about 1% | 1,628, 1,785, 1,698 | 1,584, 1,593 |
| 1KB | none | 1,015, 1,220, 1,068 | 1,458, 1,398 |
| 4KB | every row, a value with a quote | 1,633, 1,693, 1,648 | 1,270, 1,410 |
| 4KB | every row, a plain value | 2,108, 2,149, 1,917 | 1,436, 1,509 |
| 4KB | about 1% | 3,209, 3,112, 3,013 | 3,053, 3,147 |
| 4KB | none | 2,454, 2,069, 1,858 | 2,681, 2,267 |

The process peaked at 171 to 192MB, and at 180 to 217MB on main. cc9666b's clause form took 2,715ms at 1KB and 1,896ms at 4KB where every row matches a value with a quote (one round), and 689d1ab 9,057 and 6,509ms. Calling the function once a row (`openForm`) brought the 1KB row to 2,144 and 1,989ms and left the 4KB row at 2,111 and 2,327ms: what costs is building each line, not the number of calls. The values of the "every row" rows are a JSON key in the rest of the line, which `MatchParts` answers without a line. With no match every line of the hour is built and searched once, where main searches the stored line inside DuckDB, so those two rows stay over main (about 360ms at 1KB and 400ms at 4KB, the 4KB rounds overlapping); it is the cost of `raw` contains on the open hour that the counts above show. The user accepted the two rows on 2026-12-30 (+34% at 1KB and about +20% at 4KB), with no more work on them.

On a rehydrated hour, where `eq` and `in` on `raw` compare every line since the lengths are not trusted, against main on the same hour marked rehydrated (one round, ms): at 1KB a count with `eq` 35,355 against main's 36,427 and with `in` 33,838 against 34,595, a UI page 17,868 against 18,135 and 17,115 against 17,790; at 4KB a count 25,784 against 28,090 and 25,183 against 32,667, a UI page 13,639 against 15,870 and 14,472 against 15,909. Main reads the stored line of every row for these too.

A free-text search for a word after the fixes, against cc9666b, 7 passes a run: on the 4KB hour a UI page averaged 9,976ms over nine runs where cc9666b averaged 9,910ms (+0.7%; main 18,142 to 20,483ms), and a count 18,288ms over three where cc9666b took 18,194ms (+0.5%; main 33,376ms). The side that ran second in a pair was about 3% slower whichever it was, so single pairs differ by up to 5% either way. On the 1KB hour a UI page took 12,125ms against 12,340ms and a count 6,416ms against 6,774ms (one round; main 22,049 and 11,713ms).

The rows the fixes touch on the full sealed hours, measured in turn with main and cc9666b in the same hour of the day, three rounds, mean in ms (main, cc9666b, the branch): a `raw` contains count at 1KB 10,379, 10,455 and 10,092, and at 4KB 32,959, 30,003 and 29,540; a starts-with count at 1KB 18,608, 3,528 and 3,674; an `eq` count at 1KB 38,223, 37,110 and 34,979 and an `in` count 34,191, 33,794 and 33,577; a contains UI page at 1KB 63,965, 19,382 and 19,353; a starts-with UI page at 4KB 42,063, 1,187 and 1,134; a between count with a short value at 1KB 160, 125 and 138, and 123 against 120 for cc9666b and the branch in six more pairs. Runs hours apart differ by more than the sides do: a first round of the branch alone, against figures of main and cc9666b from hours before, had these eight rows 8 to 21% slower, and none of it held when the sides ran in turn.

Mixed hours with different messages (every other line stored whole; sealed with the limits for their event size and read with the defaults for 1KB events, a sealed-reads pool of 109MB; one round). A count with `raw` contains is answered at 1KB, 4KB, 6KB and 7KB and left out as too large at 8KB (a need of 113MB), where main answers it; at 16KB and 32KB both leave it out. cc9666b leaves the 8KB hour out with the same need. A page of 50 with the same filter is answered at 1KB, 4KB and 6KB and left out at 7KB (131MB) and 8KB; main leaves it out from 6KB on (135MB, 168MB and 185MB). An 8KB hour with no whole lines is answered as a count and as a page, where main leaves the page out. A starts-with is answered at 8KB and 16KB, and main leaves the 16KB one out. With the limits for 4KB or 8KB events the 8KB mixed hour is answered (the count in 1,363ms, an AND of ten `raw` conditions in 1,205 to 1,239ms, 8 of those at once with none failed at a peak of 207MB), and the process peaked at 138MB for one count, about 65MB above idle, where the estimate charges 113MB. The user decided on 2026-12-30 that this was pushed as it was and that the estimate for such hours is lowered in this PR before it merges; these figures are of c766132, and the next paragraph has the ones since. The mixed hours measured before this (m1, m4, m8x) repeat one message and are answered at the defaults at every size up to 8KB.

With the measured charge (`maskNeed`), on bench-a, each run in a container of its own, defaults for 1KB events unless a pool is named, one round. The smallest pool that lets a `raw` contains count in (the charge and the footer), and what the process took over idle for one such count in a pool of exactly that: mixed 4KB 61.7MB and 56MiB (200 conditions 78.4MB and 65MiB), mixed 6KB 73.2MB and 62MiB, mixed 7KB 105.6MB and 63MiB, mixed 8KB 107.6MB and 74MiB (the UI page 77MiB, 200 conditions 88MiB), mixed 16KB 207.9MB and 124MiB, mixed 8KB that does not compress 111.8MB and 79MiB, 16KB of those 220.5MB and 131MiB, 8KB whole lines 78.4MB and 57MiB (the UI page 101.4MB), 4MB messages 417.9MB and 251MiB. No statement that was let in ran out of memory, in these or in any run below, and none took more than its charge. So at the defaults the mixed 8KB hour is answered as a count and as a UI page (1,357 and 1,446ms rehydrated), and 8 of either at once in the default pool all were, at a peak of 144 to 145MiB; 8 at once in 8 times the charge peaked 363 to 425MiB over idle with none failed, and 8 at once at the defaults beside open-hour counts (374 and 404 of them) had none failed at 197 to 198MiB. No container was killed.

What is still left out at the defaults: the mixed 16KB hour, and the mixed 8KB hour whose messages do not compress (a need of 111.2MB against the pool's 109MB). Main answers that last hour's counts (contains in 1,304ms, a long range in 285ms), so this is a regression that remains, which the user accepted on 2026-12-31 ("Accept and document"); a starts-with count on it is answered (295ms against 1,013ms). The same events all split or all whole are answered as counts by both, and as a contains page only by the branch. Main leaves out every UI page on the three hours (a need of 185MB), and the branch leaves out the pages that fetch rows on the split and the whole hour (117MB) and every page on the mixed one.

What could move the need of the mixed 8KB hour, which has 1.4MB to spare in the default pool. More rows do not: an hour of 100,000 such events has the same charge (107.6MB), one count in a pool of it took 77MiB over idle, and 8 at once at the defaults had none failed. Nor does a seal made with the limits for 1KB events (the same charge, 75MiB). A term beside the `raw` filter takes the statement out of the rule: it is charged 113.9MB by the older estimate, ran in a pool of that at 78MiB over idle, and is left out at the defaults as on main. A facet, an export and an API page on the hour are charged 144.2MB (main 185 to 186MB), are left out at the defaults on both sides, and took 77 to 78MiB over idle in a pool of their charge; at 4KB they are charged 80.5 to 81.5MB and took 55 to 58MiB. One count in three times its charge, where the grant's arithmetic gives it two threads on the droplet's two CPUs, peaked 1MiB over the count on one thread at 4KB and at 8KB; the bench did not log the thread count. Not measured: a histogram in a pool of exactly its charge (the bench could not tell a histogram of a left-out hour from an answered one; at the defaults it is answered, in 1,250ms against main's 1,344ms), promoted attributes beside the `raw` filter (any other leaf keeps the older estimate), and a file that stores `rest` before `message` (charged its largest compressed page; none was built).

Rehydrated hours of 1KB, 4KB and 8KB events (split, whole and mixed) at the defaults: every count and UI page main answers the branch answers with the same rows, and it answers the nine 8KB UI pages main leaves out (a need of 160MB). Slower than main there, in one round: the count with a long range, which reads every line (82 to 350ms on main, 404 to 1,518ms), the UI page with it at 1KB mixed (382 to 807ms) and at 4KB mixed (1,837 to 2,958ms), and the mixed 4KB contains count (3,025 to 3,480ms). On sealed hours a contains count was 6% slower on the 8KB hour sealed with 1KB limits (1,332 to 1,409ms) and 9% on the 100,000-row hour (5,853 to 6,388ms), one round each. The user accepted on 2026-12-31 the two contains counts that were slower (the rehydrated mixed 4KB hour and the 100,000-row hour) as measured once, without another round.

Lines of 33MB on the open hour (a message of 5.5MB of control characters, each six bytes in the line; limits derived for 1KB events, so `memory_limits.duckdb` is 128MB; 2GB container). Main has no figure: at these limits it could not store 8 such lines in one batch (`failed to pin block of size 31.4 MiB`), and stored one at a time it could not seal the hour. On the branch no run was killed. With a value that is in no line, so that every line is built: on 4 open rows, 8, 24 and 48 counts at once were all answered at a peak of 343 to 346MB and facet requests at 344 to 348MB (one count alone 390ms at 172MB); on 16 open rows every one of 8, 24 and 48 failed with the open hour's out of memory error at a peak of 249 to 295MB, and one alone was answered in 2.0s at 283MB. The runs never reached `lineBudget`'s limit: without it, 8 and 48 at once on the 4 rows peaked at 343 to 347MB too, since on 2 CPUs the statements hold three or four such buffers at one time. Only `TestMaskFunction_LineBudget` shows the bound. What it does not bound is the page itself: 48 requests at once that each return one such event peaked at 1,002MB (with 41 of them failing in DuckDB), where the same requests with a value that matches nothing peaked at 291MB. A page holds the lines it returns in Go, as on main. The user decided on 2026-12-30 that this PR does not change it: it is documented as not covered, and a limit on returned pages is #454. The page in that run was read whole (`FormFull`, the form of an export, `logpond read` and a request with no display limit): Go then holds the message, the rest and the rebuilt line of each returned event. An API page with a display limit selects `left(message, n)` and `left(rest, n)`, and a UI page the start of the message and no line, so Go holds only those first characters; DuckDB still reads the stored values to cut them. Neither was run on these lines.

The UI page with `raw` starts-with on the 1KB hour with colour codes (28.5 to 31.5s against main's 16.9 to 20.9s) is one sealed statement that runs out of DuckDB memory on two threads under its grant (73MB) after 9.3s and is run again on one thread with the whole pool (22.1s). Main's statement fits its grant on that hour. On the hour without colour codes it is the other way round: main's runs out after 11.3s and takes 36.6s on one thread (47.9s in all), and the branch's fits (14.3s). The page that rebuilds every line on the mixed hour runs out on both sides (main 4.6s and 24.3s, the branch 26.4s and 60.2s). So the difference is which side of its grant the first try lands on, not the filter on `rest`; the statement's memory need is underestimated on both sides, and that was not changed here.

The user decided on 2026-12-28, from the first round (a count with a short value at 29 to 55 times main, 8 to 9 seconds), "Fix short values first": see the range on `rest` above. With it that count takes 0.3 to 0.8 times main's time and the page a quarter to a third. The range that rebuilds every line stays at 18 to 24 seconds for a count over an hour, where main takes 0.2; the user was told.

The storage gates on DuckDB 1.5.6, main 3d9022e against the branch, on bench-a, no failed run. `internal/measure143` stored and sealed an hour of 3.6M events of 1KB (2 rounds, means) and of 900,000 events of 4KB (1 round), with the limits a server derives for the event size, as the branch stores them and with every line forced whole:

| | 1KB main | 1KB branch | 1KB whole lines | 4KB main | 4KB branch | 4KB whole lines |
| --- | --- | --- | --- | --- | --- | --- |
| WAL bytes per event byte | 1.9399 | 1.1059 | 1.9682 (+1.5%) | 1.9850 | 1.0265 | 1.9921 (+0.4%) |
| Active file | 5,337MB | 2,766MB | 5,349MB | 6,575MB | 2,893MB | 6,556MB |
| Parquet | 2,725MB | 1,380MB | 2,726MB | 2,973MB | 1,490MB | 2,974MB |
| Insert CPU | 199.0s | 161.9s | 209.2s (+5.1%) | 119.4s | 85.9s | 124.1s (+3.9%) |
| Seal duration | 217.4s | 140.9s | 230.5s (+6.0%) | 219.8s | 126.0s | 234.0s (+6.5%) |
| Seal CPU | 213.3s | 137.4s | 225.6s (+5.7%) | 212.9s | 124.0s | 226.6s (+6.4%) |
| Peak RSS | 226MiB | 208MiB | 225MiB | 243MiB | 216MiB | 247MiB |

The CPU of the ingest handler plus `InsertBatch` for an event, 6 rounds with the order alternated, median of the rounds in microseconds: at 480B 117.9 on main and 120.8 on the branch (+2.5%; the rounds are +1.7%, +3.3%, +4.9%, +1.0%, -0.8% and +2.3%), at 1KB 171.6 and 152.9 (-10.9%), at 4KB 405.6 and 357.1 (-12.0%).

What sizing a seal's slices by the whole line costs the seal, from three more runs of the branch without the three read path changes and two more of the branch: at 1KB the seal takes 134.1 and 134.5s without them and 131.5, 141.6 and 150.2s with them, in 510 and 725 row groups; at 4KB 116.0s without and 126.0 and 131.5s with, in 329 and 369 row groups. So the smaller slices cost the 4KB seal about 11% and the 1KB seal about 5%, inside the spread of its rounds. Against main the branch's seal takes 35% less time at 1KB (217.4 to 141.1s over its three runs) and 41% less at 4KB (219.8 to 128.8s over its two). The Parquet, the seal's spill and the peak RSS are the same with and without.

The user accepted on 2026-12-28 that sealed pages at 4KB stay near the 5% limit (a UI page +4.6% and a page with an attribute filter +5.5% in 63 passes), with all three read path changes shipped.

Two gates were missed, and the user accepted both on 2026-12-28:

- **CPU at 480B is 2.5% above main**, where the gate was "not above main": about 3 microseconds an event. A split row has 13 columns to append where main's has 8, and at 480B the bytes saved do not pay for them. At 1KB and 4KB the CPU is 11 to 12% lower.
- **An event that cannot be split costs more than on main.** With every line stored whole, the WAL is 1.5% larger at 1KB and 0.4% at 4KB (the limit was 1%), the seal takes about 6% longer (at 1KB 225.0 and 236.0s against main's 214.5 and 220.2s), and the insert takes 4 to 5% more CPU. The files are the same size as main's.

- **No UI change.** The API, the tail's frames and the event detail show the rebuilt line as before.
