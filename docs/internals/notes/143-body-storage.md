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
- **2.** Rehydrated and imported segments of both schema versions sit side by side, and `logpond read` reads both. A Logpond from before the change refuses version 2 files, so a downgrade cannot read segments sealed after the change.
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
- **A filter on `raw` matches the line as sent** (the security review of b693d46, and the user's decision). PR 1 had the leaf read `rest`, on the plan's view that only the filter tree could express it; the search bar accepts `raw:...` too, so `raw:*panic*` would have stopped finding a message and `-raw:*panic*` started to. `Layout.lineSQL` rebuilds a split row's line in SQL and `lineLeaf` compiles every operator against it, with the two shortcuts PRD §7.3.4 describes; the tail's matcher compares `RawLine()`. `TestRawLeaf394_MatchesTheLineAsSent` holds the open segment, the sealed version 2 file and the same file as version 1 to the matcher's answer for about 1,400 filters. For #395: a row with a body outside the segment has only a preview of its message in the Parquet, so this leaf will need the whole line from the bodies file for every such row it cannot answer from the preview, the cost §6.2 gives a free-text term over bodies; `eq` still answers most rows from `line_bytes` alone.
- **No UI change.** The API, the tail's frames and the event detail show the rebuilt line as before.
