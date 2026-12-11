# Release notes

## Unreleased — v1.0.0-rc1

First release candidate. The 16-phase implementation plan has landed in tree; the v1.0.0 tag is gated on the external soak / archive-matrix / UI-usability passes per Phase 16's definition of done.

### What's in

- Single Go binary that ingests NDJSON over HTTP, segments to DuckDB, seals to Parquet + zstd-3, and queries across active and sealed segments with a Datadog-style search bar.
- Server-rendered HTMX + Alpine + Open Props UI under ~60KB gzipped; light/dark theme with OS-preference autodetect.
- Pluggable archive backend (S3 / R2 / MinIO / operator script) with retention → archive → rehydrate end-to-end.
- WebSocket live tail with slow-client + connection-cap handling.
- Catalog, retention, archive jobs durable in SQLite; restart-safe.
- Prometheus `/metrics` and `/healthz`; memory watchdog sheds tail subscribers under pressure (PRD §8.2).
- Cross-tool Parquet output verified against DuckDB, pyarrow, pandas (PRD §8.5).
- Multi-arch container (`linux/amd64`, `linux/arm64`); bats integration suite that boots Dokku + MinIO + a local registry under docker compose.

### Fixes

- Numeric levels now follow syslog severity, where `0` is the most severe: `0`-`3` are `error`, `4` is `warn`, `5`-`6` are `info` and `7` is `debug`. Up to v0.1.4 they mapped the other way round, so a journald `PRIORITY` of `6` was stored as `error`. Levels already stored from numbers are not rewritten; `attributes.logpond_level_original` still holds the number (#195).
- A late event for a window that was starting to seal could be answered 202 and never stored, or its segment opened a second time and sealed twice. A segment now takes no writes once its seal starts, and such events are stored in the current segment marked `logpond_late`, like events for an already-sealed window (#208).
- A config reload listed `retention.*`, `archive.s3.*` and `archive.script.*` changes in `changed_fields` but kept running with the old values until a restart. A reload now applies them: retention from its next pass, and the archive settings to jobs started after the reload. `POST /api/admin/reload` also honours `{"dry_run": true}`, which it used to ignore and reload for real (#207).
- Ingest no longer waits for the open segment's checkpoints, which during a seal of 2KB events took long enough to fill the ring buffer and refuse requests with `429 buffer_full`. An open segment is now two DuckDB files, `<id>.duckdb` and `<id>.duckdb.b`: writes go to one while the other is checkpointed in the background. Four metrics track the checkpoints: `logpond_segment_checkpoint_duration_seconds`, `logpond_segment_checkpoint_waits_total`, `logpond_segment_checkpoint_wait_seconds_total` and `logpond_segment_checkpoint_over_cap_writes_total`. `logpond_segment_held_read_waits_total` counts reopens and closes of a segment that waited more than 30 seconds for reads still holding its database (#204).
- While storing events failed and they were held for a retry, each failed retry briefly counted them twice against the ring buffer, so ingest could refuse a request that fit with `429 buffer_full`, `/healthz` could report the buffer full and `logpond_ring_buffer_fill_ratio` could spike (#220).
- Extraction paths can now reach a key that contains dots, such as a Kubernetes label `app.kubernetes.io/name` or a Docker label, by quoting that segment: `kubernetes.labels."app.kubernetes.io/name"` (see [Paths](docs/sources-and-extraction.md#paths)). The Dokku docs mapped `service` from `label.com.dokku.app-name`, which never matched: Dokku's Vector sink ships the app name in a `label` object under the `com.dokku.app-name` key. Use `label."com.dokku.app-name"`, written `"label.\"com.dokku.app-name\""` in `LOGPOND_SOURCES_JSON` and `'label."com.dokku.app-name"'` in YAML. Paths are now checked when the config loads: a segment starting with `"` must be a well-formed quoted segment, an empty segment (`a..b`, `a.`), which used to match an empty key, must now be written `""` (`a."".b`), and an empty path is rejected (#196).
- A late event is found by its own time while the segment it was stored in is still open, not only after it seals. A search over a range holding late events could also show the wrong first page and skip events when paging; pages sorted by time are now the newest (or oldest) events across all segments (#210).
- Searches, counts, histograms, facets and exports of the open hour no longer run out of DuckDB memory on hosts with many cores. Each DuckDB thread holds its own batch of the message and raw columns, and the open segment ran one thread a core under a fixed memory limit; it now runs as many threads as its limit holds for `expected_load.event_size`. Free-text search and `*term*` filters are also 2-3 times faster on wide events. A memory limit lowered for a closed window or a seal is no longer reset to the open limit when a reader opens another DuckDB connection. An export, CSV included, now holds exactly the rows written before it started, and leaves out later rows and segments that open while it runs (#217).
- A config reload (`POST /api/admin/reload` or `SIGHUP`) listed `sources` in `changed_fields` but applied only token changes: a new source answered `404 unknown_source` and changed `extract` rules were ignored until a restart. Worse, a source removed from the config kept accepting events and lost its `ingest_tokens`, so it accepted them without a token until a restart. A reload now applies added, changed and removed sources, and a removed source answers `404 unknown_source`. Logpond also catches `SIGHUP` from the start: one sent during startup used to end the process, and now reloads once startup finishes (#197).
- A `LOGPOND_INGEST_TOKEN__<name>` env var for a source the config does not define used to create that source with no extraction rules, and kept a source removed from the file accepting events after a reload. Logpond now refuses to start, and a reload fails and keeps the running config, with an error naming the variable. Add the source to the config or unset the variable; source names are lowercase, so the suffix is too (#237).
- Paging through search results skipped every event that shared the timestamp of a page's last event and was not on that page, in the same hour's segment as well as in others; sources that log with second precision lost events on most pages. Events with the same timestamp now come back in a fixed order and each one once. A cursor from an older version, or one held while its segment seals, can repeat events at its timestamp once instead. A `cursor` sent with more than one sort key is now refused with `400 bad_request`, a cursor sent back with the other sort direction gets `410 cursor_invalidated`, and pages sorted on more than one key or on a field other than `timestamp` have no `next_cursor` (#232).
- While an open segment's database was being reopened, for example after a background checkpoint ran out of memory on a disk with plenty of space, search, the histogram and the count skipped the open hour with a `segment_unavailable` warning that said the disk was full, an export skipped or failed on it, and a saved-query alert check failed. They now wait for the reopen, up to 30 seconds, and past that answer `503 segment_reopening` with `Retry-After`. Only a reopen that failed on a full disk is reported unavailable; one that failed for another reason fails the search with `the database could not be reopened` and is logged. A read beside checkpoints that kept failing also gave up after four attempts with `a background checkpoint failed during the read; try again`; waiting out a reopen no longer counts as one of them.

- A full disk no longer fails seals over and over, leaves partial files behind or stops Logpond from starting. Logpond keeps a free-space reserve (at least 1GiB, more for large events or a high write rate, or `storage.disk_reserve`). At the reserve it pauses ingest with `429 disk_full` and `Retry-After: 30`, refuses rehydrates and imports the same way, stops running ones, and keeps the events it already accepted until space frees. A seal that does not fit beside the reserve runs one retention pass and then waits, its segment staying open and searchable; Logpond never deletes beyond the retention policy to make room. Search skips an open segment it cannot read while the disk is full and says so in a `segment_unavailable` warning and a banner. Startup on a full disk puts off the writes that fail instead of exiting, and never reopens a leftover segment file: files whose rows are already sealed are removed, and others are sealed into late Parquets (#144, #214). New metrics: `logpond_disk_free_bytes`, `logpond_disk_total_bytes`, `logpond_disk_level`, `logpond_disk_watermark_bytes`, `logpond_disk_reserved_bytes`, `logpond_ingest_disk_write_rate_bytes`, `logpond_segment_seals_delayed_total`, `logpond_segment_removals_pending` and `logpond_ingest_refused_total{reason}`, and `logpond_limit_bytes{limit="disk_reserve"}`.
- After the system clock went back into a window Logpond had already sealed or archived, a restart could leave ingest answering `429` until that window's background recovery job ran, which could wait behind every closed window's seal or a seal delayed for disk. That job now runs first, and Logpond warns `ingest waiting: the current window's leftover files are queued for recovery` when the wait passes 30 seconds (#221).
- Events accepted with `202` but not stored when Logpond stopped were dropped, and a request accepted during the stop's last seconds could be lost without a count. A stop now refuses new ingest with `503 shutting_down` and `Retry-After: 5`, gets up to 10 seconds to store what is held or buffered, and writes the rest to an ingest journal in `<data_dir>/ingest-journal/`, which the next start stores before anything accepted after it. The journal holds at most twice `memory_limits.ring_buffer`, and the derived disk reserve now counts the ring buffer twice to leave room for it, so with large events seals are delayed and ingest pauses slightly earlier on a nearly full disk. Logpond warns when `storage.disk_reserve` is set below twice the ring buffer. On Dokku, run `dokku checks:disable logpond` so a deploy stops the old container before it starts the new one. New metrics: `logpond_ingest_journal_pending_events`, `logpond_ingest_journal_replayed_events_total`, `logpond_ingest_journal_bytes`, `logpond_ingest_journal_in_doubt_events_total`, `logpond_ingest_journal_discarded_bytes_total`, and `logpond_ingest_refused_total{reason="shutting_down"}` (#166).

### Upgrading

- The derived `memory_limits.duckdb` is now at least room for one reader thread: 134MB at 8KB events and 537MB at 32KB, up from 128MB and 268MB. It is unchanged up to 4KB (#217).
- Stopping Logpond now waits for a running background checkpoint. Give the container 60 seconds to stop: `docker stop -t 60`, `stop_grace_period: 60s` in Compose, or `dokku ps:set logpond stop-timeout-seconds 60` (#204). It can also wait up to 20 seconds for a background recovery job (#144).
- Ingest clients see a new `429` code, `disk_full`, with `Retry-After: 30`; loadgen counts it apart from rate refusals as `disk_full_429` (#144).
- After a downgrade to a release before #204, Logpond does not search or seal the rows in an open segment's second file, `<id>.duckdb.b`. If it seals that segment, the next upgrade seals those rows into a late Parquet for its window, `segment-<id>-late-<n>.parquet`, with the rows marked `logpond_late`. Let open segments seal before downgrading to avoid the gap in searches (#204).

### Operator tooling new in Phase 16

- `cmd/loadgen` — sustained + burst NDJSON load generator.
- `cmd/querybench` — representative-query latency suite tied to PRD §8.1.
- `scripts/verify-parquet.sh` — cross-tool Parquet read verification.
- `docs/soak-test.md`, `docs/troubleshooting.md`, and the topic guides under `docs/` - operator-facing docs.

### Security hardening (Phase 16 task 7)

- `POST /api/import` validates the PAR1 magic header + footer before computing SHA-256, so non-Parquet uploads fail fast with a clear message.
- The archive script subprocess no longer inherits `AWS_*` or `LOGPOND_*` from the parent. Operator-supplied env via `archive.script.env.*` and system variables (`PATH`, `HOME`, ...) still pass through.
- `archive.script.path` must be absolute and normalized; relative paths and paths containing `..` are rejected at startup.
- Startup config logging passes through `cfg.Redacted()`, blanking S3 access/secret keys and every `archive.script.env.*` value.

### Known follow-ups before v1.0.0

These items remain operator responsibilities per Phase 16's plan and gate the v1.0.0 tag:

1. 7-day soak at 1,000 events/sec on a 2GB host (PRD §19 criterion 1).
2. Archive backend matrix against real AWS S3, Cloudflare R2, and MinIO endpoints (§19 criterion 4).
3. Cross-tool Parquet verification against a fully-populated dataset (§19 criterion 5).
4. UI usability pass with someone unfamiliar with the project (§19 criterion 7).
5. Under-30-minutes new-user-on-Dokku setup pass (§19 criterion 6).

When all five complete, flip `Phase 16` in `docs/internals/IMPLEMENTATION-STATUS.md` and cut the `v1.0.0` tag.
