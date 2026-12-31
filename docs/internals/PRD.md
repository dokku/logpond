# Logpond — Product Requirements Document

**Status:** Draft v1.10
**Owner:** TBD
**Last updated:** 2026-12-08

---

## 1. Summary

Logpond is a single-container log aggregation service designed for small, resource-constrained deployments. It ingests JSON logs over HTTP (shipped by Vector), stores them in an embedded columnar database, exposes a web UI for searching/filtering/sorting, and automatically archives aged data to S3-compatible object storage *or* via a user-provided script, with rehydration support.

The product targets developers running side-project or small production workloads on a Dokku host, where existing log aggregation stacks (Elasticsearch, Loki, ClickHouse, Datadog) are either too heavy for the host, too expensive, or both. Logpond aims to provide a "Datadog-lite" experience in under 256MB of RAM, including a Datadog-style search bar, faceted sidebar, and autocompleting query syntax.

## 2. Design philosophy

Where a trade-off exists between **end-user friendliness** and **strict correctness**, this document prefers end-user friendliness, with the correctness cost called out inline using a **⚖ Trade-off** callout.

The trade-off callouts make these choices visible so future maintainers and operators can revisit them without re-discovering the rationale. Every trade-off callout in the body has a corresponding entry in §16; the index is the canonical list.

## 3. Goals & non-goals

### 3.1 Goals

- Run as a single container on a 2GB Dokku host alongside other applications, consuming less than 256MB of resident memory under steady-state load.
- Ingest at least 1,000 JSON log events per second over HTTP without backpressure under normal conditions.
- Provide a web UI with a Datadog-style search experience: a single search bar with autocompleting query syntax, a faceted sidebar showing top values for common fields, and a results list. Support OR / nested boolean expressions in the search syntax.
- Support light, dark, and system-following theme modes in the web UI.
- Ship the web UI with no JavaScript build step and no SPA framework. The full client-side dependency footprint must fit in approximately 60KB gzipped.
- Enforce configurable retention by age and/or total size.
- Archive aged log segments to S3-compatible object storage *or* via a user-provided script.
- Allow operators to rehydrate archived segments for querying through the same UI, or sideload archives downloaded out-of-band.
- Deploy as a standard Dockerfile-based Dokku application configured primarily via environment variables, with no required external dependencies beyond an S3-compatible bucket (or archive script).
- Integrate cleanly with Dokku's built-in Vector logging functionality so app logs flow into Logpond with usable filter dimensions.

### 3.2 Non-goals (v1)

- Metrics, traces, or alerting on log content. The one exception is alerting on a saved query's result count (§7.13), brought into scope after v1 by #80.
- Multi-tenancy, or access control finer than the two roles of §7.14 (admin and viewer). UI and API sign-in is built in and opt-in since #157 (§7.14); before that it was left to a reverse proxy. Ingest keeps its own per-source bearer tokens (§7.1.5); see also §5.
- Distributed or multi-node deployment.
- Ingest protocols other than HTTP/NDJSON (gRPC, OTLP, syslog, etc.).
- Server-side log parsing for arbitrary formats — parsing is delegated to Vector.
- Self-hosted UI customization, dashboards, or report generation.

## 4. Target user & use case

The intended user is a developer or small operations team running one or more applications on a single Dokku host. They ship application logs via Dokku's built-in Vector integration and want to see recent logs across all their apps, search and filter when investigating an issue, keep recent logs hot for fast access without paying a managed-service bill, push older logs to cheap object storage (or anywhere a script can put them), and pull old logs back for forensics without a separate analysis environment.

They are familiar with Datadog's log explorer UI (or willing to learn a similar one). They are comfortable editing a YAML config file when necessary, but prefer environment-variable-driven deployment.

## 5. Assumptions & constraints

- Peak ingest rate is approximately 1,000 events per second, with an assumed average event size of 500 bytes.
- The host has 2GB of total RAM and is shared with other Dokku applications; Logpond's memory budget is 256MB.
- Logs are shipped exclusively by Vector and arrive as JSON. Vector's disk buffer is treated as the durability layer for in-flight events.
- An S3-compatible object store is available *or* the operator has a script capable of archiving a single Parquet file to wherever they want it.
- Authentication for the UI and query API is opt-in (§7.14): off by default, in which case it is handled outside the service (reverse proxy) as before. Ingest keeps its own opt-in per-source bearer tokens (§7.1.5) whether or not UI sign-in is on; sources without tokens accept unauthenticated POSTs as before.
- A single operator administers the service; concurrent admin actions are not a design concern.

## 6. Terminology

- **Source (ingest source).** A configured HTTP ingest endpoint, identified by `source_name`, with an associated field extraction mapping.
- **`source` column.** A column on every stored event whose value is the `source_name` of the ingest endpoint that received it.
- **Segment.** A time-bucketed unit of storage covering a fixed time window (default one hour).
- **Active segment.** A segment currently accepting writes. There can be more than one briefly during window transitions.
- **Sealed segment.** A past segment whose time window has closed, stored as a compressed Parquet file on local disk.
- **Archived segment.** A sealed segment that has been uploaded to S3 or successfully processed by an archive script.
- **Rehydrated segment.** An archived segment that has been downloaded back to local disk for querying.
- **Event time.** The `timestamp` field on a log event as extracted by the source's field mapping.
- **Ingest time.** The wall-clock time at which the service parsed the event from the HTTP request body. Used as a fallback when event time can't be extracted.
- **Archive backend.** The configured mechanism for persisting sealed segments off the local disk. Either `s3` or `script`. Mutually exclusive.
- **Catalog.** A SQLite database that is the authoritative index of all segments and their metadata.
- **Facet.** A field whose distinct values are summarized in the sidebar with per-value event counts, used as a one-click filter. Logpond has built-in facets (`service`, `level`, `host`, `source`) and supports custom facets configured by the operator.
- **Filter tree.** The internal canonical representation of a query's boolean structure: a tree of `and`/`or`/`not` groups with leaf predicates at the bottom. The search bar parses to this; the API accepts this directly.

## 7. Functional requirements

### 7.1 Ingest

**Endpoint.** `POST /ingest/:source_name` accepts NDJSON request bodies. The set of valid `source_name` values is defined in the configuration. Requests to unconfigured sources return HTTP 404.

**Source name format.** Source names must match `^[a-z0-9][a-z0-9_-]{0,63}$` (lowercase alphanumeric, underscore, hyphen; up to 64 chars; must start with alphanumeric).

**Line format.** Each line is a JSON object. Line terminators are `\n` or `\r\n`. Empty lines are silently skipped. Lines must be parseable JSON objects; non-conforming lines are skipped with a counter incremented in metrics, and the rest of the batch is accepted.

> **⚖ Trade-off.** A strict service would 400 the whole batch on the first bad line. We prefer to accept the good lines and skip the bad ones so that one malformed event doesn't lose a whole Vector batch on retry. The cost: silently skipped lines are invisible unless the operator looks at the metric. Mitigated by emitting a service-log warning (rate-limited) and the `logpond_ingest_skipped_lines_total` metric.

**Body size limits.** Decompressed body capped at 32MB. Larger requests return 413 Payload Too Large. The decoded bodies held by in-flight requests together are capped by `memory_limits.ingest_requests` (default 32MB); a request that does not fit returns 429 `ingest_busy` with `Retry-After: 1`, and a request larger than the cap is served when no other ingest request is in flight (#136).

**Field extraction.** Each configured source specifies an ordered list of candidate JSON paths per core field (`timestamp`, `level`, `message`, `service`, `host`). Resolution rules:

- A candidate "resolves" if the path returns a non-null scalar or — for `timestamp` only — a string parseable as RFC 3339 or a number interpretable as a Unix timestamp.
- For `timestamp`: candidates returning arrays, objects, or unparseable values are skipped. A number is a Unix timestamp whose unit comes from its absolute value (#324): below 10^12 seconds, below 10^15 milliseconds, below 10^18 microseconds, otherwise nanoseconds; a fraction is kept to the microsecond. A number past a signed 64-bit integer, or a time outside DuckDB's TIMESTAMP range, is out of range and skipped. If all fail, the service uses **ingest time** and sets `attributes.logpond_timestamp_fallback = true`, plus `attributes.logpond_timestamp_out_of_range = true` when a candidate was out of range.
- For `level`: candidates returning strings are normalized. Candidates returning integers are interpreted as syslog severity levels (0–7 mapped to the four normalized values, see the table below); fractional numbers do not resolve. If all fail, level is set to `info` and `attributes.logpond_level_fallback = true` is set.
- For `message`: candidates may return any scalar; non-string values are stringified.
- For `service` and `host`: candidates must return strings; other types skipped. If all fail, the column is left null.

**Level normalization.** Strings are matched case-insensitively against a fixed table:

| Input (case-insensitive)                              | Normalized |
| ----------------------------------------------------- | ---------- |
| `trace`, `debug`, `dbg`, `7`                          | `debug`    |
| `info`, `information`, `notice`, `5`, `6`             | `info`     |
| `warn`, `warning`, `4`                                | `warn`     |
| `error`, `err`, `critical`, `crit`, `fatal`, `emerg`, `alert`, `panic`, `0`, `1`, `2`, `3` | `error` |
| (anything else)                                       | `info`, with `attributes.logpond_level_unrecognized = "<original>"` |

The digits are syslog severities (RFC 5424, 0 is the most severe): 0–3 (emergency, alert, critical, error) are `error`, 4 (warning) is `warn`, 5–6 (notice, informational) are `info`, and 7 (debug) is `debug`. They match whether sent as a JSON number or a string. Integers outside 0–7 fall to the (anything else) row. The original value is preserved in `attributes.logpond_level_original` when normalization changed it.

> **⚖ Trade-off.** Collapsing severities makes filtering simple at the cost of losing gradations. The escape hatch is `attributes.logpond_level_original` for users who need the original.

**Timestamp fallback semantics.** Ingest time is captured at parse time, not flush time.

**Attributes column.** Contains top-level fields not extracted into core columns. Extracted fields are removed from `attributes` to avoid duplication. The original full line is preserved in `raw`.

> **⚖ Trade-off.** Removing extracted fields from `attributes` keeps the column small and avoids ambiguity (which field is canonical?), at the cost that users querying `attributes.level` will find nothing — they must query the `level` column. The UI's field autocomplete steers users toward the right column, and the original full event line lives in `raw` so no data is lost.

**Rules from the UI (#159).** Each of the five fields takes its paths from the first of: the config (`sources[].extract` or `LOGPOND_SOURCES_JSON`), a rule an admin saved in Admin > Sources or through the API (§13.35), the built-in paths of the `default` source when the config defines no sources, or nothing. The config always wins for a field it sets, and a UI rule for that field is kept and ignored. UI rules are stored as versions in the catalog (§10.2) and apply to requests that start after the save, by the same swap a reload uses; stored events are never rewritten. A field holds at most 16 paths of at most 256 characters.

**Compression.** `Content-Encoding: gzip` accepted; other encodings return 415.

**Batch acceptance semantics.** 202 with `{"accepted": N, "skipped": M}`. Vector's disk buffer is the durability layer for crashes. At a stop, accepted events that could not be stored are written to the ingest journal and stored at the next start before anything accepted after it (#166, §8.3).

**Backpressure.** Sustained backpressure → 429 with `Retry-After: 1`. Never silently dropped. When free disk space is at the reserve (§8.3), ingest answers `429 disk_full` with `Retry-After: 30`, checked after the token check (#144). Once a stop has begun, ingest answers `503 shutting_down` with `Retry-After: 5`, before reading the body (#166).

#### 7.1.5 Authentication

The ingest endpoint accepts an optional, opt-in `Authorization: Bearer <token>` header. Each configured source accepts its config tokens and, since #160, the tokens created for it in Admin > Sources or the API (§13.33). A source requires a token when its config has tokens or its stored Require a token switch is on; a required source answers a request without one of its active tokens with `401 unauthorized` and `WWW-Authenticate: Bearer`. Other sources accept unauthenticated POSTs (preserving the local-Vector default); a request to one that sends one of its tokens still counts as a use of that token.

This is a deliberate exception to §3.2's "auth is the reverse proxy's problem" stance. Ingest's trust boundary is different from the UI's — operators may want to accept logs from a CI runner or a remote app on a public URL while keeping the rest of the service on a per-host listener. Per-source rather than global lets a leaked token bounded to one source not write to others, and lets each source rotate on its own schedule.

**Token storage.** Inline on the source config (`sources[i].ingest_tokens: [string]`). A flat env-var sidecar `LOGPOND_INGEST_TOKEN__<source_name>=<comma-separated tokens>` appends to the YAML list at startup (deduped). The suffix must be the exact name of a configured source; a variable naming any other source is a config error at startup and on reload (#237). The YAML list is reloadable via `POST /api/admin/reload`; the env-var sidecar is set-at-startup-only because Docker / Dokku containers do not re-read their environment after `execve`. UI tokens (#160) live in the catalog's `ingest_tokens` table (§10.2) as sha256 hashes with a display prefix, a label unique among the source's active tokens, and who created and revoked them; at most 50 are active per source. A revoked token can be restored for 7 days, then the writer deletes it with a `system` audit entry. Tokens of a source removed from the config are kept and don't apply until the source is back. Creating a UI token on a source whose config has tokens stores Require a token on, so removing the config tokens later doesn't open the source.

**Last used.** Every match records its unix second in memory; once a minute the writer stores the dirty ones in the catalog, UI tokens on their row and config tokens in `ingest_token_usage` keyed by source and fingerprint, and a final flush runs at shutdown.

**Comparison.** The offered token is hashed with sha256 and looked up among the source's active token hashes, config and UI alike, as API tokens are (§7.14). The lookup's timing reveals nothing usable about the secret. Before #160 the offered token was compared with `crypto/subtle.ConstantTimeCompare` against each configured token. Tokens are arbitrary non-empty strings with no internal whitespace; the documentation recommends a `lpk_live_` prefix plus 32 base64-url characters so leaked credentials are searchable.

**Logging.** Auth failures emit a rate-limited (one per minute per source) warning log carrying the source name and the offered token's fingerprint: `#` and the first 8 hex characters of its sha256, as the Sources tab shows config tokens (#160; it was the token's first 6 characters). Successful auth is silent.

**Redaction.** `sources[].ingest_tokens` blank as `***` in `(*Config).Redacted()`, which feeds both startup config logs and `GET /api/admin/config`.

**Metric.** `logpond_ingest_auth_failures_total{source}` increments on every 401.

> **⚖ Trade-off.** Adding any in-process authentication contradicts §3.2's clean "delegate to the reverse proxy" principle. The cost is mitigated by keeping the surface narrow (one path, one mechanism). The storage started minimal (config only, with file history as the audit trail); #160 added catalog tokens, hashed, with last-used times and audit entries, so operators can rotate tokens without editing files, while config and env tokens keep working for automation.

### 7.2 Storage layout

**Segments.** Time-bucketed; default 1h. The window is configurable at startup and must be a whole-number divisor of 24 hours (5m, 10m, 15m, 30m, 1h, 2h, 3h, 4h, 6h, 8h, 12h, 24h).

**Window alignment.** Aligned to UTC wall-clock boundaries. Internal time is UTC.

**Segment ID format.** `YYYYMMDDhhmm` (12 chars, UTC) representing the start of the window.

**Active segment.** Normally one. Briefly two during transitions (the new one taking writes, the old one sealing). A sealing segment stays searchable for its whole seal, read through a read-only instance (below, #209).

**Active segment files (#204).** An active segment is two DuckDB files, `{id}.duckdb` and `{id}.duckdb.b`, attached to one DuckDB instance and read through one view over both. Writes go to one file until its WAL passes the checkpoint threshold; then a background goroutine checkpoints that file while writes go to the other. A checkpoint blocks writes only to its own file, so ingest never waits on one. If a file's WAL reaches four times the threshold while the other file's checkpoint is still running, a write waits for that checkpoint, for at most 30s, and then goes ahead; while checkpoints are failing, writes go ahead past that size at once and Logpond logs a warning. Stopping Logpond, or reopening a segment, waits for a running checkpoint, which DuckDB cannot interrupt.

**Late Parquet (#204).** A second file left next to a window that is already sealed, archived or lost (after a downgrade to a Logpond that writes one file, for example) is sealed on startup into its own Parquet, `segment-{id}-late-{n}.parquet`, with its rows marked `attributes.logpond_late = true` and `attributes.logpond_intended_segment = "<id>"` (an existing intended segment is kept). It is a sealed segment of its own in the catalog, with the id `{id}-late-{n}`.

**Event placement.** By event time, not ingest time.

**Late arrivals.** Events whose event time falls outside the windows Logpond has open (one that has sealed or is sealing, or one that is not open, for example a timestamp ahead of the server's clock) go to the current active segment with `attributes.logpond_late = true` and `attributes.logpond_intended_segment = "<id>"`.

**Seal on demand (#392).** An operator can seal every open segment before its window closes, with `logpond seal` or `POST /api/admin/segments/seal` (§13.36): the current window's, a closed window's still in its seal grace, and late segments, oldest first (late segments by number). Unsealed files no open segment holds (a seal awaiting resolution, a reopen that has not succeeded, a queued leftover job) are reported as not sealed with their reason. The seal loop runs them through the normal seal, one at a time, and a seal already running is joined. Once the current window has sealed, its events go to a late segment `{id}-late-{n}` (#229), marked late as above, which seals at the window's close or at the next seal on demand.

**Clock going back (#229).** The current window takes writes under its own id only while its catalog row is `active` (or it has none) and it is not sealing or queued for recovery. When the clock goes back into a window that is already sealed, archived, rehydrated or lost, its events go to a late segment `{id}-late-{n}`: an active segment with its own files and `active` row, covering the window, its events marked late as above, which seals into its own Parquet once the window has closed. The window's own row and Parquet are never touched, and a seal never replaces an existing Parquet: unless that file is byte for byte its own export, the segment's rows are sealed late. A segment never opens under an id whose row is not `active`: when an import takes the id first, the next free late id is used. A file reserved for a late seal is removed only when its id's row is this server's seal with the file's number of events, and otherwise gets a new late id (#418). An open segment that does not take the current window's writes is shrunk to the lower of the open and seal limits, and gets its full limit back when it takes them again, also after a failed seal on demand (#409). Logpond warns once per late segment and counts it in `logpond_segment_windows_reopened_total` when a later window shows the clock went back.

> **⚖ Trade-off.** Reopening sealed segments would defeat their immutability. We accept that late arrivals live in a different file than the rest of their time window. They are still found by their own event time, whether the segment they landed in is open or sealed (#210): Logpond keeps an open segment's event-time bounds (its window, widened to every late event written to it) in memory, reads them again from its files when it reopens the segment, and searches select an open segment by them; a sealed segment's catalog row holds its events' earliest and latest times. Its lifecycle (retention, archive keys, the Segments list) follows its window, stored on its own, so a late event never changes when a segment ages out or where it is archived (#231).

**Sealing.** A goroutine wakes every 60s (configurable) and seals segments whose window closed at least 60s ago. A segment takes no writes once its seal starts; late events for its window go to the current segment (#208). Sealing exports to Parquet (zstd-1 since #162, zstd-3 before), writes atomically (temp → fsync → rename), updates the catalog, deletes the source DuckDB file. Sealing runs under a 64MB DuckDB `memory_limit` (the configured limit when that is lower; a seal that runs out of memory is retried under the configured limit): on one thread it sorts the window one time slice of about 8MB at a time (spilling to disk) into temporary Parquet parts in its spill folder (#162), then copies the parts in order into the sealed Parquet on `t_s` threads (§8.6.3, `duckdb.seal_threads`; derived as two at 32KB and up within the measured window's bytes and one otherwise, #141, #322) and removes the parts. A seal whose `t_s` is derived as two (only under a seal limit of 1GB or more) cuts slices of `L_s / 16` instead of 8MB, so its file has fewer, larger row groups (#322). On more than one thread the copy keeps the order with DuckDB's batch copy, which writes one sealed row group for each of the parts' row groups whatever the row count says, so the file has one row group a slice instead of the row counts below; a copy that runs out of memory on several threads is copied again on one from the same parts. The sealed row groups are counted in rows: for events of up to about 4KB, the whole 2,048-row chunks in 8MB (4,096 rows at 1KB), closed at the first chunk read from the parts that reaches that count, so a row group can hold up to one chunk more; for wider events 2,048 rows, up to one part row group more. The parts count against the seal's spill cap. A segment drops to that limit, after a checkpoint that frees its cached blocks, at the first flush after its window closes. Active segment files use 16,384-row row groups, so a checkpoint never recompresses more than about 8MB of events, and while a segment seals, the open segments checkpoint at the during-seal threshold (§8.6.3) instead of their own, under the lower of their own memory limit and the seal's (§8.2).

**Reads during a seal (#209).** From the freeze on, the seal's own DuckDB instance runs no query. The freeze holds the segment's read gate, interrupts the reads running on it and refuses new ones; the seal then sets its memory limit, checkpoints any WAL and opens its database again (#449), and reads wait until that ends. They then go to a second, read-only DuckDB instance on the same two files, with the same views, so they see exactly the rows the Parquet will hold, with the same `(lp_file, rowid)` keys. A checkpoint at freeze that fails leaves the WAL, which the reader replays in memory; one that invalidated the database reopens the frozen writer, and only a failed reopen fails the seal. The reader's statements run one at a time, under a grant from the sealed-read pool (§8.2), and it sits at 16MiB between them, so a query never adds to the seal's memory. A query leases each open segment it reads; a seal that commits retires the segment instead of removing it, its writer closed without a checkpoint, and the queries that hold it keep reading the reader until they end. The seal loop closes a retired segment and removes its files once no query holds it, or 15 minutes after its seal, with a warning. Every query reads each segment from one copy, the frozen files or the Parquet, so a seal leaves no gap and counts nothing twice. A reader that cannot open (its attach fails, or the pool has no room to replay a WAL) leaves the segment unavailable, as one unreadable while the disk is full is.

**Crash recovery.** On startup, the service scans `/data/segments/` and reconciles with the catalog (active DuckDB without entry → register; sealed Parquet without entry → register; catalog entry without file → mark `lost`; only `{id}.duckdb.b` next to a window that is sealed, archived, lost, or has no entry and has closed → seal it into a late Parquet). Since #144 startup never opens a leftover file and never fails on a full disk because of one:

- A sealed segment's files are removed through a tombstone (`<id>.duckdb.removing`), renamed first and removed last, so a crash part way through leaves files the next start removes as copies.
- Active files next to a local Parquet are counted (a read-only attach) in a background job: counts equal to both files' rows are copies and are removed; equal to the first file alone, the second is sealed late; otherwise every file goes to `/data/orphans/`.
- Active files next to an `archived` or `rehydrated` window with no local Parquet are counted against the row's `row_count` (#214): equal is a copy and is removed; otherwise each file is sealed into its own late Parquet and never reopened. That holds only for a row this server sealed (`sealed_at` is set). Files next to an import's row (`rehydrated_at` set, `sealed_at` not), whatever its state and `row_count`, are sealed late under a new id (#418). Next to a `lost` or `sealed` row with no Parquet they are sealed late, except next to a `lost` row while its window is still open: those are the current hour's files, so they are reopened as active and the row is set back to `active`. A window with a queued job is never opened for writes while the job is queued: its writes go to a late segment (#229).
- A late segment's files (`{id}-late-{n}.duckdb`, or `{id}-late-{n}.duckdb.b` with an `active` row) are a live late segment's and are reopened, never treated as a reserved late file; next to their own Parquet they are registered and counted as above (#229). A Parquet that cannot be read moves to `/data/orphans/` rather than stopping the start. The order of the cases is in `docs/internals/notes/229-clock-back-sealed-window.md`.
- A reserved late file that is damaged although this server sealed its id moves to `/data/orphans/`. A Parquet in `segments/sealed/` with the id of an import's row stays there, unregistered, and every start logs an error that names it (#418).
- A WAL with no database file goes to `/data/orphans/`, with a timestamp suffix when the name is taken; spill folders, `segments/tmp/*.parquet.tmp` and `*.spill` are removed.
- A reopen of the open windows that fails on a full disk is deferred and search reports the segment unavailable; catalog writes that fail on a full disk are deferred, and ingest pauses until they are done.
- Before the catalog is opened, startup takes an exclusive `flock` on `/data/logpond.lock` (#234), waiting while another process holds it and starting without it, with a warning, on a filesystem without file locks; it is released after the journal, the segments and the catalog are closed at a stop.
- After segment recovery the ingest journal (`/data/ingest-journal/`, #166) is read: its pending events are held by the flusher before ingest is served and stored, a chunk at a time and in the order they were accepted, before anything in the ring buffer.
- Rows a segment refuses for good are written to `/data/ingest-deadletter/` (#326, §8.3), at most 64MiB of NDJSON files that Logpond never deletes from.
- The background jobs (counts, late seals) run one at a time after each seal pass, never while a closed window is waiting to seal.

**Row schema.** A segment sealed before #143 uses this schema, row schema version 1:

| Column      | Type        | Notes                                                                |
| ----------- | ----------- | -------------------------------------------------------------------- |
| `timestamp` | `TIMESTAMP` | Microsecond precision, UTC (Parquet: `isAdjustedToUTC=true`).        |
| `service`   | `VARCHAR`   | Extracted via source config; nullable.                               |
| `level`     | `VARCHAR`   | One of `debug`, `info`, `warn`, `error`.                             |
| `message`   | `VARCHAR`   | Extracted from common message-like fields; nullable.                 |
| `host`      | `VARCHAR`   | Extracted; nullable.                                                 |
| `source`    | `VARCHAR`   | The ingest endpoint name; always set.                                |
| `attributes`| `VARCHAR`   | JSON-encoded string; Parquet logical type `JSON`.                    |
| `raw`       | `VARCHAR`   | The original NDJSON line as received, with each invalid UTF-8 byte replaced by U+FFFD (#323). |

A string holding NUL bytes is stored whole in every `VARCHAR` column, and a filter or search value holding one is compared whole (#406). A filter leaf on `timestamp` whose value DuckDB does not read as a time, or whose operator compares text, is refused with `invalid_filter`, as is a value over 100 bytes or a filter with more than 1,000 `timestamp` values. DuckDB is asked on a second small instance, opened when first needed; when it can't answer within 2 seconds the request gets `503 timestamp_check_busy` with `Retry-After: 1`.

**Promoted attribute columns.** Operators can name attribute fields to promote (`promoted_attributes`, §7.11.1, or from the UI and API, §13.31), each with a type: `string`, `number` or `bool`. Sealing appends one column per promoted field after the row schema's last column (`raw`, or `body_cuts` in version 2), named after the field (`attributes.http.status_code`) and typed `VARCHAR`, `DOUBLE` or `BOOLEAN`. The column holds the field's typed value computed from `attributes` at sealing: the text form for `string`; for `number` the value when its text is a decimal number (`200`, `"200"`, `200.0`, `" 1.5e3 "`), else NULL; for `bool` true or false when its text is `true` or `false` in any case, else NULL. A missing key or JSON null is NULL for every type. The active segment has only the row schema's own columns; a config change applies to segments sealed after it, and sealed segments keep the columns they were written with. The columns are additive: the eight columns keep their names, order and types, so the segment stays `schema_version` 1 (§10.3), and readers find promoted columns by name.

**Row schema version 2 (#143).** The table above is row schema version 1. Version 2, which the active table and every seal have used since #394, stores an event's line once: `raw` is replaced by these columns, and the others keep their meaning.

| Column        | Type        | Notes                                                                |
| ------------- | ----------- | -------------------------------------------------------------------- |
| `rest`        | `VARCHAR`   | The line with the message's value cut out, or the whole line when `message_at` is NULL. |
| `message_at`  | `INTEGER`   | The byte offset in `rest` where the message's canonical encoding goes back; NULL for a whole-line row. |
| `line_bytes`  | `INTEGER`   | The line's length in bytes for a split row; NULL for a whole-line row, where it is `strlen(rest)`. |
| `body_offset` | `BIGINT`    | Reserved for an event stored outside the Parquet; NULL.              |
| `body_length` | `INTEGER`   | Reserved, as `body_offset`; NULL.                                    |
| `body_cuts`   | `VARCHAR[]` | Reserved, as `body_offset`; NULL.                                    |

A split row's line is `rest[:message_at]`, then `message` in the canonical encoding, then `rest[message_at:]`. The offset is in bytes, so the line is rebuilt in Go and never in SQL, whose string functions count characters. The canonical encoding of a string is fixed for good, since every later reader must produce the same bytes: the value in double quotes; `"` as `\"` and `\` as `\\`; backspace, form feed, line feed, carriage return and tab as `\b`, `\f`, `\n`, `\r`, `\t`; every other byte below 0x20 as `\u00` and two lowercase hex digits; every other byte as it is (0x7F, `/`, `<`, `>`, `&`, U+2028, U+2029 and all non-ASCII UTF-8 included). It is Logpond's own code, not `encoding/json`. A row is split only when the line holds exactly these bytes for its message as stored, so a rebuilt line equals the line received; any other row is a whole-line row. A message with a NUL byte is stored whole (#406) and can be split, and `rest`, like every string column, is appended as bytes when it holds a NUL, so a line with a bare NUL keeps every byte. The column is named `rest`, not `raw`, so a tool that expects `raw` fails on a missing column instead of reading a line with its message missing.

Search, count, the histogram, facets, export, the event fetch, import, rehydration and `logpond read` read both versions, a file's version being told by its columns, and answer the same for the same events, with the two free-text exceptions of §7.3.4. A sealed version 2 Parquet says so in its key-value metadata, `logpond.schema_version` = `2`, and its catalog row has `schema_version` 2.

**The split at ingest (#394).** The extractor splits an event after it has resolved the message (§7.1). It walks the stored line's JSON once to the value at the path the message came from, by the rules extraction follows (a quoted segment is an object key, a bare segment of digits indexes an array, and the last of a key written twice wins), and splits when the message came from a JSON string, is not empty, does not start the line, and the value's bytes are the canonical encoding of the message. `rest` is then the line without those bytes and `message_at` their offset. Nothing depends on the walk being right: the bytes cut out are compared with the encoding, so a wrong walk can only leave an event whole. Every other event is a whole-line event: a message written with other escapes (a non-ASCII character as `\uXXXX`, `/` as `\/`, upper-case hex), a number, bool, object or empty message, or none. `logpond_ingest_whole_line_events_total{source}` counts them. On 1,000 application log lines sent through each shipper, Vector 0.54's lines all split and 86% of Fluent Bit 4.2's did; the rest are the lines whose message holds a non-ASCII character, which Fluent Bit escapes. In memory an event holds `Message`, `Rest` and `MessageAt` (above 0 for a split event), so its message is held once in the ring buffer and the live tail's queues as well. It is still charged its whole line and its message against their byte caps, as before the split: the ingest journal writes both for every event and its cap is sized from the ring buffer's, so an event charged less would be accepted and then not fit the journal at a stop. The ingest journal keeps its format: it writes the whole line, and a replayed event is a whole-line event. The dead-letter files and the rules preview show the whole line.

**Active files from before #394.** An active file created before the upgrade keeps its table, with `raw`, until its segment seals: no `ALTER TABLE` runs. Logpond reads which table each of a segment's two files has when it opens them, reads an old file through a projection (`raw AS rest`, and NULL for the five other new columns) in every view, on the writer, the sealing reader and the late seal alike, and writes an old file's own eight columns with the whole line. A segment can have one old file and one new. Its seal writes a version 2 Parquet in which an old file's rows are whole-line rows. An event written to an old file is marked whole-line in the batch the flusher hands to the live tail, so the tail's id is the stored row's (§13.32).

> **⚖ Trade-off.** A promoted field stays inside `attributes` as well, unlike the core fields extraction removes (§7.1). Results, exports and the expanded row keep showing it, a value that does not fit the declared type is not lost, and dropping or retyping a promotion needs no migration because the JSON is still there. The cost is storing the value twice; a typed column of one field compresses well, so the duplicate is small next to the JSON. Computing the column at sealing rather than at ingest keeps the active table's schema fixed across config reloads, and makes the column the same SQL expression queries use on segments without it.

### 7.3 Search and filter expressions

Logpond's primary search interface is a Datadog-style search bar that parses a single-line query string into an internal filter tree. The same filter tree can also be supplied directly to the API for programmatic use.

#### 7.3.1 Filter tree (canonical form)

The internal canonical form is a tree of boolean operators with leaf predicates:

**Group node.** A logical combination of children:

```json
{
  "op": "and",
  "not": false,
  "children": [ /* one or more nodes */ ]
}
```

- `op` is `"and"` or `"or"`. Required.
- `not` is an optional boolean (default false). When true, the group's result is negated.
- `children` is a non-empty array of group nodes and/or leaf nodes. Nesting depth is capped at 32 (`filter_too_deep`). A filter and its free text can hold at most 1,000 conditions (comparisons, groups and free-text words), its lists at most 5,000 values together, and the regular expressions of its free-text terms at most 256KiB together, with those a `contains` leaf on `raw` runs on a version 2 segment's messages (§7.3.4, #394) counted in (`filter_too_large`, #416): DuckDB does not stop while it plans a statement, so a larger one would run past every deadline.

**Leaf node.** A field predicate:

```json
{
  "field": "level",
  "op":    "in",
  "value": ["error", "warn"],
  "case_sensitive": false
}
```

- `field` is the column or attribute path.
- `op` is one of `eq`, `neq`, `in`, `not_in`, `contains`, `starts_with`, `gt`, `lt`, `gte`, `lte`, `exists`, or `search` (#321): a free-text condition with no `field` whose string `value` is free text in the search syntax (§7.3.2), matched against `message` and `raw` as the top-level `search` is (§7.3.4).
- `value` is required for all ops except `exists`.
- `case_sensitive` is optional, default false (string ops only).

#### 7.3.2 Datadog-style search syntax

The search bar accepts a single line of query text. The grammar:

```
query        := disjunction
disjunction  := conjunction ( "OR" conjunction )*
conjunction  := factor ( ("AND")? factor )*           # AND is implicit when omitted
factor       := negation | atom
negation     := ("NOT" | "-") atom
atom         := group | predicate | term
group        := "(" disjunction ")"
predicate    := field ":" value-expression
field        := core-field | "@" attribute-path
core-field   := "service" | "level" | "host" | "source" | "message"
attribute-path := identifier ("." identifier)*
value-expression := value | "(" value-list ")" | range-expression | wildcard
value-list   := value ( "OR" value )+ | value ( "," value )+
range-expression := "[" value "TO" value "]" | "{" value "TO" value "}"   # [] inclusive, {} exclusive
wildcard     := bare-token containing "*" or "?"
value        := bare-token | quoted-string
term         := bare-token | quoted-string             # free-text search (matches message + raw); each term on its own (#321)
```

Keywords `AND`, `OR`, `NOT`, `TO` are case-insensitive but conventionally uppercased in the UI.

**Field naming notes.** The `core-field` production lists the five fields reachable without the `@` prefix. The `timestamp` and `raw` columns are not directly usable as predicates in search-bar syntax — `timestamp` filtering happens via the time-range picker (not the search bar), and `raw` is searched implicitly via free-text terms. Custom facets are reached using their underlying field path with the `@` prefix (e.g., `@user.id:42`); the facet's display name is not part of the syntax. Bare identifiers that aren't in the `core-field` list and aren't preceded by `@` are treated as free-text terms.

Examples (each shown with its filter tree translation):

**Simple field equality.**

```
service:api
```

→

```json
{ "filter": { "op": "and", "children": [
  { "field": "service", "op": "eq", "value": "api" }
] } }
```

**Implicit AND between predicates.**

```
service:api level:error
```

→

```json
{ "filter": { "op": "and", "children": [
  { "field": "service", "op": "eq", "value": "api" },
  { "field": "level",   "op": "eq", "value": "error" }
] } }
```

**Multiple values for one field (parenthesized OR list).**

```
level:(error OR warn)
```

→

```json
{ "filter": { "op": "and", "children": [
  { "field": "level", "op": "in", "value": ["error", "warn"] }
] } }
```

**Multiple values (comma form, equivalent).**

```
level:(error, warn)
```

→ same as above.

**Negation.**

```
service:api -level:debug
```

(also accepted as `service:api NOT level:debug`) →

```json
{ "filter": { "op": "and", "children": [
  { "field": "service", "op": "eq", "value": "api" },
  { "op": "and", "not": true, "children": [
    { "field": "level", "op": "eq", "value": "debug" }
  ] }
] } }
```

A negated single predicate could also be folded into a `neq` leaf; the parser uses the wrapped-NOT form so the tree shape exactly mirrors the source query.

**Attribute path with `@` prefix.**

```
@user.id:42
```

→

```json
{ "filter": { "op": "and", "children": [
  { "field": "attributes.user.id", "op": "eq", "value": 42 }
] } }
```

The `@` prefix is sugar for the `attributes.` prefix. Numeric-looking values are parsed as numbers; quote them (`@user.id:"42"`) to force string.

**Free-text search.**

```
"connection refused"
```

→

```json
{ "search": "\"connection refused\"" }
```

Unquoted bare tokens that aren't `field:value` predicates are also free-text search terms. Each term is matched on its own and the terms are AND-combined, as in Datadog and Kibana (#321): `connection refused` matches events holding both words in any order, at any distance, and `"connection refused"` matches the exact phrase. Terms on either side of a predicate don't join. The top-level terms come back in `search` one space apart, a word as typed and a phrase in double quotes, so `search` reads the same syntax; repeated terms (ignoring case) are written once. Mixed predicate + free-text:

```
service:api "connection refused" timeout
```

→

```json
{
  "filter": { "op": "and", "children": [
    { "field": "service", "op": "eq", "value": "api" }
  ] },
  "search": "\"connection refused\" timeout"
}
```

A term under `OR` or `NOT` becomes a `search` leaf in the tree: `level:error OR timeout` → `{ "op": "or", "children": [ { "field": "level", "op": "eq", "value": "error" }, { "op": "search", "value": "timeout" } ] }`. It matches `message` and `raw` like a top-level term.

**Free-text wildcards (#321).** In a bare free-text word, `*` matches a run of non-whitespace characters (possibly none), `?` one non-whitespace character, and `**` (two or more stars) any run of characters, as in Datadog. The word matches anywhere in the text, so stars at either end are dropped and a word of only stars is no term. A quoted phrase is literal. In a bare word, `\*`, `\?` and `\\` escape a literal `*`, `?` and `\`, in free text and in field values alike; any other backslash outside quotes is a syntax error. A wildcard word is refused with a syntax error ("quote it to search literally") above 1,024 pattern positions (characters and wildcards) or 6KiB of compiled RE2 pattern, the limits measured to keep both the SQL regexp and the live tail's matcher linear (see `docs/internals/notes/321-and-free-text-words.md`); a raw `search` or `search` leaf over them in a request or a new saved query is a 400 `invalid_query_syntax`, while the executor and alerts run a stored one, matching the word as its literal text.

**Wildcards.**

```
service:api-*
```

→

```json
{ "filter": { "op": "and", "children": [
  { "field": "service", "op": "starts_with", "value": "api-" }
] } }
```

Trailing `*` → `starts_with`. Other wildcard positions (leading, middle, `?` for single-char) are documented as supported but in v1 compile to a slower full-scan substring match using `contains`. The UI surfaces a "this query will be slow" warning when a non-prefix wildcard is detected.

**Ranges.**

```
@duration_ms:[1000 TO 5000]
```

→

```json
{ "filter": { "op": "and", "children": [
  { "op": "and", "children": [
    { "field": "attributes.duration_ms", "op": "gte", "value": 1000 },
    { "field": "attributes.duration_ms", "op": "lte", "value": 5000 }
  ] }
] } }
```

`[a TO b]` is inclusive; `{a TO b}` is exclusive (translates to `gt` / `lt`). Open ranges use `*`: `[1000 TO *]` → `gte 1000`.

**Existence check.**

```
@user.id:*
```

→

```json
{ "filter": { "op": "and", "children": [
  { "field": "attributes.user.id", "op": "exists" }
] } }
```

**Nested grouping with OR/AND.**

```
service:api AND (level:error OR (level:warn AND @duration_ms:>1000))
```

→

```json
{ "filter": {
  "op": "and",
  "children": [
    { "field": "service", "op": "eq", "value": "api" },
    { "op": "or", "children": [
      { "field": "level", "op": "eq", "value": "error" },
      { "op": "and", "children": [
        { "field": "level", "op": "eq", "value": "warn" },
        { "field": "attributes.duration_ms", "op": "gt", "value": 1000 }
      ] }
    ] }
  ]
} }
```

The `field:>value` shorthand (without surrounding brackets) is sugar for `field:[value TO *]` with the inclusive flag tracking `>` vs `>=`: `>`, `>=`, `<`, `<=` are all supported.

**Operator precedence.** From tightest to loosest:

1. Parentheses (highest — explicit grouping).
2. Predicate (`field:value`).
3. `NOT` / `-`.
4. `AND` (explicit or implicit — both at the same precedence level).
5. `OR` (lowest).

Operators of the same level associate left-to-right.

**Reserved characters.** `:`, `(`, `)`, `[`, `]`, `{`, `}`, `"`, `\`, and unescaped whitespace are reserved. Use double quotes to include them in values. Within quoted strings, `\"` escapes a quote and `\\` escapes a backslash. Outside quotes, `\*`, `\?` and `\\` are the only escapes (#321).

**Empty query.** An empty search bar means "all events in the time range" — the API receives no `filter` and no `search`, and the time range governs the result set.

#### 7.3.3 Parsing endpoint

The parser is available as `POST /api/parse-query`, which transforms a search-bar string into a filter tree without executing the query. This is used by the UI for live preview and validation, and is available to scripts and CLI tools.

The same parsing also runs implicitly inside `POST /api/query` when the caller passes a `q` field instead of `filter`. Either form is accepted:

```json
{ "time_range": { ... }, "q": "service:api level:error" }
```

is equivalent to

```json
{ "time_range": { ... }, "filter": { "op": "and", "children": [ /* parsed tree */ ] } }
```

Passing both `q` and `filter` is an error (`bad_request` with `details.conflict: "q and filter are mutually exclusive"`).

#### 7.3.4 Filter semantics

- String operators (`eq`, `neq`, `contains`, `starts_with`) are case-insensitive by default; per-leaf `case_sensitive: true` opts into case-sensitive matching. The search-bar syntax has no inline case-sensitive marker in v1 — power users wanting case sensitivity use the API or check a "case sensitive" toggle in the UI.
- `in`/`not_in` accept arrays; null in the array matches null cells; mixed-type arrays allowed.
- `exists` returns true for any non-null value (including empty strings, empty arrays, zero, false). Missing keys and explicit nulls return false.
- Negation is the complement: a negated group (`NOT` / `-`) matches exactly the events its children don't, so an event that lacks the field, or holds an explicit null, matches a negated predicate on it (`-@status:200` returns events with no `status`). `neq` and `not_in` are the complement of `eq` and `in` in the same way. A negated free-text term (`-error`) drops events holding it in `message` or `raw` (#321). Search, counts, histogram, facets and live tail (§7.6) apply the same rule.
- `gt`/`lt`/`gte`/`lte` on `timestamp` as timestamps; on string core columns as strings; on attributes by the value's stored JSON type.
- A value whose type its field can't be compared with is refused with `invalid_filter`, naming the field (#416): a number or boolean in a range on a string core column, a boolean in a range on an attribute, and an object or a list where one value belongs, on any field. A saved query or alert that holds one still loads, and shows the error when it runs.
- Lenient type coercion on attribute filters: numeric strings ↔ numbers, `"true"`/`"false"` ↔ booleans. Coercion failures don't match (no query-level error).
- A promoted attribute (§7.2) compares by its type. On segments that store its column the filter reads the column; on the active segment and on segments sealed before the promotion it computes the same typed value from `attributes`, so both match the same rows. `string` compares text like any attribute. `number` compares numbers: `eq`, `in` and ranges coerce the filter value to a number (`@status:200` matches `200`, `"200"` and `200.0`), and a filter value that is not a number matches nothing. `bool` coerces `"true"`/`"false"` the same way. `exists` is true when the typed value is not NULL, so it is false for an explicit JSON null and, on `number` and `bool` fields, for a value that does not coerce. `contains` and `starts_with` compare the text form on every type. The live tail (§7.6) applies the same rules.

> **⚖ Trade-off.** Lenient coercion means `@user_id:42` matches rows where `user_id` is `42`, `"42"`, or `42.0`. Strict typing would surface upstream inconsistencies; we prefer the matches happen because Vector ships data from many languages with varying JSON conventions.

**Free-text search.** Top-level `search` (or unquoted text in the search bar) is free text in the §7.3.2 syntax: each word or quoted phrase is a term, and each term must be a case-insensitive substring of `message` or of `raw` (a term may match in either, independently of the others) (#321). Terms are AND-combined with each other and with any filter tree; a `search` leaf (§7.3.1) applies the same rule inside the tree. Case-insensitive means Unicode's simple case mapping, one rune to one rune, in SQL and in the live tail alike: SQL matches each term with an RE2 pattern that spells every letter as the class of runes Go lowers to its lower case, and falls back to DuckDB `LOWER` with `contains` for a plain term past the §7.3.2 limits; all-code-point tests lock DuckDB's `LOWER` and the classes to Go's tables. With `q`, the request's `search` and `q`'s top-level terms are joined term by term. Search, counts, histogram, facets, exports, alerts, live tail (§7.6) and `logpond read` give the same answers.

**Free text on a version 2 segment (#143).** A row schema version 2 segment (§7.2) has no `raw`: a term must be a substring of `message`, or of `rest` before `message_at` or of `rest` from it on (#394): `rest` is the line with the message taken out, so a term found across that place is in no line. The clause tests the two parts apart only for a term that can lie across the place in a line Logpond split, one that holds a colon, an opening bracket, a comma or white space followed by a comma, a closing bracket or brace or white space, or a wildcard, and for every term in a file Logpond did not seal, where a row whose offset is inside a character is matched on its `rest` as a whole. A filter leaf on `raw` still compares the line as it was sent, for every operator, so it gives the same rows on both versions, in search, the live tail and `logpond read`. A whole-line row's line is `rest`. A split row's line is its `rest` with the message's canonical encoding put back at `message_at`. Every condition on `raw` of a statement is answered by one call a row of the SQL function `logpond_raw_mask(message, rest, message_at, line_bytes, limit, conditions)` (#394), a Go function that every DuckDB instance has. The statement's source computes it in a projection of its own, its result is one character a condition, and the clause reads each condition's character as a column, so SQL never holds a line. (SQL's own functions need a copy of the text for each kind of character the encoding escapes, and DuckDB keeps every text a function returns for a vector of rows outside `memory_limit`.) The function reads `message` and `rest` where DuckDB holds them and builds one line at a time in one buffer a thread, whose size is the file's longest line as its footer gives it; a longer line fails the statement. It builds only what the conditions read: nothing for a row whose `line_bytes` no `eq` or `in` value's length allows, in an open segment or a file Logpond sealed and has kept since, since a rehydrated or imported file's `line_bytes` is whatever its writer put there and is not given to the function (without case that is a quarter to four times the length, since lowering maps a character to a character of one to four bytes), the first bytes alone when every condition is a `starts_with` or a range, which one byte past the value decides, and the whole line otherwise. When no condition reads as far as any message of the file starts, or the file holds whole lines only, which its footer shows as it shows the smallest offset below, the function is given no message and the column is not read. The function is registered as volatile, which keeps DuckDB from writing the call into the filter once for each condition. A range in a file Logpond sealed whose footer shows that every split row's message starts past the value's end is compiled as the same range on `rest` alone (#394), which DuckDB decides for a row group from the column's statistics, as it does for `raw` in a version 1 file. The footer shows it when the file was written by a DuckDB Logpond seals with, `message_at` is stored as INT32 and every row group with a split row has its smallest offset in its statistics. A rehydrated or imported file and an open segment keep the row by row form: a file from elsewhere can hold an offset past its `rest`'s end, which no statistics show. A statement with such a condition reads `rest`, `message_at`, `line_bytes` and, unless the function is given none, `message`; a sealed read's memory need counts the columns the compiled clause reads, the function's result for a vector of rows and, when `message` is read, the one line buffer, and apart from that range it skips no row group by the line's values, since a version 2 file has no statistics of the whole line. The clause is compiled per segment for the columns that segment has. A whole-line row matches exactly as a version 1 row does. On a split row two things change, and are accepted: a term no longer matches when it spans the edge between the message and the JSON around it (`msg":"Conn`), or when it matched only the escaped spelling of the message in the line (`\n`, `\"` or `\\` written as two characters, or `u001b` out of `\u001b`). A wildcard's `*` or `?` no longer stands for the `"` at the message's edge either. A term that matches inside the message's text, or anywhere in the rest of the line, matches as before. An open segment's rows follow the same rule (a row of a file from before #394 is a whole-line row), and so does the live tail, which matches an event's message and the rest of its line. Following #321's precedent, the first start after the upgrade logs each saved query that has a free-text term that may be affected (a `"` or a `\` once wildcard escapes are resolved, a wildcard word with a `?` or with a `*` between other characters, or `u00` and two hex digits), with whether it has an enabled alert and the terms, then records in the catalog (`startup_checks`, §10.2) that it has.

**Sort.** Defaults to `[{"field":"timestamp","order":"desc"}]`. Sortable fields: `timestamp`, `service`, `level`, `host`, `source`. Sorting on `attributes.*`, `message`, or `raw` is rejected with 400.

**Pagination.** Cursor-based using `(sort keys..., segment_id, intra_segment_row_number)`, the last two in the direction of the first sort key, the way Elasticsearch's `search_after` pages (#245). NULL sorts after every value in both directions. Every sort pages and each page is exact across segments; a sort whose first key is not `timestamp` reads every segment in the range. Cursors invalidate if their segments are evicted, or when sent with a sort other than the one they were handed out for (`cursor_invalidated`).

**Limit.** Default 100, max 1000 (silently clamped).

**Unbounded queries.** Forbidden. Time range required and span ≤ 7 days (configurable via `query.max_time_range`).

> **⚖ Trade-off.** The 7-day cap is a backstop against accidental "show me everything" queries that would scan months of segments. A power user with a real need can raise the cap in config. The UI surfaces this limit clearly in the time-range picker.

### 7.4 Facets

Facets are summaries of distinct values for selected fields, with counts, displayed in the Search view's sidebar. They serve two purposes: discovering what values exist in the data, and one-click filtering by clicking a value.

#### 7.4.1 Built-in facets

Four facets are always available:

| Facet name | Source field | Default cardinality cap |
| ---------- | ------------ | ----------------------- |
| `service`  | `service`    | 100                     |
| `level`    | `level`      | 10                      |
| `host`     | `host`       | 50                      |
| `source`   | `source`     | 50                      |

Built-in facets cannot be disabled, and their fields and display labels are fixed. Their cardinality caps (1-1000) can be set in config (`facets.builtin.<name>.cap`) or from the Admin Facets tab and the API (§13.18), stored in the catalog (#155). A cap set in config wins; the Admin page shows the conflict, and a cap saved from the UI meanwhile applies once the config value is removed. A config value above 1000 is used as 1000, with a warning at startup and on reload.

#### 7.4.2 Custom facets

Operators may declare additional facets in two ways:

1. **Static config.** YAML or `LOGPOND_FACETS_JSON` env var defining facets at startup. See §7.11.
2. **Admin UI.** The Admin view's Facets tab (`/admin/facets`) lets operators add/edit/remove custom facets at runtime. Changes are persisted in the catalog and take effect immediately for new queries.

A facet definition:

```json
{
  "name":          "user_id",
  "field":         "attributes.user.id",
  "display_label": "User ID",
  "cardinality_cap": 25,
  "value_type":    "string"
}
```

- `name` — unique identifier; the sidebar shows the value, and the search syntax can reference the facet as `@<field>:<value>` (the underlying field path, not the facet name).
- `field` — the dotted field path (core column or `attributes.*` path). `message` and `raw` are refused with `400 bad_request` and `details.field` = `field`; a facet already stored on either, in config or the catalog, loads with a warning and is shown as unavailable (`not_supported`, §7.4.3) (#173).
- `display_label` — what the sidebar shows as the section header. Defaults to a title-cased version of `name`.
- `cardinality_cap` — max number of distinct values to surface per query, 1-1000. Unset or 0 uses `facets.default_cardinality_cap` (1-1000, with 0 meaning 50; default 50). Either setting below 0 or above 1000 fails validation: startup stops and a reload is refused (#185). A UI cap above 1000 stored before #185 is used as 1000, with a warning at startup and on reload.
- `value_type` — optional. `string` (default), `number`, `bool`. Controls how values are parsed when clicked into the search bar.

UI-managed facets are stored in the catalog and survive restarts. Config-defined facets are loaded at startup or reload; if a config facet conflicts in name with a UI facet, the config wins and the UI facet is hidden. The config facet's row on the Admin Facets tab shows a "config wins, UI facet hidden" badge and a Delete UI facet action, §13.16 lists the hidden facet as `hidden_ui_facet`, and §13.19 deletes it (#185).

> **⚖ Trade-off.** Allowing UI-managed facets adds catalog state and the risk of operators leaving stale facet definitions around. We accept this because the typical workflow ("I just realized I want to see request_id values") shouldn't require editing config and reloading.

#### 7.4.3 Facet computation

Facet values are computed after the query results. When the search filters on more than time, a segment's first pass is one statement, `facet_scan` (#240): a materialized CTE holds the matching rows' facet values, at most B + 1 rows with B = L / 8 / w (L the statement's memory limit, w the facet values' estimated width a row), and every facet's first pass below is computed over it, so the filter runs once per segment. More than B matching rows (after `facet_scan`, whose rows are thrown away), a sealed read that may not spill, or B under 1 runs `facet_positions` (#329): one statement over the matching rows however many there are, with every approximate facet's first pass in one aggregate, and every exact facet's counts and each approximate facet's counts (of every value when its estimate is at most 10,000, else of its top list) as grouping sets of one `GROUP BY`, so it gives `facet_scan`'s results. On a sealed file of at most 1,000,000,000 rows whose filter reads any of `message`, `raw` or `attributes` as JSON that no facet reads, the filter runs once into bitmaps of the matching rows' positions, one for each block of 131,072 rows that holds a match, and both passes read the rows they mark through a hash join on the block (#360). Before, one bitmap covered the file, read through a semi join (#340: a plain join copied the bitmap once a matching row when the matches were sparse, so on one CPU a search with facets over a 10.9M-row hour with 1.4% of its rows matching took 224s, and then 14s), but DuckDB copied that whole bitmap into every chunk of every pass, so a pass grew with the square of the file's rows: 42s for the statement on a 36M-row hour against 24s now, on one thread of a laptop. The passes' hash tables hold every matched block's bitmap, about 0.9 bytes a row of the file, so a file of an estimated 55M rows or more runs out of a grant of about 63-66MB and runs the separate statements; otherwise each pass evaluates the filter, as on the open segment. On Linux with 1KB events and the default 109MB `memory_limits.sealed_reads`, a search that takes it on every sealed hour peaks 1-23MB higher than with the separate statements (107-116MB of process memory in a 1-CPU container), and the extra is gone once the statement ends. A filter on time alone, or a `facet_scan` or `facet_positions` that runs out of memory, runs the separate statements instead, one per facet form per segment. The form depends on the field (#173):

- **Exact** for `service`, `level` and `source`: `GROUP BY <field>` ordered by count desc.
- **Approximate** for every other field: a first pass per segment (`COUNT`, `approx_count_distinct` and `approx_top_k(K)`, with K = min(max(200, cap + 1), 1,001)). When no segment estimates more than 10,000 distinct values, the exact `GROUP BY` runs. Otherwise the segments' top lists are scored Σ rows_s × (K − rank_s) / K, cut to the best 4,096 (ties by text), and counted exactly on every segment (`WHERE v IN (...)`). With `facet_scan` or `facet_positions`, a segment estimated at 10,000 values or fewer also gives the exact count of every value, and one estimated over gives the exact counts of its own top list, so the second statement runs only on a segment whose counts miss a candidate; one segment alone needs none. The facet is marked `approximate`, always `truncated`, with `distinct_estimate` the largest segment's estimate ("at least about"); the values shown have exact counts.
- **Not faceted** for `message` and `raw`: no statement runs, and the facet is `unavailable` with `not_supported`.

On sealed segments facet statements take grants from `memory_limits.sealed_reads` (§8.6.3) of at least 64MB a thread. A `facet_scan` or `facet_positions` that runs out of memory is not retried: the separate statements run in its place, with their own retry. A facet whose statements run out of memory (after the sealed retry; an open segment's has none) is `unavailable` with `out_of_memory` on its own: the results, the other facets, the histogram and the count carry on, with a `facet_unavailable` warning (§13.4).

**The fold and the match cache (#269).** On a segment of the facet sample that the search reads, the search's keys go into `facet_scan`'s CTE and the page's positions into its result (the fold), so the search and the facets' first pass are one statement that evaluates the filter; the page's rows are then fetched by position. Where `facet_scan` would not run, the search and the facets run apart as above. Where more than B rows match, a sealed read may not spill, or B is under 1, the fold runs `fold_positions` (#331) in the same grant: `facet_positions` with one more pass that returns the page's keys in the fold's order, from the bitmap's rows or by evaluating the filter as `facet_positions`' own passes do, so the search's own statement and the facets' path do not run on that segment and a search's term reads the bodies there twice instead of four times; a segment where it runs out of memory runs them apart. On 12 seeded 1KB hours on one thread a search sorted on `service` took 1.30s instead of 1.74s for `-deadline` and 0.85s instead of 1.03s for `level:info`. A page sorted on time reads one segment: it was 2-5% faster where that segment was a sealed hour, and unchanged within noise on a server page whose newest hour is open. On a sealed segment the fold or `facet_scan` also returns each matching row's position and time when at most 131,072 rows match. Over B, `facet_positions` does the same in its bitmap form (#332), as one row of text holding each match's position and time in position order, since handing Go a row a match cost more than the histogram it saves; the text costs Go about 45B a match whatever the file's size, 4.7MB at 111,111 matches on a 36M-row hour, where returning the bitmap itself in base64 (before #349) cost about 25MB in Go a request and took the search over the 40MB query headroom of §8.2; its pass over the matching rows' times costs 13-27% of the histogram it saves on hours of 3.9-10.9M rows (#340), and 3.6-3.9s against a 43-49s histogram on a 36M-row hour (#360; 105-137s before, when its pass read the rows through the semi join whose cost grew with the square of the file's rows); in its other form, whose pass would evaluate the filter again for about what the histogram costs, a segment over B keeps no matches, and the fold over B keeps none either; when the matches are already kept, the fold's `fold_positions` leaves out its keys and the search reads its page from them. An entry is 8 bytes a match, a 32-bit position and the time as 32-bit milliseconds from the segment's earliest match (#332), plus 512 bytes; a segment whose matches span more than 2^31 milliseconds (about 24.8 days) keeps none. The matches are kept, keyed by the segment, its file and the compiled filter with its time range, until the file is removed, they go unused for 60s, or the sealed-read pool takes their bytes back (§8.1). The histogram, the count and a search sorted on `timestamp` alone with the same filter and range use them: the histogram buckets the times, the count takes their number, and the search reads only `timestamp` at the positions its page can hold, then fetches the page. None of them reads a body. The histogram and the search wait for matches being built by another request, up to what is left of the request's 30s first wait; the count does not. A later request's facets do not use the cache.

**Source segments.** Facet values are derived from the N most recent sealed segments overlapping the current query time range, where N is configurable (default 24, range 1–168). For shorter time ranges, all overlapping segments are included regardless of N.

> **⚖ Trade-off.** Facets are a sample, not an exhaustive index. A value that exists only in older segments may not appear in the sidebar — but it can still be typed manually in the search bar. The sample boundary makes facet derivation fast and predictable.

**Refresh cadence.** Facets are re-derived on every query execution.

**Cardinality overflow.** When a field has more distinct values than its cardinality cap, the top N by count are returned and a `truncated_count` indicator is set. The UI displays a "+ N more (showing top X)" affordance.

**High-cardinality fields.** A facet on a unique-per-row field is approximate (above): the cap's values, each seen about once.

**Promoted fields.** A facet (or value suggestion, §7.5) on a promoted attribute groups by the typed value, from the column where the segment has it and from `attributes` otherwise, and shows whole numbers without a fraction (`200`, not `200.0`).

#### 7.4.4 Facet sets

A facet set is a named sidebar layout: an ordered list of facets to show, each marked expanded or collapsed. Facets the set does not list are hidden. Sets are stored in the catalog (`facet_sets`, §10.2) like UI-managed facets and saved queries, so every browser sees the same sets, and they are managed through §13.28.

- **Customize panel.** The sidebar header is the Facets caption over a full-width button with the active set's full name ("All facets" with no set), which wraps rather than being cut short. The button opens a panel in place of the facets: a checkbox per facet (built-in and custom) to show or hide it, a drag handle plus move up and move down buttons to reorder, a toggle for whether it starts expanded, a set name, and Save set and Cancel. A picker at the top switches sets, and with a set picked the panel also offers Save as new and Delete set. Escape closes the panel.
- **Applying.** The sidebar is laid out in the browser after each search: the set's facets in its order, the rest hidden. Hidden facets are still computed with the query; a set only changes the layout.
- **Active set.** The active set is remembered per browser in local storage, not in the search URL (§7.12.1): it is a viewing preference that should survive new searches and tabs, and a shared search link opens with the reader's own layout.
- **Deleted facets.** A set stores facet names. When a listed facet no longer exists (a deleted custom facet), applying the set skips it; the panel names the missing facets and the next save drops them. The API rejects unknown names on create and update.

### 7.5 Search bar autocomplete

The search bar offers context-aware autocomplete as the user types. Suggestions come from a `POST /api/search-suggest` endpoint that returns ranked completions for a given cursor position in a partial query.

**Suggestion contexts:**

- **Start of token or after a combinator.** Suggest field names, drawn from built-in facets, custom facets, promoted attributes (§7.2), and recently-seen attribute keys. Attribute keys are sampled from the same N-segment window used for facet computation (default 24, configurable via `facets.segment_sample_size`).
- **After a field name (no colon yet).** Suggest `:` as the next character; offer combinators if the predicate is already complete.
- **After `field:`.** Suggest values for that field. For fields configured as facets, the values come directly from the current query's facet computation (already cached for the visible sidebar). For other fields, values are sampled from the same N-segment window, by the same forms as facets (§7.4.3), approximate for fields with many values. `message` and `raw` get no value suggestions (#173), and a busy sealed-read pool gives none.
- **Inside a grouping parenthesis or value list.** Continue suggesting values, plus `OR`/`,` to add another value.
- **At any whitespace position.** Suggest combinators (`AND`, `OR`, `NOT`).

**Debounce.** Suggest requests are debounced 50ms after the last keystroke (short enough to feel instant, long enough to coalesce rapid typing).

**Live result count.** As the user types, the UI also debounces (300ms — longer because counting is heavier) and asks the server for a count of matching events via `POST /api/query/count`. Counts above 10,000 short-circuit to `"≈ 10,000+ events"`.

**Quick-completion shortcuts.** Tab accepts, Enter executes, Up/Down navigate, Escape closes, Ctrl-Space reopens.

**Performance budget.** `search-suggest` and `query/count` must complete in <100ms p95.

### 7.6 Live tail

**Endpoint.** `GET /api/query/stream` (HTTP GET upgraded to WebSocket).

**Subscription.** Client sends a subscription message containing `filter` (the tree form), `search`, or `q`. At least one leaf predicate or non-empty `search`/`q` is required.

**Subscription updates.** New subscription messages replace the current filter; the stream continues without disconnecting.

**Latency.** Effective end-to-end ≤ 2s. "Near-real-time."

**Rate and byte caps.** 100 events/sec (`live_tail.rate_cap`) and 1MiB of frames/sec (`live_tail.byte_cap`) per client by default; the byte cap counts the rendered frame. Over either cap the client is sent a uniform random sample of its matches: each match is drawn by selection sampling, sent with probability `p = min(1, frames left / matches left, bytes left / (matches left × mean frame))`. The frames and bytes left are a token bucket on each cap, refilled at exactly the cap and holding a second of it, plus the refill the batch can still draw on, and no more than the caps less what the batch has sent. The matches left are this match plus the queued events times the share that matched (taken over at least 100 events, so a narrow filter's first match does not read the batch as matching). So the sample is spread evenly over the batch, no batch, a second's events at most, sends more than either cap, and a client averages at most the caps; a second that spans two batches can hold more (#142). The match rate the status reports is the larger of the last two seconds' average and the current batch's matches plus the queued events times the share. Matches not sent increment `events_dropped`, and status frames report the counts and the sampling once a second while events match or sampling lasts, and once when both end.

**Pause and stop.** `{"type":"pause"}` stops event frames on the server; matches go on being counted (`paused_dropped`), with a status each second in which more matched, and are not counted as sampled after a resume. `{"type":"resume"}` sends again from that moment. A pause before the first subscription applies to the stream it starts. `{"type":"stop"}` ends the subscription: it is answered with one status frame, then nothing is matched or sent but the heartbeat until the next subscription. An unknown `type` closes with 4002 (#142).

**Event frames.** Carry the event's `id` (an `ev1` time id with no segment, resolvable by `GET /api/events/{id}` once the batch is stored), and cut `message`, `raw` and attribute strings at `query.result_body_limit` with `truncated`, as in `/api/query` (#142).

**Slow clients.** Each client's fan-out queue holds a second and a half of `expected_load`, so one flush batch fits: `max(256, 1.5 × events_per_second)` events and `max(2 × byte_cap, 5 × event_size × events_per_second)` bytes of `ingest.EventSize` (about 3.1 times the line for a 1KB line), 5MB at the defaults (§8.6.2). It is sized when the client connects. When it is full, events are dropped before the filter and counted (`queue_dropped`, with `queue_dropped_matching` estimated from the share of their batch that matched). A stalled write closes with 4003 after 30s.

**Connection cap.** 20 globally; 4004 on overflow.

**Heartbeat.** Every 30s. UI marks stale after 60s.

### 7.7 Web UI

The UI is server-rendered HTML with HTMX driving server interactions and Alpine.js for small bits of client state. See §11 for the full frontend stack rationale and §12 for the visual style guide. The UI provides three views:

- **Search.** Search bar with autocomplete (top), faceted sidebar (left), results table (center). Time-range picker above the search bar.
- **Live tail.** Search bar with autocomplete (top, required), streaming results.
- **Admin.** Segment list, retention policy, archive backend status, facet configuration pane, manual archive/rehydrate/evict/import controls, and (#157) the Users tab and the Audit log tab.

With sign-in on (§7.14) there are also a sign-in page (`/login`), an Account page (`/account`: your API tokens and a link to change your password) and the top-level Alerts page (`/alerts`, moved from the Admin Alerts tab).

**Theme support.** Three modes — Auto (default, follows `prefers-color-scheme`), Light, Dark. Stored in `localStorage` as `logpond.theme`. Default for new sessions configurable via `theme.default`. See §12 for palette details.

**Timestamp display.** Browser local time with timezone abbreviation by default; toggle to UTC. Server-rendered HTML emits UTC ISO in a `data-ts` attribute; a small JS helper renders the display string client-side.

**Result pagination.** 100 rows initial; "Load more" appends 100. No infinite scroll.

### 7.8 Retention

**Policy axes.** `max_age` and `max_size` (independent; either or both required for retention to act).

**Two sources (#158).** `max_age`, `max_size` and `archive_before_delete` each come from config (the file or an env var) or, when config leaves the field unset, from a value stored in the catalog's `retention_settings` table (§10.2), set from the Admin Overview tab or `PUT /api/admin/retention/policy` (§13.34). Config wins field by field; a stored value for a field config sets is kept, shown as ignored and can be removed. With neither, the default applies (no limit; archive before delete on). `evaluation_interval` is config-only. Stored values are a whole number of hours or days from `1h` to `3650d`, or of MB or GB from `100MB` to `999999GB`. A saved policy applies from the next pass that starts, as a reload does. Startup no longer fails when an archive backend is active with `archive_before_delete` on and no limit: it warns, as a reload does, because a limit can be stored.

**Preview and confirmation (#158).** Before a save, the change is planned against the catalog without acting: the next pass under the proposed policy, the part of it the current policy would not do, the segments sealed within the protected hour that follow later, and where the oldest local data moves. The added part sets the confirmation a save needs: `none`; `confirm` when it archives segments or deletes the local copy of archived ones; `acknowledge` when it deletes segments with no archive copy, or turns `archive_before_delete` off with an active backend. The API takes one `confirm` flag for either degree. The UI sends the degree it showed, the policy's `base` and the review's time, and shows a fresh review instead of saving when the base changed, the degree rose or the review is over 10 minutes old.

**Age.** A segment's age is measured from the end of its window (`segments.window_end`), never from its events' times, so an event dated ahead of the clock does not keep a segment and an old late event ages with the segment it was stored in. `max_size` orders segments by the same time (#231).

**Order under `max_size` (#417).** Rehydrated segments, imports among them, go before the segments this server collected, the oldest window first in each group, until the total is under the cap. An import chooses its window, so it must not decide what collected data goes. What `max_age` removes in the same pass is counted first. A pin or a time limit does not spare a segment, and an import with no archive copy becomes `lost` whatever `archive_before_delete` says. A segment left for a later pass (busy, being rehydrated) is not made up from others. A rehydrated segment counts with its Parquet and its manifest. One that counts with 0 bytes is not chosen, since removing it frees nothing. Hard links to one file, which v0.1.4 could register, count once and go together at the turn of the newest. The preview, a dry run and a pass use one plan, whose actions are in this order.

**Size accounting.** Sealed + rehydrated local segments. Active and archived-only are not counted.

> **⚖ Trade-off.** Rehydrated segments count toward `max_size`, so on a server that sits at its cap they are deleted again at the next pass. We honor the cap to protect the disk, and prefer to lose what was brought back over what was collected here.

**Protected window.** Active segments and segments sealed within the last hour are never deleted.

**Evaluation cadence.** Every 5 minutes (configurable).

**Manual override.** `POST /api/admin/retention/run` with optional dry-run.

**Reload.** All four `retention.*` keys reload (#207). Each pass works from one snapshot of the policy, so a running pass keeps the old values and the next pass that starts uses the new ones. After a change of `evaluation_interval`, or a policy set or cleared, the next scheduled pass runs one new interval after the reload, or right after a running pass that outlasts that. A reload never runs a pass itself.

### 7.9 Archival

Two mutually exclusive backends, set via `archive.backend` (`s3`, `script`, or `none`).

#### 7.9.1 Common archive behavior

- The manifest file is the commit marker. Catalog is updated only after manifest creation succeeds.
- Archive operations run automatically (from retention) or manually.
- Failed archives leave the segment in `sealed` state for retry.
- The catalog tracks archive state via `s3_url` (S3 backend) or `archive_ref` (script backend), with `archived_at` set on success.
- A reload that changes the active backend's settings (`archive.s3.*` or `archive.script.*`) builds a new backend and swaps it in; one that cannot be built fails the reload and keeps the old one (#207). Each archive, rehydrate or verify job and each retention pass uses the backend current when it started, to its end. A rebuilt script backend is probed in the background after the swap; until then its modes read as available and are learned lazily from exit 64.

#### 7.9.2 S3 backend

**Configuration.** Endpoint URL, bucket, prefix, region, credentials. Required IAM: `s3:PutObject`, `s3:GetObject`, `s3:HeadObject`, `s3:ListBucket`. Service never deletes from S3.

**Object key layout.** `{prefix}/segments/YYYY/MM/DD/HH/segment-{id}.parquet` and `segment-{id}.manifest.json` alongside, under the hour the segment's window starts in. Before #231 the hour was the earliest event's; those objects stay where they are, and retrieve tries the catalog's `s3_url` key (in the configured bucket), then the window's key, then the earliest event's key.

**Idempotency.** SHA-256 metadata header (`x-amz-meta-parquet-sha256`); no-op on hash match, overwrite on mismatch with warning.

**Commit ordering.** Upload Parquet → HEAD verify → write manifest.

**Resumability.** Failed uploads leave no manifest; next retention cycle retries. Multi-part upload for objects >64MB.

**Verify endpoint.** `POST /api/admin/archive/verify` walks the prefix and reports orphans/dangling/missing.

#### 7.9.3 Script backend

**Contract.** Configured executable invoked as a subprocess.

**Invocation modes:**

1. `script archive --segment-id <id> --parquet-path <path> --manifest-path <path>`
2. `script verify --segment-id <id>` or `script verify --all`
3. `script retrieve --segment-id <id> --output-parquet <path> --output-manifest <path>`

A script that doesn't support a mode exits 64 (`EX_USAGE`). Unsupported modes are surfaced in the admin UI.

**Environment variables passed to the script:**

| Variable                       | Value                                                       |
| ------------------------------ | ----------------------------------------------------------- |
| `LOGPOND_SEGMENT_ID`           | Segment ID                                                  |
| `LOGPOND_SEGMENT_TIME_START`   | RFC 3339 segment window start                               |
| `LOGPOND_SEGMENT_TIME_END`     | RFC 3339 segment window end                                 |
| `LOGPOND_SEGMENT_ROW_COUNT`    | Row count                                                   |
| `LOGPOND_SEGMENT_PARQUET_SHA256` | SHA-256 of the Parquet (hex)                              |
| `LOGPOND_MANIFEST_VERSION`     | The manifest's own version, `1` or `2` (§10.3); for an invocation with no manifest (a verify, a probe), the newest Logpond writes, `2` (#394) |
| `LOGPOND_INVOCATION_ID`        | Unique ID for correlation                                   |
| `LOGPOND_MODE`                 | `archive`, `verify`, or `retrieve`                          |
| Any `archive.script.env.*` config | Passed through verbatim                                  |

The same values are also passed as command-line flags.

**Exit codes:**

| Code  | Meaning                                                                         |
| ----- | ------------------------------------------------------------------------------- |
| 0     | Success.                                                                        |
| 1–63  | Generic failure. Service retries on next retention cycle.                       |
| 64    | Mode not supported. Service marks this mode unavailable.                        |
| 65    | Permanent failure. Service does not retry; operator must intervene.             |
| 75    | Temporary failure. Service retries on next cycle.                               |

These follow `sysexits.h` conventions.

**Stdout/stderr.** Captured to service logs (stdout=info, stderr=warn), tagged with invocation ID, stored in the `jobs` table for admin UI display.

**Verify mode.** Exit 0 = retrievable, non-zero = not retrievable.

**Retrieve mode.** Must write Parquet to `--output-parquet` and manifest to `--output-manifest`. Service validates SHA-256 against manifest after exit 0.

**Timeout.** Default 600s. SIGTERM, then SIGKILL after 30s grace.

**Concurrency.** One invocation at a time globally, across every script backend a reload builds (#207). A caller waiting for its turn gives up when its context ends.

**Archive ref.** Script's final stdout line prefixed `LOGPOND_ARCHIVE_REF=` is stored in `archive_ref`; opaque to the service, shown in admin UI.

> **⚖ Trade-off.** Scripts give operators full control over destinations at the cost of harder verification and process-startup overhead. The verify mode contract recovers most verification; startup overhead is fine at archive rates of one segment per hour.

### 7.10 Rehydration & sideload

**In-place rehydrate.** `POST /api/rehydrate` with a time range. Service identifies overlapping archived segments and retrieves via S3 download or script retrieve mode. Catalog updated to `rehydrated` with `evict_after = now + ttl`.

**Already-local rehydrate.** No download; the time limit is only ever lengthened: a longer limit replaces a shorter one, a shorter one changes nothing, and a segment kept until removed stays that way (#156).

**Rehydrate availability.** If the backend doesn't support retrieve, returns 501 with `rehydrate_unsupported`.

**Sideload.** `POST /api/import` with multipart Parquet + manifest. Validates schema version and `parquet_sha256`. Always works regardless of backend.

**Segment ids on import (#410).** An id becomes a file name, an archive key and a folder name, so every import route accepts only `[A-Za-z0-9][A-Za-z0-9._-]{0,127}` and refuses anything else before it writes outside its staging folder. That holds every id Logpond writes: a window id (12 digits) at any `segment_window` and a late seal's `<window>-late-<n>`. A row from an earlier version whose id breaks the rule but holds no path separator still archives, rehydrates and evicts its own file. One whose id holds a separator is never archived or retrieved, and retention, the evictor and a manual evict update its row without deleting the file at its `local_path`, logging the path.

**Time-overlap on sideload.** Accepted; UI flags overlap with a yellow indicator.

> **⚖ Trade-off.** Rejecting overlapping sideloads would prevent merging logs from different environments. We accept; the UI warning surfaces the situation.

**Watched directory.** `/data/import/` polled every 30s. Files picked up with a `.ready` marker. Each must be a regular file. It is opened once and copied into a private folder in `rehydrated/`, and the copy is what is checked and registered (#410), so nothing that still holds the original can change the segment; the copy is admitted against free disk (§8.3), and a triplet that does not fit waits for a later sweep. On success the originals are deleted and the marker moves to `imported/{id}/`. On failure the triplet moves to a new folder, `failed/{stem}/`, the files' common name, or `failed/{stem}-{UTC time}/` when that name is taken, with `error.txt`, so no refusal replaces another's files or reason (#411). Links under `import/` are never followed out of it. `imported/` and `failed/` are checked before anything is copied: while one of them cannot take files (a link out of `import/`, a mount, a file), every triplet waits and the log names the folder. A triplet left by a stop between the insert and the move is recognized by its hash and finished.

**Placing an import (#411).** Each route stages, hashes and checks its files without a lock, then all three go through one step that holds two in-process locks: one on the id with its case folded, and the segment's own. It refuses an id that has a row in any state, an id whose files another row owns (on a disk that ignores case, any id that differs only in case), and a file already at the final name, then renames the files into place and inserts the row. So parallel imports of one id leave one segment, and other ids do not wait. A file no row names is a leftover of a stop between the rename and the insert when it has the import's own `parquet_sha256`, and is replaced; with other content it is kept and the import refused. The insert gets 20s of a 30s limit, so what became of it can still be read. When the catalog does not answer in that time, the files stay and are removed in the background once it says there is no row. The watcher does not wait for a busy segment: it leaves the triplet for the next sweep.

**Column types on import (#411).** An import refuses a Parquet with a required column (§7.2) that is missing or that DuckDB reads as a type searches do not use as it is, naming the column. Accepted: any timestamp, or a date, for `timestamp`; an integer for `message_at` and `line_bytes`; a string for the others; also the `JSON` type for `attributes`, and a column that is always null without a type for all but `timestamp`. It also refuses a damaged footer, one with two schemas, more than 10,000 columns or 100 levels of nesting, a footer that DuckDB would take more than 120MiB of memory to read (estimated in Go before DuckDB opens the file), a column of the `GEOMETRY` or `GEOGRAPHY` type (#449), and a column named `file_row_number`. It walks the page headers of the needed columns too, in Go, and refuses a file whose pages hold fewer values than the footer says or have no readable header; past 10 seconds, 2^20 pages or 64MiB of page headers the rest is accepted unchecked (#425). A check is limited to 30 seconds. One that ends with the process is tried once more at the next start, and then the triplet goes to `failed/`. In a segment that is already stored, a text column or `attributes` of another type is cast where it is read and a missing one is `NULL`; one that cannot be read (another `timestamp`, `file_row_number`, a damaged footer, or one over 256MiB) is skipped by searches as unavailable (§13.4).

**Unreadable data (#425).** A segment with a local Parquet, imported, rehydrated or sealed here, whose data DuckDB fails to read (a page that does not decompress or decode, text that is not UTF-8, a file that ends too early) is skipped by searches in the same way, with the reason. Only errors on a list of types and text prefixes count, but for the footer of an imported or rehydrated segment, where every DuckDB error counts that cannot pass; everything else, such as a cancelled read, a memory limit, a full disk or a file that is gone, stays the request's error. The statement runs once more in a new DuckDB instance before the segment is judged, and only when DuckDB can still allocate memory. The finding is kept in memory by the file's path, hash, size, modification time, inode and change time, for an hour, a damaged footer's too. An `attributes` string that is not JSON is read as none and does not cost the segment.

**Windows on import (#417).** An import whose window (the one its row would get) ends more than 24 hours after the server's clock is refused on every route, naming the window and the clock. Event times are not checked against the clock: a segment Logpond wrote can hold an event dated ahead. All four times must be in the years 0 to 9999 in UTC, the ones the catalog reads back. A row that holds another reads as the nearest of them, so it cannot fail a list of segments.

**Far-off event times (#435).** Ingest keeps an event's time as sent, within what DuckDB stores. A segment's `time_start` and `time_end` are kept within the years 0 to 9999, since the catalog compares times as text, so such an event does not hide its segment from a search of any other time. Rows from before are repaired at startup, without a migration.

**Sizes on import (#410).** The catalog records the received file's size, whatever the manifest gives; a difference is logged. Negative counts, a manifest over 1MiB and a file without Parquet's magic bytes are refused.

**Time limits and persistence.** Each rehydrated segment has its own limit (`evict_after`), chosen when rehydrating: 1 to 365 days or kept until removed (`persistent`, no limit). The default is `rehydration.ttl_days` (7 days, at most 365, reloadable). The rehydrate dialog offers 1, 7 and 30 days (plus a non-preset default) and Until removed. Extend (§13.11a) adds days to the current limit, or to now once it has passed, and the result is at most 365 days from now. Changes to a limit are compare-and-set on `evict_after`, and the evictor claims an expired segment against the value it read, so an Extend that lands first keeps the segment (#156).

**Offline reading.** `logpond read [flags] <file|dir|glob>... ['<query>']` searches sealed, rehydrated, imported or archived Parquet segments (and their manifests, when present) without the service, a catalog or a config file. The query uses the search bar's syntax and the server's parser and compiler, so it matches the same events the UI does for the same range; promoted fields are taken from the files' own `attributes.*` columns. Flags: `--query`/`-q`, `--from`/`--to` (inclusive), `--limit` (default 100, `0` for all), `--sort desc|asc` (default `desc`), `--format text|json|csv` (NDJSON and CSV in the export shapes of §13.27; text writes control characters other than tab as escapes, #406), `--memory-limit` (DuckDB, default 64MB) and `--color`. Output streams in timestamp order across all files. A Logpond data dir is read from `segments/sealed/` and `rehydrated/`. Exit codes: 0 success, 1 read failure, 2 usage or query error, 3 input error (missing path, not Parquet, not a segment). Reading from S3 directly is out of scope; download the objects first.

### 7.11 Configuration

Two sources, combinable:

- **YAML file.** Default `/etc/logpond/config.yaml`; override with `LOGPOND_CONFIG`.
- **Environment variables.** Take precedence. Naming: `LOGPOND_<UPPERCASE_DOTTED_PATH>`.

Source, facet and promoted attribute definitions can be set as single JSON env vars (`LOGPOND_SOURCES_JSON`, `LOGPOND_FACETS_JSON`, `LOGPOND_PROMOTED_ATTRIBUTES_JSON`).

#### 7.11.1 Full configuration reference

| Config field                         | Env var                                 | Default                  | Reloadable |
| ------------------------------------ | --------------------------------------- | ------------------------ | ---------- |
| `listen_address`                     | `LOGPOND_LISTEN_ADDRESS`                | `0.0.0.0`                | No         |
| `port`                               | `LOGPOND_PORT` (or Dokku `PORT`)        | `8080`                   | No         |
| `data_dir`                           | `LOGPOND_DATA_DIR`                      | `/data`                  | No         |
| `segment_window`                     | `LOGPOND_SEGMENT_WINDOW`                | `1h`                     | No         |
| `sealing_interval`                   | `LOGPOND_SEALING_INTERVAL`              | `60s`                    | No         |
| `log_level`                          | `LOGPOND_LOG_LEVEL`                     | `info`                   | Yes        |
| `expected_load.event_size`           | `LOGPOND_EXPECTED_LOAD_EVENT_SIZE`      | `1KB`                    | No         |
| `expected_load.events_per_second`    | `LOGPOND_EXPECTED_LOAD_EVENTS_PER_SECOND` | `1000`                 | No         |
| `memory_limits.duckdb`               | `LOGPOND_MEMORY_LIMITS_DUCKDB`          | derived (`128MB`), §8.6.3 | No        |
| `memory_limits.seal`                 | `LOGPOND_MEMORY_LIMITS_SEAL`            | derived (`64MB`)         | No         |
| `memory_limits.ring_buffer`          | `LOGPOND_MEMORY_LIMITS_RING_BUFFER`     | derived (`50MB`)         | No         |
| `memory_limits.ingest_requests`      | `LOGPOND_MEMORY_LIMITS_INGEST_REQUESTS` | derived (`32MB`)         | No         |
| `storage.checkpoint_threshold`       | `LOGPOND_STORAGE_CHECKPOINT_THRESHOLD`  | derived (`64000000`)     | No         |
| `storage.seal_checkpoint_threshold`  | `LOGPOND_STORAGE_SEAL_CHECKPOINT_THRESHOLD` | derived (`32MB`)     | No         |
| `storage.active_row_group_rows`      | `LOGPOND_STORAGE_ACTIVE_ROW_GROUP_ROWS` | derived (`16384`)        | No         |
| `query.max_time_range`               | `LOGPOND_QUERY_MAX_TIME_RANGE`          | `7d`                     | Yes        |
| `query.result_body_limit`            | `LOGPOND_QUERY_RESULT_BODY_LIMIT`       | `4KiB`                   | Yes        |
| `facets.segment_sample_size`         | `LOGPOND_FACETS_SEGMENT_SAMPLE_SIZE`    | `24`                     | Yes        |
| `facets.default_cardinality_cap`     | `LOGPOND_FACETS_DEFAULT_CARDINALITY_CAP`| `50`                     | Yes        |
| `facets.builtin.service.cap`         | `LOGPOND_FACETS_BUILTIN_SERVICE_CAP`    | `100`                    | Yes        |
| `facets.builtin.level.cap`           | `LOGPOND_FACETS_BUILTIN_LEVEL_CAP`      | `10`                     | Yes        |
| `facets.builtin.host.cap`            | `LOGPOND_FACETS_BUILTIN_HOST_CAP`       | `50`                     | Yes        |
| `facets.builtin.source.cap`          | `LOGPOND_FACETS_BUILTIN_SOURCE_CAP`     | `50`                     | Yes        |
| `facets.custom` (YAML)               | `LOGPOND_FACETS_JSON`                   | (none)                   | Yes        |
| `promoted_attributes` (YAML)         | `LOGPOND_PROMOTED_ATTRIBUTES_JSON`      | (none)                   | Yes        |
| `live_tail.rate_cap`                 | `LOGPOND_LIVE_TAIL_RATE_CAP`            | `100`                    | Yes        |
| `live_tail.max_clients`              | `LOGPOND_LIVE_TAIL_MAX_CLIENTS`         | `20`                     | Yes        |
| `live_tail.byte_cap`                 | `LOGPOND_LIVE_TAIL_BYTE_CAP`            | `1MiB`                   | Yes        |
| `retention.max_age`                  | `LOGPOND_RETENTION_MAX_AGE`             | (unset)                  | Yes        |
| `retention.max_size`                 | `LOGPOND_RETENTION_MAX_SIZE`            | (unset)                  | Yes        |
| `retention.archive_before_delete`    | `LOGPOND_RETENTION_ARCHIVE_BEFORE_DELETE` | `true`                 | Yes        |
| `retention.evaluation_interval`      | `LOGPOND_RETENTION_EVALUATION_INTERVAL` | `5m`                     | Yes        |
| `rehydration.ttl_days`               | `LOGPOND_REHYDRATION_TTL_DAYS`          | `7`                      | Yes        |
| `archive.backend`                    | `LOGPOND_ARCHIVE_BACKEND`               | `none`                   | No         |
| `archive.s3.endpoint`                | `LOGPOND_ARCHIVE_S3_ENDPOINT`           | (unset)                  | Yes        |
| `archive.s3.bucket`                  | `LOGPOND_ARCHIVE_S3_BUCKET`             | (unset)                  | Yes        |
| `archive.s3.prefix`                  | `LOGPOND_ARCHIVE_S3_PREFIX`             | `logpond/`               | Yes        |
| `archive.s3.region`                  | `LOGPOND_ARCHIVE_S3_REGION`             | `auto`                   | Yes        |
| `archive.s3.access_key_id`           | `LOGPOND_ARCHIVE_S3_ACCESS_KEY_ID`      | (unset)                  | Yes        |
| `archive.s3.secret_access_key`       | `LOGPOND_ARCHIVE_S3_SECRET_ACCESS_KEY`  | (unset)                  | Yes        |
| `archive.script.path`                | `LOGPOND_ARCHIVE_SCRIPT_PATH`           | (unset)                  | Yes        |
| `archive.script.timeout`             | `LOGPOND_ARCHIVE_SCRIPT_TIMEOUT`        | `600s`                   | Yes        |
| `archive.script.env.*`               | `LOGPOND_ARCHIVE_SCRIPT_ENV__*`         | (none)                   | Yes        |
| `sources` (YAML)                     | `LOGPOND_SOURCES_JSON`                  | one `default` source     | Yes        |
| `sources[].ingest_tokens`            | (see `LOGPOND_INGEST_TOKEN__*`)         | (none)                   | Yes        |
| (n/a)                                | `LOGPOND_INGEST_TOKEN__<source>`        | (none)                   | No         |
| `alerts.check_interval`              | `LOGPOND_ALERTS_CHECK_INTERVAL`         | `1m`                     | No         |
| `alerts.max_concurrent_checks`       | `LOGPOND_ALERTS_MAX_CONCURRENT_CHECKS`  | `2`                      | No         |
| `alerts.webhook_timeout`             | `LOGPOND_ALERTS_WEBHOOK_TIMEOUT`        | `10s`                    | No         |
| `alerts.script_timeout`              | `LOGPOND_ALERTS_SCRIPT_TIMEOUT`         | `30s`                    | No         |
| `alerts.base_url`                    | `LOGPOND_ALERTS_BASE_URL`               | (unset)                  | No         |
| `theme.default`                      | `LOGPOND_THEME_DEFAULT`                 | `auto`                   | Yes        |

`facets.segment_sample_size` controls the N most recent sealed segments scanned for facet values and autocomplete.

`facets.builtin.<name>.cap` sets per-built-in caps, winning over a cap set from the UI or API (§7.4.1); unset, the UI cap or the default applies. Custom facets specify their own in the `facets.custom` array entry.

`promoted_attributes` is a list of `{field, type}` entries: `field` is an `attributes.` path whose segments use letters, digits, `_` and `-` (`attributes.http.status_code`), and `type` is `string`, `number` or `bool`. At most 32 fields; duplicates are rejected, including names that differ only in case, since DuckDB column names are case-insensitive. A reload applies to segments sealed afterwards (§7.2). Fields can also be promoted from the UI and API (§13.31); the 32-field limit counts both, and when both name the same field (ignoring case) the config entry wins.

```yaml
promoted_attributes:
  - field: attributes.http.status_code
    type: number
  - field: attributes.http.endpoint
    type: string
```

#### 7.11.2 Reloadable vs. non-reloadable

Reloadable fields change via `SIGHUP` or `POST /api/admin/reload`. Non-reloadable require restart.

#### 7.11.3 Theme default

`theme.default` controls the default for new sessions. Existing `localStorage` preferences always win.

### 7.12 Search workflow

These search view features build on the core search experience. Each one stays within the v1 constraints: the 256MB memory budget (§8.2), the ~60KB no-build-step client payload (§3.1, §11), a single operator, and the §3.2 non-goals. Saved queries in the UI are part of the search view sketch (§14.2) and use §13.13-13.15.

#### 7.12.1 Shareable search URLs

Each search pushes its state into the `GET /` query string (via `hx-push-url`): the query (`q`), the time range (preset, or explicit from/to), and the sort. The search view restores that state on load. This gives working browser back/forward, bookmarkable searches, and links that can be pasted into an incident channel. It needs no new storage or endpoints. A saved query (§13.13) can also be opened as a link.

#### 7.12.2 View in context

When an error line matches a search, the next step is usually to see what happened around it. From an expanded result row, a "View in context" action shows the N events before and after that event from the same `service` and `host`, ignoring the active search filter.

It reuses `POST /api/query` (§13.4) with a narrow time window centered on the event and a two-field filter, so it needs no new query engine work. Results render with the same row component as the search view, with the original event highlighted.

The link names the event by its id (§13.32). The handler resolves the id to where the event is stored now, its segment and position, and highlights the row stored there, so a link made while the event's hour was open still marks it after the hour seals (#142). A link from before ids (`key=`) shows the events around its time with none marked.

#### 7.12.3 Quick filter actions on expanded rows

Each attribute in an expanded result row has inline actions:

- "Filter to value": adds `field:value` to the search bar.
- "Exclude": adds `-field:value` to the search bar.
- "Copy raw JSON": copies the event's raw payload to the clipboard.

The filter actions reuse the search-bar rewrite that facet checkboxes use (§14.2), so fields that are not configured as facets can be filtered in one click as well.

#### 7.12.4 Search to live tail handoff

A "Tail this query" action on the search view opens the live tail view (§14.3) with the current query already filled in, so a search can move to a live stream without retyping it. It depends on §7.12.1 for carrying the query in the URL.

#### 7.12.5 Event-count histogram

A small bar strip above the search results shows matching event counts per time bucket across the selected range. Dragging across the strip sets the time range to the selection. It answers "when did this start?" at a glance.

This is the costliest of the search workflow features. It needs a new count-by-bucket endpoint (a `GROUP BY` time bucket over the same filter as the search), a hand-rolled SVG with no chart library so the client stays within the ~60KB budget, and validation that search stays within the §19 latency targets.

**Stored counts (#130).** When a segment seals, its events are counted per minute and level, and the counts are stored in the catalog (`segment_counts`, §10.2) in the seal's own transaction. A failure to count or to store them never fails the seal: the segment seals without counts. A histogram with no free text, a filter that is absent or names only `level`, and whole-minute buckets answers each sealed segment that has a local file from its counts: the minutes wholly inside the range are added up, and only the partial minute at each end of the range is read from the file, and only when the counts have events in it. A filter on `level` is evaluated once per request over the level values the segments hold, in a small DuckDB instance of the executor's own; any error there, or a filter with more than 1,000 level values (#406), reads the segments as before. Counts are used only while the segment's row still names the same file (SHA-256 and row count) and they add up to its row count. A segment with no valid counts (one sealed before #130, imported or rehydrated) is counted from its file the first time a histogram needs it, once however many requests want it at once, and the counts are stored if its row still names that file; a count that does not add up to the row's count is used for that request and that file and row count are not counted again until restart, while a count turned away because the row changed meanwhile (the segment archived or marked lost during the count) is simply not stored, so the segment is counted again when it is back. Over 64 distinct levels a segment stores totals per minute only and serves only unfiltered histograms. Every other histogram, and the open segment, are read as before. A sealed segment answered from its stored counts is not read, so it gives the histogram no `segment_too_large` or `segment_unavailable` warning even when the search over the same range warns about it; only a segment the histogram reads, or the partial minute it reads at each end of the range, can warn. One already found unreadable (§7.10) is left out and named instead. A count of a file keeps the request's busy rule (§8.6.3): a request whose count finds the sealed-read pool busy answers `503 sealed_reads_busy` rather than wait again to read the segment, and once a count it waited for had a grant, its later statements are not first statements. `logpond_histogram_segments_total{path}` (§13.15) counts the path each sealed segment takes.

#### 7.12.6 Export current results (NDJSON / CSV)

The current search (query and time range) can be downloaded as NDJSON or CSV, for sharing evidence or loading the data into another tool. The export streams rows to the response instead of buffering them, and has a hard row cap so memory stays within the 256MB budget (§8.2). An export over a sealing hour reads it through the seal and the switch to its Parquet, every row once (#209); `503 segment_sealing` is left for a sealing hour whose reader cannot open, and an export still reading an hour 15 minutes after its seal committed fails with it, to be retried. Endpoint: §13.27.

### 7.13 Saved-query alerts

Added after v1 by #80, as the one exception to the alerting non-goal (§3.2). A saved query (§13.13) can carry one optional alert: notify when the query's match count over a recent window is above or below a threshold.

**Rule.** `comparator` (`above`: count > threshold, `below`: count < threshold), `threshold` (a whole number, 0-1,000,000,000; at least 1 with `below`), `window` (1m to `query.max_time_range`). The check counts the saved query's `q` (or `filter`, `filters`, `search`) over `[now - window, now]`; the saved query's own `time_range` is not used. Counting uses the §13.5 count path with a guard of `max(10001, threshold + 2)`, enough to decide either comparator; a count that hits the guard is reported as a lower bound.

**Schedule.** Every `alerts.check_interval` (default 1m, at least 10s) the evaluator checks every enabled alert, at most `alerts.max_concurrent_checks` (default 2) at a time, each bounded by the interval. Cycles never overlap: one that runs long delays the next.

**States and notifications.** An alert is `ok` or `triggered`. A check that meets the rule makes it `triggered`, one that does not makes it `ok`. A notification is sent when the state differs from the last state notified: one `triggered` notification on the change, none while it stays triggered, one `recovered` notification when it clears. State, the last state notified, the trigger time and the last check (time, count, error) live in the catalog (§10.2), so a restart neither loses nor repeats a notification. A failed check records its error and leaves the state alone. A failed delivery leaves the last state notified unchanged, so the next check tries again; there is no retry between checks beyond the webhook's own bounded retry. Turning an alert off resets it to `ok` without a notification; changing a rule keeps the state. Deleting a saved query deletes its alert.

**Delivery** is chosen per alert:

- **Webhook.** `POST` of the JSON payload below to an `http`/`https` URL, `Content-Type: application/json`, timeout `alerts.webhook_timeout` (default 10s). 2xx is success. Network errors, timeouts, 429 and 5xx are retried twice, after 1s and 2s; other statuses and redirects fail without retry. Logs show only the URL's scheme and host.
- **Script.** An absolute, normalized path to an executable file, checked when the alert is saved. Run like the archive script (§7.9.3): `script alert --event <e> --state <s> --saved-query-id <id> --count <n> --comparator <c> --threshold <t> --window <w>`, the same values plus the rest of the payload as `LOGPOND_ALERT_*` variables (and `LOGPOND_MODE=alert`, `LOGPOND_INVOCATION_ID`) in the archive script's scrubbed environment, and the payload JSON on stdin. Exit 0 is success. Timeout `alerts.script_timeout` (default 30s), then SIGTERM and SIGKILL after 5s. Output goes to the service log tagged with the invocation ID. One alert script runs at a time.

**Payload.**

```json
{
  "version": 1,
  "event": "triggered",
  "state": "triggered",
  "previous_state": "ok",
  "saved_query": { "id": "sq-9a01", "name": "Worker errors", "q": "service:worker level:error" },
  "rule": { "comparator": "above", "threshold": 50, "window": "5m" },
  "count": 73,
  "count_exact": true,
  "window_start": "2026-12-08T14:27:00Z",
  "window_end": "2026-12-08T14:32:00Z",
  "checked_at": "2026-12-08T14:32:00Z",
  "triggered_at": "2026-12-08T14:32:00Z",
  "link": "https://logs.example.com/?q=service%3Aworker+level%3Aerror&range=custom&from=...&to=...&sort=desc",
  "message": "Worker errors triggered: count 73 is above 50 in the last 5m"
}
```

`event` is `triggered`, `recovered` or `test`. `link` is the shareable search URL (§7.12.1) for the checked window, prefixed with `alerts.base_url` when set.

**Test notifications** (`event: test`) use the alert's last check and run no query; webhooks get one attempt.

**UI.** The save dialog has an optional "Alert on this query" section with the rule, the delivery and Send test (§14.2). The Alerts page (`/alerts`, #157) lists every alert with its state, last check and delivery, edits them in place, and sends a test to one or all (§14.5).

**Budget.** A check is one count query, so the concurrency cap bounds the extra memory to that of `alerts.max_concurrent_checks` live counts (§8.2). Alert scripts, like archive scripts, are not counted in the 256MB budget.

> **⚖ Trade-off.** Retrying an undelivered notification only at the next check, instead of on a backoff schedule of its own, keeps the evaluator stateless between cycles and bounds retries to one per alert per interval. A receiver that is down gets the current state once it is back, not every change it missed.

### 7.14 Authentication

Added by #157. Off by default (`auth.enabled: false`); while off, every request is the `anonymous` admin, as before, and every page shows a banner saying so (hidden by `auth.hide_unauthenticated_banner`). Ingest and `/healthz` are never gated. The user guide is `docs/authentication.md`.

**Principals.** A request is signed in by, in order: an `Authorization: Bearer lp_...` API token, a session cookie (`__Host-logpond_session` when `Secure`, else `logpond_session`), or a trusted proxy's user header (`auth.proxy.user_header`, believed only from a peer in `auth.proxy.trusted_proxies`, which must be set explicitly when the header is). Bearer values without the `lp_` prefix are ignored. Proxy users are created as viewers on first sight; members of `auth.proxy.admin_group` are admins while they are in it.

**Users.** People (built-in, with an argon2id password of 12 to 1,024 bytes, or proxy) and service accounts (no password; own tokens). Usernames are unique without regard to case. The bootstrap admin comes from `auth.bootstrap_admin` when no enabled admin exists, which is also the lockout recovery path; it and admin-set passwords must be changed at the next sign-in. The last enabled admin can't be demoted, disabled or deleted.

**Roles.** Two: viewer and admin. Viewers search, tail, and create, edit and delete any saved query, alert and facet set, and manage their own tokens and password. Admins also do everything under `/admin`, `/api/admin`, segments, jobs, archive, rehydrate, import, facet writes and reloads. The route policy is by chi pattern (`auth.Classify`): an unlisted `GET` is viewer, an unlisted write is admin. Read-only tokens can only use `GET`s and the read-only `POST`s. Token creation, user management writes and ingest token writes (§13.33) need a browser session.

**Sessions.** Server-side, 7-day sliding idle timeout, 30-day absolute lifetime, at most 50 per user. Password change ends the user's other sessions; reset, disable and delete end all of them and close their live tail streams. Browser writes are checked for cross-origin (`Sec-Fetch-Site`, `Origin`), and the live tail WebSocket for same origin.

**Sign-in off (#412).** The same two checks apply. Logpond also answers only to `localhost`, IP addresses, its own `listen_address` and the names in `auth.allowed_hosts` (`LOGPOND_AUTH_ALLOWED_HOSTS`; exact names, `*.` for subdomains, `*` for any), so a page whose own name points at Logpond can't pass as same-origin; others get `403 host_not_allowed`. It is on by default with an empty list. Exempt are `GET /healthz` and ingest without a browser's `Origin` or `Sec-Fetch-Site`. `X-Forwarded-Host` from a trusted proxy must be allowed too, and never allows a `Host` that isn't. With sign-in on the setting is unused: another host name has no session cookie.

**Frames and reads from other sites (#412).** With sign-in off and on, every response has `X-Frame-Options: SAMEORIGIN` and `frame-ancestors 'self'` in its `Content-Security-Policy`, with no setting. The `GET`s that write or do costly work (query export, audit list and export, promoted type suggestion, retention preview, and all of `/ui/`) are checked for cross-origin as writes are; cheap reads are not. Pages are refused from another site only when the browser isn't opening one (`Sec-Fetch-Mode`, `Sec-Fetch-Dest`), so links from other sites work.

**Ingest from a browser (#412).** With sign-in off and on, ingest a browser sends from another website is refused unless the source requires a token (§7.1.5).

**Rate limiting.** Per username and client (5 failures, then 1 minute doubling to 15) and per client (30 failures in 15 minutes); IPv6 keyed by /64; fails closed when its table is full of blocked entries.

> **⚖ Trade-off.** Built-in sign-in reverses the v1 non-goal of leaving UI auth to a reverse proxy (§3.2), because a proxy alone can't attribute changes to a person for the audit log (§7.15) or tell viewers from admins. Keeping it opt-in, and keeping proxy-header sign-in, leaves existing proxy setups working.

### 7.15 Audit log

Added by #157. Every write request is recorded in the `audit_events` table (§10.2), with sign-in on or off: who (name, kind, method, token name), client address, action (`<object>.<verb>`), target, a before/after diff with secrets dropped, HTTP status and error code. Handlers name their entries with `audit.Annotate`; background work (scheduled retention that archives or deletes, eviction, the import watcher, bootstrap, `SIGHUP` reloads, the purge of revoked ingest tokens) is recorded as `system`; the ingest token actions are listed in §13.33 and the extraction rule actions in §13.35. Failed writes and failed sign-ins are aggregated per client, action and error within a minute, with a global cap of 120 failure entries a minute (the rest are counted in `audit.failures_suppressed`). A seal on demand is recorded when accepted and again with its outcome, outside that aggregation and cap (§13.36). Refused cross-site and unlisted-host writes are failures like any other, so a burst of them is merged (#412). `audit.export` entries are merged past the first 5 per user in 10 minutes, into one entry per sign-in method, token and address with a repeat count and the distinct queries, at most 6 per user (#412). Details over 8KB keep their keys: long strings and lists are cut and `truncated: true` is added (#423). Reads and ingest are not recorded. Entries are kept for `audit.retention` (default 90d, hot-reloadable) and deleted hourly after. Admins read them on the Audit log tab with a query language modelled on §7.3, facets for who, action and result, and a CSV export (100,000 rows, one at a time, formula-quoted cells).

## 8. Non-functional requirements

§8.6 models how these budgets and Logpond's internal limits scale with event size and rate.

### 8.1 Performance

| Metric                                | Target                                      |
| ------------------------------------- | ------------------------------------------- |
| Sustained ingest rate                 | 1,000 events/sec at steady state            |
| Burst ingest rate                     | 5,000 events/sec for up to 10 seconds       |
| Ingest endpoint p99 latency           | < 50ms at sustained rate, at the client, seals included (with data on a local disk and a whole core, two CPUs of quota or a 10ms quota period; #228) |
| Query latency, 1-hour range, core-column filters | < 500ms p95 (incl. facets); measured over at 4KB-32KB, see §8.6.4 (#142), and at 1KB: 3.39s over a sealed hour of a day, 16.5s with the open hour (#193) |
| Query latency, 24-hour range, core-column filters | < 2s p95 (incl. facets); estimated over at 4KB-32KB, see §8.6.4 (#142), and measured over at 1KB: 70-106s over a day (#193) |
| Query latency, attribute-filter dominant queries | best-effort; may be 2–5× slower |
| Search-suggest latency                | < 100ms p95                                 |
| Query count latency                   | < 100ms p95                                 |
| Search-bar parse latency              | < 5ms p99                                   |
| Live tail end-to-end delay            | < 2s from ingest to browser                 |
| Segment seal duration                 | < 30s p95 for a one-hour segment at target rate (measured 12-17s in #93 and 19-20s in #116 with events of about 480 bytes; 84s in #145 with 1KB events, over target; on the slower soak droplets in #161, 77-82s at about 480 bytes, 178-197s at 1KB and 405-425s at 1KB with loadgen's random filler; since #162 on the same droplets, medians of 149-151s at 1KB and 313-331s with random filler, against main's 182-192s and 397-412s; 280-308s beside ingest at 1KB in #193's standard container) |
| UI first contentful paint             | < 500ms on a local network                  |
| UI total client asset size (gzipped)  | < 60KB                                      |

**A 36M-row hour (#360), measured.** On logpond-4kb-a (`s-2vcpu-4gb`, container 1 CPU and 2g, the default 109MB pool), a search with six facets over #349's sealed hour of 36M rows (the model's 10,000 events/s, lines of about 300 bytes) took 98-105s for `"123 filler"` (36,000 matches), 87-94s for `"seq=123"` (111,111) and 72-75s for `"seq=12"` (1,111,111), against 547-576s, 532-561s and 407-417s before #360. So the 1-hour query target is still missed by far at that rate on one CPU: one scan of the hour's bodies for the filter, as the histogram does when no matches are kept, takes 43-49s there. On the same droplet the search over a 10.8M-row hour with `"seq=12"` (111,111 matches) took 22-24s, against 65-70s before.

**Histograms from stored counts (#130), measured.** On logpond-1kb-a and -b (`s-2vcpu-4gb`, container 1 CPU and 2g, a day of 22 seeded hours of 1,024-byte events plus about 3 hours from loadgen at 1,000 events/s still running), `histogram_24h` (filtered on level) took a p50 of 14.1-16.9s on main and 0.20-0.33s with stored counts, and the unfiltered `histogram_24h_all` 10.8-13.0s on main and 0.16-0.31s. After the stored counts were deleted, the first 24h histogram counted the 24 hours from their files in 22-23s, about 0.9s an hour, and the next took 0.27-0.42s. The counts step adds 0.16-0.63s to a seal. On the same setup the 24h search itself (`query_24h_core`, alone or beside the histogram) timed out at 30s on main and on the branch alike, so the §8.1 24h query target is still missed there, by the search and no longer by the histogram.

### 8.2 Resource footprint

| Component                      | Steady     | Peak       |
| ------------------------------ | ---------- | ---------- |
| DuckDB active segment + query buffers | 80MB | 120MB      |
| Ingest ring buffer             | 5–10MB     | 50MB       |
| Go runtime + HTTP servers + catalog + UI | 30–50MB | 50MB |
| Query execution headroom       | 20MB       | 40MB       |
| **Total**                      | **150–200MB** | **~256MB** |

`GOMEMLIMIT=240MiB` and DuckDB `memory_limit=128MB`, as derived for the default expected load (§8.6.3); DuckDB's allocator (jemalloc on Linux) returns freed memory at once (`DUCKDB_JE_MALLOC_CONF=dirty_decay_ms:0,muzzy_decay_ms:0`, set at startup unless the operator sets it), and on glibc the rest of the process's `malloc` maps blocks of 128KiB and up on their own (`M_MMAP_THRESHOLD` fixed at 131072, set at startup unless the operator sets `MALLOC_MMAP_THRESHOLD_` or `glibc.malloc.mmap_threshold`, #362) and serves the rest from at most 2 arenas (`M_ARENA_MAX` set at startup unless the operator sets `MALLOC_ARENA_MAX` or `glibc.malloc.arena_max`, #370).

**Measured (#104, #116).** A 2h55m soak at 1,000 events/sec on a 1-CPU, 2GB Linux container, spanning two full-hour seals, measured resident memory at a median of 169MB, a p95 of 187MB and a peak of 226MB, sampled every second with the peak between samples included. Seals and checkpoints stay inside the budget because a segment whose window has closed, or that is sealing, runs at a 64MB `memory_limit` after a checkpoint that frees its cached blocks, active segment files use 16,384-row row groups so a checkpoint recompresses at most about 8MB of events, and while another segment seals the open segments checkpoint less often (at 32MB of WAL instead of 16MB) and run under the same 64MB limit (#161). Those soaks used events of about 480 bytes.

**Measured with 1KB events (#145).** The standard soak's events are 1KB. The same setup with 1KB events, stopped after the first full-hour seal (1h31m), measured resident memory at a median of 163MB and a p95 of 187MB, but the seals went over budget: a 28-minute window sealed in 21s with a peak of 269MiB, and the full hour (3.6M rows) in 84s with a peak of 304MiB, with 1s samples over 256MiB for most of that seal. Outside the seals, checkpoint peaks late in the hour reached 254MiB, and two peaks of 257 and 261MiB came while the closed hour waited for its seal.

**Long seals (#161).** #116 held the open segments' checkpoints for the whole seal, which kept a seal's worth of new rows in memory: on the slower soak droplets, where a full hour seals in 70s to 7 minutes, that took seal peaks to 240-242MiB with events of about 480 bytes and 302-368MiB with 1KB events. Checkpointing at 32MB during a seal and capping the open segments at 64MB brought a full-hour seal beside 1,000 events/sec to 211-223MiB with events of about 480 bytes, but 1KB events still peak over budget: 246-273MiB, and 286-303MiB with loadgen's random filler, mostly from the sealing database using about twice its 64MB limit. Seals took 5-8% longer.

**Seals of 1KB events (#162).** Sealing now sorts each time slice into a temporary Parquet part and copies the parts into the sealed file (§7.2), instead of appending the sorted slices to a temporary table and exporting that. On the same droplets, sealing a prebuilt full hour of 1KB events beside 1,000 events/s peaked at medians of 260-261MiB with fixed filler and 275-280MiB with random filler (3 runs each on an hour written in order and one written by 8 concurrent clients), against 257-268MiB and 291-294MiB before, and took 149-151s and 313-331s against 182-192s and 397-412s. A 48MB seal limit peaked at 241-265MiB, 4-9% slower; 32MB ran out of memory in the final copy. The 256MiB budget stays the steady budget for 1KB events; during a full-hour seal of 1KB events the ceiling is 280.1MiB, the worst median measured, which the user accepted instead of the 256MiB budget (#162).

**Reads of a sealing segment (#209).** A sealing segment's reads take their memory and spill from `memory_limits.sealed_reads`, as sealed reads do, so the memory budget gains no term, but the seal peak can: each statement is granted `t` threads of `max(16,384 × S, 16MiB)` with `t = max(1, ceil(CPUs) - t_s - ceil(u_i))` (1 on 1-2 CPUs; `ceil(CPUs)` is the derived `MaxThreads`, the same count the other thread rules use), statements on one segment run one at a time, and between them the reader holds 16MiB. At 32KB one such statement takes 512MiB of a pool of at least 664MiB while it runs, so it is the head of the line for sealed reads for that time. A WAL left by a failed checkpoint at freeze is replayed under a no-wait grant of its size for the reader's attach only, and what it spills is taken out of the spill the statements share. The 1KB seal ceiling of 280.1MiB (#162) holds with no query load; a seal under sealing reads can add up to the read-only copy's share of the sealed-read pool, measured on the soak droplets at a 282.5MiB median and a 283.9MiB peak under the realistic load (a page every 30s, an alert every minute, one export), which the user accepted. Under that load a full-hour 1KB seal took 314s (median of two) against 296s with no queries, +6%, at a query duty of 0.17-0.19, and a 2KB seal of 4.2M rows took 1,020s against 928s, +10%, at a duty of 0.21-0.24, peaking at a 365MiB median, within the 2KB row's 437MiB. The measurements are in `docs/internals/notes/209-searchable-sealing.md`.

**The mmap threshold (#362).** #205 measured 1KB events at a 266MiB median and a 336MiB peak, over budget, with most of the gap in glibc's arenas: the buffers a checkpoint's FSST string compression takes (128KiB to 10MiB, about 23 a second at 1KB) come from glibc, whose mmap threshold rises to 32MiB after the first large one is freed, so the rest stay in its arenas. Logpond now fixes the threshold at 128KiB. On `logpond-1kb-a` (`s-2vcpu-4gb`), in the standard container with nothing else on the host, 1KB at 1,000/s with random filler from a loadgen on another droplet for 3h02m: no `429`s, a median of 222.7MiB outside seals (p95 257.9MiB), full-hour seal peaks of 271.9 and 277.6MiB with the between-sample peaks included (255.9 and 265.2MiB in 1s samples), ingest p99 at loadgen of 56.4ms during full-hour seals and 19.0ms outside them, and every accepted event stored after a graceful restart. The budget is met, the seals by 8.2 and 2.5MiB. Two caveats: `N` still rises from one seal to the next (about 92, 120 and 130MiB after the first three), and outside seals 6.3% of the samples were over 256MiB late in the run, with a highest 1s sample of 281.9MiB (293.8MiB between samples); and the same image pinned to one CPU of another droplet at the same time peaked at 312.2 and 326.7MiB in its full-hour seals. With `MALLOC_ARENA_MAX=2` as well, beside it, the peaks were 288.5 and 298.0MiB and the median 212.3MiB. #370 made that cap the default: in two 3-hour 2KB runs side by side, with the arms' CPUs swapped between them, it took 19.0 and 20.4MiB off the median and 13-27MiB off the full-hour seal peaks, and no CPU, seal time or ingest p99 difference was worse in both runs (#205's rule); every run was on one CPU.

**In-flight ingest requests (#136).** Request bodies being read and extracted are capped together by `memory_limits.ingest_requests` (default 32MB, the size of one maximum body). At the target rate, batches of about 25KB keep this under 1MB, inside the Go runtime + HTTP row. A burst of maximum-size bodies can reach the cap, plus about twice that in events being extracted, which the table's peak does not include.

**Sealed reads (#173).** Every read of a sealed or rehydrated Parquet segment (search, facets, value suggestions, histogram, count, export, type suggestions) runs on the request's own in-memory DuckDB, with `memory_limit` and `threads` set before each statement from a grant out of one pool, `memory_limits.sealed_reads` (§8.6.3; 109MB at 1KB). A statement's one-thread need `n` is read from the file's footer: 16MiB plus, for each of `message`, `raw` and `attributes` it reads, k × (nextpow2(largest uncompressed chunk) + nextpow2(0.75 × that chunk)), with k = 1 for a filter, 2 for a select and 4 for JSON over `attributes`; a column read only by a filter adds one 2,048-row vector of its strings, and a statement whose every column is read only by a filter (a term's count, histogram or facets) adds two vectors of its widest such column instead, for the lowered copy a term's `LOWER` makes (#269). A statement on t threads is granted first + (t - 1) × step: first is `n`, at least 64MB for aggregations; step is `n`, or for a search with a term the scan's need without the select list, which is decoded only for the top rows, and on two threads or more its first is then halfway between the two; on one thread it is granted `n`, and on more never less than `n`. A statement that reads a column only as a filter, whose row-group boundary peak is over `n`, is granted at least that peak on one thread and the peak plus (t - 1) × (step - 16MiB) on more (#359): at a boundary DuckDB still holds the previous group's page of each filter column while it decodes the next, so the peak is 16MiB plus 2 × nextpow2(largest uncompressed chunk) for each filter column, plus the largest nextpow2(compressed chunk) once, plus `n`'s terms for selected and JSON columns; the footer is counted on top, and a peak over the pool is clamped to it. A full-row search's further threads are left without it. A statement runs on min(CPUs, row groups, 1 + (L_read - first) / step) threads, on fewer rather than wait when the pool has less free, and a statement whose `n` is over the pool skips its segment as too large. A request's facets on a segment share one grant, the exact fields in one `GROUPING SETS` statement. Waiting statements are served per request in order, requests round-robin; a request's first statement that has waited 30s fails it with `503 sealed_reads_busy` when more than 4 other requests are queued ahead of it in the ring, and otherwise keeps waiting, so one page (5 requests) is never answered busy. One that runs out of memory is retried once on one thread with the whole pool when nothing was handed on; a facet statement is retried alone. Unfiltered and attribute-only searches read keys first (`timestamp`, `file_row_number`) and then fetch the page's rows by `file_row_number`; a search with a term or a `message`/`raw` filter reads full rows, which at hundreds of row groups is not yet measured. Since #141 a file sealed with `duckdb.seal_threads` above 1 has one row group a slice, about 8MB uncompressed, so about 512 rows a group at 8KB and 128 at 32KB instead of 2,048: four times the row groups at 8KB (a full 8KB hour about 7,000 of them, against about 1,760 on one thread) and sixteen times at 32KB (a full hour about 2,800 against 175 at 100/s, about 28,000 against 1,750 at 1,000/s); `F(E)` assumes row groups of at least 2,048 rows and is an upper bound for them. A light statement's cost grows with the row groups even with the footer kept per request (#304) and the planner passes off (#305): locally, at 1,620 row groups a light statement was 0.11-0.19s slower than on the 44-row-group file sealed on one thread, and exports were faster (2.0s against 2.9s); on `logpond-32kb-a`, on a full 8KB hour, the light searches took 5.8-9.9s on the file sealed on two threads against 3.3-5.6s on main's, with 72-166MiB more resident memory. On a full 32KB hour at 100/s (#322) the file sealed on two or four threads had 2,809 row groups against 174: the light searches and pages took 0.9-2.9s longer, the Search page loads used 132-261MiB more and page_all failed reading the 8.25MB footer (#355), while the heavy paths were 3-17 times faster, since the one-thread file's 71MB chunks then took whole-pool retries; #359's boundary peak removed those retries (see the #359 notes). Sealed on two or four threads in slices of `L_s / 16` the same hour had 352 row groups of about 1,000 rows and a 1.03MB footer: the light paths and exports passed (no more than 0.5s slower, exports 0.57-0.65 times the one-thread file's time), page_all read, count and page_term took one whole-pool retry each against the one-thread file's 1 and 9, and search_term peaked at 767-803MiB, about 300MiB over the one-thread file but inside its 1,020MiB grant. That is why `t_s` is derived as two, with those slices, only at 32KB and up within the measured window's bytes (§8.6.3). Results are buffered and the grant released before rows are handed on, so a slow client holds no grant. The match cache (§7.4.3, #269) keeps its entries' bytes out of the statement grants that built them, counted as granted, at most L_read / 8; a statement that needs them is granted as if the cache held nothing and takes them back, least recently used first. The pool is what bounds sealed reads' memory: since #269 a filter that no longer fails its first try can run on more threads and peak higher than before (at 32KB in `attributes` the histogram's peak went from 521MiB to 746MiB), within the pool. Since #162 a sealed file's 1KB row groups hold 4,096 rows up to one 2,048-row chunk more (see Sealing), so their largest chunk is up to twice what it was and so is `n`: on two 1KB test hours the fetch's `n` went from 41MiB to 49MiB and from 49MiB to 65MiB, and at the 109MB pool the second's fetch now runs on one thread where it ran on two. Most searches of those hours got 9-12% faster, one attribute search 20% slower, and the server's memory during the reads up to 19MiB higher.

**Page fetches (#142).** A search reads its page's rows with one of three forms. The Search view's form selects the core columns and `left(message, max(4096, 1024))` with `strlen(message)`, and no `raw` or `attributes`, so its fetch reads `message` alone at k = 2. The API's form selects every column with `message` and `raw` cut the same way (`query.result_body_limit` in place of 4096) and their lengths, so its need is unchanged. Export, `logpond read` and the event fetch (§13.32) read every column whole. Picking the rows, facets, counts and histograms read no body unless the filter needs one, as before; the page's display fetch reads `message` for the preview by design. The event fetch's lookup by time reads, at the event's timestamp, only the columns its id's check is made of: `message` at k = 2, plus `raw` at k = 2 for a time id.

**Footers in sealed reads (#304).** DuckDB reads a Parquet's footer into one buffer under `memory_limit` and then keeps a parsed copy, about 3.4 times the footer (`P = 3.4 × R`), outside it. A request's instance sets `parquet_metadata_cache`, so a file's footer is parsed once per request instead of twice per statement. Each statement's first thread adds the footer `R` to its need. `P` is not in any grant: while the statement that parses a file runs, it is outside the pool, as before #304. After that statement the request keeps the parsed footer only if it can reserve `P` out of the pool's free bytes, with no statement waiting and its parsed footers within `max(L_read / 8, 32MiB)` (64MiB without a pool); otherwise, or after the statement ran out of memory, the instance closes. So every parsed footer that outlives its statement is counted, in the request's reservation (the user's decision). The reservation is not revocable: a request holding one whose next statement can't be granted at once on as many threads as after giving it back closes its instance, releases it and waits like any statement. A waiting statement at the head of the ring that would get more threads from idle requests' reservations asks them back, least recently used first; an idle request closes its instance and releases its reservation, and a busy one does so when its statement ends. A file not yet parsed that would take the request's parsed footers past the budget closes the instance first. Counting `R` costs a thread where it crosses a step: at the 1KB pool, on a file with a 20MB footer, a term search page took 9.1s against 7.1s without it and its four facets 3.2s against 2.5s (the user's decision). A segment is too large when `n + R` is over the pool. The executor's footer reader, which reads each file's sizes once, raises its 16MB limit to the footer plus 16MiB for a read whose footer needs more than 16MB (the footer plus 4MiB, the least limit measured), recovery's startup check adds the footer to its first thread, and `logpond read` adds it to its need. Before #304 the footer reader ran at 16MB, so a sealed file with about 7,000 or more row groups at 8KB (a footer over about 16MB) could not be read at all. The footer reader runs with DuckDB's external file cache off (#355): with it on, the reader kept a file's footer after reading it, and a second read of the same file needed about twice the footer, so it failed at 16MB for footers from about 7.6MiB up to the raise and at the raised limit for footers over 16MiB, which a page's requests missing the same file together set off. Between reads the reader now holds nothing, and requests that miss the same file together read its footer once. Every DuckDB instance now opens with the cache off (#356); no other reader failed with it on.

**Row groups in sealed reads (#305).** DuckDB works out a row group's `file_row_number` range by summing the rows of every earlier group, and its `join_order` and `statistics_propagation` planner passes ask for that column's statistics, so planning a statement that reads `file_row_number` grew with the square of a file's row groups. Every sealed-read statement, and `logpond read`, runs with those two passes off (`disabled_optimizers`, set when a request's instance opens); `filter_pushdown` stays on, so row groups are still pruned by their statistics. With the passes off DuckDB no longer folds a filter no row of a file can match at plan time, so a sealed file that a statement's own filter rules out by the file's column statistics (read once with its footer) is skipped before any grant, as a statement that found no row: equality, `in`, ranges and null tests on string columns, time bounds and equality on `timestamp`, double and bool equality, and the AND and OR of those. A ruled-out file too large for the pool gives no `segment_too_large` warning. A `timestamp` filter value the rule can't decide (not RFC 3339, a case-insensitive match, `contains`) keeps the statement from skipping any file, so an error from a filter value never depends on a skip. An error from a file's data, such as malformed attributes JSON in a Parquet Logpond didn't write, is not raised when the file is skipped. `logpond read` leaves a ruled-out file out of its reads. On #305's fixtures (8KB events, one file of 7,143 or 14,286 row groups) a search took 0.33s instead of 0.79s and 0.79s instead of 2.42s, an export of 50,000 events 9.8s instead of 24.8s and 42s instead of 143s, and a search page 4.6s instead of 8.5s at 14,286 row groups; the count, the histogram and the sampler didn't change, and a page whose filter rules every file out took a few milliseconds instead of 3.7s at 14,286 row groups. A file's statistics add 2-5% to its first footer read.

**A 36M-row hour outside the pool (#349).** On one CPU at the default 109MB pool, a search with six facets over a sealed hour of 36M rows (the model's 10,000 events/s, with lines of about 300 bytes) used 26-41MB of resident memory outside its 63MB grant and the idle process, with no matches returned, so the search alone takes up to all of the 40MB query-execution headroom above. Returning the matches as their positions and times added about 45B a match in Go (4.7MB at 111,111 matches), within the runs' noise; returning the bitmap in base64, as before #349, took it to 34-55MB. A statement's own footer parse (`P`, about 7.9MB on that file) is part of the figure; at 1KB the same hour would have about six times the row groups and, by estimate, a larger footer. Memory outside the pool is #205's subject. The search itself took 7-9 minutes there; since #360 it takes 72-105s (§8.1).

**Type suggestions (#154).** Suggesting a type for a promoted field (§13.31.4) runs one sample at a time, under the sealed-read pool on one thread since #173 (before, a 32MB reader that skipped files whose `attributes` column chunks were over 12MB). A segment too large for the pool makes the sample partial, and a pool busy past the sample's 5s budget returns a partial sample. Measured next to a seal of 1KB events, it added 15-19MiB at peak.

**Reopening a segment (#236).** Opening an active segment, at startup or on a reopen, replays its files' WALs under the segment's `memory_limit` and spills what does not fit to `{id}.duckdb.tmp`. Before #236 the replay ran under DuckDB's default limit of 80% of RAM. A full hour of 1KB events left in the WAL (3.6M rows) took 4.4GiB of peak RSS to open on macOS; under the 128MB limit it takes 182MiB, in about 10s either way. An open needs about its WALs' size in free disk space for that spill, or it is deferred like a reopen on a full disk (§8.3).

**Replays that need more memory (#443).** A replay holds a transaction's rows in memory until it commits, up to twice their bytes in the WAL, whatever the size of the WAL. When the largest transaction does not fit the segment's limit, or a replay or checkpoint ran out of memory at it, the segment's WALs are first folded in a private instance with more memory: from what is enough for any rows (twice the largest transaction plus 8MiB) upward, doubling, to a ceiling. The ceiling is the host's memory over the headroom of §8.6, less what the model says everything else may use then, and never below the normal limits. The segment then opens under its normal limit with nothing to replay. When the replay fits and the checkpoint after it does not, the segment opens with its WAL, as a reopen did before and under the ceiling while it replays, and the checkpoint is tried again later. While the server runs, a replay whose least need (1.25 times the largest transaction plus 8MiB) is over the ceiling is not tried, since DuckDB can abort the process when a replay runs out of memory. A segment whose replay does not fit the ceiling does not stop the start. It is closed with its files unchanged, tried again by the seal loop after 1 to 30 minutes, and reported unavailable to searches, counts, exports and alerts; new events of its window go to a late segment. After four segments of one window closed while the server ran, the next late one waits 1, 2 and then 4 minutes after the last, with the events held as for any failed flush. A start opens the current window's segments first and the write target first in each window; further ones of a window open only while no more than `limits.SpareOpen` are open beside one per window (what the model's worst case leaves free, in open limits, and at least 1), and the seal loop opens the others as those seal. Once the window has ended, an open one whose seal failed since it was opened, or was delayed for disk for 10 minutes, gives its place to the closed one that has waited the longest, of its own window or, when another of its own is open, of any, and is itself closed and reported unavailable until its next turn. Any other error from opening an active segment stops the start as before.

**Memory pressure.** Watchdog sheds live-tail clients (oldest first) when RSS exceeds 95% of `GOMEMLIMIT` for >30s.

**Script subprocesses.** Not counted in the 256MB budget. Typical 20–80MB; one at a time globally.

Other targets:

| Resource              | Target                                       | Measured at 1KB, 1,000/s (#193) |
| --------------------- | -------------------------------------------- | --- |
| CPU (steady-state)    | < 10% of one core at 1,000 events/sec        | 0.14 cores median, over |
| CPU (during seal)     | < 50% of one core                            | 0.97 cores median, over |
| Disk write throughput | < 5MB/sec at target ingest rate              | 7.7-9.4MB/s over whole hours, over |
| Disk usage, active segment | ~3.3GB per hour of 1KB events (DuckDB), plus up to ~1GB of spill while it seals | |
| Disk usage, sealed segment | ~120MB per hour of 1KB events (Parquet + zstd-3) | |
| Disk usage per day, sealed only | ~2.9GB at target rate              | |
| Disk usage per day, total | ~7.3GB peak before retention             | |

The disk figures were measured in #145's soak with loadgen's 1KB events. That soak repeated the same filler text in every event's message (loadgen's `-fixed-filler` now; the default is random words per event), so the sealed figures are a lower bound: real messages compress less well.

**Measured with 2KB events (#170).** Two soaks side by side on the `logpond-2kb-*` droplets, with the standard container and loadgen's random filler, on main before #161's checkpoint change, spanning two full-hour seals beside 1,000 events/s each (and a third full hour sealed with no ingest). Every accepted event was stored (16.5M on each). Logpond accepted 1,000 events/s between seals at about a third of a core and 999-1,003/s averaged over the seals, but writer stalls while a seal held the core filled the ring buffer, and 188 and 309 requests (0.06-0.09%) were refused with `429 buffer_full`, so the no-`429`s budget was missed. Ingest p99 was 17-23ms in Logpond's histogram and 24-47ms at loadgen. A full hour sealed in 756-1,005s beside ingest, at the 64MB seal limit with no retry. Resident memory outside seals had a median of 358-367MiB and a p95 of 411-423MiB, and peaked at 565-578MiB during the seals. An hour's active segment was about 11GB with up to 21.5GB of seal spill; sealed segments took about 1,360 bytes an event, 4.9GB per hour or about 118GB per day.

**2KB events after #161 (#204).** The same soak on main after #161's bounded checkpoint hold, over two full-hour seals and a partial one beside 1,000 events/s, stored every accepted event (11.6-11.7M on each) but refused more: 1,835 and 299 requests (0.13-0.78%), all `429 buffer_full`, in every seal and none between them. During a seal the open segment checkpoints once its WAL passes 32MB, and the writer waits on each checkpoint; 18-43 of them per seal took 10-19s, against at most 6.6-10.8s outside seals, and every burst of refusals began about 12s into one of them, when the 50MiB ring buffer holds 12s of 2KB events. Seal peaks fell to 529-546MiB and the outside-seal median to 338-354MiB (p95 389-411MiB); a full hour sealed in 931-1,127s; ingest p99 at loadgen was 27-43ms.

**2KB events after two-file segments (#204).** With the open segment's checkpoints on a background checkpointer and writes going to the segment's other file meanwhile (PR #215), the same soak on 79e2f74 refused no requests of any code on either droplet, across two full-hour seals and a partial one beside 1,000 events/s, and stored every accepted event (11.7M on each). The writer never waited on a checkpoint and no write went past the WAL cap; no checkpoint failed and no segment was reopened. The checkpoints during seals still took up to about 20s, and the ring buffer never passed 0.12 of its 50MiB. The outside-seal median was 342-346MiB (p95 401-402MiB) and the peak 462-466MiB; a full hour sealed in 1,019-1,091s. Ingest p99 at loadgen was 57.1-57.7ms, over the 50ms budget, and just over 25ms in Logpond's histogram. Details are in `docs/internals/notes/204-validation-soak.md`.

**Ingest p99 and the CPU quota (#228).** The 57ms at loadgen against 25ms in Logpond's histogram after #204 is time requests wait before Logpond reads them. A seal of 2KB events and the open segment's background checkpoints beside it want about 1.3 CPUs; under the standard container's one-CPU quota (`--cpus 1`) the quota runs out early in nearly every 100ms period of the seal, and the kernel holds every thread in the container, the ones that read requests included, until the next period. The ingest histogram times the handler, after the request is read, so it cannot see that wait. On the `logpond-32kb-*` droplet that keeps its data on the root disk (on 830f9b3, a prebuilt full hour sealing beside 1,000 events/s), the p99 at loadgen during the seal was 65-74ms with `--cpus 1`, 71ms at 8g of memory, 41ms with a 10ms quota period, 30ms with no checkpoints during the seal (which instead grew the WAL to 2GB and refused 180 requests with `429` after it), 29ms with one whole core by cpuset and no quota, and 29ms with `--cpus 2`. On the droplet with its data on a network volume, the same settings lowered the p99 in the seal from 106-149ms to 74-127ms but not under 50ms: the volume's stalls hold requests up whatever the CPU setting. The target is measured at the client; with data on a local disk it holds with a whole core, two CPUs of quota or a 10ms quota period, which [the configuration guide](../configuration.md#cpu-limits-and-ingest-latency) recommends, and is missed during seals under a one-CPU quota with the default 100ms period. Details are in `docs/internals/notes/228-ingest-p99-after-seals.md`.

**1KB, 2KB and 4KB side by side (#205).** To refit §8.6.2's memory terms, three soaks ran at the same time on f1e1b85, each on its own `s-2vcpu-4gb` droplet in the standard container with loadgen's random filler at 1,000/s for 3h06m, over two full-hour seals beside ingest: 1KB with its data on the root disk, 2KB and 4KB on volumes, and 4KB with `expected_load.event_size: 4KB` so it ran the derived 4KB limits. Each accepted 11.16M events with no `429`s, stored every one after a graceful restart, and checkpointed with no wait. Resident memory outside seals had medians of 266, 343 and 329MiB and peaks of 336, 461 and 571MiB (the 4KB peak during a seal); in the second full hour the medians were 277, 367 and 368MiB, of which `N` (outside DuckDB's and Go's accounting) was 167, 247 and 245MiB, `duckdb_memory()` 94-98MiB and Go 18-28MiB. The 2KB figures are within 1% of #204's. Full hours sealed in 278-279s, 707-812s and 1,206-1,214s, and CPU outside seals had medians of 0.14, 0.28 and 0.26 cores. 4KB at 1,000/s was carried without refusals for the first time: #171, before two-file segments and the derived limits, accepted 814-828/s. Details are in `docs/internals/notes/205-memory-refit.md`.

| Budget for 2KB events | Steady (outside seals) | Peak |
| --------------------- | ---------------------- | ---- |
| Resident memory | median < 448MiB, p95 < 512MiB (measured 358-367 and 411-423MiB; 338-354 and 389-411MiB after #161; 342-346 and 401-402MiB after #204; 343 and 404MiB on f1e1b85, #205) | < 720MiB, seals included (measured 565-578MiB; 529-546MiB after #161; 462-466MiB after #204; 461MiB on f1e1b85, #205) |
| Ingest | 1,000 events/sec accepted, no 429s (hard budget, unchanged) | |

2KB events have the memory budget in this table, sized from #170's soak with 21-27% headroom. Throughput is not relaxed: 2KB events must be accepted at 1,000/s without 429s on any host §8.6.4 says fits that size and rate, which includes one CPU; smaller hosts get a startup warning (#192). Since #204 they are, seals included, and #193 measured it again.

**Measured with 4KB events (#171).** Two 3h20m soaks side by side on the `logpond-4kb-*` droplets, with the standard container and loadgen's random filler, spanning two full-hour seals each, on main before #161's checkpoint change. Every accepted event was stored, but none of the other standard budgets held. Logpond accepted 814-828 events/s rather than 1,000, refusing 17-19% of requests with `429 buffer_full`: 885-903/s between seals and about 680-690/s during them. Ingest p99 was 70-71ms. CPU was 0.7 of a core between seals and a full core during them, and the volume wrote 56-57MB/s. Every seal ran out of memory at the 64MB seal limit and was redone at 128MB, and a full hour sealed in 1,694-1,842s. Resident memory had a median of 463-480MiB and peaked at 767-785MiB during the seals. An hour's active segment was about 20GiB (about 24GiB at 1,000/s) with up to 31GiB of seal spill. Sealed segments took about 2,800 bytes an event, about 10GB per hour or 242GB per day at 1,000/s.

| Budget for 4KB events | Steady (outside seals) | Peak |
| --------------------- | ---------------------- | ---- |
| Resident memory | median < 512MiB, p95 < 640MiB (measured 406-424 and 540-565MiB; 329 and 391MiB on f1e1b85 with the derived 4KB limits, #205) | < 1GiB, seals included (measured 767-785MiB; 571MiB on f1e1b85, #205) |
| Ingest | 1,000 events/sec accepted, no 429s (hard budget, unchanged) | |

The 256MB budget above is for 1KB events, outside full-hour seals, which have a ceiling of 295.8MiB at 1KB (#193, restated from 280.1MiB in #162 by the same rule) with no query load; under sealing reads a seal can add up to the read-only copy's share of the sealed-read pool (282.5MiB median, 283.9MiB peak measured in #209, accepted by the user). 4KB events have the memory budget in the table, sized from #171's soak with 13-30% headroom. Throughput is not relaxed: 4KB events must be accepted at 1,000/s without 429s on any host §8.6.4 says fits that size and rate, which since #200 includes one CPU; smaller hosts get a startup warning (#192). #171 missed it on the limits of the time; #205 and #193 met it with `expected_load.event_size: 4KB` under a one-CPU quota, through full-hour seals.

### 8.3 Durability & data integrity

- Events accepted with 202 are buffered in RAM; flush to DuckDB every 1s (or at 50% capacity). WAL fsync every 5s.
- **Flush batch (#381).** One flush stores at most `2 × active_row_group_rows` events and, in `ingest.EventSize` bytes with the attributes' strings as long as they are once encoded (#443), the lower of the open segment's DuckDB memory term (`OpenRowsBytes`, §8.6.3) and the largest transaction that replays under the lower of the open and seal limits (#443, §7.2), raised to just over a row group of expected events when that is more: 8,192 events and 96MB at 4KB, 32,768 events and 45MB at the defaults. A flush that the cap cut short is followed at once by the next, so a backlog drains in bounded transactions instead of one the size of the ring buffer; a flush that took everything waits for the next tick as before. A journal replay chunk is capped the same way. DuckDB logs a commit of fewer than `ROW_GROUP_SIZE` rows (the row group of the file's last ATTACH) to the WAL and writes a larger one straight into the file (1.4.1 still logged one of exactly that many, #449), so a backlog's flushes skip the WAL and its checkpoints; on a 2-CPU droplet at 4KB and 8,000/s this accepted about 7,500/s against about 5,700/s uncapped or with flushes kept under a row group.
- Vector's disk buffer is the durability source of truth for crashes.
- **Ingest journal (#166).** At a stop, ingest is refused with `503 shutting_down`, the flusher gets 10s to store what is held or buffered, and writes the rest to `/data/ingest-journal/`: segment files of CRC-checked records, at most twice the ring buffer plus one segment, deleted once their events are stored, and a ledger that records what each replay attempt stored. The next start replays it before anything accepted after the restart. At least once: a kill between a replay's commit and its ledger record can store that one chunk twice, which is logged and counted. A torn tail is cut; damage is copied aside and counted. A SIGKILL or OOM kill skips the stop and loses the ring buffer, as before.
- **Commits wait for searches (#449).** DuckDB can crash when a commit that ran out of memory is undone beside a read. A commit to an open segment waits for the reads running on it, and new reads wait behind it, for at most 5 seconds for each batch; then it goes ahead beside what is left. A read whose own deadline is shorter can run out of time behind it. A read is waited for once. A seal, a reopen, a close and a shutdown do not wait for this.
- **Checkpoints run on one thread (#449).** DuckDB can crash when a checkpoint on several threads runs out of memory. A checkpoint of an open segment waits for the reads running on it as a commit does, puts the instance on one thread, lets new reads in and runs beside them; the threads come back when it ends, also when it fails. While a read runs that was waited for in vain, the checkpoint is skipped and tried again each second, until its file's WAL is at twice the checkpoint threshold: then it runs on every thread. A release of a closed segment's memory (#116) is not tried again, so its checkpoints run on every thread beside such a read. The checkpoints before a seal and at a close always run on one thread.
- **A failed commit reopens the segment (#449).** A `COMMIT` that fails, for memory mostly, can leave part of its batch in memory. The segment is reopened from its files and WALs before anything else is stored in it, and reads wait for that. A reopen, also one after a failed checkpoint, waits at most 5 seconds for the statements running on the old instance, not at all for one that a commit has waited for, and then stops them. A stopped read runs again once; a read that loses a second try of 5 seconds or more to a reopen fails with `503 segment_reopening`. The batch is held and tried again. Only a clean close of a segment checkpoints its files.
- **Rows a segment refuses for good (#326).** A store that fails is classified from the appender's error. A transient error (disk, interrupt, conflict, invalidation, cancel) holds the batch as before. Otherwise the flusher bisects the batch, down to single rows, and stores the rest. It holds what is left, with the usual backoff, after 2⌈log2 n⌉+1 failed flushes with nothing stored between them; past 5s it pauses without a failure and the next retry goes on at once where it stopped, with the same budget. A single row refused for a recognised reason (conversion, out of range, invalid input, invalid UTF-8, type mismatch, constraint) goes to `/data/ingest-deadletter/` as an NDJSON record with its raw line, reason and error, is counted and logged. A single row failing for an unrecognised reason, for lack of memory or with an internal error is a suspect: up to 16 (and a quarter of the ring buffer) wait in a quarantine, charged to the ring buffer, retried alone with backoff while newer events flow past, so a suspect that later stores is stored after newer events, the one exception to the order of §8.3's journal. An unrecognised suspect is dead-lettered as `unknown` after 5 failures with rows stored in its segment between them and a minute; memory and internal suspects never are. Once one is, a later row in the same segment that fails alone with the identical error message (byte for byte, nothing stripped) is dead-lettered as `unknown` at once, without the evidence (#330); the flusher remembers at most 16 such messages for each of 4 segments, in memory only, so a restart or a new segment needs the evidence again. At a stop suspects go to the journal. The folder holds 64MiB in 8MiB files; past that, or when a write to it fails, refused rows are dropped and counted in `logpond_ingest_events_dropped_total`.
- Sealed segments written atomically (temp → fsync → rename → catalog → delete).
- Catalog uses SQLite transactions; recovery reconciles catalog and filesystem on startup.
- **Disk full (#144).** Logpond keeps a free-space reserve `F` = the larger of 1GiB and 2 × the ring buffer (room for the ingest journal, #166) + 4 × the checkpoint threshold + each open segment's checkpoint-lag spill + 60s of ingest's write rate (the larger of the expected load's and the observed peak one-minute rate in the window), or `storage.disk_reserve`. Below `F` ingest, rehydrate and import are refused with `429 disk_full`, running rehydrates and imports stop and remove their partial files, `/healthz` returns 503, and accepted events are held and retried until space frees; released at `F + max(512MiB, F/2)`. A seal needs `3A + growth × T` (spill, Parquet and the open segment's growth while it runs) plus `F`; when that does not fit, one retention pass runs and the seal is delayed, the segment staying open and searchable. A failed seal puts the segment back after a reopen; an open segment that cannot be reopened on a full disk is skipped by search with a `segment_unavailable` warning. An open or reopen of a segment whose WAL replay might not fit in the free space is deferred the same way, before DuckDB attaches the files (#236): it needs about its WALs' total size free (plus a tenth and 256MiB), which can be more than the reserve, and at startup the deferral keeps ingest refused with `disk_full` until the space is there, as any deferred recovery action does. Logpond never deletes beyond the retention policy to make room. Startup on a full disk defers its failing writes instead of failing.

> **⚖ Trade-off.** 5s fsync trades a small RAM-loss window against lower I/O.

### 8.4 Operability

- Structured JSON logs to stdout.
- `GET /healthz` → 200 / 503. `GET /metrics` → Prometheus format.
- Startup <5s, no external service required.
- Both archive backends optional. `archive.backend: none` disables archival UI.

### 8.5 Compatibility & portability

- Multi-arch container (`linux/amd64`, `linux/arm64`).
- Parquet: zstd 1–22, default 1 (3 before #162). The level a file was sealed at is in its footer's key-value metadata, `logpond_zstd_level`; a file without the key was sealed at 3.
- Independently versioned manifest and Parquet schema.
- Timestamps `TIMESTAMP_MICROS` with `isAdjustedToUTC=true`.
- Segments stay readable without the service: by `duckdb` and `pyarrow` (§19 #5), and by `logpond read` with the search syntax (§7.10).

### 8.6 Scaling by event size and rate

The budgets in §8.1 and §8.2 were set for events of 500 bytes to 1KB at 1,000 events/s. On 2026-12-09 the user decided three things. The budgets that have to grow with event size and rate are relaxed and estimated up front by this model. Logpond's internal limits are derived from the expected event size and rate (#192). Soaks check the estimates (#193). The model covers 500B, 1KB, 2KB, 4KB, 8KB and 32KB events at 1,000, 2,000, 5,000 and 10,000 events/s; 32KB is the largest size. The reasoning behind each constant and every judgement call are in `docs/internals/notes/191-scaling-model.md`.

**Two budgets are not relaxed at any size or rate:** every accepted event is stored, and the target rate is accepted with no `429`s. A combination that cannot meet both on a host is unsupported on that host. The no-`429`s budget is about rate refusals (`buffer_full`, `ingest_busy`); a `429 disk_full` (§8.3) means the disk is too small, not that the rate was missed.

Where §8.1 or §8.2 already sets a budget for a size and rate (500B to 1KB at 1,000/s, including the 256MiB memory budget for 1KB events and its 295.8MiB ceiling during full-hour seals (280.1MiB before #193), and the memory budgets for 2KB and 4KB events), that budget stands. Elsewhere the budget is the model's estimate plus 25%; the user accepted that headroom. Query latency keeps §8.1's targets until it is measured at full volume (below).

#### 8.6.1 Terms and reference host

- `S` is the event line in bytes and `S_KB` is `S / 1,024`. `R` is accepted events a second. `B = S × R / 10^6` is incoming MB/s.
- The reference host is one vCPU of the `s-2vcpu-4gb` soak droplets, running Logpond in the standard container (`--cpus 1 --memory 2g`). #129 measured these droplets 4-5 times slower than the machine #93, #104 and #116 ran on, so CPU and time figures are droplet figures, except where a source below says otherwise.
- "Random filler" is loadgen's default random words per event and stands for real messages. "Fixed filler" is `-fixed-filler`, one repeated filler, which compresses far better and understates disk use.
- DuckDB reads `MB` and `GB` as powers of ten: its 128MB limit is 122MiB, 64MB is 61MiB and 1GB is 954MiB. DuckDB limits here are given the same way; Logpond's own limits (ring buffer, in-flight, checkpoint thresholds) are in MiB, as `config.ParseSize` reads them.
- The model assumes #192's derived limits (§8.6.3), a writer that keeps up between flushes, and today's code otherwise: one writer thread, whose flusher stores every batch (#200 measured it, not the background checkpointer, as the thread that saturates first, and kept one), a seal on one thread except its final copy on `t_s` (two where derived at 32KB, #322), and every event stored twice (`raw` and `message`). #139, #140, #141 and #143 would change the constants named below.

#### 8.6.2 Budget formulas

**Ingest CPU, steady state.** `u_i = R × (c_e + c_k × S_KB)` ms of CPU a second, in cores, with `c_e` = 0.15ms and `c_k` = 0.042ms (#200). They are a least-squares line through the medians, per size, of the container's cores per event outside seals at every clean droplet step on current code: #205's soaks (0.14, 0.28 and 0.26 cores at 1KB, 2KB and 4KB and 1,000/s, standard container) and #200's sweep on `logpond-32kb-a` (1, 2 and 4 CPUs, 10 minutes a step with no seal), which give 0.162ms at 1KB, 0.280ms at 2KB, 0.292ms at 4KB (twelve steps from 1,000 to 6,000/s) and 1.49ms at 32KB. The cores include the checkpointer and request handling. 8KB is interpolated. Before #200 the line was 0.055ms + 0.18ms per KiB, from #171's 0.68-0.71 cores at 885-903 4KB events/s on code before the derived limits and two-file segments; it put 4KB at 1,000/s at 0.78 cores against #205's 0.26. #138's 32KB run also read and parsed the requests it refused with `buffer_full`, so it is not a check. The per-KiB term includes today's row groups, so it may change after #139.

**Flusher capacity.** The ring buffer's one flusher stores every batch in turn (§7.1), so the writer carries at most the rate at which the flusher is busy all the time. Its wall time per event is `(f_e + f_k × S_KB) × φ(c)` ms, with `f_e` = 0.017ms and `f_k` = 0.027ms, a least-squares fit on #200's 4-CPU steps nearest the flusher's saturation that stayed clean (1KB at 10,000/s, 4KB at 6,000/s and 32KB at 1,000/s, at flusher duty cycles of 0.40, 0.76 and 0.87). The 4KB point flushed more than a row group at a time, which DuckDB writes straight into the file with no WAL or checkpoint, while the 1KB and 32KB points went through the WAL, so the line spans both. `φ(c)` scales it by the host's CPUs: 1.38 on 1 CPU and 1.18 on 2, from the 4KB steps there (2,000/s and 6,000/s) against the 4-CPU line, and 1 on 4 or more, linear between; on 1 CPU the flusher shares the core with request handling. Flush time includes the commit's write, so these are for the reference disk, a DigitalOcean block volume. The flusher is busy 0.7 of the time (`FlushDutyLimit`) at about 16,000 1KB, 5,600 4KB and 800 32KB events a second on 4 CPUs, and the startup check warns above that. On 1 CPU the core runs out first: 4KB reached 3,320/s on a full core. The line is conservative on current code: the sweep's 32KB step at 2,000/s accepted 1,905/s, and #381's capped 2-CPU runs at 4KB 7,000-7,600/s, both above its rate at full duty. Past saturation the flusher drains the whole ring buffer into one transaction, which is slower per event, so accepted fell below what a lower rate carried (#200's sweep: 2,296/s at 8,000/s on 2 CPUs against 5,974/s at 6,000/s). #381 fixed it by capping a flush's batch (§8.6.3), and accepted 7,000-7,600/s at that step.

**Seal work and duration.** A full window costs `W_s = 3,600 × R × S_KB × s_b` CPU-seconds, where `R` is the window's average rate. `s_b` is 0.04ms per KiB with fixed filler, 0.07ms with random filler and 0.10ms as the upper bound (random letters, which barely compress). With the seal on `c` cores, ingest takes `u_i` at the rate during the seal and the seal takes `T = W_s × (f_p / min(1, c − u_i) + (1 − f_p) / min(k(t_s), c − u_i))` (#141): `f_p` is the share of a seal outside its final copy, which runs on one thread (0.47 at 8KB, 0.42-0.45 at 1KB and 32KB, measured locally), and `k(t_s)` the copy's speedup on `t_s` threads (1 on one thread, where `T = W_s / min(1, c − u_i)` as before; 1.87 on two at 8KB and 32KB; on four 3.4 at 32KB and none at 8KB under 268MB; on `logpond-32kb-a` a full 8KB hour beside ingest at 1,000/s copied in 1,212s on one thread and 667s on two, 1.82, and sealed in 2,692s against 2,148s, and a full 32KB hour at 100/s with no ingest copied in 427s on one, 223s on two (1.91) and 127s on four (3.37), and sealed in 1,072s, 820s and 688s; in slices of `L_s / 16` it copied in 250-273s on two (about 1.6) and sealed in 588-681s, #322). Anchors on the droplets: ~480B fixed 77-82s (model 78s), 1KB fixed 178-197s (187s), 1KB random 405-425s on `logpond-1kb-b`, which runs about 30% slower than `-a` (327s for `-a`), and 4KB random 1,694-1,842s for windows of about 2.92M events with ingest at 685/s during the seal (1,743s). The 4KB anchor includes a failed first attempt at the 64MB seal limit that the derived seal limit removes, so the 4KB estimate is high by up to 10%. The 0.10ms bound is #138's 10-minute 32KB seal: 1,864s for 600,000 events with no load. #142's prebuilt windows of random letters, sealed with no load on one thread on `logpond-32kb-a`, took 1,933-2,359s for an 8KB hour (2,016s at 0.07ms) and 1,755-2,492s for a 10-minute 32KB window. These anchors predate #162, which sealed the same 1KB hours in medians of 149-151s with fixed filler and 313-331s with random filler (main 182-192s and 397-412s); `s_b` has not been refitted, so the model is high for 1KB seals by about 20%. **Budget:** a full window seals within 30 minutes, half the window, with ingest at the target rate throughout.

That ingest keeps the target rate during a seal is assumed, not measured, above `u_i` of about 0.19 (1KB at 1,000/s). #161's 1KB seals beside 1,000/s refused nothing, but in #171 ingest at 0.7 of a core fell to 679-690/s during the seals, with writer stalls adding to it. The rows that fit at `u_i` 0.23-0.38 (1KB at 2,000/s, 2KB and 4KB at 1,000/s) rest on this; #205 and #367 measured 4KB at 1,000/s through full-hour seals on one CPU with no `429`s.

**CPU during a seal and over the hour.** During a seal Logpond uses `min(c, u_i + 1)` cores while it sorts and `min(c, u_i + κ(t_s))` during the final copy, with κ(2) about 1.6 (#141; 1.65 on a full 32KB hour in 8MB slices and 1.42-1.48 in slices of `L_s / 16`, and κ(4) 3.0, #322), so on one CPU the whole core for `T`, as #171 measured (0.98-0.99). Averaged over the hour it uses `u_i + W_s / 3,600`.

**Resident memory.** Median outside seals `≈ N + D + G` in MiB, in the steady state after the first full window (N rises while the first window fills and then holds, #205). The terms were refitted in #205 on three soaks run side by side on current code (f1e1b85) with random filler, 1KB, 2KB and 4KB at 1,000/s, each on its own `s-2vcpu-4gb` droplet in the standard container, read in the second full hour outside seals:

- `N = 113 + k(S) × E_w`: memory outside DuckDB's and Go's accounting, plus the binary and file-backed pages (about 57MiB of it). `E_w` is the event bytes one segment window holds, in GB: `3.6 × B` for the default 1h window. Most of `N` is glibc malloc's fragmentation (#205): DuckDB's C++ allocations outside its buffer manager go through glibc, whose arenas keep the high-water mark that the largest open segment and the one sealing beside it set, so `N` follows a window's bytes, not time. `k` is 6.9MiB per GB at 1KB, 7.1 at 2KB, 7.8 at 4KB and 8.9 at 8KB, interpolated on log `S` and held flat outside, so 500B uses 1KB's and 32KB uses 8KB's. The constant is the file-backed 57MiB plus the 56MiB of anonymous memory #205's first part measured at the start of a 2KB run; #205's `k` passed through its soaks' `N` (167, 247 and 245MiB). Since #362 Logpond fixes glibc's mmap threshold at 128KiB, so a checkpoint's large string-compression buffers are mapped and returned instead of kept in an arena: in pairs run side by side, with and without it, `N` in the second full hour fell by 28.7MiB at 1KB (131.4 to 102.7MiB) and by 61.1MiB at 2KB (192.7 to 131.6MiB), and #362 took those amounts off #205's points (138.3 and 185.9MiB). #367 ran the 4KB pair for 3h20m, through two full-hour seals, on `logpond-32kb-a` with both arms pinned: `N` in the second full hour fell by 44.6MiB (272.3 to 227.7MiB; 53.4MiB in the first full hour, 44.4MiB over the seconds neither arm was sealing). Taken off #205's 245MiB, that gives 200.4MiB and a `k` of 5.9, but this control read higher than #205's soak, not lower as #362's did, and the threshold arm itself measured 227.7MiB, so 4KB's `k` passes through that instead: 7.8, the larger of the two. From 8KB up `k` is held at #205's 4KB value, 8.9, which no soak has measured there (#193), and between 4KB and 8KB it is interpolated. The three soaks' growth within a window (5-7MiB per GB) is less than `k`, since part of `N` comes with the seal beside the next window. The fit overstates the older soaks: 139MiB at ~480B against #116's 57MiB with fixed filler on a faster machine, about 145MiB at #145's 1KB active bytes against its 66MiB (about 91MiB with the droplets' file-backed share), about 208MiB at #171's accepted 4KB rate against 150-200MiB, and about 283MiB at #138's 5.3MB/s of 32KB against about 200MiB. So from 8KB up, where 8.9 is held, it is an upper bound, though only #138's run, on code before the threshold, supports that. A longer `segment_window` grows `E_w`, and `N` with it, and Logpond's host cap uses the configured window (#205). Only windows up to 1h were measured, and 5-minute windows held `N` lower (#205's first part), so `N` for longer windows is extrapolated. The rest of §8.6, seal time and seal spill included, is for 1h windows. At 32KB and 10,000/s (328MB/s) `N` is 10GiB of a 27GiB worst case; the memory and RAM cells of rows over about 20MB/s are order-of-magnitude figures. Since #370 Logpond also caps glibc at 2 arenas. In two 2KB runs side by side with the arms' CPUs swapped between them (#362's arena period and #370's run), it lowered `N` in the second full hour by 19.7 and 21.8MiB (168.0 to 148.3MiB, and 157.8 to 136.0MiB); #370 took the mean, 20.75MiB, off #362's 2KB point (185.9MiB), giving 165.2MiB, which gives `k` 7.1 at 2KB. At 1KB one pair, not swapped, measured a cut of 11.7MiB (120.9 to 109.2MiB, #362's `t1k` and `ta1k`); `k` at 1KB is sensitive to it (that cut alone would take `k` from 6.9 to 3.7), so 1KB keeps #362's 6.9 until a second 1KB arena run, by the user's decision (#370), and overestimates `N` under the cap by about 10MiB. From 4KB up no run had the cap, so the terms overestimate it there too. At 2KB, a larger `MALLOC_ARENA_MAX` of the operator's own, or `MALLOC_ARENA_MAX=` for glibc's own cap, is underestimated.
- `D = 0.79 × L_open` (in MiB): the open segments' `duckdb_memory()`, 94-98MiB at 1KB, 2KB and 4KB under the 128MB limit (#205), the mean of the three. Every point is at `L_open` = 128MB, so the 8KB and 32KB rows (134 and 537MB) extrapolate the share. Before two-file segments (#204) it was 63-78MiB at 1KB and 4KB (#104, #116, #145, #171) and 102MiB at 2KB (#170).
- `G = 14 + 3.3 × B`: the Go heap and runtime not yet returned (`go_sys` less `go_heap_released`) while the writer keeps up: 18, 20 and 28MiB at 1KB, 2KB and 4KB (#205), a least-squares line. The terms before (`26 + 8 × B`) were 47-53% over. In #171 and #138 the writer stalled and `G` was 140-170MiB with the 50MB ring buffer full.

The p95 is about 1.15 times the median (1.11 in #116, 1.15 in #145, 1.13-1.19 in #205 and 1.17 in #204). The peak during a seal is about `p95 + 1.75 × L_seal`: the sealing database uses about twice its limit (#161), and the 4KB seals at 128MB added about 1.7 times their limit over the p95 (#171). The 32KB seal at 1GB peaked at about 1.0 times its limit (#138), so the estimate is high there. With #205's terms the model gave 281, 364 and 368MiB medians at 1KB, 2KB and 4KB, against 277, 367 and 368MiB in #205's second full hour (266, 343 and 329MiB over each whole run, whose first window is lower); #204's 2KB median was 342-346MiB. It gave seal peaks of 430, 531 and 647MiB against 317-336, 446-461 and 571MiB measured (#204: 462-466MiB at 2KB), so the seal term overstates them by 13-36%, most at 1KB; it is kept because a smaller factor would under-predict the 4KB peak. With #362's `k` the model gives 253 and 303MiB medians at 1KB and 2KB, against 234 and 257MiB in #362's second full hour (223 and 244MiB over the whole run), and seal peaks of 397 and 461MiB against 272-278 and 349-352MiB measured with the between-sample peaks. With #370's `k` the model gives a 282MiB median at 2KB, against the arena arms' 271.5 and 260.8MiB (#362's and #370's runs) in the second full hour, and a 437MiB seal peak against 298.7-324.8MiB measured with the between-sample peaks. With #367's `k` the model gives a 352MiB median at 4KB against the threshold arm's 355.5MiB in the second full hour (308.1MiB over the run), and a 629MiB seal peak against 530.0 and 564.7MiB. Below 1KB the model overstates more: 251MiB at 500B against #116's 169MiB.

**Live tail.** Each live tail client's fan-out queue holds up to `max(2 × byte_cap, 5 × S × R)` bytes of `ingest.EventSize` (§7.6): 5MB at 1KB and 1,000/s, so about 100MB at the default 20 clients, and `5 × S × R × max_clients` in general. It fills only while a client falls behind or a batch arrives; at the expected load it drains each second. Each client also holds up to 16 rendered frames waiting to be written, small at the default `query.result_body_limit` of 4KiB but up to 16 times twice the raw event with the limit at 0. Neither is in the worst case below (#142).

**Live tail CPU (#315, #316).** Every live tail client's filter runs on every incoming event. A field filter reads its field; a free-text term reads `message` and `raw`, about `2 × S` bytes, at a cost a byte that depends on the term and the text. On the machine #142, #315 and #316 measured on, an ASCII term costs about 0.22ns a byte with letters only, less with a rarer byte such as a digit. A term with a non-ASCII character, or a term with `i` or `k` on an event holding `İ` (U+0130) or the Kelvin sign (U+212A), is found the same way, by a scan over bytes for the bits its characters' upper and lower case encodings share (#316): about 0.02ns a byte on mostly ASCII text, and 0.2-0.35ns for a term in its own script on text dense with that script. A term made only of characters whose case forms differ in UTF-8 length (`i`, `k`, `ß`, `å`, `ω` and a few rarer Latin letters) is matched rune by rune, about 1-2ns a byte on ordinary text. When candidate matches keep failing, a linear scan (Knuth-Morris-Pratt over lowered runes) takes over, so no plain term costs more than about 9.5ns a byte, whatever its length within the 32KiB frame limit, and none more than KMP alone: measured at 9.4ns for `"�é"` eight times then `"�ê"` on text of invalid bytes and `é`, and 7.0ns for `ǆǆǆx` on `ǅǇǆ` repeated, where `unicode.ToLower` is slowest. The term is prepared once per subscription. A field filter's `contains` prepares its term on each event and compares a non-ASCII term rune by rune, after turning down at once a term with more characters than the field has bytes, so a term costs up to about 30ns a byte of the field, the most when the term has about as many characters as the field has bytes and preparing it dominates (under 6ns a byte for terms up to 1KB on fields much longer than the term). So `C` free-text clients take about `C × R × 2 × S × t`. At 32KB and 1,000/s with 20 clients, #142's live tail bench measured 0.61 cores with a letters-only ASCII term (0.31 with a field filter, the fan-out and frames alone), against 2.2 before #315, and 0.36-0.37 with a matching `"café"`, `"ошибка"` or `"エラー"` term, against 1.7-2.0 before #316. At #129's factor of 4-5, `t` on the reference host is about 1ns with an ASCII term, about 0.1ns with a non-ASCII term on mostly ASCII text and up to about 1.5ns on text in the term's own script, and at most about 42ns for a plain free-text term and about 130ns a byte of the field for a field filter's `contains` term. The search for 20 ASCII clients at 32KB and 1,000/s takes about 1.3 cores there, more than the standard container's `--cpus 1`, and for 20 non-ASCII clients about 0.1 on mostly ASCII text and up to about 2 on text in the term's script. At 1KB and 1,000/s, the search for 20 clients takes about 0.04 cores with ASCII terms and at most about 0.06 with non-ASCII terms. `live_tail.max_clients` bounds `C`. The droplet figures are estimated from local measurements, not measured on the droplets. A free-text wildcard word (#321) runs a Shift-And automaton of up to 1,024 positions, about 1.2ns a byte on that machine for a short word and at most about 40ns a byte at 1,024 positions, with no allocation, so no free-text term costs more than about 40ns a byte.

The worst case, every limit full at once, is `N + L_open + 1.75 × L_seal + L_read + GOMEMLIMIT`, with `L_read` the sealed-read pool (§8.6.3, #173). Neither it nor the seal peak includes a type-suggestion sample (§13.31.4), which adds 15-19MiB next to a seal (#154), nor the check of a sealed Parquet's rows, time range and sources that a seal, a late seal, the leftover copy check or a delayed catalog write runs on one thread at 64MB outside `L_read` (#255), or at the footer plus 32MiB for a footer over 32MB (#304), nor the footer reader's instance, at 16MB, or for a footer over about 12MB at the footer plus 16MiB, one footer at a time (#304). The parsed footers that sealed reads keep after a statement are counted in `L_read`; a statement's own parse is not, as before (#304). Startup's check of unknown Parquets runs before any query and within `L_read`.

**Ingest p99 latency.** About 0.34ms per KiB of request body, so `17 × S_KB` ms for loadgen's 50-line requests. Anchors: 7.1-9.7ms at ~480B (#104, #116) and 15.6ms at 1KB (#145), both on the faster machine, and 70-71ms at 4KB (#171) and 505ms at 32KB (#138) on the droplets. The 4KB and 32KB runs had a saturated core and a stalling writer, so the slope may include queueing; the estimate holds while `u_i` stays under 0.7. **Budget:** the larger of 50ms and the estimate plus 25%, for 50-line requests; larger batches take proportionally longer.

**Disk writes.** As a multiple of incoming bytes, `W = 2 + α + r + σ`, written at `W × B` MB/s:

- 2 for the WAL, which holds `raw` and `message`.
- `α`, the active file's bytes over incoming bytes (disk space below).
- `r`, row-group rewrites by checkpoints: `g / C`, where `g` is a row group's bytes on disk (rows × `α × S`) and `C` the checkpoint threshold.
- `σ`, the seal: its spill (up to twice the active file, budgeted at `1.75 × α`) plus the Parquet file (0.65).

Today's 4KB row groups are 116MB against a 16MiB threshold, so `r = 6.9` and `W = 14.3`; #171 measured 55.7-57.3MB/s for 3.33-3.39MB/s accepted, `W = 16.4-17.2`, so the model is 13-17% under at 4KB. At 32KB the formula gives `r = 77` with today's row groups, but #138 measured 99-113MB/s for 5.3-5.8MB/s of incoming events with no seal running, `W = 17-21` and `r` about 13-17, five times less than the formula. So above 4KB `r = g / C` is an upper bound; with #192's limits it is 0.5 at 8KB and 1.2 at 32KB. At 1KB and 1,000/s the model gave 8.3 times, about 8MB/s, with a 16MiB threshold and gives 7.2 times, about 7MB/s, with the 64MB floor, against §8.1's 5MB/s; #193 measured 9.19 times (9.4MB/s) over an hour with a full-hour seal in it, 6.7 times outside seals and 35 times during them, with the cgroup's `io.stat` on the volume. Across #193's grid the whole-hour figure was within 25% of `W` at every size: 8.89 times at 2KB, 6.45 at 4KB, 6.70 at 8KB and 8.76 at 1KB and 5,000/s. Outside seals, raising `C` at 1KB from 16MiB to 64MB cut the writes by 31-32% in #193's paired runs (6.73 to 4.58-4.62 times), more than `r = g / C` gives: the formula's `r` falls by about 1.1 times incoming (1.5 to 0.4), the measurement by about 2.1, so at 1KB `r` is a lower bound. In the standard container alone, 64MB wrote 4.80 times outside seals and 5.64 and 7.33 times over whole hours (5.8-7.5MB/s), against 16MiB's 6.74, 7.52 and 9.19 times, so 1KB at 1,000/s is still over §8.1's 5MB/s.

**Disk space.** An hour's active segment is `3,600 × R × α × S`. With random filler `α` is 1.5 at 1KB (#161: 5.4GB for 3.57M events), 1.73 at 4KB (#171) and 2.4 at 32KB written under load (#138), and 2.0 at 8KB and 32KB for `soakseg`'s random letters written with no load (#142: 59GB an hour at 8KB, 39.5GB for 10 minutes at 32KB), and is estimated at 1.5 for 500B, 1.6 for 2KB and 1.9 for 8KB. With fixed filler it is 0.6 at ~480B (#116), 0.88 at 1KB (#145), estimated at 1.3 at 2KB, and the same as random filler from 4KB up, since long strings are stored uncompressed (#138's fixed-filler 32KB events took 80KB). A seal spills up to twice the active file (#138: 2.0; #171: 1.5). An hour sealed is `3,600 × R × ψ`, with `ψ = 0.65 × S` for random filler (0.63 at 1KB, #161; 0.68 at 4KB, #171; with loadgen's random filler on current code #193 measured 0.731 at 1KB, 0.779 at 2KB, 0.804 at 4KB, 0.817 at 8KB and 0.823 at 32KiB), 1.16 × `S` for random letters (#138's `soakseg`, the upper bound), and about 30 bytes an event for fixed filler (28-33 bytes measured at ~480B and 1KB; estimated above 1KB). A day sealed is 24 hours of that. Besides sealed segments, the data directory peaks at about `3.5 ×` an hour's active segment: the closed hour, its spill, the next hour's growth and the Parquet file being written (#171 measured about 3 times at 4KB). Since #204 an open segment also spills the rows of a file waiting for its checkpoint that do not fit its `memory_limit`, to `{id}.duckdb.tmp`, until the checkpoint ends: at most about twice the WAL cap (4 × the checkpoint threshold) minus the limit, more while checkpoints are failing. That is about 190MB at 2KB during a seal, and since #193 raised `C` to 64MB the bound is higher outside seals: about 384MB at 1KB and 2KB (512MB less the 128MB open limit). The free-space reserve takes the larger threshold with the lower limit, about 445-448MB a segment there. In #204's validation soak the WAL at the start of a checkpoint was at most 85MiB during seals, under the 128MB cap, and outside seals the open segment's spill was at most 111MiB. Opening a segment replays its WALs under its `memory_limit` (#236) and spills the overflow to the same folder, about half the WAL (1.9GiB for a full hour of 1KB events left in the WAL). This is not new disk use: before #236 the `memory_limit` set after the replay evicted the same rows there.

Disk per 1,000 events/s, which scales linearly with the rate. Measured figures are in the source column; every other figure is the formula's.

| Size | Active per hour, random / fixed | Seal spill, most | Sealed per hour, random / fixed | Sealed per day, random / fixed | Data directory besides sealed, most | Source |
| --- | --- | --- | --- | --- | --- | --- |
| 500B | 2.7 / 1.1GB | 5.4GB | 1.2GB / 0.11GB | 28GB / 2.6GB | 9.4GB | fixed active and sealed measured at ~480B (#116, #161); the rest estimated |
| 1KB | 5.5 / 3.2GB | 11GB | 2.4GB / 0.11GB | 58GB / 2.6GB | 19GB | active and sealed measured with both fillers (#145, #161); spill and data directory estimated (#145 measured about 1GB of spill and a 4.47GB data directory with fixed filler) |
| 2KB | 12 / 9.6GB | 24GB | 4.8GB / 0.11GB | 115GB / 2.6GB | 41GB | random measured (#170): 10.9-11.2GB active, 20.4-21.5GB spill, 4.87-4.92GB sealed an hour and about 118GB a day, 39.5GB data directory, all within 25%; fixed estimated |
| 4KB | 26GB both | 51GB | 9.6GB / 0.11GB | 230GB / 2.6GB | 89GB | random active measured (#171); measured at 1,000/s, scaled: spill about 40GB, sealed 10.1GB an hour and 242GB a day, data directory about 80GB; fixed estimated |
| 8KB | 56GB both | 112GB | 19GB / 0.11GB | 460GB / 2.6GB | 196GB | estimated |
| 32KB | 283GB both | 566GB | 77GB / 0.11GB | 1,840GB / 2.6GB | 991GB | active and spill measured (#138); sealed estimated |

The disk budgets assume random filler; fixed-filler figures are lower bounds for real logs.

Before a seal Logpond checks that `3A + growth × T` plus the reserve fits in free space (§8.3), and it keeps the reserve (2GiB at 1KB and 2KB and 1,000/s, about 2.14GiB at 4KB, 2.77GiB at 8KB and 7.9GiB at 32KB with one open segment, the ring buffer counted twice for the ingest journal since #166 and 1GiB for the sealed-read spill since #173) free, so the data directory needs the figures above plus that much.

**Query latency.** The data is too thin to fit. Every query measurement used `demodata seed -per-minute 1000`, about 950,000 events a day, a sixtieth of a day at 1,000 events/s. On the droplets the 1h core-column query took about 0.9-1.1s p95 over about 500,000 rows (#116's figures times #129's factor), and the 24h one 7.6-11.5s over about 2.1M rows (#129: 0.95M sealed plus 1.07-1.35M in the active segment). If the time is all per-query cost, those hold at any rate; if it is all per row, they grow with the rows in range (3.6M an hour and 86.4M a day at 1,000/s). So at `R` events/s the 1h query is estimated at 0.9s to `7.9 × R / 1,000` s and the 24h query at 7.6s to `470 × R / 1,000` s. Core-column filters do not read event bodies, so the event size matters only through rows returned and through `L_open`, which must hold a 2,048-row vector of `raw` and `message`: every query that returned rows from a 32KB active segment ran out of memory at 128MB (#138). Every DuckDB thread that reads the open segment holds its own vectors, so a search needs about `8,192 × S` bytes a thread: at 2KB and 128MB, 1-6 threads passed every query and 8 or more ran out of memory, and at 32KB one thread needed 537MB (#217). The open segment's threads are capped by its limit (§8.6.3). Sealed segments are read under `L_read` (#173): a statement's one-thread need is read from the file's footer, about one 2,048-row vector of each body column it reads (16MiB plus `k × (nextpow2(chunk) + nextpow2(0.75 × chunk))` per column), so a sealed search of 1KB events needs 20-56MiB a thread and one of 32KB events 300-700MiB. Unfiltered and attribute-only searches read keys first and fetch the page's rows; facets on fields with many values take an approximate first pass (§7.4.3).

At full rate (#142), the 1h core-column query took 3.2s p95 on a sealed 4KB hour beside ingest at 1,000/s on 2 CPUs, 54s on the open 4KB hour, and 1.4s and 3.8s on a sealed 8KB hour and six sealed 10-minute 32KB windows with no ingest on 4 CPUs; the 24h query took 19s over seven sealed 4KB hours, 7.9s over seven 8KB hours and 5.0s over 100 minutes of 32KB. §8.6.4 gives every case and the budgets. A free-text term over a sealed hour took more than 120s at 4KB, 7m39s at 8KB and more than 15 minutes at 32KB.

#### 8.6.3 Internal limits

#192 derives each limit from the expected event size and rate (`expected_load.event_size` and `expected_load.events_per_second`, default 1KB and 1,000/s), and an explicit setting overrides it. Each formula gives today's value at 1KB and 1,000/s, except the checkpoint threshold `C` since #193 (16MiB today, 64MB derived). "Today" below is the value before #192.

| Limit | Today | Formula | Why |
| --- | --- | --- | --- |
| Active row group | 16,384 rows | `clamp(32MiB / (2 × S), 2,048, 16,384)` rows | Keeps the row group a checkpoint rewrites at about 32MiB of `raw` and `message` (#116, #139). 2,048 rows is DuckDB's minimum (#165), so from 8KB the floor sets it, at 128MiB for 32KB. |
| Open-segment DuckDB limit (`memory_limits.duckdb`) | 128MB | `max(128MB, 2 × rows × 2 × S, 16,384 × S)` | Commits and checkpoints failed once the partly filled row group's strings reached 1-1.5 times the limit (#165), and queries need a 2,048-row vector of both bodies (#138). The last term is one reader thread (#217): 32KB searches ran out of memory at 268MB on one thread and passed at 537MB. 134MB at 8KB, 537MB at 32KB. |
| Reader threads | one a core | `clamp(floor(L / P), 1, ceil(CPUs))`, with `P = max(16,384 × S, 16MiB)` and `L` the limit the segment runs under | A reader thread holds about `8,192 × S` (§8.6.2); `P` doubles it for the rows waiting for a checkpoint. Applied whenever the limit changes, so a closed window under `min(L_open, L_seal)` runs fewer. A sealing segment's reader runs one statement at a time on at most `max(1, ceil(CPUs) - t_s - ceil(u_i))` threads, each thread granted `P` from `memory_limits.sealed_reads` (#209). No setting; without an expected size DuckDB picks (#217). Sealed reads have their own rule (next row): a statement runs on `min(CPUs, row groups, L_read / n)` threads, planned at `clamp(floor(L_read / P_s), 1, ceil(CPUs))` with `P_s = max(32,768 × S, 16MiB)` (`duckdb.sealed_read_threads`). |
| Seal copy threads (`duckdb.seal_threads`, `t_s`) | one | 2 when the expected event size is at least 32KB, the window's event bytes `R × window × S` are at most 11,796,480,000 (32KB at 100/s for an hour), the seal limit `L_s` is at least 1GB and `floor(c − u_i)` is at least 2; 1 otherwise, and 1 when the host's CPUs are unknown. `duckdb.seal_threads` when set, clamped to `min(ceil(CPUs), 4)` | The threads a seal's final copy runs on (#141, #322). A copy on several threads writes one row group a slice. With 8MB slices that is about four times the row groups at 8KB and sixteen at 32KB: on a full 8KB hour that made the light sealed reads 2-6s slower than on one thread, and on a full 32KB hour at 100/s (2,809 row groups against 174) 0.9-2.9s slower, with the Search page loads using 132-261MiB more. So a derived count above 1 cuts slices of `L_s / 16`, and a seal limit under 1GB derives 1, so derived threads never get 8MB slices: the same 32KB hour then had 352 row groups and passed the read check under the rules the user settled (retries relative to the one-thread file, memory within the read's own grant), and sealed in 588-681s against 1,072s. Two threads fell back to one in none of 5 seals, which bounds the rate under about 45%; four fell back in 3 of 5 (the copy ran out of memory at 1,107-1,207MiB resident, the 1,024MiB seal limit over the base), and a fallback writes 129 row groups with 101MB chunks, so 4 is never derived; a fallback on 2 threads would write the same layout. No seal on 2 threads at 32KB was measured beside ingest. Keyed on the event size and the window's bytes rather than the seal limit, so an explicit 1GiB seal limit at 8KB derives 1. An explicit value keeps 8MB slices; at 8KB under 268MB two threads copied 1.82-1.87 times as fast, with the same resident memory beside ingest on a full hour; at the derived 64MB the copy ran out of memory on two. 4 is the most measured. An explicit value is clamped to `min(ceil(CPUs), 4)`. Late seals use it; a seal retried at the open limit, and a copy retried after running out of memory, run on one. |
| Sealed reads (`memory_limits.sealed_reads`, `L_read`) | none (unbounded) | `max(64MB, 32,768 × S, F(E_S))`, with `E_S = 4 × S` up to 4KB and `S + 4KB` above, and `F(E)` the one-thread need of a page fetch on a segment of `E`-byte events: row groups of `max(2,048, 8MB / (2.1 × E + 1KB))` rows, message `E`, raw `1.1 × E` and 1KB of attributes, `F = 16MiB + 2 × Σ (nextpow2(u) + nextpow2(0.75 × u))` | One pool every sealed read takes grants from (#173). Statements need about one vector of each body column they read; the fetch term lets a segment of events somewhat larger than expected still be read. 109MB at 1KB, 193MB at 2KB, 361MB at 4KB, 294MB at 8KB, 537MB at 16KB, 1.07GB at 32KB. At least 64MB; an explicit value below the need of one search at the expected size warns. Segments that need more on one thread are skipped as too large. |
| Seal memory limit | 64MB | `max(64MB, 32,768 × S)`, eight 2,048-row vectors of both bodies; the 64MB floor is `L_open` when that is lower, as before #192 | Counted in bytes, a vector of 4KB events is 16.8MB: 4KB random-filler seals failed at 64MB, 3.8 vectors, and passed at 128MB, 7.6 (#171); a 32KB vector is 134MB, and 32KB failed at 128MB and passed at 1GB, 7.45 (#138); 8KB fixed filler passed at 128MB (#116). 64MB up to 1KB, 67MB at 2KB, 134MB at 4KB, 268MB at 8KB, 1.07GB at 32KB. Removes the failed first attempt. |
| Ring buffer | 50MiB | `max(50MiB, 10s × 2 × S × R)` | Ten seconds of ingest, counted about twice per event (#135), covers the longest checkpoint stalls measured (6-10s, #161), so a stall does not refuse requests. Today's 50MiB is 25s at 1KB and 1,000/s, but about 6s at 4KB, which #171 ran out of. |
| In-flight ingest requests | 32MiB | `max(32MiB, 1s × S × R)` | A second of request bodies covers request latency up to 1s at the target rate; #138's 32KB runs at 5,000/s filled 28-31MiB and got `ingest_busy`. The 32MB body cap stays. |
| Flush batch | the whole ring buffer | `2 × rows` events and `max(OpenRowsBytes, (rows + 1) × (2S + 256))` bytes of `ingest.EventSize`, with `rows` the active row group and `OpenRowsBytes` the open limit before its reader-thread term (#381) | Under a backlog the flusher drained the whole ring buffer into one transaction, up to 655MB against a 128MB open limit, and stored a third as fast per event, so accepted fell below what a lower rate carried: 2,296/s at 8,000/s on 2 CPUs in #200's sweep. Capped at about two row groups, a backlog's flushes go straight into the file without the WAL and its checkpoints, and on a 2-CPU droplet at 4KB and 8,000/s #381 accepted 7,000-7,600/s against about 5,700/s uncapped. Described in §8.3. |
| Checkpoint threshold `C` | 16MiB | `min(max(16 × B MB, 64MB), max(16MiB, L_open / 2))`, with `L_open` before its reader-thread term | At 4KB a 16MiB threshold checkpointed every 2s (#189). Capped because rows not yet checkpointed stay in memory (#129, #161). The 64MB floor (61MiB, half the 128MB open limit) is #193's: at 1KB and 1,000/s it wrote 31-32% less than 16MiB outside seals in two paired runs and kept full-hour seal peaks within the 1KB ceiling in the standard container (273.5 and 271.0MiB, against the 295.8MiB ceiling; 4.80 times writes outside seals against 6.74). Before #193 the floor was 16MiB, a checkpoint about every 8s of WAL at 1KB. |
| Checkpoint threshold during a seal | 32MiB | `min(2 × C, max(32MiB, min(L_open, L_seal) / 2))`, with `L_open` as for `C` | At most twice `C` (#161), capped at half the memory limit the open segments run under during a seal (the seal limit when it is lower, as today), so the rows waiting for a checkpoint never approach the limit (#165). The 32MiB floor keeps today's value, 0.52 of the 61MiB seal limit. Before #193 this doubled `C` at 1KB and 1,000/s, so the open segments checkpointed half as often during a seal; with `C`'s 64MB floor it is a lowering at 500B to 2KB, from 61MiB to 32MiB, so there they checkpoint about twice as often during a seal as outside one. #193's 64MB confirmation ran with these two values. |
| `GOMEMLIMIT` | 240MiB, from the container's environment | `max(240MiB, 30MiB + 2 × ring buffer + 3 × in-flight)` | A full ring buffer, a drained batch being written and in-flight bodies at about three times their size while extracted (#136). Gives 226MiB with today's limits; #138 measured a 228MiB Go heap with both full. Logpond sets it with `debug.SetMemoryLimit` when the environment does not (#192). An explicit `GOMEMLIMIT` is kept, and the derived ring buffer and in-flight limits are lowered to fit inside it, with a warning. |

At 32KB the open-segment limit (537MB since #217) holds the checkpoint threshold's 128MiB of rows not yet checkpointed plus a 134MB query vector at about 0.5 times the limit. The checkpoint thresholds keep the values they had before the reader-thread term, which adds room for a reader and not for waiting rows. Not verified under load; a 32KB soak checks it.

**The host cap.** The derived values never exceed what the container has. #192 reads the memory available to Logpond (the cgroup limit, or the host's memory without one) and keeps the model's worst case times 1.25 under it. When the expected size and rate need more, it lowers the ring buffer and in-flight limits first, down to their floors, and derives `GOMEMLIMIT` from the lowered values. It never sets `GOMEMLIMIT` above 90% of the memory available, so the watchdog (95% of `GOMEMLIMIT`) still acts before the kernel does. It does not lower the DuckDB limits below their derived values, since a seal or checkpoint under them fails (#165, #171, #138). If the floors and the DuckDB limits alone do not fit, Logpond keeps them and may be killed for memory. When the lowered limits fit, it logs what it lowered at info. When they do not, or the load needs more CPUs than the host has or a higher rate than the flusher stores on the host's CPUs (§8.6.2's flusher capacity, #200), it warns at startup and on reload, naming the CPU, memory and disk the expected size and rate need from §8.6.4. The cap and the warning use §8.6.2's terms with the configured `segment_window`, read at startup (#205; before it they used a stopgap `N = max(230MiB, 43 + 34 × B)`, which warned at the defaults on hosts under about 1,004MiB). At the defaults it warns on hosts under about 890MiB with 1h windows, 985MiB with 4h windows and 1,621MiB with 24h windows (925, 1,127 and 2,472MiB before #362's `k`). A reload reads the host again and reports the warnings, without changing the limits. A host that does not fit the expected size and rate is not expected to meet the two hard budgets: with the lowered buffers it refuses requests with `429` when the writer stalls, rather than being killed.

Derived limits at 1,000 events/s, before the host cap (ring buffer, in-flight, checkpoint and `GOMEMLIMIT` grow with the rate):

| Size | Row group | Open-segment limit | Reader threads, open / closed window | Seal limit | Ring buffer | In-flight | Checkpoint / during a seal | `GOMEMLIMIT` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 500B | 16,384 | 128MB | 7 / 3 | 64MB | 50MiB | 32MiB | 61 / 32MiB | 240MiB |
| 1KB | 16,384 | 128MB | 7 / 3 | 64MB | 50MiB | 32MiB | 61 / 32MiB | 240MiB |
| 2KB | 8,192 | 128MB | 3 / 2 | 67MB | 50MiB | 32MiB | 61 / 32MiB | 240MiB |
| 4KB | 4,096 | 128MB | 1 / 1 | 134MB | 78MiB | 32MiB | 61 / 61MiB | 282MiB |
| 8KB | 2,048 | 134MB | 1 | 268MB | 156MiB | 32MiB | 61 / 61MiB | 438MiB |
| 32KB | 2,048 | 537MB | 1 | 1.07GB | 625MiB | 32MiB | 128 / 128MiB | 1.3GiB |

Reader threads are for a host with at least 7 CPUs; fewer CPUs cap them. The table is the formulas' output, not a measurement.

#### 8.6.4 Budgets by size and rate

A combination fits the 1-CPU, 2GB host when ingest takes at most 0.7 of the core, a full window seals within 30 minutes beside it, the seal peak is at most 1.5GiB, and the worst case is at most 2GiB; the user accepted these thresholds. The 1.25 headroom is on the "Needs" side only. For the others, "Needs" gives the cores (a power of two at least `max(u_i / 0.7, u_i + W_s / 1,800)`, with `s_b` at 0.07ms; at 0.10ms the seal's share is 1.4 times larger), the RAM (a power of two at least 1.25 times the worst case, and at least 2GB), the disk for one day of sealed segments plus the data directory's other peak, with random filler, and the volume write rate. The cores assume the work spreads across them. The writer stores on one flusher thread, and the startup check also warns when the rate would keep that thread busy more than 0.7 of the time on the host's CPUs (§8.6.2). #200 measured the flusher saturating before the checkpointer and found no change that raises a row inside the model's range with seals (below). A seal below 32KB runs on one thread, so no core count makes it faster per byte: at 4KB a full hour seals within 30 minutes only up to about 1,340-1,490/s (91 to 82s per GB, #141 and #205; #200's 4-CPU run sealed at 79-83s per GB), whatever the cores. That is the seal's limit (#141).

Times and CPU are on the reference host. Memory, seal time and CPU use random filler. (m): measured on current code by the soak in the Source column, with each figure kept at the model's value; every other figure is the model's estimate. Current code is, for memory, code with #370's 2-arena cap (5e8a57c and later), and for CPU, seal, p99 and writes, code with #192's derived limits and #204's two-file segments (f1e1b85 and later). The 1 CPU, 2GB verdict and the Needs column are derived from the model by this section's policy, not estimated or measured. A figure measured on another host goes in the Source column with the host named; ingest cores are marked wherever they were measured, since they don't depend on the host's size.

| Size | Rate | In, MB/s | 1 CPU, 2GB | Ingest cores | Seal on 1 CPU | RSS median / seal peak | Ingest p99 | Disk writes | Needs: cores, RAM, disk for a day, writes | Source |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 500B | 1,000 | 0.5 | fits | 0.17 | 2-4 min | 237 / 380MiB | 8ms | 7.0x, 4MB/s | - | memory, seal and p99 measured at ~480B with fixed filler (#116, #161): 169MiB median, 211-223MiB seal peak, 77-82s seal, 9.7ms on the faster machine |
| 500B | 2,000 | 1.0 | fits | 0.34 | 6-9 min | 251 / 396MiB | 8ms | 7.0x, 7MB/s | - | estimated |
| 500B | 5,000 | 2.5 | **unsupported** (CPU) | 0.85 | over an hour | 294 / 444MiB | 8ms | 7.0x, 18MB/s | 2 cores, 2GB, 188GB, 18MB/s | estimated |
| 500B | 10,000 | 5.0 | **unsupported** (CPU) | 1.71 | over an hour | 364 / 526MiB | 8ms | 7.0x, 35MB/s | 4 cores, 2GB, 375GB, 35MB/s | estimated |
| 1KB | 1,000 | 1.0 | fits | 0.19 (m) | 5-7 min (m) | 253 / 397MiB (m) | 17ms (m) | 7.2x, 7MB/s (m) | - | #193 on b45abb3 (standard container, `s-2vcpu-4gb`, volume): no `429`s, 0.14 cores median outside seals and 0.97 during them, 308s and 280s full-hour seals, 217.8MiB median in the second full hour, full-hour seal peaks of 256.1 and 272.6MiB, 9.19x writes (9.4MB/s) over the hour with a seal, 18.8ms at loadgen; with the 64MB checkpoint floor in the same container, 7.33x (7.5MB/s), full-hour seal peaks of 273.5 and 271.0MiB and 238.7MiB median; with a staged day, seal peaks of 269-324MiB (below). Earlier: memory, seal, p99 and disk space measured (#145, #161): 163MiB median, 286-303MiB seal peak, 405-425s seal on the slower droplet, 15.6ms on the faster machine; #205 on f1e1b85 (random filler, `s-2vcpu-4gb`): no `429`s, 266MiB median outside seals (277MiB in the second full hour) and 336MiB peak, 0.14 cores median outside seals, 278-279s full-hour seals. #362 with the 128KiB mmap threshold (standard container, `s-2vcpu-4gb`): no `429`s, 222.7MiB median outside seals (233.7MiB in the second full hour), full-hour seal peaks of 271.9 and 277.6MiB (255.9 and 265.2MiB in 1s samples), 319-343s full-hour seals, 56.4ms at loadgen during them and 19.0ms outside. |
| 1KB | 2,000 | 2.0 | fits | 0.38 | 14-19 min | 281 / 430MiB | 17ms | 7.2x, 15MB/s | - | estimated |
| 1KB | 5,000 | 5.1 | **unsupported** (CPU) | 0.96 (m) | over an hour | 367 / 530MiB | 17ms | 7.2x, 37MB/s | 2 cores, 2GB, 384GB, 37MB/s | #193 on b45abb3 on the Needs host (`--cpus 2 --memory 2g`, `s-4vcpu-8gb`, volume): 4,992/s with no `429`s through both full-hour seals, 0.86 cores median outside seals and 1.82 during them, 2,277s and 2,375s full-hour seals, past 30 minutes and 81-88% over the model, 376.5MiB median, full-hour seal peaks of 559.8 and 646.4MiB, 8.76x writes, 32.7ms at loadgen; querybench beside ingest then caused 1,561 `429`s (below). Earlier: #200's sweep on 4 CPUs with no seal: no `429`s, 1.17 cores |
| 1KB | 10,000 | 10.2 | **unsupported** (CPU) | 1.92 | over an hour | 511 / 698MiB | 17ms | 7.2x, 73MB/s | 4 cores, 2GB, 769GB, 73MB/s | estimated; #200's sweep on 4 CPUs with no seal: no `429`s, 1.62 cores, flusher busy 0.40 of the time |
| 2KB | 1,000 | 2.0 | fits on CPU | 0.23 (m) | 11-16 min (m) | 282 / 437MiB (m) | 34ms (m) | 7.5x, 15MB/s (m) | - | #193 on b45abb3 (standard container, `s-2vcpu-4gb`, volume): no `429`s, 0.28 cores median outside seals and 0.99 during them, 758s and 743s full-hour seals, 260.3MiB median in the second full hour, full-hour seal peaks of 320.9 and 331.9MiB, 8.89x writes (18.2MB/s) over the hour with a seal, 56.5ms at loadgen (#228's quota effect; 16.0ms median a minute outside seals). Earlier: measured (#170) on today's limits: 1,000/s accepted between seals, 0.06-0.09% of requests `buffer_full` during them; 0.30-0.33 cores median (0.38-0.42 mean) and 0.97-0.98 during seals; 756-1,005s seals; 358-367MiB median and 565-578MiB peak, both over the estimate by more than 25%; 24-47ms, over by up to 37% in the runs with refusals; 6.5-7.0x writes. After #161 (#204): 0.13-0.78% refused, in every seal; 931-1,127s seals; 338-354MiB median and 529-546MiB peak. After two-file segments (#204): no `429`s; 0.32-0.33 cores median and 0.99 during seals; 1,019-1,091s seals; 342-346MiB median and 462-466MiB peak; 57.1-57.7ms at loadgen, over the estimate by about 70% and over the 50ms budget, and just over 25ms in Logpond's histogram; 6.4-8.2x writes. The p99 gap is the one-CPU quota (#228): 29-41ms at loadgen during a seal with a whole core, `--cpus 2` or a 10ms quota period, with data on a local disk; #205 on f1e1b85 (the default allocator): no `429`s, 343MiB median (367MiB in the second full hour), 404MiB p95 and 461MiB peak, 0.28 cores median (0.39 mean) outside seals, 707-812s seals, 35.9ms at loadgen. #362 with the 128KiB mmap threshold (pinned pair beside a control on one `s-2vcpu-4gb`): no `429`s, 243.5MiB median outside seals against the control's 292.0MiB (256.5 against 315.7MiB in the second full hour), full-hour seal peaks of 351.8 and 349.2MiB against 358.6 and 387.4MiB (333.6 and 326.8 against 347.1 and 383.9MiB in 1s samples), 980-1,038s seals against 926-987s, 0.34 against 0.32 cores mean outside seals, 112ms against 131ms at loadgen during full-hour seals. |
| 2KB | 2,000 | 4.1 | **unsupported** (CPU) | 0.47 | 32-45 min | 342 / 505MiB | 34ms | 7.5x, 31MB/s | 2 cores, 2GB, 313GB, 31MB/s | estimated from 1KB and 4KB |
| 2KB | 5,000 | 10.2 | **unsupported** (CPU) | 1.17 | over an hour | 519 / 709MiB | 34ms | 7.5x, 76MB/s | 4 cores, 2GB, 782GB, 76MB/s | estimated from 1KB and 4KB |
| 2KB | 10,000 | 20.5 | **unsupported** (CPU) | 2.34 | over an hour | 815MiB / 1.0GiB | 34ms | 7.5x, 153MB/s | 8 cores, 4GB, 1,563GB, 153MB/s | estimated from 1KB and 4KB |
| 4KB | 1,000 | 4.1 | fits | 0.32 (m) | 25-35 min (m) | 352 / 629MiB (m) | 68ms (m) | 7.9x, 32MB/s (m) | - | #193 on b45abb3 (standard container, `s-2vcpu-4gb`, volume): no `429`s through both full-hour seals, 0.31 cores median outside seals and 0.98 during them, 1,395s and 1,357s full-hour seals, 303.9MiB median in the second full hour, full-hour seal peaks of 474.5 and 516.5MiB, 6.45x writes (26.4MB/s) over the hour with a seal, 57.9ms at loadgen; querybench beside ingest then caused 9,781 `429`s (below). Earlier: measured (#171) on today's limits: 814-828/s accepted with `buffer_full`, 0.7 / 1.0 cores, 406-424MiB median and 767-785MiB peak, 28-31 min seals, 70-71ms, 16-17x writes; query latency measured with ingest (#142, below); #205 on f1e1b85 with `expected_load.event_size: 4KB` (the derived limits): 1,000/s accepted with no `429`s, 329MiB median (368MiB in the second full hour) and 571MiB peak, 0.26 cores median (0.25 mean) outside seals and 0.97 during them, 1,206-1,214s full-hour seals, 27.2ms at loadgen. #362 with the 128KiB mmap threshold (pinned pair beside a control, 2h15m, one full-hour seal): no `429`s, 274.2MiB median outside seals against 309.2MiB, a 504.7MiB seal peak against 529.0MiB (476.3 against 507.4MiB in 1s samples), 1,557s against 1,521s, 0.30 against 0.29 cores mean outside seals. #367's 3-hour pair (pinned, threshold against a control, `s-4vcpu-8gb`): no `429`s, 308.1MiB median outside seals against 359.7MiB (355.5 against 399.4MiB in the second full hour), full-hour seal peaks of 530.0 and 564.7MiB against 576.8 and 597.0MiB (512.7 and 543.2 against 550.6 and 583.3MiB in 1s samples), 1,769-1,879s seals against 1,756-1,874s, 0.33 against 0.32 cores mean outside seals. #200's 3-hour run on `s-4vcpu-8gb` in the standard container (main at 81507e2, the 2-arena cap): no `429`s, 0.29 cores median outside seals and 0.98 during them, 1,470s and 1,511s full-hour seals, 72.4ms at loadgen. |
| 4KB | 2,000 | 8.2 | **unsupported** (CPU) | 0.64 | over an hour | 481 / 777MiB | 68ms | 7.9x, 64MB/s | 2 cores, 2GB, 639GB, 64MB/s | estimated; #200's sweep with no seal: no `429`s on 1, 2 and 4 CPUs, 0.61, 0.52 and 0.55 cores |
| 4KB | 5,000 | 20.5 | **unsupported** (CPU, RAM) | 1.59 (m) | over an hour | 866MiB / 1.2GiB | 68ms | 7.9x, 161MB/s | 8 cores, 4GB, 1,597GB, 161MB/s | #193 on b45abb3 for 40 minutes with no seal (`--cpus 4 --memory 6g`, `s-4vcpu-8gb`, root disk): 4,991/s with no `429`s, 1.08 cores, flusher busy 0.64 median and 0.73 p95, 426.4MiB median in the first window, 1.79x writes, 23.6ms at loadgen. Earlier: #200's sweep with no seal: no `429`s at 6,000/s on 2 and 4 CPUs (1.36 and 1.17 cores) |
| 4KB | 10,000 | 41.0 | **unsupported** (CPU, RAM) | 3.18 | over an hour | 1.5 / 1.9GiB | 68ms | 7.9x, 322MB/s | 16 cores, 8GB, 3,193GB, 322MB/s | estimated |
| 8KB | 1,000 | 8.2 | **unsupported** (CPU) | 0.49 (m) | over an hour | 518MiB / 1.0GiB | 136ms | 8.4x, 69MB/s | 2 cores, 4GB, 656GB, 69MB/s | #193 on b45abb3 on the Needs host (`--cpus 2 --memory 4g`, `s-4vcpu-8gb`, volume): no `429`s through both full-hour seals, 0.43 cores median outside seals and 1.29 during them, 2,307s and 2,316s full-hour seals, past 30 minutes, 356.5MiB median, full-hour seal peaks of 711.0 and 721.9MiB, 6.70x writes, 34.6ms at loadgen; querybench beside ingest then caused 11,847 `429`s and out-of-memory errors on the open segment (below). Earlier: query latency and a seal with no load measured without ingest (#142, below) |
| 8KB | 2,000 | 16.4 | **unsupported** (CPU, RAM) | 0.97 | over an hour | 807MiB / 1.3GiB | 136ms | 8.4x, 137MB/s | 4 cores, 4GB, 1,312GB, 137MB/s | estimated |
| 8KB | 5,000 | 41.0 | **unsupported** (CPU, RAM) | 2.43 | over an hour | 1.6 / 2.3GiB | 136ms | 8.4x, 343MB/s | 16 cores, 8GB, 3,281GB, 343MB/s | estimated |
| 8KB | 10,000 | 81.9 | **unsupported** (CPU, RAM) | 4.86 | over an hour | 3.0 / 3.9GiB | 136ms | 8.4x, 686MB/s | 32 cores, 16GB, 6,562GB, 686MB/s | estimated |
| 32KB | 1,000 | 32.8 | **unsupported** (CPU, RAM) | 1.49 (m) | over an hour | 1.6 / 3.6GiB | 544ms | 10.5x, 342MB/s | 8 cores, 8GB, 2,831GB, 342MB/s | #193 on b45abb3 for 40 minutes with no seal (`--cpus 4 --memory 7g`, `s-4vcpu-8gb`, volume): 999/s, 34 `429`s in the first 3 minutes, 1.53 cores, flusher busy 0.89 median and 0.97 p95, checkpoints at 128MiB busy 64% with 2 waits, 772.6MiB median in the first window, 5.23x writes, 113-117ms at loadgen. Earlier: measured (#138) on today's limits: 162-208/s accepted, 0.91 cores, 486-491MiB median, 17-21x writes, 505ms; no seal at the default limits; query latency measured without ingest (#142, below); #200's sweep on 4 CPUs with no seal: no `429`s, 1.49 cores, flusher busy 0.87 of the time |
| 32KB | 2,000 | 65.5 | **unsupported** (CPU, RAM) | 2.99 | over an hour | 2.8 / 4.9GiB | 544ms | 10.5x, 685MB/s | 16 cores, 16GB, 5,662GB, 685MB/s | estimated |
| 32KB | 5,000 | 163.8 | **unsupported** (CPU, RAM) | 7.47 | over an hour | 6.2 / 8.8GiB | 544ms | 10.5x, 1,712MB/s | 32 cores, 32GB, 14,156GB, 1,712MB/s | measured (#138) on today's limits: 91/s accepted |
| 32KB | 10,000 | 327.7 | **unsupported** (CPU, RAM) | 14.94 | over an hour | 11.8 / 15.4GiB | 544ms | 10.5x, 3,424MB/s | 64 cores, 64GB, 28,312GB, 3,424MB/s | measured (#138) on today's limits: 71/s accepted |

So the 1-CPU, 2GB host carries 500B and 1KB events at up to 2,000/s and 2KB and 4KB events at 1,000/s. #200's refit of `u_i` moved 4KB at 1,000/s to fitting, as #205 and #367 measured, though one of #367's seals took 1,879s, past 30 minutes; it halved the cores needed for 4KB at 2,000/s, 8KB at 1,000 and 2,000/s and every 32KB row; it changed no other verdict. CPU is what it runs out of first in every other row; RAM runs out too for 4KB from 5,000/s, 8KB from 2,000/s and 32KB at every rate. Since #173 the worst case includes the sealed-read pool `L_read`, which moved 2KB at 10,000/s, 4KB at 5,000/s and 8KB at 2,000/s from fitting the RAM to not; their needed RAM (4GB) is unchanged. #205's refit of the memory terms changed no verdict, but raised the RAM needed at 2KB and 5,000/s and at 8KB and 1,000/s from 2GB to 4GB; #362's lower `k` changed no verdict either, and brought 2KB at 5,000/s back to 2GB. #367's lower `k` at 4KB changed no verdict or needed RAM either. #370's lower `k` at 2KB moved 2KB at 10,000/s back to fitting the RAM (worst case 1,962MiB), which leaves it unsupported on CPU alone, and changed no needed RAM. 8KB at 1,000/s looks mixed because "RAM fits" compares the worst case with the host's memory with no headroom, while "needed RAM" and the startup check use the 1.25 headroom: it fits the RAM, yet needs 4GB, and on a 2GiB host Logpond lowers its ring buffer to fit, with no warning. 4KB at 5,000/s is the other way round since #367: its worst case (2,285MiB) does not fit the RAM, but with a lowered ring buffer it fits under the startup check, so on a 2GiB host it starts with the ring buffer lowered and no memory warning. 2KB at 10,000/s was the same from #362 to #370 (2,168MiB); now its worst case fits the RAM but not with the headroom, so on a 2GiB host it still starts with the ring buffer lowered, to 229MiB, and no memory warning. The ingest p99 column is per 50-line request and assumes `u_i` under 0.7 and a seal within 30 minutes beside it, which no unsupported row meets on one CPU.

**Throughput against cores (#200).** The highest rate with no `429`s, at 4KB, on `logpond-32kb-a` (a DigitalOcean block volume) with `expected_load` set to the rate. Without seals is #200's sweep: 10-minute steps on an empty data directory from 1,000/s up to the first step that refused requests (1,000, 2,000, 4,000, 6,000 and 8,000/s, and 1,300/s on 1 CPU). With seals is #200's gating runs, 3 hours each over two full-hour seals, on main at 81507e2 (before #381) with no `429`s: 1 CPU at 1,000/s, ingest p99 at loadgen 72.4ms; 4 CPUs at 1,300/s, just under the seal's limit at #141's 91s per GB, 25.3ms. 1,300/s on 1 CPU was not run with seals: the seal would share the one core with ingest and pass 1,800s. In both runs the checkpointer was busy at most 0.28 and 0.39 of any minute, late in the hour included, and no write waited at the WAL cap.

| CPUs | Without seals | Next step up | With seals | What limits it |
| --- | --- | --- | --- | --- |
| 1 | 2,000/s (0.61 cores, flusher busy 0.34) | 4,000/s: 3,320/s accepted, 0.99 cores | 1,000/s (0.29 cores outside seals, 0.98 during them; full-hour seals in 1,470 and 1,511s) | the core, then the seal |
| 2 | 6,000/s (1.36 cores, flusher busy 0.87) | 8,000/s: 2,296/s accepted (7,000-7,600/s with #381's cap) | not gated | the flusher |
| 4 | 6,000/s (1.17 cores, flusher busy 0.76) | 8,000/s: 5,050/s accepted | 1,300/s (0.45 cores outside seals, 1.43 during them; full-hour seals in 1,518 and 1,589s) | the flusher without seals; the seal with them |

At 1KB on 4 CPUs the sweep carried 10,000/s (flusher busy 0.40) and collapsed at 20,000/s, and at 32KB it carried 1,000/s (flusher busy 0.87) and refused 1,333 requests at 2,000/s with the flusher busy all the time on 1.48 of 4 cores. No step waited at the WAL cap, and the checkpointer was busy at most 0.63 of the time, so the flusher saturates first. Parallel appends with ordered commits measured at most about 1.3x locally, since a store's commit is 75-80% of it and serial, and no row inside this table's range with seals needs it, so #200 changed no code on the write path. Past the flusher's saturation, accepted fell below what the lower rate carried, because a flush drained the whole ring buffer into one transaction. The sweep ran before #381, which fixed that by capping a flush's batch (§8.6.3); the "next step up" figures are from before it.

**2KB at 1,000/s against the model (#170).** CPU, seal time and disk agree: ingest took 0.38-0.42 cores on average between seals, which puts `c_e` at about 0.02-0.06ms, the low end of its range, and every disk figure was within 25%. Memory did not: the median outside seals was 61-65% over the estimate and the seal peak 54-57% over. Of the median, `D` was 102MiB against 67 and `N` 224-236MiB against the `43 + 34 × B` = 113MiB of the terms then, about what #171 measured at 4KB, so `N` did not grow with `B` as that line assumed. #205 found the gap to be glibc's fragmentation, set by a window's bytes, and refitted the terms on 1KB, 2KB and 4KB soaks run side by side: the row's estimate is now 364 / 531MiB, against #205's 367MiB median in the second full hour and #204's 342-346MiB median and 462-466MiB peak. The row fits one CPU, but the assumption that ingest keeps the target rate during a seal held only on average: writer stalls during the seals filled the 50MiB ring buffer and refused 0.06-0.09% of requests, which misses the hard budget. The derived ring buffer at 2KB and 1,000/s is the same 50MiB, so #192 alone does not remove those refusals. After #161 (#204) they grew to 0.13-0.78% of requests: the open segment's checkpoints during a seal, which the writer waits on, took up to 10-19s against the ring buffer's 12s. With two-file segments (#204) the writer no longer waits on them: they still took up to about 20s during seals, but no request was refused, and the ring buffer never passed 0.12.

**"Fits" means the host carries the load, not that §8.1 and §8.2 are met.** At 500B and 1KB at 1,000/s, where those budgets stand, the model predicted these misses, and #193's first 1KB soak (standard container, b45abb3, with a staged day for the queries) measured them at 1KB:

| Standing budget | Model at 500B / 1KB, 1,000/s | Over by | Measured at 1KB (#193) |
| --- | --- | --- | --- |
| Seal under 30s p95 for an hour | 2-3 / 5-8 min (1KB measured 2.5-5.5 min since #162) | 5-16 times | 280s and 308s full-hour seals, 9-10 times; #131 and #132 would shorten it |
| Resident memory peak about 256MiB, 295.8MiB during a full-hour 1KB seal (#193; 280.1MiB from #162 to #193) | 380 / 397MiB (1KB seals measured 260-280MiB median since #162; with the 128KiB mmap threshold #362 measured a 222.7MiB median outside seals, full-hour seal peaks of 271.9 and 277.6MiB and a 293.8MiB peak outside seals, between-sample peaks included) | model 48-55% over 256MiB since #362's `k`, 500B included; measured, the 1KB median and the full-hour seals are within budget, the seals by 2.5MiB at the closest (#362, against the 280.1MiB ceiling of the time; 18.2MiB against 295.8MiB), and the peak outside seals 15% over 256MiB late in a 3-hour run | 217.8MiB median in the second full hour, full-hour seal peaks of 256.1 and 272.6MiB; with a staged day of data, seal peaks of 269-324MiB and 311.8MiB outside seals (#186; #401 covers the growth with a day) |
| CPU under 10% of a core steady | 0.17 / 0.19 cores | 1.7-1.9 times | 0.14 cores median (0.44 p95), 1.4 times |
| CPU under 50% of a core during a seal | the whole core (1.0) | 2 times | 0.97 cores median, 1.9 times |
| Disk writes under 5MB/s | 4 / 7MB/s (1KB 8MB/s before the 64MB floor) | 1KB by 1.5 times (1.7 before) | 7.7-9.4MB/s over whole hours (6.7x outside seals, 35x during them), 1.5-1.9 times; with the 64MB checkpoint floor, 5.8-7.5MB/s (4.80x outside seals), 1.2-1.5 times |
| 1h query under 500ms p95 | 0.9s or more | at least 1.8 times | 3.39s over a sealed hour of a day, 6.8 times; 16.5s with the open hour, 33 times |
| 24h query under 2s p95 | 7.6s or more | at least 3.8 times | 70-106s over a day of sealed hours, 35-53 times |

The memory budget for 1KB stays 256MiB, as the user decided. The ceiling during a full-hour seal was 280.1MiB from #162, the worst median measured then; #193 restated it by the same rule as 295.8MiB, the highest median of the two full-hour seal peaks over its seven 16MiB runs (264.4MiB in the standard container, 262.5-295.8MiB on pinned pairs). The user decided to measure the four predicted misses before deciding (2026-12-09); #193 measured all of them over, and #402 covers them. At 2,000/s, where no budget was set before, the budget is the estimate plus 25%, so it is looser than at 1,000/s until the misses above are fixed.

**Query latency by size (#142).** Measured on `logpond-32kb-a` (4 vCPUs, 8GB) with querybench from `logpond-32kb-b`, on data `soakseg` built at 1,000 events/s with random letters and sealed on one thread: 4KB beside ingest at 1,000/s on 2 CPUs and 3GB, 8KB and 32KB with no ingest on 4 CPUs and 6GB (the user's decision; the droplets carry neither at 1,000/s, which §8.6.4 puts at 4 and 16 cores). The 1h cases read one sealed hour (six 10-minute windows at 32KB), and at 4KB also the open hour. The 24h cases read what was built: seven hours at 4KB and 8KB and 100 minutes at 32KB, so their 24-hour figures are estimated per row (§8.6.2's upper bound: × 24/7 and × 14.4), with the measured p95 in brackets. Each figure is the p95 over 20 iterations for 1h (10 for the 4KB open hour's pages, core with histogram, attribute filter and event fetches) and 5 for 24h. querybench times each request to the last byte of its body. Where §8.1's target is met the budget is the target; where it is missed, the budget is the measured or estimated p95 plus 25%, in bold. The user accepted the 8KB and 32KB budgets with #142 and the 4KB budgets with #347. Eight 4KB open-hour cells and seven 4KB 24h cells, which #142 had probably measured during a seal or in a disturbed run, come from #347's rerun: seven hours rebuilt with soakseg, sealed on main at 28bb852 and measured on main at 507497e, with ingest at 1,000/s and no seal running, with Logpond pinned to 2 CPUs and loadgen and querybench on the droplet's other two (`logpond-32kb-b` no longer exists).

| Case | §8.1 target | 4KB, sealed hour, with ingest | 4KB, open hour, with ingest | 8KB, sealed hour | 32KB, sealed hour |
| --- | --- | --- | --- | --- | --- |
| 1h core-column query | 500ms | 3.18s, **3.98s** | 53.9s, **67.3s** | 1.44s, **1.81s** | 3.82s, **4.77s** |
| 1h core with histogram | 500ms | 4.33s, **5.42s** | 69.6s, **87.0s** | 1.57s, **1.96s** | 3.59s, **4.49s** |
| 1h attribute filter | best-effort, 2.5s | 14.2s, **17.7s** | 75.7s, **94.6s** | 5.93s, **7.42s** | 9.84s, **12.3s** |
| 1h attribute equality | best-effort, 2.5s | 2.55s, **3.18s** | 2.95s, **3.69s** | 1.20s | 4.84s, **6.05s** |
| 1h page, API, 100 rows | 500ms | 4.49s, **5.62s** | 3.20s, **4.00s** | 1.42s, **1.77s** | 2.13s, **2.67s** |
| 1h page, API, whole bodies | 500ms | 4.01s, **5.01s** | 3.15s, **3.93s** | 1.52s, **1.90s** | 2.13s, **2.66s** |
| 1h page, Search view | 500ms | 3.30s, **4.13s** | 2.85s, **3.56s** | 1.23s, **1.53s** | 2.50s, **3.13s** |
| 1h count | 100ms | 249ms, **311ms** | 28.5ms | 158ms, **198ms** | 115ms, **143ms** |
| 1h histogram | 500ms | 6.8ms | 1.27s, **1.59s** | 3.5ms | 9.4ms |
| Field suggestion | 100ms | 1.2ms | 7.1ms | 1.1ms | 3.0ms |
| Value suggestion | 100ms | 1.22s, **1.53s** | 1.32s, **1.65s** | 634ms, **792ms** | 948ms, **1.18s** |
| Attribute value suggestion | 100ms | 6.48s, **8.10s** | 4.81s, **6.02s** | 2.01s, **2.52s** | 6.60s, **8.25s** |
| Search-bar parse | 5ms | 1.4ms | 2.3ms | 1.0ms | 6.8ms, **8.4ms** |
| Event fetch by id, 20 of a page's 50 ids | 500ms (D12) | 699ms, **873ms** | 83.4ms | 347ms | 445ms |
| Event fetch by time, 50 events at one timestamp, after their hour sealed | 500ms (D12) | 870ms, **1.09s** (762-938ms over three runs; 870ms with ingest and no seal) | not measured | not measured | not measured |
| Free-text term | none | over 120s (20 of 20 timed out) | not rerun (17 of 20 timed out at 120s in a run in the ingest gap) | 7m39s (3 iterations) | over 15 minutes (3 of 3 timed out) |

| 24h case, estimated | §8.1 target | 4KB, from 7 hours with ingest | 8KB, from 7 hours | 32KB, from 100 minutes |
| --- | --- | --- | --- | --- |
| Core-column query | 2s | 66.5s, **83.2s** (19.4s) | 27.3s, **34.1s** (7.95s) | 72.0s, **90.0s** (5.00s) |
| Core with histogram | 2s | 46.5s, **58.1s** (13.6s) | 37.1s, **46.4s** (10.8s) | 74.2s, **92.8s** (5.16s) |
| Core with histogram, every level | 2s | 44.2s, **55.3s** (12.9s) | 26.0s, **32.5s** (7.59s) | 37.7s, **47.1s** (2.62s) |
| Histogram | 2s | 15.2ms (4.4ms) | 14.1ms (4.1ms) | 147ms (10.2ms) |
| Histogram, every level | 2s | 10.8ms (3.1ms) | 6.8ms (2.0ms) | 121ms (8.4ms) |
| Attribute equality | best-effort, 10s | 118s, **148s** (34.4s) | 25.7s, **32.2s** (7.51s) | 77.2s, **96.5s** (5.36s) |
| Attribute range | best-effort, 10s | 67.6s, **84.6s** (19.7s) | 26.8s, **33.5s** (7.81s) | 47.6s, **59.6s** (3.31s) |
| Attribute string | best-effort, 10s | 77.9s, **97.3s** (22.7s) | 26.3s, **32.9s** (7.68s) | 76.0s, **95.0s** (5.28s) |
| Count with an attribute filter | best-effort, 500ms | 68.6s, **85.8s** (20.0s) | 63.3s, **79.2s** (18.5s) | 66.6s, **83.2s** (4.62s) |

The 4KB, 8KB and 32KB columns are not comparable with each other: 4KB ran beside ingest at 1,000/s on half the CPUs. At 4KB a seal took 22-32 minutes of every hour, and the cases found at the time to have overlapped one were rerun outside the seals; the event fetch by id took 573-713ms over three runs, 699ms in the run with no seal. #347 reran the 4KB cells #142 could not place outside a seal: the open hour's attribute filter from 36 to 48 minutes into the hour and its other cases from 40 to 43, and the 24h cases in the first hour of ingest, which had no live hour before it to seal. Four cases with clean #142 figures, rerun beside them, were within 25% of #142: the 24h core-column query (17.8s against 19.4s), the 24h attribute equality (33.5s against 34.4s), the open hour's core-column query (61.2s against 53.9s) and the sealed hour's (3.56s, the median of three runs of 3.15-4.11s, against 3.18s: +12%, as the user decided), so the other 4KB cells stand beside the reruns. The open hour's figures grow with how full the hour is: run about 15 minutes earlier in the hour, its attribute filter took 40.1s and its histogram 840ms. The 24h attribute cases match no rows on the prebuilt soakseg hours, so they time a full scan. The open hour's searches are slow because they scan the open segment, not because of a seal: core and attribute took as long with the hour before already sealed. Heavy open-hour searches also slowed ingest: loadgen got 2,519 `429`s over the 4KB run, all while they ran, and its p99 over each of its three runs was 103ms, 64.8ms and 57.7ms. In #347's three hours it got 2,652, all while the open hour's attribute filter and core-column query ran in the last 24 minutes, and its p99 over the run was 36.2ms. The event fetch by id reads every row group of a sealed file (§13.32); it fetched 20 of a page's 50 ids, one at a time. A page is about the same time with whole bodies as at the default body limit (6.6MB against 851KB at 32KB): the time goes to picking and reading the rows, not to shipping them. The Search view's page is 154-158KB at every size.

**Query latency at 1KB and 2KB (#193).** Measured with querybench from `logpond-loadgen-a` beside ingest at 1,000/s, outside seals, in the standard container on b45abb3 (p95; at 1KB 20 iterations for the 1h cases on sealed hours, 5 with the open hour, and single 24h requests repeated 3-5 times; at 2KB 10 and 5). 1KB is a staged day, 21 hours built with `soakseg` and sealed by the running Logpond plus the soak's own hours; 2KB is 2.6 hours of the soak.

| Case | §8.1 target | 1KB, a sealed hour of a day | 1KB, ending now (the open hour) | 2KB, ending now |
| --- | --- | --- | --- | --- |
| 1h core-column query | 500ms | 3.39s | 16.5s | 20.5s |
| 1h core with histogram | 500ms | 2.53s | 14.5s | 24.5s |
| 1h count | 100ms | 266ms | 8ms | 65ms |
| 1h histogram | 500ms | 4.5ms | 212ms | 204ms |
| 1h page, API | best-effort | 4.18s | 1.16s | 3.49s |
| Event fetch by id | 500ms | 134ms | 9ms | 80ms |
| 24h core-column query | 2s | 70-106s over the day | 84-90s | 33.7s over 2.6 hours |
| 24h core with histogram | 2s | 84-99s over the day | 59-67s | 34.0s over 2.6 hours |
| 24h histogram | 2s | 6-9ms | 110-281ms | 69ms |

These are records, not budgets; the 1KB misses are §8.1's standing budgets (above). At 4KB on one CPU, 8KB on two and 1KB at 5,000/s on two, the same 1h searches over the open hour made ingest refuse requests, and at 8KB 9 of 10 ran out of memory on the open segment, so querybench was stopped (`docs/internals/notes/193-soak-grid.md`).

## 9. Architecture overview

Single Go binary with three subsystems: ingest server, query/UI server, lifecycle manager. They share the catalog and an in-process job queue.

The archive subsystem is pluggable behind an `ArchiveBackend` interface (`S3Backend`, `ScriptBackend`).

On-disk artifacts:

- `/data/segments/active/{id}.duckdb` and `{id}.duckdb.b`, with their WALs
- `/data/segments/sealed/{id}.parquet` and late Parquets `segment-{id}-late-{n}.parquet`
- `/data/rehydrated/{id}.parquet`
- `/data/catalog.db`
- `/data/import/`
- `/data/orphans/`
- `/data/script-work/`

## 10. Data model

### 10.1 Log event row

See §7.2.

### 10.2 Catalog schema (SQLite)

```sql
CREATE TABLE segments (
  id              TEXT PRIMARY KEY,
  state           TEXT NOT NULL,           -- active|sealed|archived|rehydrated|lost
  time_start      TIMESTAMP NOT NULL,
  time_end        TIMESTAMP NOT NULL,
  row_count       INTEGER NOT NULL,
  size_bytes      INTEGER NOT NULL,
  size_compressed INTEGER,
  local_path      TEXT,
  s3_url          TEXT,
  archive_ref     TEXT,
  manifest_sha256 TEXT,
  parquet_sha256  TEXT,
  source_names    TEXT,                    -- JSON array
  created_at      TIMESTAMP NOT NULL,
  sealed_at       TIMESTAMP,
  archived_at     TIMESTAMP,
  rehydrated_at   TIMESTAMP,
  evict_after     TIMESTAMP,
  window_start    TIMESTAMP,               -- migration 9 (#231)
  window_end      TIMESTAMP
);

CREATE INDEX idx_segments_time ON segments(time_start, time_end);
CREATE INDEX idx_segments_state ON segments(state);
-- migration 2: the rehydrate banner's archived-only range check
-- (state = 'archived' AND time_end >= <from>) seeks this index
CREATE INDEX idx_segments_state_time_end ON segments(state, time_end);

CREATE TABLE saved_queries (
  id         TEXT PRIMARY KEY,
  name       TEXT NOT NULL UNIQUE,
  query_json TEXT NOT NULL,
  created_at TIMESTAMP NOT NULL
);

CREATE TABLE jobs (
  id            TEXT PRIMARY KEY,
  type          TEXT NOT NULL,             -- archive|rehydrate|verify
  state         TEXT NOT NULL,             -- pending|running|completed|failed
  payload_json  TEXT NOT NULL,
  progress_json TEXT,
  script_stdout TEXT,
  script_stderr TEXT,
  started_at    TIMESTAMP,
  finished_at   TIMESTAMP,
  error_json    TEXT
);

CREATE INDEX idx_jobs_state ON jobs(state);

CREATE TABLE custom_facets (
  name              TEXT PRIMARY KEY,
  field             TEXT NOT NULL,
  display_label     TEXT,
  cardinality_cap   INTEGER,
  value_type        TEXT NOT NULL DEFAULT 'string',
  created_at        TIMESTAMP NOT NULL,
  updated_at        TIMESTAMP NOT NULL,
  source            TEXT NOT NULL          -- 'ui' or 'config'
);

-- migration 3: saved facet sets (§7.4.4)
CREATE TABLE facet_sets (
  id          TEXT PRIMARY KEY,
  name        TEXT NOT NULL UNIQUE,
  facets_json TEXT NOT NULL,               -- JSON array of {"name","expanded"}, in sidebar order
  created_at  TIMESTAMP NOT NULL,
  updated_at  TIMESTAMP NOT NULL
);

-- migration 4 (#80): an optional alert per saved query (§7.13)
CREATE TABLE saved_query_alerts (
  saved_query_id      TEXT PRIMARY KEY REFERENCES saved_queries(id) ON DELETE CASCADE,
  enabled             INTEGER NOT NULL DEFAULT 1,
  comparator          TEXT NOT NULL,         -- above|below
  threshold           INTEGER NOT NULL,
  time_window         TEXT NOT NULL,         -- duration, e.g. 5m
  delivery            TEXT NOT NULL,         -- webhook|script
  target              TEXT NOT NULL,         -- URL or script path
  state               TEXT NOT NULL DEFAULT 'ok',   -- ok|triggered
  notified_state      TEXT NOT NULL DEFAULT 'ok',   -- last state delivered
  triggered_at        TIMESTAMP,
  last_checked_at     TIMESTAMP,
  last_count          INTEGER,
  last_count_exact    INTEGER,
  last_error          TEXT,
  last_notified_at    TIMESTAMP,
  last_delivery_error TEXT,
  created_at          TIMESTAMP NOT NULL,
  updated_at          TIMESTAMP NOT NULL
);
```

#157 (§7.14, §7.15) adds migration 7 (6 is #154's promoted attributes): `users`, `sessions` (keyed by a hash of the session id), `api_tokens` (keyed by id, with a unique hash of the token), `auth_secrets` (the generated session signing key) and `audit_events`, with indexes on `audit_events(at)`, `(actor_user_id, at)`, `(action, at)` and `(outcome, at)`. `saved_queries`, `saved_query_alerts` and `facet_sets` gain a nullable `created_by` user id with no foreign key, so a creator who was deleted reads as "deleted user" and a `NULL` as made before sign-in. The full statements are in `internal/catalog/auth.go`.

#158 (§7.8) adds migration 13: `retention_settings(field TEXT PRIMARY KEY CHECK (field IN ('max_age','max_size','archive_before_delete')), value TEXT, updated_at TIMESTAMP NOT NULL, updated_by TEXT NOT NULL DEFAULT '')`. A row with a NULL `value` records who last removed the field's value.

#143 (§7.2) adds migration 15: nullable `schema_version`, `bodies_size`, `bodies_sha256` and `bodies_window_bytes` on `segments`. `schema_version` is the row schema version of the segment's Parquet, NULL meaning 1; an import or a rehydrate of a version 2 segment stores 2. The three `bodies_` columns are reserved for a segment that stores events outside its Parquet and are NULL. A Logpond from before migration 15 opens the catalog and ignores the columns.

#394 adds migration 16: `startup_checks(name TEXT PRIMARY KEY, done_at TIMESTAMP NOT NULL)`, one row for each one-time startup check that has run, by name, so a later check needs no migration. Its first row is `body_split_free_text` (§7.3.4). #321's check keeps its own table. A Logpond from before migration 16 ignores the table.

#159 (§7.1) adds migration 14: `source_extract_versions(source TEXT NOT NULL, revision INTEGER NOT NULL, fields_json TEXT NOT NULL, action TEXT NOT NULL, restored_from INTEGER, created_at TIMESTAMP NOT NULL, created_by TEXT, PRIMARY KEY (source, revision))`. `fields_json` is the whole set of UI rules at that version as JSON, `{"<field>": [paths]}`, holding only the fields with a UI rule. The newest row of a source is its current rules; the 10 newest are shown, and one more is kept so the oldest shown one can say what it changed. Rows of a source that leaves the config are kept.

#160 (§7.1.5) adds migration 12: `ingest_tokens(id TEXT PRIMARY KEY, source TEXT NOT NULL, label TEXT NOT NULL, token_hash TEXT NOT NULL UNIQUE, prefix TEXT NOT NULL, created_at TIMESTAMP NOT NULL, created_by TEXT, last_used_at TIMESTAMP, revoked_at TIMESTAMP, revoked_by TEXT)` with a unique index on `(source, label) WHERE revoked_at IS NULL`; `ingest_source_settings(source TEXT PRIMARY KEY, require_token INTEGER NOT NULL DEFAULT 0, updated_at TIMESTAMP NOT NULL, updated_by TEXT)`; and `ingest_token_usage(source, fingerprint, last_used_at, PRIMARY KEY (source, fingerprint))` for config and env tokens, whose secrets are never stored. Rows of sources not in the config are kept. A Logpond from before migration 12 ignores the tables. The statements are in `internal/catalog/ingest_tokens.go`.

#130 (§7.12.5) adds migration 10: `segment_counts(segment_id TEXT PRIMARY KEY REFERENCES segments(id) ON DELETE CASCADE, parquet_sha256 TEXT NOT NULL, row_count INTEGER NOT NULL, counts BLOB NOT NULL, created_at TIMESTAMP NOT NULL)`, one row per sealed segment with its events counted per minute and level. The blob is a versioned varint encoding (`internal/catalog/segment_counts.go`). A row is used only while `parquet_sha256` and `row_count` match the segment's, and startup removes rows that no longer match or whose segment is `lost`. A Logpond from before migration 10 opens the catalog and ignores the table; deleting a segment there still removes its row.

`segments.time_start` and `time_end` are the window while a segment is active, and its events' earliest and latest times once it is sealed. Searches select an active segment by its window widened to the late events stored in it, which Logpond tracks in memory rather than in the catalog (#210).

#231 adds migration 9: `window_start` and `window_end`, the window the segment's ID names (a late ID `{id}-late-{n}` names its window's), set when the row is created and never changed by a seal. Retention, archive keys, `older_than` archives and the segment lists use them; search keeps using `time_start` and `time_end`. Rows from before the migration are filled at startup from the ID and the current `segment_window` (rows whose ID names no window take their time bounds); until then, or on a full disk, a row reads its time bounds as its window. An imported segment takes its manifest's window, else its ID's, else its time bounds.

### 10.3 Manifest format

```json
{
  "manifest_version": 1,
  "schema_version": 1,
  "segment_id": "202605121400",
  "time_start": "2026-05-12T14:00:00.012Z",
  "time_end": "2026-05-12T14:59:59.981Z",
  "row_count": 3600000,
  "size_bytes": 1843200000,
  "size_compressed": 184320000,
  "compression": "zstd",
  "compression_level": 1,
  "source_names": ["default", "nginx"],
  "parquet_filename": "segment-202605121400.parquet",
  "parquet_sha256": "...",
  "persistent": false,
  "window_start": "2026-05-12T14:00:00Z",
  "window_end": "2026-05-12T15:00:00Z"
}
```

`time_start` and `time_end` are the earliest and latest event in the Parquet (`logpond read` and import select by them). `compression_level` is read from the Parquet's footer when the manifest is written (#162): 1 for files sealed since #162, 3 for older ones, which have no level in their footer. `window_start` and `window_end` (#231) are optional and absent from manifests written before them.

`schema_version` is the row schema version of the Parquet (§7.2), 1 or 2; a manifest without it is version 1. A version 2 Parquet's manifest has `manifest_version` 2 (#143), which a Logpond from before #143 refuses with `unsupported manifest_version 2`, since it cannot read the file. Import, rehydrate and `logpond read` accept manifest versions 1 and 2, and refuse any other `manifest_version` or `schema_version`, and `schema_version` 2 in a version 1 manifest. The optional fields `bodies_filename`, `bodies_sha256`, `bodies_size` and `bodies_window_bytes` are reserved for a segment that stores events outside its Parquet; a manifest that has them is refused. Import also refuses a manifest whose `schema_version` is not the one the Parquet's columns tell (`rest` and no `raw` is version 2), read from the file's footer; a file whose footer cannot be read is not checked. Since #394 every seal writes a version 2 Parquet, so the manifest of a segment sealed since has `manifest_version` 2, and the script backend's `LOGPOND_MANIFEST_VERSION` is the manifest's own (§7.9.3). An imported segment is never archived. An archive takes the schema version for its manifest from the Parquet's columns, so a version 2 Parquet is archived with `manifest_version` 2 whatever its catalog row says; when the footer's schema cannot be read it takes the row's and logs a warning. Recovery records the version from the columns too, both when it registers a sealed Parquet that has no row and when it marks an active row sealed from a Parquet on disk, and logs a warning when it cannot read it.

## 11. Frontend stack

Logpond's web UI is built on a deliberately minimal stack: **server-rendered HTML with HTMX for server interactions, Alpine.js for small bits of client state, and a small custom stylesheet in the Tide look shared by the other Dokku projects for visuals.** No JavaScript build step, no SPA framework, no bundler.

### 11.1 Why this stack

The PRD constraints — under-256MB memory budget, single-container deployment, single-Dockerfile-push Dokku flow — make a Node-based build pipeline a poor fit. The intended user is also unlikely to want to debug a webpack config to make a small change. The chosen stack composes from three small libraries delivered as plain `<script>`/`<link>` tags, served from the Go binary's embedded static assets.

> **⚖ Trade-off.** Choosing no SPA framework and no build step means more imperative code in vanilla JS and Alpine for complex components (the Advanced filter-tree editor being the worst case) than would be needed in React/Svelte. We accept this in exchange for deployment simplicity (single Dockerfile push, no Node in CI), smaller asset payload, and a smaller cognitive footprint for contributors. §11.6 documents the escape hatch if a single component proves intractable.

The total client-side dependency footprint is approximately:

| Asset                                   | Size (gzipped) |
| --------------------------------------- | -------------- |
| HTMX core                               | ~14KB          |
| HTMX WebSocket extension                | ~2KB           |
| Alpine.js                               | ~15KB          |
| Logpond custom CSS (Tide tokens + rules) | ~9KB           |
| Logpond custom JS                       | ~4–6KB         |
| Lucide icons (used subset, inlined SVG) | ~3KB           |
| **Total**                               | **~55KB**      |

This meets the approximately-60KB target (the budget is not contractual). The measured total, and the test that enforces it, are in `docs/internals/ui-layout.md`. The IBM Plex Mono web fonts (§12.2, about 44KB for three weights, already compressed) are not part of this total: the page does not link them, the browser fetches a weight the first time a page uses it, and they are cached for a year.

### 11.2 What each library does

**HTMX** handles all server interactions that aren't WebSocket-driven. The pattern is: an HTML element has `hx-post`, `hx-get`, or similar attributes; HTMX intercepts the appropriate event (click, keyup, form submit), makes the HTTP request, and swaps the response HTML into a designated target element. The server returns HTML fragments, not JSON, for these endpoints.

Fragment-returning endpoints live under the `/ui/` URL prefix to make the distinction explicit. They are not part of the public API contract and may change between minor versions; programmatic clients use the JSON `/api/*` endpoints (§13). The specific bindings:

- **Search bar autocomplete.** `hx-post="/ui/search-suggest" hx-trigger="keyup changed delay:50ms" hx-target="#suggestions"`. The server returns a small `<ul>` of suggestion `<li>` elements, replacing the previous list.
- **Live result count.** `hx-post="/ui/query/count" hx-trigger="keyup changed delay:300ms" hx-target="#count-indicator"`. The server returns `<span>≈ 1,243 events</span>`.
- **Result list.** The Search form submits with `hx-post="/ui/query"` to load the results as HTML. "Load more" appends via `hx-swap="beforeend"`.
- **Facet sidebar checkbox toggles.** Each checkbox is wired (via Alpine) to rewrite the search bar's value and trigger a re-search through the same `/ui/query` endpoint.
- **Admin view actions.** Archive, evict, import use `hx-post="/ui/archive"`, `hx-delete="/ui/rehydrated/:id"`, `hx-post="/ui/import"` respectively, with the response replacing the row or the surrounding table.

The query endpoints in §13.4 of the API spec serve JSON to programmatic clients; the `/ui/` versions wrap the same logic and render the response via Go templates.

**HTMX's WebSocket extension** drives the Live tail view. The element has `hx-ext="ws" ws-connect="/ui/query/stream"`, the UI twin of `/api/query/stream` that renders HTML instead of JSON. Incoming messages are out-of-band fragments: each event is a search result row (§14.2) that HTMX prepends to the list, which keeps the newest 500, and each status frame replaces the counts and the sampling or paused notice. The subscription, pause, resume and stop frames (JSON, per §13.7) are sent from Alpine through the extension's socket; the subscription and a pause are re-sent on reconnect (#142).

**Alpine.js** handles client-side state that doesn't need a server round-trip:

- **Theme toggle.** A `x-data="{theme: localStorage.getItem('logpond.theme') || 'auto'}"` wraps the top bar; the toggle button switches between `auto`/`light`/`dark` and writes the chosen value into `localStorage`. For `light` and `dark`, the value is also written to `<html data-theme="...">`. For `auto`, the `data-theme` attribute is *removed* so the `prefers-color-scheme` media query takes effect.
- **Time-zone toggle.** Same pattern with `localStorage.getItem('logpond.tz')` driving timestamp re-rendering.
- **Facet sidebar local state.** Which sections are expanded/collapsed, which values are checked. The checked state mirrors what's in the search bar; clicking a checkbox composes the new search-bar string and triggers HTMX to re-run the query.
- **Search bar suggestion navigation.** Keyboard handling for Up/Down/Tab/Enter/Esc within the suggestion dropdown.
- **Live tail controls.** Pause auto-scroll, clear results, stop tail — local state with simple event handlers.
- **The Advanced filter-tree editor.** Adding/removing groups and leaves. The tree is rendered server-side initially; subsequent mutations are Alpine-driven, with the resulting tree serialized into a hidden form field on submit.

Alpine's reactivity model handles all of these without a separate state-management library. Each component is a small `x-data` block scoped to its parent element.

**The custom stylesheet** defines every design token itself (CSS custom properties for colors, type, spacing, radii and shadows, in `00-base.css`) and the component rules that use them. The tokens and components are ported from Tide, the Bootstrap 5.3 theme of the other Dokku projects (`web/static/theme.css` in `dokku/social-notifications`), without loading Bootstrap. Logpond used Open Props for its tokens until #115 replaced them with Tide's. See §12 for full visual style details.

**IBM Plex Mono** (the Latin subset of `@fontsource/ibm-plex-mono`, Regular, Medium and SemiBold, under the SIL Open Font License) is vendored and served from `/static/vendor/` like the scripts, so the page makes no third-party font request.

### 11.3 Asset delivery

All client-side assets are embedded in the Go binary using `embed.FS` and served from `/static/`. The Go server sets long `Cache-Control` headers (one year with content-hashed filenames) so browser caching is effective. Pre-compressed `.gz` and `.br` variants are stored alongside originals for serving with `Content-Encoding`.

No CDN dependency. All assets ship inside the container.

### 11.4 Browser support

Modern evergreen browsers only: latest two major versions of Chrome, Firefox, Safari, and Edge. Edge cases (older mobile Safari, IE) are out of scope; the UI degrades gracefully (HTML still renders without JS, but interactivity is lost) but is not tested.

### 11.5 No-JavaScript fallback

The Search view's core functionality (issue a query, see results) works without JavaScript via a traditional form POST to `/ui/query` + full-page response. Autocomplete, live count, the facet sidebar's reactivity, and Live tail require JavaScript and are noted as such in the UI when JS is disabled. This is not a primary supported configuration; it's a graceful-degradation property of the chosen stack.

### 11.6 Escape hatch

If a future component proves intractable with HTMX + Alpine (the Advanced filter-tree editor is the most likely candidate), the team may introduce **Preact** (3KB) with **htm** template literals for that component specifically. Preact mounts to a single DOM element, so it can coexist with the rest of the HTMX-driven UI without restructuring anything else. This is an explicitly-allowed v1 path, not a future-only consideration.

## 12. Visual style

### 12.1 Aesthetic target

Logpond's UI is a developer tool, not a consumer app or a marketing site. The target is **information-dense, calm, and quick to scan**. Its look is **Tide**, the theme the other Dokku projects share: warm paper surfaces, a dark navy masthead, soft 6-10px corners, a faint card shadow and a coral accent used sparingly. Visual references for layout and density:

- **Datadog Log Explorer** for the layout and search-pattern conventions.
- **Linear** for spacing, type hierarchy, and dark-mode palette discipline.
- **Grafana Loki Explore** for layout reference, though Logpond should be visually quieter (less chrome).
- **GitHub's diff and search views** for table density and monospace usage.

What Logpond explicitly is *not*: card-grid marketing layouts, Material-style heavy elevation, animated illustrations, or generous whitespace that wastes vertical screen real estate.

### 12.2 Type

**Sans-serif (primary).** The system font stack: `system-ui, -apple-system, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif` (`--font-sans`). No web font is downloaded for it, so it matches the operator's OS and renders fast. Buttons and tabs use weight 550, headings 600, the brand 650.

**Monospace: IBM Plex Mono.** `"IBM Plex Mono", ui-monospace, "SF Mono", "Cascadia Mono", "Roboto Mono", Consolas, monospace` (`--font-mono`). Used for: log rows (timestamps and messages, in the result list and the live tail), the `raw` field, attribute keys and values in expanded rows, the search bar input itself (so users see exactly which characters are present), facet counts, histogram labels, and any code-like UI element. Plex Mono is the one web font Logpond loads (this revises the earlier no-web-fonts rule, #115). It is self-hosted (§11.2): the Latin subset in three weights (400, 500, 600), declared with `unicode-range` so other scripts fall back to the system mono, and `font-display: swap` so text never waits for it.

**Sizes.** Most of the UI is at 13–14px, not 16px. Logpond defines its own semantic font-size variables in the custom stylesheet:

| Variable                | Value     | Used for                                             |
| ----------------------- | --------- | ---------------------------------------------------- |
| `--logpond-text-xs`     | `0.75rem` (12px) | Timestamps in collapsed rows; metadata          |
| `--logpond-text-sm`     | `0.8125rem` (13px) | Result row text; facet sidebar values         |
| `--logpond-text-base`   | `0.875rem` (14px) | Body text; search bar input                    |
| `--logpond-text-md`     | `1rem` (16px) | Section headers                                    |

**Captions.** Field labels, facet names, legends and table headers are small uppercase captions: 11px, weight 600, `0.05em` letter spacing, in the muted text color.

**Line heights.** `1.4` for body, `1.25` for collapsed rows where vertical density matters.

### 12.3 Color

Every color is a semantic token in `00-base.css`, written once as `light-dark(<light>, <dark>)`. Feature CSS uses only these tokens, never raw colors. The values are Tide's, except where Logpond needed a darker shade to pass WCAG AA (§12.9).

**Surfaces and text:**

| Token              | Light     | Dark      | Role |
| ------------------ | --------- | --------- | ---- |
| `--bg-page`        | `#f7f5f2` | `#0f1114` | Page background (Tide's warm paper / night) |
| `--bg-surface`     | `#ffffff` | `#16181d` | Cards, popovers, menus, dialogs |
| `--bg-panel`       | `#f0ede8` | `#1c1f25` | Expanded row detail, nested panels, hover fill |
| `--bg-field`       | `#f7f5f2` | `#0f1114` | Inputs and selects |
| `--bg-row-hover`   | `#faf8f5` | `#1c1f25` | Hovered result, tail, facet and table rows |
| `--border-subtle`  | `#e7e2da` | `#262a31` | Card and row borders |
| `--border-strong`  | `#d8d2c7` | `#343943` | Button borders, the search bar |
| `--text-body`      | `#1e1b17` | `#e9ebee` | Body text |
| `--text-muted`     | `#6b6459` | `#9aa1ad` | Muted text, captions, table headers |

Tide uses a fainter `#a89f90` for labels and table headers; it fails AA (2.6:1 on white), so Logpond uses the muted `#6b6459` for them instead.

**Masthead.** The top bar is Tide's dark masthead in both themes (`--masthead`: `#22303e` light, `#1f2124` dark), with white text at 78% (`--masthead-ink`) and white for the brand, the active tab and pressed controls.

**Theme switching.** Light is the default; dark is applied via either user system preference or explicit override. The root's `color-scheme` picks which side of each `light-dark()` token applies:

```css
:root { color-scheme: light dark; /* follows the system: Auto */ }
:root[data-theme="light"] { color-scheme: light; }
:root[data-theme="dark"] { color-scheme: dark; }
```

The Auto mode is the *absence* of `data-theme` on `<html>`; the JS toggle adds or removes the attribute. This means CSS-only auto-mode (no JS) works correctly with system preferences, and the JS only handles the manual overrides. Native controls (scrollbars, selects, date pickers) follow the same scheme.

**Accent: coral by day, blue by night.** Tide's coral `#ec6350` cools to blue `#6ca4f8` in dark mode. The accent is used sparingly: the primary button, the focus ring, the active tab's underline, checkboxes and radios, the top glow and the histogram bars. Everything else, including the Local | UTC control and selected facets, stays neutral. Coral `#ec6350` itself is too light for text or for a white label on top of it, so light mode uses three shades:

| Token           | Light     | Dark      | Used for |
| --------------- | --------- | --------- | -------- |
| `--accent`      | `#ec6350` | `#6ca4f8` | Decorative marks only: the active tab underline, the top glow, histogram bars, highlighted outlines |
| `--accent-fill` | `#c8432f` | `#6ca4f8` | The primary button's fill, checkboxes and radios, and the focus ring's 1px edge |
| `--accent-on`   | `#ffffff` | `#0f1114` | Text on `--accent-fill` (4.9:1 light, 7.5:1 dark) |
| `--link`        | `#b23b28` | `#8fbcff` | Link text |
| `--accent-soft` | `#fceae7` | `#16233a` | The focus ring's halo, hover glow, highlighted rows and banners |

**Log level badges.** Tinted, rounded badges, Tide-style, with text darkened until it passes AA on its tint. The level name is always the badge's text, so color is never the only signal.

| Level | Light text on tint                       | Dark text on tint                          |
| ----- | ---------------------------------------- | ------------------------------------------ |
| debug | `#6b6459` on `#f0ede8`                   | `#9aa1ad` on `#1c1f25`                     |
| info  | `#245a9e` on `rgba(36,90,158,.10)`       | `#8fbcff` on `rgba(108,164,248,.14)`       |
| warn  | `#7a540f` on `rgba(153,106,19,.14)`      | `#e2b860` on `rgba(214,165,74,.16)`        |
| error | `#a3332d` on `rgba(196,64,58,.12)`       | `#f0938d` on `rgba(232,117,110,.16)`       |

The result list and the live tail follow the page theme; there is no always-dark log pane.

**Status indicators.** ● green (reachable), ● yellow (degraded), ● red (failing), from Tide's ok, warn and danger tokens. Used for archive backend status, live tail connection state, and similar one-dot indicators, and as the base of the Admin state badges.

| State    | Mark (`--status-*`)       | Text (`--text-ok/warn/danger`) |
| -------- | ------------------------- | ------------------------------ |
| Healthy  | `#188554` / `#3fb37f`     | `#146c45` / `#3fb37f`          |
| Degraded | `#996a13` / `#d6a54a`     | `#7a540f` / `#e2b860`          |
| Failing  | `#c4403a` / `#e8756e`     | `#a3332d` / `#f0938d`          |

(light / dark). Words in a status color use the `--text-*` shade, which passes AA on every surface; dots, borders and bars use `--status-*`.

**Never color alone.** Every error or warning indicator pairs the color with text, an icon, or a shape.

### 12.4 Spacing and layout

**Base unit: 4px.** Logpond's spacing tokens, `--size-px-*` in `00-base.css` (the names come from Open Props, which Logpond used before #115), are pixel-exact rather than rem-based, because density-tuned UIs benefit from spacing that doesn't shift when users change their browser font size. The tokens:

| Token        | Value | Common uses                                     |
| ------------ | ----- | ----------------------------------------------- |
| `--size-px-1` | 4px  | Tightest gaps (chip padding, badge margins)     |
| `--size-px-2` | 8px  | Adjacent elements within a row, filter gaps     |
| `--size-px-3` | 16px | Between major sections; sidebar/results gap     |
| `--size-px-4` | 20px | (occasionally) larger panel gaps                |
| `--size-px-5` | 24px | Page edge padding on wide layouts               |

> **⚖ Trade-off.** Pixel-exact spacing (`--size-px-*`) gives predictable density but ignores user browser-zoom for spacing. Font sizes remain in rem so text *does* scale with user zoom, which is the more important accessibility property. The layout density stays constant; only the text inside it grows.

**Common gaps:**

| Context                          | Gap                            |
| -------------------------------- | ------------------------------ |
| Adjacent elements within a row   | 8px (`--size-px-2`)            |
| Within a facet sidebar item      | 8px                            |
| Between filter inputs in a group | 8px                            |
| Between major sections           | 16px (`--size-px-3`)           |
| Page edge padding                | 16–24px (`--size-px-3`/`--size-px-5`)|

**Row heights:**

| Element                       | Height                         |
| ----------------------------- | ------------------------------ |
| Collapsed result row          | 28px                           |
| Facet sidebar item            | 26px                           |
| Form control (input, button)  | 32px                           |
| Search bar                    | 40px (larger interaction target)|
| Admin segment table row       | 36px (more room for actions)   |

**Layout primitives.** Flexbox for horizontal arrangements; CSS Grid for the Search view's layout (sidebar | results). No grid framework — the layouts are simple enough that a handful of grid declarations cover everything.

**Cards.** The facet sidebar, the result list, the live tail's event list and each Admin section are Tide cards: `--bg-surface`, a 1px `--border-subtle` border, the card radius and the faint card shadow, 14px apart. Rows inside a card run edge to edge.

**Phone width.** At 640px wide and below, every view fits the screen with no horizontal page scroll. The top bar wraps. In the Search view the facet sidebar moves above the results and folds behind a **Facets** disclosure button (`aria-expanded`, `aria-controls="facets"`), shown only at that width; result and live tail rows keep the time, level and service on one line, drop the host (it stays in the row's detail) and put the message on its own line, clamped to two lines. Admin tables that are still too wide scroll inside their own box. Wider screens keep the desktop layout unchanged.

### 12.5 Borders, shadows, radii

**Borders first, faint shadows.** Rows and sections inside a card are separated by 1px borders (`--border-subtle`, `--border-strong`). Shadows stay faint:

| Token            | Value | Used for |
| ---------------- | ----- | -------- |
| `--shadow-card`  | `0 1px 2px rgba(40,30,20,.06), 0 0 0 1px rgba(40,30,20,.03)` (dark: `rgba(0,0,0,.4)` and `rgba(255,255,255,.04)`) | Cards and the masthead |
| `--shadow-pop`   | `0 12px 32px rgba(0,0,0,.14)` (dark `.5`) | Popovers, menus, the suggestion list, the histogram tooltip |
| `--shadow-modal` | `0 20px 60px rgba(0,0,0,.28)` | Modal dialogs and the view-in-context drawer |

**Top glow.** The page background carries Tide's "swell": a radial `--accent-soft` glow from the top edge (`radial-gradient(150% 62% at 50% 0%, var(--accent-soft) 0%, transparent 56%)`, fixed to the viewport).

**Radii.** Tide's soft corners:

| Variable                  | Value | Used for                          |
| ------------------------- | ----- | --------------------------------- |
| `--logpond-radius-control`| 6px   | Buttons, inputs, badges, menu items |
| `--logpond-radius-card`   | 8px   | Cards, popovers, menus, panels    |
| `--logpond-radius-modal`  | 10px  | Modal dialogs                     |

Filter-tree condition pills (#38) are the one fully rounded shape, since they read as tokens in a query.

### 12.6 Iconography

Icons are from **Lucide**, inlined as SVG (no icon font, no separate file requests). Approximately 15–20 distinct icons across the whole UI, totaling ~3KB gzipped.

Where icons appear:

| Location                       | Icon                          |
| ------------------------------ | ----------------------------- |
| Theme toggle                   | sun / moon / monitor (auto)   |
| Search bar left edge           | search (magnifier)            |
| Search bar right edge (clear)  | x                             |
| Result row expand/collapse     | chevron-right / chevron-down  |
| Sidebar section expand/collapse| chevron-down / chevron-right  |
| Admin: archive action          | upload-cloud                  |
| Admin: rehydrate action        | download-cloud                |
| Admin: evict action            | trash-2                       |
| Admin: edit action             | pencil                        |
| Admin: add facet               | plus                          |
| Live tail: start               | play (filled)                 |
| Live tail: pause               | pause                         |
| Live tail: stop                | square                        |
| Status dots (●)                | unicode bullet (not SVG)      |

Icons render at 16px next to 13–14px text. Don't add icons for their own sake; if a button label is clear, no icon is needed.

### 12.7 Forms

**Inputs.** `--bg-field` fill, thin 1px border (`--border-subtle`), 6px radius, no shadow. On focus the border turns `--accent-fill` and the focus ring (§12.9) appears. The search bar draws the ring around the whole bar, icon and Clear button included.

**Buttons.** Three types only:

- **Primary**: the one filled button per screen or dialog, for its main action ("Search", "Start tail", "Run now", and Save, Apply, Add or Upload in a dialog). `--accent-fill` with `--accent-on` text and Tide's grain finish (a 135° light-to-dark tint and fine noise blended into the fill), with a soft drop shadow. It presses to 96% on click and glows on hover (a 3px `--accent-soft` ring). Every other action is a secondary button.
- **Secondary** (`--bg-surface` fill, 1px `--border-strong` border, body text): all non-primary actions. The default button. It fills with `--bg-panel` and glows on hover, and nudges down 1px on click.
- **Destructive** (secondary fill, `--status-failing` border, `--text-danger` text): delete, stop, evict.

**Busy.** While htmx has a request in flight for a button (or the search form for its Search button), a light shimmer sweeps across the button. The label stays readable.

**Checkboxes and radios.** Browser-native via `accent-color: var(--accent-fill);`. Don't reinvent.

**Segmented control.** Local | UTC is a segmented control on the masthead: two joined buttons with `aria-pressed`, the pressed side filled with a light white tint (`--masthead-on`), not the accent.

**Dropdowns.** Native `<select>` for simple choices (time-range presets). Custom popovers for autocomplete, menus and small forms (Save query, the Display panel, Customize facets, the filter-tree editor), all on Tide surfaces: `--bg-surface`, `--border-subtle`, the card radius and `--shadow-pop`.

### 12.8 Motion

Developer tools that animate transitions feel slow. Logpond defaults to **no motion**, with these exceptions:

| Animation                          | Duration / Easing      |
| ---------------------------------- | ---------------------- |
| Sidebar section expand/collapse    | 150ms ease-out         |
| Autocomplete dropdown fade-in      | 80ms linear            |
| Live tail new-row highlight (briefly highlighted then fade) | 1000ms ease-out |
| Button hover glow and fill         | 160ms ease             |
| Button press                       | 80ms ease              |
| Busy shimmer                       | 1s linear, repeating   |

The theme switch is **instant** — no transition. Half-faded color shifts look broken; immediate switching feels deliberate.

All motion respects `@media (prefers-reduced-motion: reduce)` — animations become instant.

### 12.9 Accessibility

These are not optional, even in v1:

- **Keyboard navigation everywhere.** Tab order matches visual order. Search-bar autocomplete is fully keyboard-navigable (Up/Down/Enter/Tab/Esc/Ctrl-Space).
- **Focus rings always visible** when navigating by keyboard. Don't suppress them. Every focusable control gets Tide's ring, `--focus-ring`: a 3px `--accent-soft` halo with a 1px edge (`box-shadow: 0 0 0 3px var(--accent-soft), 0 0 0 1px var(--accent-fill)`). The edge is `#c8432f` in light mode, which clears 3:1 on the paper background (4.5:1) and on cards (4.9:1), where Tide's `#ec6350` would not (3.0:1 on paper), and `#6ca4f8` in dark mode. Controls inside a clipped or edge-to-edge box (result rows, menu items) draw the same ring inset.
- **WCAG AA contrast** for all text/background combinations: 4.5:1 for text, 3:1 for checkboxes, status marks and the focus ring edge, in both themes. `internal/ui/contrast_test.go` reads the tokens from `00-base.css` and checks every pair the UI uses, so a token change that breaks AA fails the Go tests.
- **ARIA labels** on icon-only buttons.
- **Skip-to-content link** at the top of each page (visible on focus, otherwise hidden).
- **Semantic HTML.** `<button>` for buttons, `<a>` for links. Never `<div onclick>`.
- **Form labels.** Every input has a `<label>` (visible or visually-hidden where space requires).

### 12.10 Empty and error states

**Empty results.** "No events match." plus a one-line hint ("Try a wider time range or remove a filter.") plus, in muted text, the active query summary so the operator can see what they searched.

**Loading.** A thin 1px indeterminate progress bar at the top of the affected area (results list, facet sidebar). No full-screen spinners — they hide previous results and feel slow.

**Inline error.** A small panel with the error code, message, and details. Red left-border, otherwise quiet. The surrounding UI remains usable.

**WebSocket disconnect.** The live tail's status indicator shifts to ● disconnected; a small inline notice offers a "Reconnect" button. Previous events stay visible.

### 12.11 Density vs. spacious mode

The spacing above is the default, **Compact** mode. A **Comfortable** mode adds vertical space to dense lists: result rows, live tail rows, facet values, the attribute list of an expanded row and the Admin tables. The choice is made in the top bar's Display menu (§14.1) and stored per browser in `localStorage` (`logpond.density`), like the theme. It is a class on the root element (`density-compact` or `density-comfortable`) that swaps a small set of spacing custom properties (`--density-*`); only vertical spacing changes, so column widths and the phone-width layout are the same in both modes. The class is set when the bundle runs, before Alpine starts, so a saved Comfortable choice does not first render compact rows.

## 13. API specification

### 13.1 General conventions

- JSON bodies; `application/x-ndjson` for ingest.
- RFC 3339 timestamps with microsecond precision.
- Uniform error envelope:

  ```json
  {
    "error": {
      "code": "invalid_filter",
      "message": "Filter operator 'fuzzy_match' is not supported.",
      "details": { "field": "filters[2].op" }
    }
  }
  ```

- Stable error codes: `unknown_source`, `invalid_filter`, `invalid_query_syntax`, `filter_too_deep`, `filter_too_large`, `invalid_time_range`, `time_range_too_large`, `buffer_full`, `ingest_busy`, `disk_full`, `shutting_down`, `segment_busy`, `segment_conflict`, `segment_reopening`, `segment_sealing`, `seal_failed`, `seal_busy`, `segment_unavailable`, `sealed_reads_busy`, `timestamp_check_busy`, `segment_too_large`, `query_out_of_memory`, `s3_unavailable`, `script_unavailable`, `archive_unsupported`, `verify_unsupported`, `rehydrate_unsupported`, `jobs_unavailable`, `manifest_invalid`, `cursor_invalidated`, `invalid_event_id`, `event_not_found`, `event_archived`, `field_not_reloadable`, `facet_conflict`, `facet_set_conflict`, `saved_query_conflict`, `bad_request`, `invalid_from`, `invalid_to`, `invalid_limit`, `invalid_offset`, `not_found`, `payload_too_large`, `client_closed`, `unauthorized`, `forbidden`, `password_change_required`, `session_required`, `cross_origin`, `host_not_allowed`, `rate_limited`, `auth_disabled`, `user_conflict`, `token_conflict`, `token_limit`, `token_active`, `extract_stale`, `config_conflict`, `last_admin`, `promoted_attribute_conflict`, `promoted_attribute_limit`, `invalid_ttl_days`, `segment_persistent`, `concurrent_update`, `invalid_retention_value`, `retention_conflict`, `confirmation_required`, `retention_unavailable`, `internal_error`.
- Trailing slashes redirect (308). Wrong method returns 405 with `Allow`.
- No CORS headers are sent. A browser's request from another site that isn't a plain read, or is a WebSocket upgrade, gets `403 cross_origin`; with sign-in off, a host name that isn't allowed gets `403 host_not_allowed` (§7.14).

The Go server also exposes HTML-fragment-returning sibling endpoints under `/ui/` (e.g., `/ui/query`, `/ui/search-suggest`, `/ui/query/count`, `/ui/archive`, `/ui/rehydrated/:id`, `/ui/import`) that the HTMX-driven UI consumes. These are not part of the public API contract and may change between minor versions; programmatic clients use the JSON `/api/*` endpoints exclusively.

### 13.2 `POST /ingest/:source_name`

**Purpose.** Accept a batch from Vector.

**Request headers.** `Content-Type: application/x-ndjson` or `application/json`. Optional `Content-Encoding: gzip`.

**Request body.** NDJSON.

```
{"timestamp":"2026-05-12T14:32:01.123Z","level":"info","service":"api","message":"user 42 logged in","user_id":42}
{"timestamp":"2026-05-12T14:32:01.250Z","level":"error","service":"api","message":"db connection refused","err":"ECONNREFUSED"}
```

**Response: 202 Accepted.**

```json
{ "accepted": 2, "skipped": 0 }
```

**Other responses.** 401 (`unauthorized`, with `WWW-Authenticate: Bearer`, when the source requires a token and the request lacks one of its active tokens - §7.1.5), 404 (`unknown_source`), 413 (`payload_too_large`), 415, 429 (`buffer_full` or `ingest_busy`, with `Retry-After: 1`; `disk_full`, with `Retry-After: 30`, when free disk space is at the reserve, §8.3), 503 (`shutting_down`, with `Retry-After: 5`, once a stop has begun, #166).

### 13.3 `POST /api/parse-query`

**Purpose.** Parse a search-bar string into the canonical filter tree without executing.

**Request body.**

```json
{ "q": "service:api (level:error OR @duration_ms:>1000) -host:debug-*" }
```

**Response: 200 OK.**

```json
{
  "filter": {
    "op": "and",
    "children": [
      { "field": "service", "op": "eq", "value": "api" },
      {
        "op": "or",
        "children": [
          { "field": "level", "op": "eq", "value": "error" },
          { "field": "attributes.duration_ms", "op": "gt", "value": 1000 }
        ]
      },
      {
        "op": "and",
        "not": true,
        "children": [
          { "field": "host", "op": "starts_with", "value": "debug-" }
        ]
      }
    ]
  },
  "search": null,
  "warnings": []
}
```

Top-level free-text terms come back in `search` in the §7.3.2 free-text syntax, one space apart (`"\"connection refused\" timeout"`), and terms under `OR` or `NOT` as `search` leaves in `filter` (#321).

**Response: 400 Bad Request.** Malformed syntax (`invalid_query_syntax` with column number), including a backslash outside quotes not followed by `*`, `?` or `\`, and a wildcard word over the §7.3.2 limits.

### 13.4 `POST /api/query`

**Purpose.** Execute a search across stored log segments.

**Request body.** Either form:

**Form A — search-bar string.**

```json
{
  "time_range": { "from": "2026-05-12T10:00:00Z", "to": "2026-05-12T11:00:00Z" },
  "q":          "service:api level:(error OR warn) \"connection refused\"",
  "facets":     ["service", "level", "host", "user_id"],
  "sort":       [{ "field": "timestamp", "order": "desc" }],
  "limit":      100,
  "cursor":     null
}
```

**Form B — canonical filter tree.**

```json
{
  "time_range": { "from": "2026-05-12T10:00:00Z", "to": "2026-05-12T11:00:00Z" },
  "filter": {
    "op": "and",
    "children": [
      { "field": "service", "op": "eq", "value": "api" },
      { "field": "level",   "op": "in", "value": ["error", "warn"] }
    ]
  },
  "search":     "connection refused",
  "facets":     ["service", "level", "host", "user_id"],
  "sort":       [{ "field": "timestamp", "order": "desc" }],
  "limit":      100,
  "cursor":     null
}
```

**Form C — legacy flat filters.**

```json
{
  "time_range": { ... },
  "filters":    [
    { "field": "service", "op": "eq", "value": "api" }
  ]
}
```

`q`, `filter`, and `filters` are mutually exclusive (one or none).

**Long bodies (#142).** An optional `body_limit` (bytes) cuts each event's `message`, `raw` and every attribute string value longer than it, on a UTF-8 boundary (backing off at most 3 bytes). Absent, it is `query.result_body_limit` (default 4KiB); `0` returns bodies whole; 1-255 and negative values are `400 bad_request`. An event with anything cut gets `truncated`: `{ "message": <full bytes>, "raw": <full bytes>, "attributes": { "<path>": <full bytes> } }`, each key present only when cut, attribute paths in the fieldpath form (dot-separated; a key holding a dot or starting with `"` quoted; an array element its index). Keys and non-string values are never cut. Every event gets an `id` (§13.32).

**Response: 200 OK.**

```json
{
  "events": [
    {
      "timestamp":  "2026-05-12T10:58:14.221000Z",
      "service":    "api",
      "level":      "error",
      "message":    "db connection refused",
      "host":       "app-1",
      "source":     "default",
      "attributes": { "user_id": 42, "request_id": "r-882", "err": "ECONNREFUSED" },
      "raw":        "{...}",
      "id":         "ev1.UBIyMDI2MDUxMjEwMDDn..."
    }
  ],
  "next_cursor": "eyJ0cyI6...",
  "stats": {
    "rows_scanned":  143821,
    "rows_returned": 100,
    "segments_read": 2,
    "duration_ms":   312
  },
  "facets": {
    "service": {
      "values": [
        { "value": "api",     "count": 12420 },
        { "value": "worker",  "count": 3801 }
      ],
      "cardinality_cap": 100,
      "truncated":       false,
      "sample_segments": 24
    },
    "level": {
      "values": [
        { "value": "info",  "count": 14210 },
        { "value": "warn",  "count": 2100 },
        { "value": "error", "count": 1013 }
      ],
      "cardinality_cap": 10,
      "truncated":       false,
      "sample_segments": 24
    },
    "user_id": {
      "values": [
        { "value": "42",  "count": 821 },
        { "value": "99",  "count": 412 }
      ],
      "cardinality_cap": 25,
      "truncated":       true,
      "truncated_count": 1240,
      "sample_segments": 24
    }
  }
}
```

**Other responses.** 400 (`invalid_filter`, `invalid_query_syntax`, `time_range_too_large`, `filter_too_deep`, `filter_too_large`), 410 (`cursor_invalidated`), 413 (`payload_too_large`, for a body over 1MiB on this route, count, histogram, parse-query and search-suggest). A sort has at most 5 keys. An `internal_error` has a general message on every route, and the log has the cause (#416).

**Overlapping segments (#210).** For a sort on `timestamp`, each page holds the newest (or oldest) matching events across all segments, including segments whose time ranges overlap because they hold late events.

**Warnings (#144).** An open segment that cannot be read while the disk is full is skipped and named in `warnings: [{"code": "segment_unavailable", "message": "...", "segments": ["<id>"]}]`, also on `/api/query/count` and `/api/query/histogram`. An export skips one unavailable when it starts and names it in `X-Logpond-Warning`; one that becomes unavailable during it fails the export. A saved-query alert check that skipped one fails, keeping the alert's state. Only a reopen that failed for lack of space, or was deferred for it, makes a segment unavailable (#233): a reopen in progress is waited for, up to 30 seconds in all per read, past which the request, like a long read that reopens stopped twice (§8.3), fails with `503 segment_reopening` and `Retry-After`; a reopen that failed for another reason fails the request with that error. A segment whose file searches cannot read (§7.10) is skipped and named the same way, in a warning of its own that gives the reason and what to do, and an event that may be in it answers `503 segment_unavailable` with the reason (#411, #425). An export that finds one before its headers starts over without it; after them it fails, and the next one leaves it out. So is an open segment that needs more memory to open than there is (#443), whose message names `memory_limits.duckdb`.

**Sealed reads (#173).** A sealed segment whose one-thread need is over `memory_limits.sealed_reads` is skipped and named in a `segment_too_large` warning, whose message names the memory it needs and its event size, unless the request's filter rules the whole file out by its statistics (#305); also on count and histogram, and a saved-query alert check that skipped one fails, keeping its state. An export fails before its first byte with `422 segment_too_large`. A request whose first sealed statement has waited 30s for a grant while more than 4 other requests are queued ahead of it fails with `503 sealed_reads_busy` and `Retry-After: 1`; a statement that runs out of memory after its one-thread, whole-pool retry fails the request with `500 query_out_of_memory`. A facet block may carry `approximate: true` and `distinct_estimate` (§7.4.3; then `truncated` is always true and `truncated_count` is left out), or `values: []` with `unavailable: {"code": "out_of_memory" | "not_supported", "message": "..."}`, and the response then has a `facet_unavailable` warning naming the facets (`"facets": [...]`).

### 13.5 `POST /api/query/count`

**Purpose.** Return only the result count for a query.

**Request body.** Same as `/api/query`; `sort`, `limit`, `cursor`, `facets` are ignored if present.

**Response: 200 OK.**

```json
{ "count": 1243, "exact": true, "duration_ms": 42 }
```

Above 10,000:

```json
{ "count": 10000, "exact": false, "lower_bound": true, "duration_ms": 18 }
```

### 13.6 `POST /api/search-suggest`

**Purpose.** Context-aware autocomplete.

**Request body.**

```json
{ "q": "service:api level:", "cursor_pos": 18, "time_range": { "from": "now-1h", "to": "now" } }
```

Values are computed as facets are (§7.4.3), approximate for fields with many values. `message` and `raw` get no values, and errors, a busy sealed-read pool included, give an empty list (#173).

**Response: 200 OK (value context).**

```json
{
  "context": "value",
  "field":   "level",
  "suggestions": [
    { "text": "info",  "kind": "value", "count": 14210 },
    { "text": "warn",  "kind": "value", "count": 2100 },
    { "text": "error", "kind": "value", "count": 1013 }
  ]
}
```

**Response: 200 OK (field context).**

```json
{
  "context": "field",
  "prefix":  "le",
  "suggestions": [
    { "text": "level", "kind": "core", "description": "Log level" }
  ]
}
```

**Response: 200 OK (combinator context).**

```json
{
  "context": "combinator",
  "suggestions": [
    { "text": "AND", "kind": "combinator" },
    { "text": "OR",  "kind": "combinator" },
    { "text": "NOT", "kind": "combinator" }
  ]
}
```

### 13.7 `GET /api/query/stream` (WebSocket)

**Purpose.** Stream matching events in near-real-time.

**Connection.** HTTP GET upgraded to WebSocket.

**Client → server subscribe.** Accepts `q`, `filter`, or `filters`, optionally with `"type": "subscribe"`:

```json
{ "q": "service:api level:error" }
```

**Client → server pause, resume and stop (#142).** `{"type":"pause"}`, `{"type":"resume"}` and `{"type":"stop"}` (ends the subscription until the next); any other `type` closes with 4002.

**Server → client messages.**

```json
{ "type": "event", "event": { /* same shape as /api/query, with id and truncated */ } }
```

```json
{ "type": "status", "subscribed": true, "paused": false, "paused_dropped": 0, "rate_capped": true, "events_dropped": 5214,
  "sampling": { "active": true, "ratio": 0.123, "reason": "events", "matched_per_second": 812, "sent_per_second": 100, "bytes_per_second": 61440 },
  "queue_dropped": 0, "queue_dropped_matching": 0, "rate_cap": 100, "byte_cap": 1048576,
  "filter_summary": "service = api AND level = error" }
```

`sampling.reason` is `events`, `bytes` or `queue`, whichever cap binds; `ratio` is sent over matched, with the estimated matching queue drops counted as matched.

**Close codes.** 4001 `filter_required`, 4002 `invalid_filter` (also for a filter over a limit, #416), 4003 `slow_client`, 4004 `too_many_clients`, 1011, 1001. The names describe the numbers; the close reason is a sentence.

### 13.8 `GET /api/segments`

**Purpose.** List segments. Backs the Admin view.

**Query parameters.** `state` (repeatable), `from`, `to`, `source`, `limit`, `offset`.

**Response: 200 OK.**

```json
{
  "segments": [
    {
      "id":              "202605121400",
      "state":           "sealed",
      "time_start":      "2026-05-12T14:00:00.012Z",
      "time_end":        "2026-05-12T14:59:59.981Z",
      "window_start":    "2026-05-12T14:00:00Z",
      "window_end":      "2026-05-12T15:00:00Z",
      "row_count":       3598221,
      "size_bytes":      1841299832,
      "size_compressed": 183921002,
      "local_path":      "/data/segments/sealed/202605121400.parquet",
      "s3_url":          null,
      "archive_ref":     null,
      "source_names":    ["default", "nginx"],
      "sealed_at":       "2026-05-12T15:00:04Z",
      "archived_at":     null,
      "rehydrated_at":   null,
      "evict_after":     null,
      "overlaps":        []
    }
  ],
  "total": 482, "limit": 100, "offset": 0
}
```

Segments are listed by `window_start`, newest first (#231). `from` and `to` select by `time_start`-`time_end`.

### 13.9 `POST /api/archive`

**Request.** Exactly one of `segment_id` or `older_than`.

**Response: 202 Accepted.**

```json
{ "job_id": "arc-7c1f", "segments": ["202605121214"], "status_url": "/api/jobs/arc-7c1f" }
```

**Other responses.** 400, 404, 503 (`s3_unavailable` or `script_unavailable`), 501 (when `archive.backend: none`).

### 13.10 `POST /api/rehydrate`

**Request.**

```json
{ "time_range": { "from": "2026-04-12T00:00:00Z", "to": "2026-04-13T00:00:00Z" }, "ttl_days": 7, "persistent": false }
```

**Response: 202 Accepted.**

```json
{
  "job_id":            "reh-3a02",
  "segments":          ["202604120000", "..."],
  "segment_count":     24,
  "total_bytes":       4423800000,
  "estimated_seconds": 90,
  "status_url":        "/api/jobs/reh-3a02"
}
```

`ttl_days` is 1-365 (0 or absent means `rehydration.ttl_days`); `persistent: true` can't be combined with `ttl_days` (#156).

**Other responses.** 400 (`bad_request`, `invalid_ttl_days`), 404 (`not_found`), 429 (`disk_full`, with `Retry-After: 30`, at the reserve or when the segments' size would take free space below the reserve plus the next seal's need; §8.3), 501 (`rehydrate_unsupported`). A running job stopped at the reserve fails with `disk_full` and removes the download it was on.

### 13.11 `DELETE /api/rehydrated/:id`

**Response.** 204, 404, or 409 (`segment_busy`, also while a rehydrate job holds the segment).

### 13.11a `PATCH /api/rehydrated/:id`

Changes a rehydrated segment's time limit (#156). One of `{ "extend_days": N }` (adds N days to the current limit, or to now if it has passed), `{ "persistent": true }` (keep until removed), or `{ "persistent": false, "ttl_days": N }` (limit of N days from now). N is 1-365 and the result is at most 365 days from now.

**Response.** 200 with the segment. 400 (`bad_request`, `invalid_ttl_days`), 404 (`not_found`, including a segment that isn't rehydrated), 409 (`segment_persistent` for `extend_days` on a kept-until-removed segment, `concurrent_update` after three lost compare-and-set attempts).

### 13.12 `POST /api/import`

**Request.** `multipart/form-data` with `parquet` and `manifest` parts. Query param `persistent`. Max 5GB.

**Response: 201 Created.**

```json
{
  "segment_id":  "202604120100",
  "state":       "rehydrated",
  "row_count":   3601001,
  "size_bytes":  1842500000,
  "evict_after": "2026-05-19T12:00:00Z",
  "persistent":  false,
  "overlaps":    []
}
```

**Other responses.** 400 (including a `segment_id` that breaks §7.10's rule, a window that ends in the future (§7.10) and a Parquet that breaks its column types), 409 `segment_conflict`, 413, 429 (`disk_full`, from `Content-Length` before the body is read, or when the reserve is reached while it is read; §8.3).

### 13.13 `POST /api/saved-queries`

**Request.**

```json
{
  "name":         "api errors last 24h",
  "freeze_times": false,
  "query": {
    "time_range": { "from": "now-24h", "to": "now" },
    "q":          "service:api level:error"
  }
}
```

**Response: 201 Created.**

```json
{ "id": "sq-9a01", "name": "api errors last 24h", "created_at": "2026-05-12T14:35:00Z" }
```

**409** on name collision.

An optional `alert` object (the §13.29.2 body) saves the query's alert in the same request. It is checked before the query is stored; a bad alert returns 400 with `details.field` such as `alert.target` and stores nothing. The 201 body then includes `alert` (the §13.29.1 shape).

### 13.14 `GET /api/saved-queries`

**Response: 200 OK.**

```json
{ "saved_queries": [ { "id": "sq-9a01", "name": "...", "query": { ... }, "created_at": "..." } ] }
```

### 13.15 `DELETE /api/saved-queries/:id`

**Response.** 204 or 404. The saved query's alert (§13.29) is deleted with it.

### 13.16 `GET /api/facets`

**Response: 200 OK.**

```json
{
  "facets": [
    {
      "name":              "service",
      "field":             "service",
      "display_label":     "Service",
      "cardinality_cap":   100,
      "value_type":        "string",
      "kind":              "builtin",
      "source":            null,
      "cap_source":        "default"
    },
    {
      "name":              "user_id",
      "field":             "attributes.user.id",
      "display_label":     "User ID",
      "cardinality_cap":   25,
      "value_type":        "string",
      "kind":              "custom",
      "source":            "ui",
      "created_at":        "2026-05-10T14:22:00Z",
      "updated_at":        "2026-05-10T14:22:00Z"
    }
  ]
}
```

A config custom facet that hides a UI facet of the same name also carries `"hidden_ui_facet": { "field", "display_label", "cardinality_cap" }`, the hidden facet's values (#185); other facets leave it out.

### 13.17 `POST /api/facets`

**Request.**

```json
{ "name": "user_id", "field": "attributes.user.id", "display_label": "User ID", "cardinality_cap": 25, "value_type": "string" }
```

**Response: 201 Created.** Same shape as the list entry.

**Response: 400 Bad Request.** `bad_request` with `details.field: "cardinality_cap"` - a cap below 0, above 1000 or not an integer (#185). 0 uses the default cap. `bad_request` with `details.field: "field"` for a facet on `message` or `raw`, which can't be faceted (#173).

**Response: 409 Conflict.** `facet_conflict` — name already in use.

### 13.18 `PATCH /api/facets/:name`

**Request.** Partial.

```json
{ "cardinality_cap": 50, "display_label": "User" }
```

**Response: 200 OK.** Updated facet.

**Response: 400.** `bad_request` with `details.field: "cardinality_cap"` for a cap below 0, above 1000 or not an integer (#185); 0 goes back to the default cap.

**Response: 409.** When facet is config-defined.

**Built-in facets (#155).** Only `cardinality_cap` can change: 1-1000 sets the UI cap, `0` removes it, and the same value or no cap is a no-op. A `display_label` equal to the fixed label is ignored; a different one is `409 facet_conflict` with `details.field: "display_label"`. A cap outside 0-1000 or not an integer is `400 bad_request` with `details.field: "cardinality_cap"`. The list entry of a built-in carries `cap_source` (`default`, `config` or `ui`) and, when a UI cap is stored, `ui_cardinality_cap`; with config setting the cap, `cardinality_cap` is the config value.

### 13.19 `DELETE /api/facets/:name`

**Response.** 204, 404, or 409. Deletes a UI facet. On a config facet that hides a UI facet of the same name, 204 deletes the hidden UI facet and the config facet stays; on a config facet that hides nothing, or a built-in, 409 (#185). The audit record (`facet.delete`) holds the deleted UI facet.

### 13.20 `POST /api/admin/reload`

**Request.** Empty or `{"dry_run": true}`. A dry run validates the file, refuses non-reloadable changes, builds a changed archive backend without probing it, and applies nothing (#207).

**Response: 200 OK.**

```json
{ "reloaded": true, "changed_fields": ["retention.max_age", "facets.custom"], "warnings": [] }
```

A dry run returns `{"reloaded": false, "dry_run": true, ...}`; its warnings omit facet warnings.

**Response: 400.** `bad_request` for a body that is not valid JSON.

**Response: 422.** `field_not_reloadable`.

### 13.21 `POST /api/admin/retention/run`

**Request.** `{"dry_run": false}`.

**Response: 200 OK.**

```json
{
  "evaluated": 482,
  "actions": [
    { "segment_id": "202604120100", "action": "archive_then_delete", "reason": "age > 30d" }
  ]
}
```

### 13.22 `POST /api/admin/archive/verify`

**Request.** Empty or `{"segment_ids": ["..."]}`, at most 200 ids, each in the catalog (#414).

**Response: 200 OK (S3 backend).**

```json
{ "backend": "s3", "scanned": 458, "orphaned_parquets": [], "dangling_manifests": [], "missing_parquets": [] }
```

**Response: 200 OK (script backend).**

```json
{
  "backend":  "script",
  "scanned":  458,
  "verified": 455,
  "failed":   [
    { "segment_id": "202604120100", "exit_code": 1, "note": "restic: snapshot abc123 not found" }
  ]
}
```

**Other responses.** 400 (invalid JSON, too many ids, or one that cannot be a file name), 404 (ids not in the catalog), 500 (the catalog cannot be read), 501, 503.

### 13.23 `GET /api/jobs/:id`

**Response: 200 OK.**

```json
{
  "job_id":        "reh-3a02",
  "type":          "rehydrate",
  "state":         "running",
  "progress":      { "completed": 14, "total": 24, "bytes_done": 2580000000, "bytes_total": 4423800000 },
  "started_at":    "2026-05-12T14:40:00Z",
  "finished_at":   null,
  "error":         null,
  "script_stdout": null,
  "script_stderr": null
}
```

### 13.24 `GET /healthz`

**Response.** 200 or 503 with a `reason`, including `disk full: ingest paused (...)` at the reserve and `recovery deferred: disk full` while startup's catalog writes wait for space (#144). A 200 has `warnings`, a list of texts, when open segments need more memory to open than there is (#443): how many, not which, since the endpoint needs no sign-in. That is not a 503, since ingest and every other hour work and a restart by itself changes nothing.

```json
{ "status": "ok", "uptime_seconds": 84221, "version": "1.0.0" }
```

### 13.25 `GET /metrics`

Prometheus format. Notable v1 metrics include `logpond_ingest_events_total`, `logpond_ingest_events_dropped_total`, `logpond_ingest_skipped_lines_total`, `logpond_ingest_auth_failures_total`, `logpond_ingest_request_duration_seconds{code}`, `logpond_ring_buffer_fill_ratio`, `logpond_memory_inuse_bytes`, `logpond_query_duration_seconds`, `logpond_facet_compute_duration_seconds`, `logpond_search_suggest_duration_seconds`, `logpond_query_count_duration_seconds`, `logpond_search_bar_parse_duration_seconds`, `logpond_archive_script_invocations_total{mode,exit}`, `logpond_archive_script_duration_seconds{mode}`, `logpond_segments{state}`, `logpond_disk_bytes{state}`, `logpond_facets{kind,source}`, `logpond_live_tail_clients`, `logpond_segment_seal_duration_seconds{result}`, `logpond_segment_flush_duration_seconds{result}`. Background checkpoints (§7.2) add `logpond_segment_checkpoint_duration_seconds{result}`, `logpond_segment_checkpoint_waits_total`, `logpond_segment_checkpoint_wait_seconds_total` and `logpond_segment_checkpoint_over_cap_writes_total`. Saved-query alerts (§7.13) add `logpond_alert_checks_total{result}`, `logpond_alert_notifications_total{delivery,event,outcome}` and `logpond_alert_check_duration_seconds`. Sign-in (§7.14) adds `logpond_auth_failures_total{kind}`, `logpond_audit_events_total{result}` and `logpond_audit_dropped_total`. The derived limits (§8.6.3) add `logpond_limit_bytes{limit,source}`, `logpond_active_row_group_rows{source}`, `logpond_host_memory_bytes` and `logpond_host_cpus`. Free disk space (§8.3) adds `logpond_disk_free_bytes{dir}`, `logpond_disk_total_bytes{dir}`, `logpond_disk_level`, `logpond_disk_watermark_bytes{watermark}`, `logpond_disk_reserved_bytes`, `logpond_ingest_disk_write_rate_bytes`, `logpond_segment_seals_delayed_total{reason}`, `logpond_segment_removals_pending`, `logpond_ingest_refused_total{reason}` and `logpond_limit_bytes{limit="disk_reserve"}`. The clock going back into a sealed window (§7.2) adds `logpond_segment_windows_reopened_total`. Segments that need more memory to open (§7.2, #443) add `logpond_segments_needing_memory`. Histograms from stored counts (§7.12.5) add `logpond_histogram_segments_total{path}`. The ingest journal (§8.3) adds `logpond_ingest_journal_pending_events`, `logpond_ingest_journal_replayed_events_total`, `logpond_ingest_journal_bytes`, `logpond_ingest_journal_in_doubt_events_total` and `logpond_ingest_journal_discarded_bytes_total`. Numeric timestamps no unit can store (§7.1, #324) add `logpond_ingest_timestamp_out_of_range_total{source}`. Rows a segment refuses for good (§8.3, #326) add `logpond_ingest_events_deadlettered_total{reason}`, `logpond_ingest_deadletter_bytes` and `logpond_ingest_quarantined_events`; rows set aside at once for a repeated unknown message (#330) add `logpond_ingest_events_deadlettered_repeats_total`. With sign-in on, `/metrics` needs an API token.

### 13.26 `POST /api/query/histogram`

**Purpose.** Return matching event counts per time bucket, for the event-count histogram (§7.12.5).

**Request body.** Same as `/api/query` (§13.4); `sort`, `limit`, `cursor`, `facets` are ignored if present.

**Buckets.** The bucket width is the smallest step of 1s, 2s, 5s, 10s, 15s, 30s, 1m, 2m, 5m, 10m, 15m, 30m, 1h, 2h, 3h, 6h, 12h, 1d, 2d, 7d, 14d, 30d that splits the range into at most 60 buckets; longer ranges use a multiple of 30d. Bucket edges are aligned to the width in UTC, so a range that does not start on an edge gets one more bucket. The first and last buckets are clipped to the range. Empty buckets are included with `count: 0`. An event exactly at `to` counts in the last bucket.

**Response: 200 OK.**

```json
{
  "time_range": { "from": "2026-05-12T10:00:30Z", "to": "2026-05-12T11:00:30Z" },
  "interval_ms": 60000,
  "buckets": [
    { "start": "2026-05-12T10:00:30Z", "end": "2026-05-12T10:01:00Z", "count": 12 },
    { "start": "2026-05-12T10:01:00Z", "end": "2026-05-12T10:02:00Z", "count": 0 }
  ],
  "total": 1243,
  "duration_ms": 38
}
```

`total` is the exact sum of the bucket counts; it has no 10,000 cap.

**Other responses.** 400 (`bad_request`, `invalid_time_range`, `invalid_filter`, `invalid_query_syntax`, `time_range_too_large`, `filter_too_deep`, `filter_too_large`), 413 (`payload_too_large`).

**Warnings.** As for `/api/query` (§13.4), with one difference from stored counts (§7.12.5): A sealed segment answered from its stored counts is not read, so it gives the histogram no `segment_too_large` or `segment_unavailable` warning even when the search over the same range warns about it; only a segment the histogram reads, or the partial minute it reads at each end of the range, can warn. One already found unreadable (§7.10) is left out and named instead.

### 13.27 `GET /api/query/export`

**Purpose.** Download the events matching a search as NDJSON or CSV (§7.12.6).

**Query parameters.** `from`, `to` (RFC 3339, required; `query.max_time_range` applies), `q` (search-bar string, optional), `format` (`ndjson` default, or `csv`), `sort` (`desc` default, or `asc`; timestamp order). A GET so a browser link downloads the file directly.

**Response: 200 OK.** A streamed attachment, written as rows are read and flushed every 500 rows, ending at a hard cap of 10,000 rows.

```
Content-Type: application/x-ndjson | text/csv; charset=utf-8
Content-Disposition: attachment; filename="logpond-<from>-<to>.<format>"   (UTC, 20060102T150405Z)
X-Logpond-Export-Truncated: true | false
X-Logpond-Export-Row-Cap: 10000
```

`X-Logpond-Export-Truncated` is decided before the first byte: NDJSON runs the §13.5 count with a guard of cap + 1; CSV's first pass (below) reads up to cap + 1 rows.

- NDJSON: one §13.4 event object per line, `attributes` copied through as stored.
- CSV: header row, then `timestamp,level,service,host,source,message`, then one `attributes.<path>` column per flattened attribute key found in the exported rows (a first pass reads only the attributes), sorted by name. A key that holds dots flattens to the same name as the nested path and shares its column; when one exported row holds two values under one name, that name gets a column per path instead, named in the quoted path form of §7.3.2 (`attributes."a.b"`, `attributes.a.b`) and placed together where the one column was (#384). Arrays and empty objects are JSON text; null or missing is empty. Text cells starting with `=`, `+`, `-`, `@`, tab or CR, also after leading NULs (#406), get a leading `'`. No `raw` column.

Rows are sorted within each segment and segments are read in time order, as in §13.4.

**Other responses.** 400 (`bad_request`, `invalid_time_range`, `time_range_too_large`, `invalid_query_syntax`, `invalid_filter`, `filter_too_deep`, `filter_too_large`) with the §13.1 envelope, before any row. An error after the status line is sent aborts the connection.

### 13.28 Facet sets

Saved sidebar layouts (§7.4.4). A set is `{ "id", "name", "facets": [ { "name", "expanded" } ], "created_at", "updated_at" }`, with `facets` in sidebar order. `name` is trimmed, required, at most 200 characters and unique. `facets` holds at most 200 entries, each naming a facet that §13.16 lists, with no name twice; `expanded` defaults to `false`. A set keeps the names it was saved with, so a facet deleted later stays listed until the set is saved again.

#### 13.28.1 `GET /api/facet-sets`

**Response: 200 OK.** Every set, ordered by name ignoring case.

```json
{
  "facet_sets": [
    {
      "id": "fs-3c1d9a02",
      "name": "Incidents",
      "facets": [ { "name": "level", "expanded": true }, { "name": "service", "expanded": false } ],
      "created_at": "2026-12-08T14:35:00Z",
      "updated_at": "2026-12-08T15:02:00Z"
    }
  ]
}
```

#### 13.28.2 `POST /api/facet-sets`

**Request.** `name` and `facets` are required.

```json
{ "name": "Incidents", "facets": [ { "name": "level", "expanded": true }, { "name": "service", "expanded": false } ] }
```

**Response: 201 Created.** The set, as in the list.

**Other responses.** 400 `bad_request` with `details.field` (`name`, `facets`, `facets[1].name`); 409 `facet_set_conflict` when the name is taken.

#### 13.28.3 `PATCH /api/facet-sets/:id`

**Request.** Partial: `name` renames, `facets` replaces the list, with the rules above.

```json
{ "name": "On call" }
```

**Response: 200 OK.** The updated set; `updated_at` changes.

**Other responses.** 400 `bad_request`, 404 `not_found`, 409 `facet_set_conflict`.

#### 13.28.4 `DELETE /api/facet-sets/:id`

**Response.** 204 or 404.

### 13.29 Saved-query alerts

Added by #80 (§7.13). Same envelope and error style as §13.13-13.15; validation errors are `400 bad_request` with `details.field`.

#### 13.29.1 `GET /api/saved-queries/:id/alert`

**Response: 200 OK.**

```json
{
  "saved_query_id": "sq-9a01", "name": "Worker errors", "q": "service:worker level:error",
  "enabled": true, "comparator": "above", "threshold": 50, "window": "5m",
  "delivery": "webhook", "target": "https://hooks.example.com/T0/abc",
  "state": "triggered", "triggered_at": "2026-12-08T14:32:00Z",
  "last_checked_at": "2026-12-08T14:33:00Z", "last_count": 73, "last_count_exact": true,
  "last_error": null, "last_notified_at": "2026-12-08T14:32:01Z", "last_delivery_error": null,
  "created_at": "2026-12-08T14:20:00Z", "updated_at": "2026-12-08T14:20:00Z"
}
```

**404** when the saved query has no alert.

#### 13.29.2 `PUT /api/saved-queries/:id/alert`

Create or replace the alert. **Request.**

```json
{ "enabled": true, "comparator": "above", "threshold": 50, "window": "5m", "delivery": "webhook", "target": "https://hooks.example.com/T0/abc" }
```

`enabled` defaults to true; `threshold` is required; unknown fields are rejected. Rules as in §7.13. **Response: 200 OK** with the §13.29.1 body. **400** with `details.field` (`comparator`, `threshold`, `window`, `delivery`, `target`), **404** when the saved query does not exist.

#### 13.29.3 `DELETE /api/saved-queries/:id/alert`

**Response.** 204 or 404. The saved query stays.

#### 13.29.4 `GET /api/alerts`

**Response: 200 OK.** Every alert, ordered by saved query name.

```json
{ "alerts": [ { "saved_query_id": "sq-9a01", "...": "..." } ], "check_interval": "1m" }
```

#### 13.29.5 `POST /api/alerts/test`

Send test notifications. **Request**, one of: `{"alert": {...}, "name": "...", "q": "..."}` (an unsaved alert, as the save dialog sends; `saved_query_id` may be added to use that query's name and query), `{"saved_query_id": "sq-9a01"}` (a stored alert), or an empty body (every enabled alert, at most 4 deliveries at once).

**Response: 200 OK**, also when deliveries fail.

```json
{ "results": [ { "saved_query_id": "sq-9a01", "name": "Worker errors", "delivery": "webhook", "ok": false, "error": "webhook returned HTTP 404" } ], "sent": 0, "failed": 1 }
```

**Other responses.** 400 (bad `alert`), 404 (`saved_query_id` without an alert), 503 (alerts not configured).

### 13.30 Users, account and audit log (#157)

All answer `404 auth_disabled` with sign-in off, except the audit log routes, which work either way. The request and response shapes are in `docs/api-reference.md`.

| Route | Role | Notes |
| --- | --- | --- |
| `GET /api/admin/users`, `GET /api/admin/users/:id` | admin | |
| `POST /api/admin/users` | admin, browser | `409 user_conflict` |
| `PATCH /api/admin/users/:id` | admin, browser | role, disabled; `409 last_admin` |
| `POST /api/admin/users/:id/password` | admin, browser | temporary password, signs out |
| `DELETE /api/admin/users/:id` | admin, browser | `confirm_username` must match |
| `GET`, `POST /api/admin/users/:id/tokens` | admin (`POST` browser) | `POST` only for service accounts; `409 token_conflict`, `token_limit` |
| `DELETE /api/admin/users/:id/tokens/:token_id` | admin | |
| `GET /api/account` | viewer | |
| `POST /api/account/password` | viewer, browser | built-in users; `429 rate_limited` |
| `GET`, `POST /api/account/tokens`, `DELETE /api/account/tokens/:id` | viewer (`POST` browser) | |
| `GET /api/admin/audit`, `GET /api/admin/audit/:id` | admin | `q`, `from`, `to`, `limit`, `before`; facets |
| `GET /api/admin/audit/export` | admin | CSV, 100,000 rows, one at a time; refused from another site (§7.14) |

Saved queries, alerts and facet sets gain `created_by: {id, name}` in their responses.
### 13.31 Promoted attributes

Promoted attribute fields (§7.2) can be managed from the Admin Facets tab and this API as well as from `promoted_attributes` (§7.11.1). UI rows are stored in the catalog's `promoted_attributes` table (`field` unique ignoring case, `type`, `created_at`, `updated_at`), read at startup and kept in memory; each write updates the table and the in-memory list together, and a reload re-merges them with the new config without reading the catalog. The merge keeps config entries first, in config order, then UI rows oldest first. A UI row whose field the config also names (ignoring case) is `config_wins` and not applied; UI rows past the 32-field limit are `over_limit` and not applied until a slot frees, with a warning logged at startup and reload for each. A change applies to segments sealed afterwards, as a reload does.

#### 13.31.1 `GET /api/admin/promoted-attributes`

**Response: 200 OK.** `{"limit": 32, "used": N, "promoted_attributes": [ {"field", "type", "source": "config"|"ui", "status": "applied"|"config_wins"|"over_limit", "config_type"?, "created_at"?, "updated_at"?} ]}`. `config_type` is the config's type on a `config_wins` row; timestamps are on UI rows.

#### 13.31.2 `POST /api/admin/promoted-attributes`

**Request:** `{"field": "attributes.region", "type": "string"}`. **Response: 201 Created**, the entry. **Other responses.** 400 `bad_request` (`details.field`), 409 `promoted_attribute_conflict` when the field is already promoted ignoring case (`details.source`, `details.existing`), 409 `promoted_attribute_limit` when the list is full (`details.limit`).

#### 13.31.3 `PATCH /api/admin/promoted-attributes/{field}` and `DELETE /api/admin/promoted-attributes/{field}`

Change a UI row's type (`{"type": "number"}`, **200 OK** with the entry) or remove it (**204**). The field matches ignoring case. **Other responses.** 400, 404, 409 `promoted_attribute_conflict` for a field only in the config.

#### 13.31.4 `GET /api/admin/promoted-attributes/suggest-type?field=`

Samples up to 2,000 non-null values of the field from the active segment and the newest local sealed segments (at most the facet segment sample size), and counts the values each type couldn't hold, using sealing's conversions (§7.2). **Response: 200 OK.** `{"field", "sampled", "segments", "partial", "suggested", "types": [{"type", "wouldnt_fit"}]}`. `suggested` is `bool` when every value is a boolean, else `number` when every value is a number, else `string`. One sample runs at a time across the server; sealed files are read under the sealed-read pool (`memory_limits.sealed_reads`, §8.6.3) on one thread, and the request has a 5s budget. `partial` is true when the budget ran out (a busy pool included), the sampler was busy, or a segment was skipped: unreadable, or too large for the pool. Before #173 a 32MB reader skipped sealed files whose largest `attributes` column chunk was over 12MB. The newest segments are picked by their window (#231).

### 13.32 `GET /api/events/{id}` (#142)

**Purpose.** Read one event whole, by the `id` a search page gave it, so pages can carry only the start of each body.

**Ids.** `ev1.` and a base64url record; opaque to clients and versioned. Two kinds:

- *Place id*, for a row read from a sealed or rehydrated Parquet, which is never rewritten under its segment id: segment id, 6 bytes of file identity (the start of the Parquet's sha256, else of an FNV-64 over the file's cache key; it only tells apart the files one segment id has had), `file_row_number`, the timestamp in microseconds and a check: FNV-64 over timestamp, source, service, host, the first 1,024 bytes of `message` and its byte length.
- *Time id*, for a row of an open segment: segment id and the row's file and `rowid` while it stays open, the timestamp in microseconds, source, and the first 12 bytes of the row's sum.

A time id's sum follows how the row is stored (#143), so SQL computes it from the stored columns:

| Row | Sum |
| --- | --- |
| Row schema version 1 | `md5(raw)` |
| Version 2, whole-line row | `md5(rest)`, the same bytes |
| Version 2, split row | `md5` of `md5(rest)` and `md5(message)` as hex text followed by `message_at` as decimal text |

A row's kind never changes once it is stored, and every id from before #143 names a version 1 row, so those ids keep resolving. The kind is the kind as stored: the live tail mints an event's id after its batch is stored, from the event as the store marked it, so an event extracted as split but written to an active file from before #394 gets its line's `md5`. A search page read whole takes a split row's sum in Go from the line and the offset, and one read cut takes it from SQL.

Neither depends on a display limit. Changing the check's 1,024 bytes needs `ev2`.

**Lookup.** A place id reads its row by position while its segment still has that file and the check fits; a place id whose segment is archived answers 409 at once. A time id reads its row by `rowid` while the segment is open, through its seal as well (#209). Otherwise the event is found by time: in the segments covering the timestamp, the id's own first, then a search's order, the rows at that timestamp (and source, for a time id) whose check fits, reading only the check's columns; the first in position order is then fetched whole, and the lookup starts over once if that row moved between the two steps (a seal or a rehydrate swap). When nothing fits and a covering open segment could not be read, the answer says to ask again rather than that the event is gone: it is sealing and its reader cannot open (#209), or the disk is full. More than one fit (identical `raw` lines) returns the first with `"matches": n` and `X-Logpond-Event-Matches: n`. Sealed reads take grants as any search (§8.2).

**Response: 200 OK.** The event as in §13.4, whole, with `id`. `?part=raw` returns the raw line as `text/plain; charset=utf-8` with `X-Content-Type-Options: nosniff`, `Content-Security-Policy: sandbox; default-src 'none'; frame-ancestors 'self'` and `Content-Disposition: inline`. Every answer has `Cache-Control: private, no-store`.

**Other responses.** `400 invalid_event_id`; `404 event_not_found`; `409 event_archived` when nothing stored fits and a covering segment (or the id's own) is archived, with `details.segments`, and `details.from` and `details.to`, the second the event is in (#435); for an id that names no segment the message says the event may be archived. `503 segment_sealing` (`Retry-After: 30`), `503 segment_unavailable` and `503 segment_reopening` (`Retry-After: 5`) when the open segment that may hold the event is sealing and its reader cannot open (#209), unreadable while the disk is full or for want of memory (`Retry-After: 60`, #443), or being reopened; without `Retry-After` when nothing stored fits and a segment that may hold the event has a file that cannot be read (#425). Plus `422 segment_too_large`, `500 query_out_of_memory`, `503 sealed_reads_busy`. Viewer read (policy rule 10).

The UI's `/ui/event/{id}` renders the same event as an expanded row's detail, or a notice: no longer stored, archived (the rehydrate banner of §14.2, admin button or "ask an admin"), busy with Retry (searches busy, the hour sealing, the disk full or the segment reopening), or "n events match this link". Every notice answers 200; a request that fails anyway (another status or no answer) shows "The event could not be read." with Retry in the row, and the row asks again on its next open.

### 13.33 Ingest tokens: `/api/admin/sources` (#160)

**Purpose.** Manage a source's ingest tokens and its Require a token switch without editing the config (§7.1.5). Admin (rule 5); works with sign-in off. The writes are also browser-only (rule 9a): an API token gets `403 session_required`, so automation keeps using config and env tokens.

| Route | Does | Audit action |
|---|---|---|
| `GET /api/admin/sources` | `{"sources": [Source]}`: configured sources in config order, then sources not in the config that have tokens | - |
| `GET /api/admin/sources/{source}` | one `Source`; `404 unknown_source` | - |
| `PATCH /api/admin/sources/{source}` | `{"require_token": bool}` | `source.update` |
| `POST /api/admin/sources/{source}/ingest-tokens` | `{"label"}`; `201` with the secret `token` once, `Cache-Control: no-store`; `409 token_conflict` / `token_limit` | `ingest_token.create` |
| `PATCH .../ingest-tokens/{id}` | `{"label"}`, active tokens only | `ingest_token.update` |
| `POST .../ingest-tokens/{id}/revoke`, `.../restore` | restore checks the label and the limit again, and answers `404 not_found` once the 7 days are over | `ingest_token.revoke`, `ingest_token.restore` |
| `DELETE .../ingest-tokens/{id}` | a revoked token, or any token of a source not in the config; else `409 token_active` | `ingest_token.delete` |

A `Source` has `name`, `configured`, `endpoint`, `require_token` (in effect), `require_token_setting`, `require_locked` (the config has tokens), `conflicts`, `tokens`, `config_tokens` and `revoked`. A token has `id`, `label`, `prefix`, `created_at`, `created_by`, `last_used_at`, `also_in_config` (the sources whose config holds the same secret), and for revoked ones `revoked_at`, `revoked_by` and `deletes_at`. A config token has `origins` (`file`, `env`, `sources_json`), `env_var`, `fingerprint` and `last_used_at`; its secret is never returned. Audit entries target `{type: ingest_token, id, name: label}` with the source and prefix; a create that turns Require a token on records `require_token: false -> true` in the same change.

### 13.34 Retention policy: `/api/admin/retention/policy` (#158)

**Purpose.** Read and change the stored retention values (§7.8). Admin (rule 5); works with sign-in off. The reads work with a read-only admin token; the writes are also browser-only (rule 9a): an API token gets `403 session_required`.

| Route | Does | Audit action |
|---|---|---|
| `GET /api/admin/retention/policy` | `fields` (per field: `value`, `source` of `file`, `env`, `ui` or `default`, `env_var`, `ui_value`, `ignored`), `evaluation_interval`, `config_path`, `no_limit`, `base`, `changed_by`, `changed_at` | - |
| `GET /api/admin/retention/policy/preview` | the preview of §7.8 for the stored values given as `max_age`, `max_size` and `archive_before_delete`, or for `reset=true`; `Cache-Control: no-store`; an unknown parameter is `400 bad_request` | - |
| `PUT /api/admin/retention/policy` | replaces the whole stored set (a missing or `null` key removes the value), with `confirm`; body capped at 4KB; `200` with `policy` and `preview` | `retention.policy.update` |
| `DELETE /api/admin/retention/policy` | removes every stored value; `confirm` as `?confirm=true` or in the body | `retention.policy.reset` |

A config-set field's `value` is the config's own string. Errors: `400 invalid_retention_value` (`details.field`), `409 retention_conflict` when the write sets or changes a field config sets (`details.field`, `source`, `env_var`; an ignored stored value sent back unchanged is not a conflict), `409 confirmation_required` with `details.preview` when the preview's `confirmation` is not `none` and `confirm` is not true. `503 retention_unavailable` on a server built without a policy manager. A save that writes no stored row writes no audit entry. `GET /api/admin/config` keeps showing the config's own `retention` block.

### 13.35 Extraction rules: `/api/admin/sources/{source}/extract` (#159)

**Purpose.** Read and change a source's UI extraction rules (§7.1), with a preview. Admin (rule 5); works with sign-in off. The writes are browser-only (rule 9a). The preview is a `POST` that only reads: rule 5 gives it read access, so a read-only admin token can run it, it is not audited as a change, and a cross-origin request with a session is still refused.

| Route | Does | Audit action |
|---|---|---|
| `GET /api/admin/sources`, `GET /api/admin/sources/{source}` | each `Source` gains `extract`: `revision`, `updated_at`, `updated_by`, `conflicts` and, per field, `paths`, `origin` (`config`, `ui`, `default`, `none`), `config_origin`, `ui_paths`, `ignored`, `invalid`. Sources not in the config that have stored rules are listed too | - |
| `PUT .../extract` | `{"revision", "fields": {"<field>": [paths]}}` replaces the UI rule of each field given; `409 extract_stale`, `409 config_conflict`, `400 bad_request` with `details.fields` | `source.extract.update` |
| `DELETE .../extract/{field}?revision=N` | removes one field's UI rule | `source.extract.reset` |
| `DELETE .../extract?revision=N` | removes every UI rule; for a source not in the config, deletes its stored rules (`204`) | `source.extract.reset`, `source.extract.delete` |
| `GET .../extract/versions` | the last 10 versions, each with its fields and what it changed | - |
| `POST .../extract/versions/{revision}/restore` | `{"revision"}` saves a kept version again as a new one; `404 not_found` | `source.extract.restore` |
| `POST .../extract/preview` | `{"fields" or "version", "events", "limit", "sample"}`: runs rules on the source's latest stored events (20 at most, last 24 hours then 7 days) and on pasted lines (50 lines, 256KiB); answers per-path hits, per-field matches before and after, and each event's values. `Cache-Control: no-store`. A stored search that fails gives `200` with `samples_error` | - |

Every write carries the revision it read; a write that changes nothing stores no version and no audit entry. Audit entries hold the changed fields' paths before and after and the new revision; a change whose details pass about 6KiB records `{"paths": <count>}` per field and `truncated: true`. Nothing from a sample or a pasted line reaches the catalog, the audit log or the server log.

### 13.36 `POST /api/admin/segments/seal` (#392)

**Purpose.** Seal every open segment now (§7.2, Seal on demand) and answer when the seals end. Admin write (rule 5), not browser-only: `logpond seal` calls it with an admin API token. No body.

**Audit.** Every seal a request causes is in the audit log with its id and who asked, never aggregated or capped. A request that waits for a seal writes `segment.seal_requested` when accepted (`requested` ids) and `segment.seal` when its last seal ends (`sealed`, `empty`, `failed` ids and the first `error`; status and code as the response would have, `shutting_down` when shutdown ends it). The seal loop writes the second, before it stops, so it does not depend on the client or the failure writer. A request that waits for none has one `segment.seal` entry like any write.

**Response.** `200` with `segments` (per segment: `id`, `status` `sealed` or `empty`, `segment` as §13.8 shows it or `null`, `error` `null`) and `message`; with nothing to seal, `segments` is empty and `message` is `no open segment to seal`. `500 seal_failed` when any segment was not sealed, the leftovers included, with `details.segments` listing every segment (a failed one has `status: "failed"` and `error`). `503 shutting_down` once Logpond is stopping (the seal loop has stopped or Close has begun), also for a request waiting when it does; it does not list segments that request had already sealed (its audit entry does). `429 seal_busy` with `Retry-After: 30` while 16 requests are unfinished, those whose client has gone but whose seals still run included. Requests that seal nothing, because a seal failed or nothing was open, have a budget of 16 per caller that regains one every 30 seconds (#415). A caller is a user, or a client address (a /64 for IPv6) with sign-in off; 16 callers are tracked at once and any more share one budget. Over it the answer is `429 seal_busy` with `Retry-After` the seconds until the next is let in. A request whose segments all sealed, or were empty, gives its share back.

## 14. Web UI sketches

### 14.1 Top bar (all views)

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│  Logpond   [ Search ] [ Live tail ] [ Alerts 2 ] [ Admin ]   Archive: ● s3   ☼/☾ ⌄  (JD)│
└────────────────────────────────────────────────────────────────────────────────────────┘
```

#157 adds the **Alerts** link (with the number of triggered enabled alerts, on every page) before Admin, shows Admin only to admins, and puts a round user button with the user's initials at the far right when sign-in is on. It opens a menu with the name and role, Account and API tokens, Change password and Sign out (the last two hidden for proxy users). With sign-in off, a yellow banner above the bar says the UI is unauthenticated. Theme toggle on the right cycles through Auto/Light/Dark; click for an explicit dropdown. Archive status: ● green / yellow / red; hover for backend type. Before the theme toggle sit the Local | UTC timestamp switch and a **Display** button. Display opens a small panel of per-browser display options, saved in this browser: today a "Density" group of two radios, Compact (the default) and Comfortable (§12.11). Later display options join the panel as their own groups. The panel is a disclosure, not an ARIA menu, since it holds form controls: the button carries `aria-expanded`, opening it focuses the checked radio, Escape closes it and returns focus to the button, and clicking outside or tabbing away closes it.

### 14.2 Search view (`GET /`)

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│  [ top bar ]                                                                           │
├────────────────────────────────────────────────────────────────────────────────────────┤
│                                                                                        │
│   Time range:  [ Last 1 hour      ▼ ]   From [ 2026-05-12 13:35 ]  To [ now ]          │
│                                                                                        │
│   ╭───────────────────────────────────────────────────────────────────────────────╮    │
│   │ 🔍 service:api level:(error OR warn) "connection refused"                ✕    │    │
│   ╰───────────────────────────────────────────────────────────────────────────────╯    │
│   ≈ 1,243 events                                          [ Search ]  [ Save query ]   │
│                                                                                        │
│   ──────────────────────────────────────────────────────────────────────────────────   │
│                                                                                        │
│  ┌─────────────────────┐ ┌─────────────────────────────────────────────────────────┐   │
│  │ FACETS              │ │ 314 matches in 312ms · 2 segments scanned · 143k rows   │   │
│  │ [ All facets     ▼ ] │ │                                                         │   │
│  │ ▼ Service       100 │ │ ▸ 14:58:14.221  ERROR  api    app-1  db connection ref… │   │
│  │   ☑ api      12,420 │ │ ▸ 14:57:09.118  ERROR  api    app-2  db connection ref… │   │
│  │   ☐ worker    3,801 │ │ ▼ 14:55:33.882  WARN   api    app-1  slow query: select │   │
│  │   ☐ frontend  1,102 │ │     attributes:                                         │   │
│  │   + 4 more          │ │       user_id:     42                                   │   │
│  │                     │ │       request_id:  r-882                                │   │
│  │ ▼ Level          10 │ │       duration_ms: 4120                                 │   │
│  │   ☐ info     14,210 │ │     raw: {"timestamp":"2026-05-12T14:55:33.882Z",...}   │   │
│  │   ☑ warn      2,100 │ │ ▸ 14:54:17.005  ERROR  api    app-1  timeout waiting    │   │
│  │   ☑ error     1,013 │ │ ▸ ...                                                   │   │
│  │   ☐ debug        82 │ │                                                         │   │
│  │                     │ │ [ Load more ]                                           │   │
│  │ ▼ Host           50 │ │                                                         │   │
│  │   ☐ app-1     7,402 │ │ ─────────────────────────────────────────────────────── │   │
│  │   ☐ app-2     5,108 │ │ ⓘ  Older than 30d not in local storage.                 │   │
│  │   + 1 more          │ │    [ Rehydrate Apr 1–14 (~2.6 GB) ]                     │   │
│  │                     │ └─────────────────────────────────────────────────────────┘   │
│  │ ▼ Source          5 │                                                               │
│  │   ☑ dokku    23,140 │                                                               │
│  │                     │                                                               │
│  │ ▼ User ID        25 │                                                               │
│  │   ☐ 42          821 │                                                               │
│  │   ☐ 99          412 │                                                               │
│  │   + 1,238 more      │                                                               │
│  │                     │                                                               │
│  │ Facets sampled from │                                                               │
│  │ 24 segments         │                                                               │
│  └─────────────────────┘                                                               │
│                                                                                        │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

Behaviors:

- Search bar with HTMX-driven autocomplete (suggestion dropdown beneath, not shown in sketch). Debounce: 50ms for suggestions, 300ms for the live count indicator.
- Live `≈ N events` indicator updates 300ms after the last keystroke via `/ui/query/count`.
- Facet checkboxes drive the search bar — clicking adds `field:value` or rewrites to `field:(a OR b)`.
- Truncated facets show "+ N more"; clicking expands the list inline.
- Sidebar footer notes facet sample size.
- Result rows collapsed by default to one 28px line; click to expand.
- A page's rows carry the start of the message (4KB read, 240 bytes shown) and an id; a row whose message is longer shows its size. The first expand loads the event from `/ui/event/{id}` (§13.32) behind a skeleton; message and raw longer than 12 lines clamp behind "Show all <size>". "Open raw" opens `GET /api/events/{id}?part=raw` (#142).
- Browser local timestamps with timezone abbreviation; UTC tooltip on hover.
- Rehydrate banner when the time range falls outside locally-resident segments.
- Optional "Advanced ⌄" toggle near the search bar reveals the canonical filter-tree editor for power users; two-way bound to the search bar.
- Search state (query, time range, sort) lives in the URL, so searches can be bookmarked and shared (§7.12.1).
- Expanded rows offer "View in context" (§7.12.2) and per-attribute filter, exclude, and copy raw JSON actions (§7.12.3).
- A "Tail this query" action opens the live tail view with the current query (§7.12.4).
- An event-count histogram strip sits above the results; dragging across it sets the time range (§7.12.5).
- The current results can be exported as NDJSON or CSV (§7.12.6).
- The sidebar header shows the Facets caption over a button with the active facet set's full name, which opens the facet set panel in place of the facets (§7.4.4).
- The Save query form has an optional "Alert on this query" section: when count is [above|below] [threshold] in the last [window], send to [Webhook|Script] [URL or path], with Send test. The alert is saved with the query in one request (§7.13, §13.13).

### 14.3 Live tail view (`GET /tail`)

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│  [ top bar ]                                                                           │
├────────────────────────────────────────────────────────────────────────────────────────┤
│                                                                                        │
│   ╭───────────────────────────────────────────────────────────────────────────────╮    │
│   │ 🔍 service:api level:error                                              ✕     │    │
│   ╰───────────────────────────────────────────────────────────────────────────────╯    │
│                                                                                        │
│   [ ● Start tail ]  Status: ● live  ⚠ Sampling about 1 in 8  812 matched/s  100 shown/s│
│   ⚠ Events are matching faster than this view can show: about 812 a second against a   │
│     cap of 100. You are seeing a random sample of about 1 in 8, spread evenly over     │
│     each second. Narrow the filter to see every event.                                 │
│                                                                                        │
│   ──────────────────────────────────────────────────────────────────────────────────   │
│                                                                                        │
│   ▸ 14:58:14.221  ERROR  api      app-1   db connection refused                  ← new │
│   ▸ 14:58:13.118  ERROR  api      app-2   db connection refused                        │
│   ▸ 14:58:11.882  ERROR  api      app-1   timeout waiting for upstream                 │
│   ▸ ...                                                                                │
│                                                                                        │
│   [ ⏸ Pause ]   [ Clear ]   [ ⏹ Stop tail ]              Keeps the newest 500 events   │
│                                                                                        │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

Same search-bar autocomplete as Search. Filter changes mid-stream send a replacement subscription; stream uninterrupted. No facet sidebar (facets derived from sealed segments would be stale for streaming). Start tail is disabled while the search bar is empty.

Rows are search result rows: the start of the message, a size tag over 4KB, and the whole event loaded from `/ui/event/{id}` on open; the list keeps the newest 500 (#142). The counts beside the status come from the server's status frames. While sampled, a chip and a warning notice say about 1 in how many are shown and how many were not; queue drops get their own line. Pause pauses the server, and the notice counts the matches while paused, with a Resume button; Stop tail ends the subscription on the server. The sample is "1 in N", or a percentage from 50% up.

### 14.4 Admin view (`GET /admin`)

The Admin view is split into underline tabs under the top bar, each its own server-rendered page at its own URL (#124): **Overview** (`/admin`: Storage, Retention policy, Archive backend), **Segments** (`/admin/segments`: the segment list and Import segment), **Facets** (`/admin/facets`), **Sources** (`/admin/sources`, #160), **Users** (`/admin/users`, only with sign-in on) and **Audit log** (`/admin/audit`). #157 moved the Alerts tab to the top-level Alerts page (§14.5); `/admin/alerts` redirects there with a `308`. Each tab is a plain link, the current one marked `aria-current="page"`, so the tabs work without JavaScript and a link or bookmark opens that tab. Each page renders only its own tab's sections. The strip scrolls sideways when it is wider than the screen.

**Overview tab, S3 backend variant:**

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│  [ top bar ]                                                                           │
├────────────────────────────────────────────────────────────────────────────────────────┤
│   Overview    Alerts (1)    Segments    Facets                                         │
│   ════════                                                                             │
├────────────────────────────────────────────────────────────────────────────────────────┤
│                                                                                        │
│   Storage                                                                              │
│   ─────────────────────────────────────────────────────────────────────────────────    │
│     Active segment:      1.4 GB    (current hour: 2026-05-12 14:00–15:00 UTC)          │
│     Sealed local:        2.6 GB    (24 segments)                                       │
│     Rehydrated:          1.1 GB    (6 segments, evicts in 4–7 days)                    │
│     Archived only:       —         (458 segments off-host)                             │
│     Total local:         5.1 GB    (of 20 GB cap)                                      │
│                                                                                        │
│   Retention policy                                         [ Dry run ]   [ Run now ]   │
│   ─────────────────────────────────────────────────────────────────────────────────    │
│     Setting                 Value      Source                                          │
│     Max age                 30d        set here                          [ Edit ]      │
│     Max disk size           20GB       set in config file                              │
│     Archive before delete   yes        default                           [ Edit ]      │
│     Changed by alice 2 days ago · Checked every 5m                                     │
│                                                                                        │
│   Archive backend                                                                      │
│   ─────────────────────────────────────────────────────────────────────────────────    │
│     Type:        S3 (Cloudflare R2)                                                    │
│     Endpoint:    https://abc.r2.cloudflarestorage.com                                  │
│     Bucket:      logs-archive   Prefix: logpond/                                       │
│     Status:      ● reachable (last check 30s ago)                                      │
│     [ Verify archive ]                                                                 │
│                                                                                        │
└────────────────────────────────────────────────────────────────────────────────────────┘
```

**Segments tab:**

```
│   Segments                          [ Filter: All ▼ ]   [ + Import segment ]           │
│   ─────────────────────────────────────────────────────────────────────────────────    │
│   ID              State        Time range                Rows     Size    Action       │
│   202605121400   active        14:00–15:00 (current)     1.39M    1.4G    —            │
│   202605121300   sealed        13:00–14:00               3.60M    181M    [Archive]    │
│   ...                                                                                  │
```

**Facets tab:**

```
│   Facets                                          [ + Add facet ]                      │
│   ─────────────────────────────────────────────────────────────────────────────────    │
│   Name        Field                       Label       Cap     Source     Action        │
│   service     service                     Service     100     built-in   [Edit cap]    │
│   level       level                       Level       10      built-in   [Edit cap]    │
│                                                       config wins, UI 25 ignored       │
│   host        host                        Host        50      built-in   [Edit cap]    │
│   source      source                      Source      50      built-in   [Edit cap]    │
│   endpoint    attributes.http.endpoint    Endpoint    100     config     —             │
│   user_id     attributes.user.id          User ID     25      ui         [Edit][Del]   │
│   region      attributes.region           Region      20      ui         [Edit][Del]   │
│                                                                                        │
│   Segment sample size: 24   [ Edit ]                                                   │
│                                                                                        │
│   Promoted fields  2 of 32                                    [ + Promote field ]      │
│   ─────────────────────────────────────────────────────────────────────────────────    │
│   Field                          Type      Source                     Actions          │
│   attributes.http.status_code    number    config                     —                │
│   attributes.region              string    UI                         [Edit]           │
│   attributes.Http.Status_Code    string    UI  config says number;    [Edit]           │
│                                                config wins                             │
```

**Script backend variant** (the Overview tab's Archive backend section replaces the S3 version):

```
│   Archive backend                                                                      │
│   ─────────────────────────────────────────────────────────────────────────────────    │
│     Type:        Script                                                                │
│     Path:        /etc/logpond/scripts/archive.sh                                       │
│     Capabilities: archive ✓   verify ✓   retrieve ✗                                    │
│     Status:      ● ready (last invocation 5m ago, exit 0)                              │
│     [ Verify archive ]   [ Test invocation ]                                           │
```

When `retrieve` is unsupported (as shown above), the `[ Get ]` action on archived segments in the segment table is disabled with a tooltip explaining the operator should sideload manually.

Facets pane lists all facets with kind (built-in/config/ui) and source. UI facets show Edit/Del; built-in facets show Edit cap, which adds a cap input to the row (empty when no UI cap is stored, with the fallback as placeholder; saving it empty removes the UI cap), and a "config wins, UI N ignored" badge when config overrides a stored UI cap (#155); config facets show — (edit the source config).

**Users tab** (#157, §7.14; `/admin/users`):

```
Users                                                                        [ Add ]
People ───────────────────────────────────────────    ┌ vera ─────────────────────────┐
(AD) admin     Admin    active          seen 2m ago   │ Viewer · New password          │
(VE) vera      Viewer   new password    never         │ Created by admin, 10:02        │
Service accounts ─────────────────────────────────    │ [Reset password] [Disable]     │
(PR) prometheus Viewer  1 token         used 15s ago  │ [Delete]                       │
                                                      └────────────────────────────────┘
```

Add asks for a username, People or Service account, a role and an initial password (with Generate). The detail edits the role, resets the password, disables or enables, lists tokens (and creates them for service accounts) and deletes after typing the username.

**Retention policy section** (#158, §7.8, §13.34; Overview tab). A table of the three fields with each value and its source: set in config file or set in env var (read-only, with the key or variable to change), set here, or default. A stored value that config overrides shows "config file wins, UI 30d ignored" and a Remove UI value button. With no limit anywhere, a warning line says nothing is archived or deleted. Edit opens one row at a time (a number and a unit, or No limit; a checkbox for archive before delete) and Review swaps in the preview: three tiles (leaves local disk, archived first, deleted with no archive copy), where the oldest local data moves, the 50 oldest affected segments, and Back and Save policy. Save asks in place per the confirmation degree: nothing, a confirm block, or a block with a checkbox naming what is deleted for good. Reset to config goes through the same review. At phone width the rows stack. The section is swapped as a whole into `#retention-policy` by `/ui/admin/retention/policy` and its `preview`, `{field}` and reset routes; a refused save answers 200 with the message in place.

**Sources tab** (#160, §7.1.5, §13.33; `/admin/sources`). Since #159 a configured source's detail has two sections, **Tokens** and **Extraction rules** (`?tab=rules`, §13.35):

```
default  POST /ingest/default                                        [Edit rules]
Tokens 2   Extraction rules [1 conflict]
Field      Paths, tried in order     Set by        Latest 20 events
timestamp  1 timestamp  2 ts         config file   20 matched
level      not set                   not set       0 matched · 20 fall back to info
service    1 app  2 service          UI  Jan 2     19 matched · 1 left empty
Version 3 · Jan 2 by admin   [History] [Copy as YAML]
```

Edit rules replaces the table with a form (a numbered input per path with its hit count, up, down and remove, + Add path, Reset), a preview of the latest stored events and of pasted lines with changed and missed events first, the sample's JSON with keys to click, and Copy as YAML, Cancel and Save rules. History lists the kept versions with Preview and Restore. A source not in the config shows its stored rules as inactive, with Copy as YAML and Delete rules.

The token section:

```
Sources                       ┌ default  POST /ingest/default          [+ Create token] ┐
default                       │ [on] Require a token · Always on: the config has tokens  │
  token required · 4 active   │ Tokens: fluent-bit  lpk_live_4f8a…  Jan 2  6 days ago    │
  [1 conflict]                │         [Rename] [Revoke]                                │
web                           │ From config: config file  #3e1a07c2  2 min ago           │
  open · no tokens            │ Revoked: old-collector  5 days left  [Restore]           │
Not in config                 └──────────────────────────────────────────────────────────┘
staging  1 inactive token
```

Create opens a flyout that asks for a label and then shows the secret once with Copy. Revoke and the switch ask first; turning the switch on lists the active tokens with their last use. A source not in the config shows its tokens with Delete only.

**Audit log tab** (#157, §7.15; `/admin/audit`):

```
[ Last 7 days ⌄ ] [ who:admin action:user.*                    ] [ Search ] [ Export CSV ]
Who ▾  Action ▾  Result ▾
Time       Who     Action        Target      Result
10:02:11   admin   user.update   user vera   success        → side panel: before/after, request, IP
```

### 14.5 Alerts page (`GET /alerts`)

#157 moved #80's Alerts tab here, a top-level page linked from the top bar. With sign-in on, the list is grouped into Yours, Others ("by <name>") and Before sign-in, with All / Mine at the top.

```
Alerts                                       Checked every minute   [ Send test to all ]
───────────────────────────────────────────────────────────────────────────────────────────────────────
Query              Rule          State       Last check    Send to
Worker errors      > 50 in 5m    Triggered   14:32 · 73    Webhook · hooks.example.com   [Send test] [Edit]
Ingest heartbeat   < 1 in 10m    OK          14:32 · 418   Script · alert.sh             [Send test] [Edit]
```

The query name links to its search over the alert's window. States are OK, Triggered, Error (the last check failed; the error is in the tooltip) and Off (disabled). Edit opens the rule in place, with Enabled, Delete alert, Cancel and Save. Webhooks show only their host. The list refreshes every 30s while no editor is open.

## 15. Deployment on Dokku

### 15.1 Overview

Logpond runs as a standard Dokku app. Dokku's `logs` plugin includes built-in Vector support: setting a `vector-sink` (globally or per-app) starts a Vector container that ships Docker container logs to the configured sink. We configure that sink to point at Logpond's HTTP ingest endpoint.

The Dokku Vector source emits one event per log line with these fields:

| Field                       | Description                                                  |
| --------------------------- | ------------------------------------------------------------ |
| `message`                   | The log line itself                                          |
| `container_name`            | Docker container name (Dokku-generated, like `web.1.<hash>`) |
| `container_id`              | Docker container ID                                          |
| `image`                     | Image name                                                   |
| `host`                      | The Dokku host's hostname                                    |
| `label`                     | Docker labels; the `com.dokku.app-name` key is the Dokku app name (e.g., `myapp`) |
| `timestamp`                 | Time Docker received the log line                            |

### 15.2 Deploying Logpond as a Dokku app

**Step 1: Create the app and storage.**

```bash
dokku apps:create logpond
dokku domains:set logpond logpond.example.com

dokku storage:ensure-directory logpond
dokku storage:mount logpond /var/lib/dokku/data/storage/logpond:/data
```

**Step 2: Set environment variables.**

Minimum useful configuration with S3 (Cloudflare R2):

```bash
dokku config:set logpond \
  LOGPOND_AUTH_ALLOWED_HOSTS=logpond.example.com \
  LOGPOND_LOG_LEVEL=info \
  LOGPOND_RETENTION_MAX_AGE=30d \
  LOGPOND_RETENTION_MAX_SIZE=10GB \
  LOGPOND_ARCHIVE_BACKEND=s3 \
  LOGPOND_ARCHIVE_S3_ENDPOINT=https://abc.r2.cloudflarestorage.com \
  LOGPOND_ARCHIVE_S3_BUCKET=logs-archive \
  LOGPOND_ARCHIVE_S3_PREFIX=logpond/ \
  LOGPOND_ARCHIVE_S3_REGION=auto \
  LOGPOND_ARCHIVE_S3_ACCESS_KEY_ID=... \
  LOGPOND_ARCHIVE_S3_SECRET_ACCESS_KEY=... \
  LOGPOND_SOURCES_JSON='[{"name":"dokku","extract":{"timestamp":["timestamp"],"message":["message"],"service":["label.\"com.dokku.app-name\""],"host":["host"]}}]' \
  LOGPOND_FACETS_JSON='[{"name":"container","field":"attributes.container_name","display_label":"Container","cardinality_cap":50}]'
```

`LOGPOND_AUTH_ALLOWED_HOSTS` lists the app's domains: with sign-in off, Logpond answers other host names with `403 host_not_allowed` (#412).

`LOGPOND_SOURCES_JSON` defines a source named `dokku` that extracts `service` from `label."com.dokku.app-name"` (a quoted segment, since the label key contains dots) - this is what makes Dokku app names show up as the `service` facet.

For script-backend instead of S3:

```bash
dokku config:set logpond \
  LOGPOND_ARCHIVE_BACKEND=script \
  LOGPOND_ARCHIVE_SCRIPT_PATH=/etc/logpond/scripts/archive.sh \
  LOGPOND_ARCHIVE_SCRIPT_TIMEOUT=600s \
  LOGPOND_ARCHIVE_SCRIPT_ENV__RESTIC_REPOSITORY=sftp:backup.example.com:/srv/logpond \
  LOGPOND_ARCHIVE_SCRIPT_ENV__RESTIC_PASSWORD=...
```

**Step 3: Deploy.**

```bash
git init logpond-deploy && cd logpond-deploy
echo "FROM dokku/logpond:v1.0.0" > Dockerfile
git add . && git commit -m "deploy logpond"
git remote add dokku dokku@dokku.example.com:logpond
git push dokku main
```

**Step 4 (script backend only): mount the script.**

```bash
sudo mkdir -p /var/lib/dokku/data/storage/logpond-scripts
sudo cp ~/my-archive.sh /var/lib/dokku/data/storage/logpond-scripts/archive.sh
sudo chmod +x /var/lib/dokku/data/storage/logpond-scripts/archive.sh
dokku storage:mount logpond /var/lib/dokku/data/storage/logpond-scripts:/etc/logpond/scripts
```

If the script needs additional tools, extend the base image:

```dockerfile
FROM dokku/logpond:v1.0.0
RUN apk add --no-cache restic
```

**Step 5: Verify.**

```bash
curl https://logpond.example.com/healthz
open https://logpond.example.com/
```

### 15.3 Configuring Dokku to ship logs to Logpond

**Step 1: Set the Vector sink.**

```bash
dokku logs:set --global vector-sink \
  "http://?uri=http://logpond.example.com/ingest/dokku&encoding[codec]=json&framing[method]=newline_delimited&compression=gzip&batch[max_events]=500&batch[timeout_secs]=1"
```

The DSN options:

- `uri=http://logpond.example.com/ingest/dokku` — the Logpond ingest endpoint. The `dokku` suffix matches the source name in `LOGPOND_SOURCES_JSON`.
- `encoding[codec]=json` — JSON events, one per line.
- `framing[method]=newline_delimited` — NDJSON framing.
- `compression=gzip` — compress.
- `batch[max_events]=500&batch[timeout_secs]=1` — batch up to 500 events or 1s.

**Step 2: Start the Vector container.**

```bash
dokku logs:vector-start
```

**Step 3: Verify shipping.**

```bash
dokku logs:vector-logs --tail
curl https://logpond.example.com/metrics | grep logpond_ingest
```

Open the Search view, set time range to "Last 15 minutes," and events should appear with `service` set to Dokku app names.

### 15.4 Avoiding the Logpond → Logpond feedback loop

The global vector-sink ships logs from every Docker container, including Logpond. Three ways to break the loop:

**A. Per-app sinks (recommended).**

```bash
dokku logs:set web-app vector-sink "http://?uri=http://logpond..."
dokku logs:set api-app vector-sink "http://?uri=http://logpond..."
# do not set vector-sink on the logpond app itself
```

**B. Blackhole Logpond's logs.**

```bash
dokku logs:set logpond vector-sink "blackhole://?"
```

**C. Quiet Logpond's logging.**

```bash
dokku config:set logpond LOGPOND_LOG_LEVEL=warn
```

Per-app sinks (A) is the cleanest.

### 15.5 Filter dimensions in practice

With the configuration above, the Search view's sidebar shows:

- **Service** — the Dokku app name (`web-app`, `api-app`, etc.).
- **Level** — from app structured logs or fallback `info`.
- **Host** — Dokku host hostname.
- **Source** — always `dokku` with this config.
- **Container** (custom facet from §15.2) — Dokku process container name.

A typical investigation query in the search bar:

```
service:api-app level:(error OR warn) @container_name:web*
```

If the underlying app emits structured JSON, those fields become queryable as `@field` paths.

### 15.6 Upgrading

```bash
echo "FROM dokku/logpond:v1.1.0" > Dockerfile
git add . && git commit -m "upgrade to 1.9.0"
git push dokku main
```

Catalog, segments, and saved queries are forward-compatible between minor versions.

### 15.7 Backup considerations

The `/data` volume contains segments, the catalog, and rehydrated segments. To back up:

- Sealed and archived segments are already off-host — no separate backup needed.
- The active segment is volatile; loss bounded by Vector's disk buffer.
- The catalog (`/data/catalog.db`) is the only file that needs explicit backup. Small (<100MB typically). Back up `/var/lib/dokku/data/storage/logpond/catalog.db` with your regular host backup.

Catalog rebuild from scratch is supported: on startup, Logpond scans `/data/segments/` and reconciles. Archived segments are rediscovered via the backend's list mechanism. Slower than restoring the catalog file.

## 16. Resolved trade-offs index

- **Ingest skips bad lines** instead of failing the batch (§7.1).
- **Level normalization collapses severities** into four buckets (§7.1).
- **Extracted fields removed from `attributes`** instead of duplicated (§7.1).
- **Promoted attributes kept in `attributes`** as well as their column, computed at sealing (§7.2).
- **Late arrivals written to current segment** instead of re-opening sealed segment (§7.2).
- **Lenient type coercion** on attribute filters (§7.3.4).
- **Time-range cap of 7 days** instead of unbounded scans (§7.3.4).
- **Facets sampled from N most recent overlapping segments** instead of full scans (§7.4.3).
- **UI-managed facets stored in the catalog** instead of config-only (§7.4.2).
- **Rehydrated segments count toward `max_size`**, and go first, instead of being exempt (§7.8).
- **Sideload overlapping segments** accepted instead of rejected (§7.10).
- **Script backends sacrifice service-side verification** for operator flexibility (§7.9.3).
- **5s fsync interval** instead of per-write fsync (§8.3).
- **No build step / no SPA framework** — accepts more imperative JS for complex components in exchange for deployment simplicity (§11.1).
- **Pixel-exact spacing** ignores user browser-zoom for layout density (§12.4).
- **Undelivered alert notifications retry at the next check** instead of on their own schedule (§7.13).
- **Built-in, opt-in sign-in with two roles** instead of leaving UI auth to a reverse proxy (§7.14).
- **Search pages and API results cut long bodies** and fetch the whole event by id on expand, instead of shipping every body in full (§13.4, §13.32).

## 17. Open questions

- **Event size assumption.** Sizing assumes ~500 bytes/event average. Real-world Dokku logs may average higher.
- **DuckDB FTS extension availability.** Needs verification during prototyping.
- **zstd compression CPU cost.** #162 measured level 3 against level 1 on the seal of an hour of 1KB events and moved to level 1 (§8.1, §8.5); revisit if sealed disk use matters more than seal time.
- **Attribute-filter query latency.** Validate with users. Promoting frequently filtered attributes to columns (§7.2) is the operator's lever.
- **Watched directory polling interval (30s).** Tune based on operator feedback.
- **Archive script probe mechanism.** Re-evaluate whether to require probes for capability detection.
- **Facet sample size default (24).** May need adjustment based on real-world segment counts.
- **High-cardinality facets.** No automatic detection; may need a future heuristic.
- **Search-bar autocomplete on touch devices.** Tab-completion doesn't translate; UX needs validation on mobile.
- **Advanced filter-tree editor complexity.** May trigger the Preact + htm escape hatch (§11.6).

## 18. Future enhancements (post-v1)

- Multi-tenant data isolation. (Per-source authentication tokens shipped in v1.x — see §7.1.5.)
- OAuth / OIDC sign-in for the web UI (proxy-header sign-in covers SSO through an auth proxy; §7.14).
- Per-segment FTS indexes for faster substring search.
- Automatic facet discovery.
- Additional ingest protocols (OTLP, syslog, raw socket).
- Server-side parsing for sources where running Vector is impractical.
- Multi-node clustering.
- Field-level access control and PII redaction at ingest.
- Multiple archive backends configured simultaneously.

The search-workflow features previously listed here (shareable URLs, view in context, row quick filters, search to live tail handoff, event-count histogram, and export) are v1 scope in §7.12. Saved queries in the UI are part of the search view (§14.2). Configurable attribute promotion, also listed here before, is `promoted_attributes` (§7.2, §7.11.1). Alerting on saved-query result counts, also listed here before, is §7.13. The density toggle, also listed here before, is the Display menu (§12.11, §14.1).

## 19. Success criteria

The v1 release is considered successful if:

1. A reference deployment on a 2GB Dokku host can sustain 1,000 events/sec ingest with under 256MB resident memory over a 7-day soak test.
2. Queries spanning one hour of data on core-column filters return in under 500ms p95, including facet computation.
3. Search-suggest and live-count endpoints return in under 100ms p95.
4. The full retention → archive → rehydrate cycle works end-to-end against AWS S3, Cloudflare R2, MinIO, and at least one example archive script (restic).
5. The published Parquet output is readable by `duckdb` and `pyarrow` without the service running.
6. A new user can stand up the service on Dokku and ship logs from their Dokku apps in under 30 minutes following §15.
7. The Datadog-style search bar is usable without consulting the syntax docs for common queries.
8. The UI respects the operating system's light/dark preference on first load and lets the user override.
9. Custom facets configured via the admin UI persist across restarts and surface in autocomplete and the sidebar immediately.
10. The total client-side asset payload stays under approximately 60KB gzipped, and the UI loads with no build step in the deployment pipeline.
