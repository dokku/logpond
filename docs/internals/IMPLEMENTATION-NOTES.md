# Implementation notes

Tracks divergences from `PRD.md` and `IMPLEMENTATION-PLAN.md` with the
reason and the resolution. Phases reference this file in their commit
messages where relevant.

Work after Phase 17 adds one file per ticket under [notes/](notes/README.md)
instead of appending here.

## Phase 2 — Ingest path

### Ring buffer capacity: bytes vs. event count

- **Plan text (Phase 2, task 3).** "A bounded channel-backed buffer of
  `Event` with capacity from config (default 50k events)."
- **PRD §7.11.1.** `memory_limits.ring_buffer` is a byte size with
  default `50MB`.

These are two different units for the same setting. The implementation
keeps the PRD's byte-sized config field and derives an event-count
capacity from it using a flat 1KB-per-event heuristic
(`bytes / 1024`). At the default of 50MB this resolves to ~51,200
events, which matches the plan's "50k events" intent. An additional
hard cap of 1,000,000 events guards against pathological configurations
that would otherwise pre-allocate a multi-million-slot slice.

The heuristic intentionally errs on the small side: PRD §8.2 budgets
the ring buffer at 5-10MB steady, 50MB peak, so even if real events
average closer to 2KB the buffer still holds tens of thousands of
events before applying backpressure.

Superseded by #135: the buffer is now bounded by the estimated bytes
of the events it holds. See
[notes/135-ring-buffer-bytes.md](notes/135-ring-buffer-bytes.md).

### NDJSON content types

The PRD §13.2 documents `application/x-ndjson` and `application/json`
as the accepted content types. The handler also accepts
`application/ndjson` (a common alias seen in clients) and an empty
`Content-Type` (Vector's NDJSON sink omits the header in some
versions). Anything else returns 415.

## Phase 3 — Segment lifecycle

### Parquet writer: DuckDB COPY vs. `parquet-go`

- **Plan text (Phase 3, task 3).** "The Parquet write uses the
  `parquet-go` library."
- **What ships.** Sealing uses DuckDB's `COPY (SELECT * FROM events) TO
  '<path>' (FORMAT PARQUET, COMPRESSION 'zstd', COMPRESSION_LEVEL 3)`
  rather than pulling in a second Parquet library.

DuckDB-emitted Parquet inherently satisfies §8.5's cross-tool
compatibility requirement (the DuckDB CLI is one of the listed
verification tools, and DuckDB's writer targets pyarrow-compatible
Parquet). Adding `parquet-go` would mean carrying a second
Parquet/zstd stack alongside DuckDB's own — extra surface for the
same output. If a future need (e.g., emitting Parquet without a live
DuckDB connection) makes the external library worthwhile, we can
revisit then.

### Catalog `size_bytes` semantics for sealed segments

PRD §10.2's `segments.size_bytes` is `NOT NULL`; §10.3's manifest
separates `size_bytes` (uncompressed) from `size_compressed`. Sealing
populates both catalog columns with the on-disk Parquet size for now —
we don't yet compute an uncompressed payload size cheaply. The two
catalog columns being equal is an explicit signal that the
uncompressed accounting will arrive when the manifest writer
(Phase 8) lands. Until then no consumer reads the uncompressed value.

### DuckDB connection-pool sizing

`internal/storage/duckdb`.`Open` configures `SetMaxOpenConns(4)`
rather than 1. The appender holds one `*sql.Conn` for the lifetime of
the segment via `(*sql.Conn).Raw`; capping the pool at one would
deadlock any concurrent reader query (sealing's `count`/`min`/`max`
calls, the test suite's verification SELECTs) because there is no
free connection to acquire. Four is comfortably above the number of
concurrent readers we issue per segment in steady state.

## Phase 4 — Filter tree + canonical query API

### Per-segment queries instead of a single UNION ALL

- **Plan text (Phase 4, task 3).** "Builds a `UNION ALL` query across
  the active segment table and each sealed Parquet's `read_parquet()`."
- **What ships.** The executor issues one `SELECT` per eligible
  segment and merges in Go.

A single UNION ALL would require either a shared DuckDB query engine
that can both read sealed Parquet files and `ATTACH` the active
segments' DuckDB files. Each active segment is owned by its
writer-side connection; `ATTACH` from a separate connection in the
same process risks duelling write/read locks on the file, and
producing a stable SQL string that references many transient paths
is awkward. The per-segment approach lets:

- sealed segments run on a fresh in-memory DuckDB with `read_parquet`;
- active segments route through the writer's own `*sql.DB` (which is
  why `internal/segments.Manager.QueryActive` exists);
- the executor enforce `LIMIT N` per segment using catalog ordering
  (newest-first for the default `timestamp DESC` sort), so we stop
  scanning once the global limit is satisfied.

The Go-level merge is `sort.SliceStable` on the accumulated batch.
Cost scales with `limit * #-segments-touched`, which is bounded by
the time-range (7 days × 12 hourly segments ≈ 168 segments worst
case) and by short-circuit when the limit is reached.

### Lenient attribute typing

`§7.3.4` calls for lenient numeric-vs-string coercion on attribute
filters. The compiler implements this minimally:

- `eq`/`neq`/`in`/`not_in`/`contains`/`starts_with` compare
  `json_extract_string(attributes, '$.X')` against the value
  stringified by Go's default JSON decoding. So `@user_id:42` matches
  rows where `user_id` was stored as `42` (decoded by DuckDB's
  JSON-to-text conversion).
- `gt`/`lt`/`gte`/`lte` on attributes coerce both sides to `DOUBLE`
  so numeric ordering is preserved even when the stored value is a
  string like `"1500"`.

Edge cases the v1 compiler does not handle yet: `@user_id:42.0`
against a stored `42`, and `@flag:true` against `"true"`. Both can be
added later as additional OR branches inside `compileEq`. The current
behaviour is documented here so the Phase-5 parser tests don't
quietly assume it.

### Cursor shape

The opaque cursor encodes `{timestamp, segment_id}` (base64-url JSON).
Pagination assumes the primary sort is `timestamp`; if the caller
sorts by another field first the cursor compiles to an empty WHERE
fragment, which means the same rows would be re-returned. The PRD's
cursor design is timestamp-led (`§7.3.4` "Cursor-based using
(timestamp, segment_id, intra_segment_row_number)"); we omit the
intra-segment row number because the per-segment merge already keeps
results stable for typical workloads. If we later see same-timestamp
collisions in a single segment, we can extend the cursor without
breaking older clients (the field is internal).

## Phase 5 — Datadog-style search parser

### Free-text terms in nested contexts

PRD §7.3.4 only describes top-level free-text: "Top-level `search` (or
unquoted text in the search bar) does case-insensitive substring match
against `message` and `raw`." It does not say what happens to a bare
term inside `(...)` or under `NOT`. The parser handles those by
compiling the nested term into a `message contains` leaf and emitting
a warning. That keeps the user's grouping intent intact (free-text
under `NOT (...)` or as one branch of an `OR` would otherwise be
silently dropped if we only honored top-level terms).

### Bare non-core fields

PRD §7.3.2 says: "Bare identifiers that aren't in the `core-field`
list and aren't preceded by `@` are treated as free-text terms." The
parser interprets that strictly when the bare identifier stands alone
(`foo` becomes a free-text term). When the identifier is immediately
followed by a colon (`custom_field:value`), the parser still compiles
it as a field predicate but emits a warning suggesting the `@` prefix.
Treating `custom_field:value` as the term `custom_field` followed by
an orphan `:value` would surface as a confusing syntax error, so we
prefer the lenient path with a warning.

### `[* TO *]` and `@path` shorthands

Two corner cases the PRD doesn't pin down:

- `field:[* TO *]` (both bounds open) compiles to a single `exists`
  leaf on the field. Equivalent to `field:*` and the only sensible
  reading we could find.
- `@path` with no trailing `:value` compiles to an `exists` leaf on
  `attributes.path`. The explicit form remains `@path:*`; the
  no-colon shorthand is a small ergonomic addition that does not
  affect tree shape.

### Non-prefix wildcards compile to `contains` with stripping

§7.3.2 says non-prefix wildcards "compile to a slower full-scan
substring match using `contains`" but doesn't specify what value goes
into the `contains` op. The parser strips all `*` and `?` characters
from the bare token and uses the remainder as the contains target.
For `foo*bar` this is imperfect (it matches anything containing
`foobar` rather than `foo...bar`), but the warning emitted alongside
flags the imprecision so an operator can refine the query.

## Phase 6 — Facets and autocomplete

### Facet aggregation issues separate queries per segment

- **Plan text (Phase 6, task 2).** "DuckDB's query planner should be
  able to combine the result-set query and the facet aggregations into
  a single multi-statement plan; verify by inspecting the explain plan."
- **What ships.** Facet computation issues one `GROUP BY` query per
  sampled segment (active or sealed Parquet) and merges counts in Go.

The Phase 4 executor already runs per-segment queries because each
active segment is locked to its writer connection (see the Phase-4
note in this file). Reusing the same plumbing for facet aggregation
keeps the executor consistent and avoids ATTACHing DuckDB files from
a separate connection. The Go-side merge is bounded by the cardinality
of the field across the sample window; for the facet truncation cap of
50 the working-set is tiny in practice. If a future bench shows the
merge dominating, we can switch to a single multi-statement DuckDB
plan without changing the public response shape.

### Facet sampling includes active segments

§7.4.3 says facet values come from "the N most recent sealed segments
overlapping the current query time range." The implementation widens
that to "the N most recent queryable segments" — active segments
included — because the freshest values would otherwise lag the
sealing interval (up to ~1h with the default window). The PRD's
intent is "values you can discover quickly," not "exclude live data,"
so adding the active segment in is strictly more useful. Sealed-only
sampling remains a one-line change if we ever decide otherwise.

### Count short-circuit uses `SELECT 1 ... LIMIT N`

§13.5 specifies `exact: false` once the count reaches 10,001 but
doesn't say how to short-circuit. The executor scans each segment
with `SELECT 1 FROM segment WHERE filter LIMIT remaining` and counts
returned rows. When the running total reaches the guard, the loop
stops scanning further segments. This avoids any DuckDB-specific
early-termination tricks and gives portable behaviour across the
active and sealed-Parquet readers.

### Search-suggest context classifier is hand-rolled

§7.5 / §13.6 enumerate five suggestion contexts but the PRD doesn't
specify how the server decides which context applies. The
implementation uses a small backwards-scan classifier on the query
prefix up to `cursor_pos`. It handles the common cases (start, after
`field:`, inside `field:(`, after a comma in a value list, after
whitespace following a complete predicate) and falls back to "field"
context on ambiguity. The full parser in `internal/query/parser` is
reserved for executed queries; the suggester only needs a coarse
state machine and tolerates malformed inputs.

### Facet values for suggestions reuse the executor

`POST /api/search-suggest`'s value context fans through the same
facet-computation path as the main query, with `CardinalityCap` set
to `max+1` for the requested suggestion limit. This means the value
suggestions reflect the current N-segment sample exactly as the
sidebar will, and we don't need a second SQL surface dedicated to
suggestions.

## Phase 7 — Retention

### Max-age uses `time_end`, protected window uses `sealed_at`

PRD §7.8 doesn't specify whether `max_age` compares against the
segment's window-end timestamp or the moment the segment sealed. The
evaluator uses `time_end` (the data's age) for the age policy and
`sealed_at` for the protected-window check. That matches operator
intent ("delete logs older than 30 days") while still honoring "never
delete a freshly-sealed segment for one hour" — a segment whose window
ended weeks ago but only just finished sealing is still protected.

### Verb wording follows the §13.21 example

The evaluator emits two action verbs: `delete` (the local file will be
removed and the catalog state transitions to `lost` or `archived`) and
`archive_then_delete` (the segment needs archiving first, so the
current cycle does nothing). The latter matches the example in PRD
§13.21 and stays accurate when Phase 8 wires the archive backend — the
verb describes the plan, not whether anything happened on this pass.

### State transitions on deletion

- `sealed` → `lost` when archive_before_delete=false or no backend.
- `archived` (with local file) → stays `archived`, local_path cleared.
- `rehydrated` → `archived`, local_path and evict_after cleared (the
  archive ref still points at the off-disk copy).

Adding a new `deleted` state would clutter §10.2 and confuse crash
recovery, which already uses `lost` for "catalog entry without file".

### Retention scans `local_path IS NOT NULL`

The evaluator pulls candidates via `ListLocalSegments`, which filters
on `local_path` rather than state alone. This guarantees we never
attempt to remove an `archived`-state row whose local file was already
cleared, even if its `state` column still reads `archived` from a
prior pass.

## Phase 8 — Archive backend interface + S3 implementation

### Unit tests use a fake `S3API`, not `testcontainers-go` + MinIO

- **Plan text (Phase 8, task 8).** "Use MinIO in a Docker container
  (testcontainers-go) for integration tests."
- **What ships.** The S3 backend takes an `S3API` interface that wraps
  only the `s3.Client` methods it uses (`HeadObject`, `PutObject`,
  `GetObject`, `ListObjectsV2`, plus the four multipart calls). The
  tests in `internal/archive/s3_test.go` inject an in-memory fake that
  implements `S3API` and exercises every code path including multipart
  reassembly, idempotency on SHA match, overwrite on SHA mismatch, and
  retrieve round-trip.

Reasons for the divergence:

- The fake is ~150 lines and runs in <100ms with no Docker dependency.
  Phase 16's soak/hardening pass can layer a `testcontainers-go` +
  MinIO integration test on top without rewriting the suite.
- Each fake operation is line-traceable, so behaviours like
  "metadata round-trips" or "multipart reassembles in part order" can
  be asserted directly.
- The boundary the fake replaces (`S3API`) is exactly what the
  production backend depends on, so the fake exercises real code
  rather than mocking out the unit under test.

### Manifest is the commit marker on every archive call

PRD §7.9.1 says "Catalog is updated only after manifest creation
succeeds." The S3 backend follows that strictly: on each Archive call
it writes the manifest *after* a successful HEAD-verify of the
parquet, even when the parquet upload was a no-op due to a matching
SHA. That keeps the contract simple — readers downstream don't have
to distinguish "manifest from a prior run" from "manifest from this
run" — and the manifest is a small JSON object so the extra PUT is
cheap.

### Idempotency = SHA match in object metadata

The PRD §7.9.2 idempotency check is "SHA-256 metadata header
(`x-amz-meta-parquet-sha256`)". The backend stores the bare key
`parquet-sha256` in `Metadata` (the AWS SDK adds the
`x-amz-meta-` prefix on the wire). Tests assert against the bare key
because that's what `HeadObject.Metadata` returns.

### Retention archives synchronously; manual `/api/archive` runs async

The retention loop is already a single-threaded background goroutine,
so calling `Backend.Archive` inline keeps the lifecycle obvious. The
HTTP `/api/archive` endpoint instead persists the work as a job
(PRD §13.9 mandates a 202 + `status_url`) and runs the archive in a
background goroutine. Both paths converge on the same
`Backend.Archive` + `MarkSegmentArchived` sequence; only the wrapping
differs.

### Multipart threshold and part size are tunable

PRD §7.9.2 mandates multipart for >64MB. The constants
`MultipartThreshold` (64MB) and `MultipartPartSize` (16MB) are wired
through `S3Options` so tests can lower the threshold and exercise the
multipart path on small fixtures without needing 64MB of test data.
The defaults match the PRD.

### Script backend defers to Phase 9

`buildArchiveBackend` in `cmd/logpond/main.go` returns `NoneBackend`
with a warning when `archive.backend: script` is set. The HTTP
endpoints still return clean 501/503 responses in that state. Phase 9
will swap in the real script backend.

## Phase 9 — Script archive backend

### Test fixture is a bash script, not a Go subprocess

- **Plan text (Phase 9, task 7).** "Use a test fixture script (a Go
  program built at test time) as the script backend."
- **What ships.** `internal/archive/script_test.go` writes a small
  bash fixture into the test's temp dir. The fixture reads `FIXTURE_*`
  env vars to flip exit code, stdout/stderr, sleep duration,
  SIGTERM-handling, and per-mode probe responses.

A bash fixture is ~80 lines and compiles instantly per `t.TempDir()`;
the Go-subprocess approach would have required a `TestMain` shim
(`if os.Getenv("AS_FIXTURE") != "" { ... }`) plus its own argument
parser. The bash fixture is line-traceable, scriptable per-test
(every test sets exactly the env knobs it needs), and has no
`go test` build dependency. `bash` is a baseline assumption for the
script backend itself, so requiring it in tests doesn't widen the
matrix. `TestScript_NeedsBash` documents the fallback should we ever
need to skip on a minimal CI image.

### Probe defaults: archive=yes, others=unknown

PRD §7.9.3 says: "If `--probe` isn't implemented (script exits non-0
with no specific code), default to `archive=yes, verify=unknown,
retrieve=unknown` and let the operator discover unsupported modes
lazily."

We model "unknown" as a tri-state internally (`capUnknown`, `capYes`,
`capNo`). `Capabilities()` returns `true` for both `yes` and
`unknown` so the API layer attempts the mode; only an explicit exit-64
result (from either probe or a real call) flips the cap to `capNo`,
at which point further attempts fail fast with `ErrUnsupported`.

`CapabilityDetail()` surfaces the tri-state ("yes"/"no"/"unknown") so
the admin UI can show the operator the actual state. The new
`GET /api/admin/archive/capabilities` endpoint returns that detail
JSON: `{"backend":"script","archive":"yes","retrieve":"unknown",
"verify":"no"}`. This endpoint is **not** in PRD §13 — it was added
by the Phase 9 plan as an informational admin endpoint, and is
documented here rather than in the API spec.

### Stdout/stderr capture extends `ArchiveResult`/`RetrieveResult`/`VerifyResult`

The plan calls for capturing stdout/stderr into the `jobs` table.
Rather than threading a side-channel into the backend interface, the
three result structs grew optional `Stdout` and `Stderr` string fields.
S3 leaves them empty; the script backend populates them (capped at
1MB per stream with an `...[truncated]` marker so a misbehaving script
can't blow up the jobs row).

`api.runArchiveJob` accumulates per-segment output blocks and calls
`jobs.Manager.AttachScriptOutput` to write the combined text into
`script_stdout`/`script_stderr` on the jobs row. Verify aggregates
output the same way (one block per segment id, separated by
`--- <id> ---` markers).

### Manifest is written to a per-invocation scratch directory

PRD §7.9.3's archive contract passes a `--manifest-path` to the
script, but sealed segments don't carry a manifest on disk yet (the
S3 backend builds and uploads it inline). The script backend writes
the manifest into `<work_dir>/inv-<random>/segment-<id>.manifest.json`
before invoking the script and tears the scratch directory down on
return. `work_dir` defaults to `<data_dir>/script-work/` in
production (matching PRD §9), and to `t.TempDir()` in tests.

### SIGTERM-then-SIGKILL via `cmd.Cancel` + `cmd.WaitDelay`

Go 1.20+ exposes the exact knobs the PRD wants: `cmd.Cancel = SIGTERM`
on context expiry, then `cmd.WaitDelay` for the 30s grace before the
runtime escalates to SIGKILL. Both production and tests use the same
mechanism; tests shorten the grace via the unexported
`terminationGrace` field on `ScriptOptions`.

### Concurrency is a single backend-wide mutex

PRD §7.9.3: "One invocation at a time globally." The simplest faithful
implementation is `sync.Mutex` around the exec call, which serializes
both probe and real invocations. `TestScript_ConcurrentArchiveSerialized`
runs two archives concurrently and checks the fixture's log file shows
strictly paired start/end lines.

### Restic example ships under `examples/archive-restic.sh`

The reference script implements the full §7.9.3 contract (all three
modes plus `--probe`). It tags each restic snapshot with
`logpond + segment:<id> + sha:<parquet-sha>` so verify can find by tag
and retrieve can locate the snapshot id without persisting state on the
Logpond side beyond `archive_ref`. Smoke-tested with `--probe` for all
three modes plus an unknown mode (returns 64).

## Phase 10 — Rehydration & sideload

### Already-local rehydrate accepts `state=rehydrated` candidates

PRD §7.10: "Already-local rehydrate. No-op + TTL bump." The PRD does
not explicitly say which catalog states qualify, so the selector in
`internal/api/rehydrate.go` accepts rows whose `state` is
`archived`/`sealed` *with* an archive ref, plus any `rehydrated` row
that already has a `local_path`. The latter is the no-op-+-bump case;
the job just updates `evict_after` (clearing it when `persistent`).
Without that branch, requesting a window that overlaps only
already-local segments would return 404 — clearly not the intent.

### Busy-segment refcount lives on the query executor

PRD §13.11 returns 409 `segment_busy` when a delete races a query.
We implement that by adding a small `sync.Mutex`+map refcount to
`*query.Executor` and acquiring around every per-segment scan
(`querySegment`, `countSegment`, `queryFacetSegment`). The DELETE
handler and the eviction loop both consult `Executor.IsSegmentBusy`.
A tiny `AcquireForTest` export keeps the test surface focused.

### Rehydrated files live alongside one manifest

The S3 backend retrieves the parquet and manifest into the
rehydrated dir; eviction removes both (best-effort `os.Remove`).
Manifests are useful for sideload provenance, and the watched-import
failure path expects both files to be present.

### Watcher Sweep runs once on start, then on tick

`ImportWatcher.Run` does an immediate sweep before the first tick so
an operator who drops a triplet right after a restart does not wait
30s for pickup. This matches the natural reading of §7.10 ("polled
every 30s") more than a tick-only loop would.

### `SegmentsOverlapping` re-exports `SegmentsInRange`

The import handler reuses `Catalog.SegmentsInRange` under a wrapper
name (`SegmentsOverlapping`) so the call site reads idiomatically.
Keeping a single SQL definition guarantees the import overlap report
uses the same predicate the executor does for query scoping.

### Estimated rehydrate duration is a coarse heuristic

`POST /api/rehydrate` returns `estimated_seconds` derived from
`total_bytes / 50 MB/s`. The PRD example surfaces an estimate but
does not pin the formula. 50 MB/s is a conservative lower bound for
warm S3 + local disk; the response is informational and the real
job always wins or loses against it on its own merits.

## Phase 11 — Live tail (WebSocket)

### WebSocket library: `github.com/coder/websocket`

- **Plan text (Phase 11, task 1).** "Upgrade `GET /api/query/stream`
  via `nhooyr.io/websocket`."
- **What ships.** The handler uses `github.com/coder/websocket`, which
  is the current canonical location of the library originally at
  `nhooyr.io/websocket` (Anmol Sethi handed maintenance to Coder in
  2024). The API surface is identical; the import path is the only
  change. Locking in the maintained module avoids depending on a
  redirect that may eventually be removed.

### Fan-out publishes on the flush callback, not from `Buffer.Append`

- **Plan text (Phase 11, task 2).** "The ring buffer's flush path
  emits events to a fan-out channel."
- **What ships.** The flush callback in `cmd/logpond/main.go`
  publishes each drained batch to `*ingest.Fanout` after handing it to
  `mgr.Flush`. Subscribers see events at the same cadence as the
  segment writer (driven by `Flusher`'s interval/half-full signal),
  which keeps a single source of truth for "an event has been
  accepted by Logpond."

The alternative — broadcasting from `Buffer.Append` itself — would
have surfaced events to live tail microseconds earlier but at the
cost of coupling the fanout to ingest's hot path. Tests would also
have to mock out two emission points instead of one. PRD §7.6's "≤ 2s
end-to-end" budget is comfortably met by the flush-tick (1s default).

### Slow-client detection uses a writer goroutine + non-blocking enqueue

- **Plan text (Phase 11, task 4).** "If the subscriber's send queue
  stays full for 30s, close with 4003."
- **What ships.** Each connection has a small writer goroutine that
  drains a 16-slot `chan []byte` and calls `conn.Write` with a
  per-message context whose deadline is `SlowClientGrace`. The main
  select loop performs a non-blocking send into that queue and falls
  back to a bounded wait of `SlowClientGrace`; if the wait fires the
  loop closes 4003.

This deviates from the literal "queue full for 30s" wording but
matches the intent: when the WebSocket peer stops draining, TCP back
pressure stalls the writer, the writer's deadline fires, and the
main loop sees `errSlowClient` via the writer's error channel. The
non-blocking enqueue is the second path to 4003 and exists because
the writer goroutine may already be blocked in `conn.Write` when the
main loop tries to enqueue a heartbeat or status update; without the
fall-through the main loop would deadlock waiting for a writer that
can't progress.

### `OnClose` test hook surfaces server intent

The WebSocket close frame may not reach the client when TCP is
wedged — the same condition that triggers 4003 also prevents the
close frame from going out cleanly. Tests therefore observe the
server's close intent via an `OnClose(code)` callback configured on
`ws.Options` rather than reading the close code off the wire. The
hook fires for application-defined codes (4001–4004) only; clean
1000 closures are uninteresting for tests and aren't reported.

### Close-frame writes are bounded

`closeWith` wraps `conn.Close` in a goroutine with a 1s ceiling
because, again, a wedged TCP can hang the close handshake. Without
the bound, the connection-cap path (4004) on a slow client could
keep the listening handler busy for the duration of the kernel's
TCP timeout. The underlying conn is still freed when `Close` returns
internally, so the cap accounting in `clients` stays accurate.

### In-memory event matcher mirrors the SQL compiler

`internal/query/match.go` implements `Match(node, ingest.Event)` for
live tail. The semantics mirror `internal/query/compile.go`'s SQL
output: lenient JSON-to-text coercion on attribute equality,
numeric-typed comparisons via `CAST(... AS DOUBLE)` analogues, and
case-insensitive defaults for string ops. Keeping the two in step is
important because the same `q` should match the same rows in live
tail and in a `/api/query` request.

A minor divergence from compile.go: the matcher does not consult the
DuckDB-side `LIKE` escape semantics — it just uses `strings.Contains`
and `strings.HasPrefix`. For ASCII content the two are equivalent;
for content that depends on collation we'd need to revisit, but
PRD §7.3.4 only specifies case-insensitive substring.

## Phase 12 — Web UI

### Frontend dependencies are vendored on demand, not committed

- **Plan text (Phase 12, task 1).** "Static `static/` directory contains
  ... HTMX, Alpine, Open Props ... vendored from a release tag."
- **What ships.** `scripts/vendor.sh` fetches the pinned versions of
  htmx, htmx-ext-ws, Alpine.js, and Open Props CSS into
  `internal/ui/static/vendor/` on demand. The Dockerfile invokes the
  same script during image build; operators (and CI) run it once
  locally.

Reasons for keeping the minified blobs out of git:
- The four files weigh ~55KB minified but balloon the diff noise on
  every dependency bump.
- `internal/ui/package.json` is the canonical source of pin info, so
  Dependabot can bump the assets like any other npm dependency;
  `scripts/vendor.sh` reads the resolved versions back out of
  `internal/ui/package-lock.json` and cross-checks the two, which keeps
  a single "which version is current" source despite the extra file.
  (`VERSIONS` is still regenerated on each run.)
- Local dev and Dockerfile share one workflow.

The vendor directory lives directly under the package that owns the
`//go:embed all:static` directive (`internal/ui`) so the assets are
picked up by the embed without any extra copying step in the Dockerfile.
A `.gitkeep` plus `README.md` keep the directory tracked; the rest is
gitignored.

### Live tail uses a parallel `/ui/query/stream` WebSocket

- **Plan text (Phase 12, task 9).** "HTMX WebSocket extension on the
  result list element."
- **What ships.** `internal/ws.Server` now accepts a `Renderer`
  interface in `Options`. The JSON renderer (default, matching PRD
  §13.7) stays on `/api/query/stream`; a second `ws.Server` instance
  with an HTML renderer is mounted at `/ui/query/stream` and emits
  `hx-swap-oob="afterbegin:#tail-events"` fragments.

The PRD has a soft contradiction here: §13.7 specifies JSON on
`/api/query/stream`, while §11.2 describes the live tail as receiving
server-rendered HTML. Two routes resolves it cleanly: programmatic
clients keep the documented JSON shape, the browser gets HTML
fragments. The pair shares one fan-out, one filter compiler, and the
same close-code semantics — only the byte rendering differs.

The HTML renderer's `Status()` returns `nil`, which the existing
`enqueue` path treats as "skip this frame". Live tail liveness in the
browser is conveyed by WebSocket open/close — there is no place in the
HTML view to put status frames.

### Browser end-to-end tests deferred to Phase 16

- **Plan text (Phase 12, task 10).** "End-to-end browser test (using
  `playwright` or `chromedp`)."
- **What ships.** Template snapshot tests and HTTP-handler tests in
  `internal/ui/*_test.go` cover render correctness; the live browser
  pass moves to Phase 16's hardening + UX validation.

Reasoning: Playwright/chromedp pulls a browser binary into CI, which
the Phase-15 image work hasn't yet rationalised. Phase 16's UX usability
test already involves browser-driven validation against a populated
dataset, so combining both keeps the browser dependency in one place.
The template-render tests assert each HTMX hook (`hx-post`,
`hx-swap-oob`, `hx-trigger`) and oob-swap target appears in the markup,
so the contract between server and HTMX is verified without the
browser.

**Delivered.** Issue #34 adds the browser suite as part of Phase 16:
Playwright end-to-end specs and Vitest unit tests for `app.js` in
`tests/ui/`, run by `make ui-test` / `make ui-unit` and the path-filtered
`ui` workflow. See "Post-Phase 16: UI test suite" below and
`docs/internals/ui-tests.md`.

### Admin view is a read-only stub; full controls land in Phase 13

The admin template renders the retention summary, archive backend
summary, and the facet list, but no buttons drive backend mutations.
Phase 13's plan is explicit that "all buttons trigger the right
backend operations" is its DoD; this phase delivers just the read
surface and the navigation entry point.

### Theme controller uses native `[data-theme]` attribute switching

§12.3 specifies the three-layer CSS (`:root`, `@media`, `[data-theme]`)
exactly as implemented. The Alpine controller cycles
`auto → light → dark` and only sets `data-theme` for the manual modes;
"auto" deletes the attribute so the media query takes effect. This
matches the PRD's "Auto mode is the absence of `data-theme`"
literally.

## Phase 13 — Admin UI

### "Test invocation" re-runs `--probe` instead of a synthetic archive

- **PRD §14.4.** "Test invocation (script only) runs the script in
  archive mode against a tiny synthetic segment; output shown in a
  modal."
- **What ships.** The `[ Test invocation ]` button calls the script
  backend's `Probe(ctx)` and displays the refreshed capability state.
  Stdout/stderr capture is shown only when probe surfaces it (currently
  probe ignores those streams).

Fabricating a "tiny synthetic segment" at admin-click time means
writing a real Parquet file (DuckDB COPY of a single placeholder row)
and feeding it through the script's archive contract. The synthetic
parquet would then land in the operator's restic/rclone destination,
polluting their real archive — exactly the surprise we want to avoid
from a button the operator clicks for diagnostics. Probe is the
nearest stand-in: it exercises the script's exec path, surfaces fresh
capability state, and never produces a real archive object. A
synthetic-archive variant can ship later behind an opt-in flag if
operators ask for it.

### Admin handlers fork minimal state-transition helpers from `api`

`internal/ui/admin.go` carries small copies of
`api.evictRehydratedSegment` and the per-segment archive/rehydrate job
bodies so the UI package doesn't import `internal/api`. Both flows
ultimately call the same catalog primitives
(`MarkSegmentArchived` / `MarkSegmentRehydrated` / `ClearLocalFile`),
so the semantics stay aligned. The /api/* JSON endpoints remain the
source of truth for bulk operations (older-than archive, time-range
rehydrate); the /ui/admin/* endpoints exist for single-segment
operator actions.

### Storage pane omits active segment size

The catalog's `size_bytes` is the on-disk sealed Parquet size; the
active segment's DuckDB file isn't tracked there because its size
grows continuously between flushes. Rather than stat the DuckDB file
on every storage refresh (extra disk I/O on a 10s tick), the pane
shows the active segment as a count-only entry. PRD §14.4's mockup
calls out `Active segment: 1.4 GB`; we'll add the real number alongside
the Phase 14 metrics surface, which already needs to read RSS/disk
gauges.

### Admin live state cached in-process, not in the catalog

Last-retention/verify/test results are kept on `ui.Server.adminState`
so a page refresh re-renders the previous result. The state is
volatile — it resets on process restart. Persisting these into the
catalog would require a new table for what is essentially a UI
convenience (the underlying jobs row already records the durable
record of each operation).

## Phase 14 — Metrics, health, observability

### Memory pressure heuristic uses runtime allocation, not RSS

PRD §8.2 phrases the watchdog trigger as "RSS exceeds 95% of
`GOMEMLIMIT` for >30s". The watchdog as implemented samples
`runtime.MemStats` (HeapInuse + StackInuse + MSpanInuse + MCacheInuse)
instead of an OS-level RSS. Reasons:

- `GOMEMLIMIT` itself is the Go runtime's soft cap on total in-use
  memory, which is what the runtime compares against when deciding to
  pace allocations. Comparing in-use bytes to the same cap keeps the
  watchdog's decision aligned with the runtime's own behaviour.
- Cross-platform OS-RSS access from Go requires `gopsutil` or
  platform-specific syscalls. The runtime-side numbers are zero-dep
  and good enough for relative pressure detection.

The downside is that the watchdog won't notice memory pinned by CGo
(DuckDB) outside the Go heap. PRD §8.2's resource table caps DuckDB at
128MB explicitly, so the Go-runtime fraction is the dominant signal in
practice. If we later see DuckDB-dominant pressure, switch the watchdog
to read `/proc/self/status` VmRSS on Linux without changing the rest of
the wiring.

### Watchdog reads `debug.SetMemoryLimit(-1)` for the cap

The watchdog needs to know what `GOMEMLIMIT` resolved to so it can
compute a ratio. `debug.SetMemoryLimit(-1)` returns the current limit
without changing it; we call that once at startup. When the limit is
unset (the Go runtime defaults to `math.MaxInt64`), `tick` returns
without doing anything — the watchdog can't make a relative decision
against an effectively infinite cap.

### Reload coordinator lives in `cmd/logpond`, not a shared package

The reload coordinator (`reloader` in `cmd/logpond/main.go`) currently
only refreshes the facet registry, which is the most operator-visible
reloadable surface. Other reloadable values (live tail caps, retention
thresholds) are accepted at reload time and recorded as "changed
fields" in the API response, but their consumers re-read them lazily
the next time they look. The reload behaviour will tighten as later
work adds more hot-reload paths; for now the contract is "reload
re-reads the config file, validates that only reloadable fields differ,
and updates anything we can hot-swap today."

The coordinator is in `package main` rather than its own package
because (a) it's a tiny amount of code, (b) it sees private knobs of
several subsystems (config validation, facet registry, logger), and
(c) it's the only consumer of those knobs at reload time. If a second
caller appears it can move to `internal/reload/` without changing the
HTTP contract.

### `/metrics` is served from the same chi router as `/api/*`

The PRD doesn't separate `/metrics` from the main API surface. Mounting
it on the same chi router keeps the listen address single, matches the
PRD §13.25 phrasing ("Prometheus format"), and lets reverse-proxy
operators choose whether to expose it externally. `promhttp.HandlerFor`
wraps the registry directly; no middleware sits between the scraper
and the registry.

### Segments/disk/facet gauges refresh on a 15s tick

These three gauges would be expensive to compute on every scrape (each
needs a full catalog scan + per-segment size summation). The
`metrics.Refresher` goroutine reads them every 15s into the gauge vec
metrics. Prometheus scrape intervals are typically 15s or higher, so
the gauges remain at most one tick behind reality — well within the
fidelity Prometheus expects.

## Phase 15 — Container image and Dokku deployment

### `VOLUME` directives dropped from the Dockerfile

- **PRD §15** "EXPOSE 8080, VOLUME /data /etc/logpond" in the deployment
  guide.
- **What ships.** The image keeps `EXPOSE 8080` but no `VOLUME` lines.

Dokku always mounts persistent state via `dokku storage:mount`, which is
a bind mount declared on the app rather than a Dockerfile directive.
Declaring `VOLUME` on top of that creates an unused anonymous volume on
every `docker run` invocation that omits `-v` (which clutters
`docker volume ls` on dev hosts) and gives no benefit on Dokku. `/data`
is the only path Logpond writes to; `/etc/logpond` is optional config
that operators usually deliver through `dokku config:set`.

### Vendored frontend assets live under the embed root

- **PRD §15.2** assumes the Dockerfile produces a working binary "with
  embedded static assets."
- **What changed.** `scripts/vendor.sh` now writes to
  `internal/ui/static/vendor/` (next to `css/` and `js/`), which is the
  directory the `//go:embed all:static` in `internal/ui` actually picks
  up. Previously the script wrote to a repo-root `static/vendor/` that
  no embed referenced, so the vendor URLs would have 404'd in every
  built binary.

The Phase 12 note above has been updated to reflect this; the
`.gitignore` and tracked `.gitkeep`/`README.md` moved with it.

### Smoke test runs as a bats suite, not a shell script

- **Plan text (Phase 15, task 5).** "A scripted test in
  `scripts/smoke-dokku.sh` that ... verifies events appear in the
  Search view."
- **What ships.** `tests/*.bats` driven by `tests/docker-compose.yml`.
  Three suites cover deploy + ingest (`logpond_deploy.bats`),
  Vector-sink wiring (`logpond_vector.bats`), and archive + rehydrate
  (`logpond_archive.bats`). The compose stack includes Dokku itself, a
  local `registry:2` for the test image, and a MinIO instance for the
  S3 archive path.

`Makefile` orchestrates both `setup` (compose mode) and `setup-native`
(host-installed Dokku) flows, mirroring `dokku-letsencrypt`. The
hand-rolled `smoke-dokku.sh` would duplicate the deploy + ingest case
the bats suite already covers, so it was not written.

### `/api/segments` was missing and shipped with Phase 15

PRD §13.8 specifies `GET /api/segments` but earlier phases only landed
the parallel UI fragment at `/ui/admin/segments`. The bats archive
suite needs the JSON endpoint to look up sealed segment ids, so the
handler ships in this phase. It filters in Go on top of
`catalog.ListSegments` rather than pushing the predicates into SQL,
which is fine at the segment counts Logpond tracks (typically a few
hundred per host).

### Container image base is debian-bookworm-slim, not alpine

PRD §15.2 picks alpine "because DuckDB's CGo loadout is easier on
alpine and the size difference is negligible after we add CA certs."
That premise turned out to be wrong for `linux/arm64`: DuckDB's bundled
HTTPLib references `__res_init`, which musl provides only as a stub in
some versions and not at all on the alpine-arm64 toolchain we hit.
Linker fails with `undefined reference to __res_init` plus a handful
of other glibc-only symbols (`malloc_trim`, `backtrace_symbols`).

Switching to `debian:bookworm-slim` resolves the link errors without
inflating the image much (~80MB compressed for the runtime stage) and
keeps multi-arch builds working in CI. The Dockerfile builder stage
also moves to `golang:1.26-bookworm` for the same reason.

### Dokku-in-docker shims required by the bats suite

The bats suite drives a real Dokku running inside docker compose, but
several Dokku assumptions fail under nested Docker. The setup script
papers over the gaps so tests can still exercise real Dokku behavior:

- **Per-deploy port healthcheck disabled** (`dokku checks:disable`).
  Dokku's port check uses `nsenter` to peek inside the container; with
  nested Docker the dokku container itself can't cross the namespace
  boundary. We rely on the post-deploy `/healthz` poll instead.
- **Explicit ports map** (`dokku ports:set logpond http:80:8080`).
  Dokku derives the per-app nginx listen port from the image's
  `EXPOSE` directive; Logpond ships `EXPOSE 8080`, but every other
  Dokku app in the compose stack defaults to 80. Aligning logpond on
  port 80 lets the compose `80:80` host port mapping route to either
  app via Host-based vhost routing.
- **`vector-sink` URI uses the discovered bridge gateway**. The
  vector container Dokku launches runs in bridge mode, not on the
  host network, so it can't reach `127.0.0.1:80`. The bats setup
  inspects `docker network inspect bridge` to find the gateway IP
  (172.17.0.1 on plain Linux, 192.168.x.1 on macOS Docker Desktop /
  OrbStack) and points vector at `${gateway}:80` with the logpond
  vhost in the `Host` header.
- **`request[headers]` DSN form** for the vector-sink. Vector's HTTP
  sink expects a nested `request.headers` map, not the flat `headers`
  produced by `headers[Host]=...`. Dokku's DSN parser correctly
  builds the nested shape if you use `request[headers][Host]=...`.
- **`dokku logs:vector-logs` is `docker logs --follow` under the
  hood** and never returns. The bats suite inspects the vector
  container's docker state directly to confirm it's running.

These are test-environment workarounds; production Dokku hosts do not
need any of them.

### `retention.archive_before_delete=false` for the bats environment

Logpond rejects boot with `retention: max_age or max_size must be set
when archive_before_delete=true with an active archive backend`. The
bats setup keeps the archive backend enabled (to exercise it) but
turns off `archive_before_delete` so no `max_age` floor is required.
The archive tests trigger archival explicitly via `POST /api/archive`.

### Image delivery uses an in-stack local registry

The bats setup builds `127.0.0.1:5000/logpond:test` on the host and
pushes it to a `registry:2` container that runs alongside Dokku in the
compose file. Dokku then pulls via `dokku git:from-image` using the
same registry URL. Docker treats `127.0.0.1:5000` as an insecure
registry by default, so no daemon configuration is required.

The alternatives we considered:

- `docker save | docker load` over the bind-mounted socket would
  avoid a registry entirely but adds tens of seconds per test run on a
  large CGO binary.
- A real GHCR pull would gate every CI run on registry availability and
  authentication, which is overkill for a smoke test.

## Phase 16 — Soak test and hardening

### Security audit findings (task 7)

The §16 task-7 audit looked at four areas; one passed and three needed
code fixes. The notes below describe what was found and how the fix
landed; the test surface for each is small but explicit so a future
regression is caught locally rather than in a soak.

1. **Secrets in structured logs — PASS.** `cmd/logpond/main.go` calls
   `cfg.Redacted()` (which `internal/config/config.go` implements) before
   marshalling startup config to JSON, blanking `S3.AccessKeyID`,
   `S3.SecretAccessKey`, and every `Archive.Script.Env` value. No HTTP
   request body or header is logged by the chi middleware stack
   (`RealIP` + `Recoverer` only), and the ingest path logs only source
   name + parse error on rejection.

2. **`/api/import` file-type validation — FIXED.** The handler used to
   accept any bytes named `parquet` in the multipart form, deferring
   detection to the SHA-256 compare against the manifest. After the fix
   it inspects the 4-byte file head and tail for the PAR1 magic before
   computing the SHA, returning 400 with a clear message on mismatch.
   `TestImport_NotParquet_400` covers the negative path; existing tests
   use a small `parquetBytes("...")` helper to satisfy the magic.

3. **Script-backend env scrubbing — FIXED.** `buildEnv` previously
   handed the script `os.Environ()` wholesale, leaking AWS_* credentials
   and every LOGPOND_* config value from the parent. The PRD §7.9.3 env
   table is an enumerated *contract* (LOGPOND_SEGMENT_*, LOGPOND_MODE,
   LOGPOND_INVOCATION_ID, LOGPOND_MANIFEST_VERSION, plus operator-set
   `archive.script.env.*`), so the fix is to scrub the two
   Logpond-owned namespaces (`AWS_*` and `LOGPOND_*`) from the inherited
   env before appending the contract values back. A denylist rather than
   an allowlist preserves PATH, HOME, TZ, etc., and any FIXTURE_* the
   test harness pokes via `t.Setenv`. `TestScript_ScrubsInheritedEnv`
   asserts that leaked LOGPOND_/AWS_ vars disappear while operator and
   system vars survive.

4. **`archive.script.path` traversal — FIXED.** `NewScriptBackend` now
   rejects the path unless it is absolute (`filepath.IsAbs`) and
   normalized (`filepath.Clean(p) == p`). That covers the plan's literal
   ask ("required to be an absolute path inside the container, no `..`
   traversal") without `filepath.EvalSymlinks` (which would be too
   restrictive on common deployments where `/usr/local/bin/...` resolves
   through a symlink). `TestScript_RejectsRelativePath` and
   `TestScript_RejectsParentTraversal` document the rejection messages.

### Phase 16 deliverables landed in-tree

The Phase 16 plan has eight tasks. The ones that can be expressed as
durable artifacts ship in this phase; the ones that require external
infrastructure or a human are documented as the operator's
responsibility and are not gated by the in-tree definition of done.

- **Task 1 (soak test) — driver landed.** `cmd/loadgen` drives sustained
  and burst NDJSON ingest with configurable rate, duration, batch size,
  concurrency, and message size. The actual 7-day run on a 2GB VM
  remains an operator step (see `docs/soak-test.md`).
- **Task 2 (burst test) — driver landed.** Same binary, `-burst-rate
  5000 -burst-duration 10s`, runs the burst phase ahead of the
  sustained phase so 429 backpressure and retry behaviour can be
  observed in one pass.
- **Task 3 (query bench) — landed.** `cmd/querybench` issues the
  representative queries from PRD §8.1 and prints PASS/FAIL against the
  per-case p95 targets.
- **Task 4 (cross-tool Parquet) — script landed.** `scripts/verify-parquet.sh`
  runs the DuckDB CLI, pyarrow, and pandas readers and reports per-tool
  status. Tools not on PATH are reported as SKIPPED.
- **Task 5 (archive backend matrix) — deferred to operator.** Requires
  live AWS S3, Cloudflare R2, and MinIO endpoints; the existing
  `internal/archive/s3_test.go` fake covers protocol correctness, and
  the `tests/logpond_archive.bats` suite runs against MinIO.
- **Task 6 (UI usability) — deferred to operator.** Requires a human
  unfamiliar with the project; tracked as an open Phase 16 line item.
- **Task 7 (security review) — done in this phase.** See above.
- **Task 8 (documentation pass) — landed.** README + `docs/troubleshooting.md`
  shipped alongside this commit.

### Why Phase 16 stays unchecked in IMPLEMENTATION-STATUS

The §16 DoD requires all 10 PRD-§19 criteria verified plus a
RELEASE-NOTES.md and a tagged release. The artifacts above unlock 6/10
of those criteria (§8.1 perf targets, §7 archive backend correctness via
the bats suite, §10 client asset size which Phase 12 already
established, §12 light/dark toggle, §7.4.4 custom facet persistence,
§3.2 zero-build-step deploy). The remaining four (#1 7-day soak, #4
multi-provider archive matrix, #5 Parquet readability against a real
populated dataset, #6 the under-30-minutes setup) need an operator pass.
The status box flips when those pass; the PR landing this phase ships
the tooling needed to run them.

## Post-Phase 16: ingest token auth and Dokku internal routing

### Per-source bearer tokens on `/ingest/<source>`

Adds PRD §7.1.5: each source carries an optional `ingest_tokens` list;
sources with one or more tokens require `Authorization: Bearer <token>`
and otherwise return `401 unauthorized` (with `WWW-Authenticate: Bearer`).
Sources with an empty list keep accepting unauthenticated POSTs, which is
what local Vector does by default.

- **Token storage.** Inline on the YAML source struct
  (`internal/config/config.go`). Validation rejects empty tokens and
  tokens containing whitespace. `LOGPOND_INGEST_TOKEN__<source>` is a
  flat env-var sidecar that appends to the YAML list (deduped); it is
  set-at-startup-only because a container's environment is fixed at
  exec time.
- **Reload.** The auth checker lives on `*api.Server` behind
  `atomic.Pointer[map[string][]string]`. `cmd/logpond` wires
  `reloader.tokenSink = srv.SetIngestTokens` so each successful
  `POST /api/admin/reload` rebuilds the map and `Store`s the new pointer
  in one operation; per-request reads use `Load` and are lock-free.
- **Compare.** `crypto/subtle.ConstantTimeCompare` against every
  configured token (not short-circuiting) so the number of configured
  tokens does not leak through timing.
- **Logging.** Failures emit a rate-limited (one per minute per source)
  warning carrying the source name and the first 6 chars of the offered
  token as a fingerprint. Successful auth is silent.
- **Redaction.** `(*Config).Redacted()` blanks every
  `sources[].ingest_tokens` entry like `archive.s3.secret_access_key`,
  so both startup config logs and `GET /api/admin/config` are safe.
- **Metric.** `logpond_ingest_auth_failures_total{source}`.
- **Generator.** `logpond gen-token` (subcommand) emits
  `lpk_live_<32 base64-url chars>` from `crypto/rand`. The `lpk_` prefix
  is a recommendation, not enforced.

### Vector internal-routing: superseded by Dokku 0.38.5

The earlier iteration of this plan shipped a `contrib/dokku-vector-attach.sh`
helper that ran `docker network connect dokku-logs vector-vector-1` after
each `dokku logs:vector-start`, because Dokku's Vector container used
`network_mode: bridge` exclusively and could not reach Logpond's
`logpond.web` internal DNS alias.

Dokku 0.38.5 (released 2026-05-12, resolving https://github.com/dokku/dokku/issues/8628
via https://github.com/dokku/dokku/pull/8629) introduced a global
`vector-networks` config on the `logs` plugin. The compose template now
renders the configured networks as `external: true` attachments; when
set, the Vector container leaves the default bridge entirely and joins
only the configured user-defined networks. This makes the helper script
unnecessary and is the documented path in `docs/dokku-deployment.md`.

## Post-Phase 16: documentation screenshots

### Browser tooling exists for screenshots only

Issue #32 adds generated UI screenshots to the README and user docs
(`docs/images/`, regenerated with `make screenshots`; see
`docs/internals/ui-tests.md`). This brings Playwright into the repo
for the first time, but only inside the screenshot harness's own Docker
image (`scripts/screenshots/Dockerfile.capture`). The browser end-to-end
tests deferred from Phase 12 are still deferred: the regular `ci`
workflow is unchanged and pulls no browser, and the harness runs in CI
only through the manual `screenshots` workflow. (Issue #34 later moved
the harness to `tests/ui/` and built the test suite on it; see
"Post-Phase 16: UI test suite".)

- **History without late rows.** Backdated events posted to
  `/ingest/<source>` land in the current segment tagged `logpond_late`
  (PRD §7.2), which would show up in every expanded row. `cmd/demodata
  seed` instead writes history offline through `segments.Manager` with
  an injected clock pinned inside each past window, then `SealOnce`s it,
  so the seeded data dir holds real sealed Parquet plus catalog rows and
  the current window is left for `Recover`.
- **Single version pin.** The capture image starts from a Node base
  image and installs Chromium via `npx playwright install`, rather than
  using the official Playwright image, so the lockfile's Playwright
  version is the only browser pin and Dependabot cannot bump the npm
  package and the image tag out of step.

### UI bugs found while capturing

Driving the UI with a real browser for the first time surfaced three
bugs that the template-render tests could not see. They are fixed
alongside the screenshots because the live tail and event detail shots
depend on them.

- **Alpine components never registered.** `fragments/head.html` loaded
  `alpine.min.js` before `app.js`. Alpine starts as soon as its script
  runs, so the `alpine:init` listener in `app.js` was attached too late
  and every `x-data="searchView()"` / `tailView()` / `themeController()`
  was undefined: the theme toggle, facet click-to-filter, search-bar
  keyboard handling and all live tail controls were inert. `app.js` now
  loads first, and `TestPages_LoadAppJSBeforeAlpine` pins the order.
- **Live tail never subscribed.** `tailView.start()` called `_wsSubmit`
  / `_lpClose` helpers that nothing defined, so no `{"q": ...}` frame was
  ever sent. It now takes the socket wrapper from htmx-ws's
  `htmx:wsOpen` event, sends the subscription through it (re-sending on
  reconnect), and stops by cancelling `htmx:wsBeforeMessage` since the
  protocol has no unsubscribe frame. The Start button's enabled state
  now tracks the filter reactively, the tail filter input gets the
  search bar's keyboard handling (Escape closes the suggestion dropdown,
  which otherwise covers the controls row), and the search bar looks up
  its own dropdown instead of the Search view's `#suggestions`.
- **Nested attributes rendered as Go maps.** The expanded row ranged
  over `Attributes` directly, so `{"dokku":{"app":"x"}}` showed as
  `map[app:x]`. `eventView.AttributeRows` flattens nested objects to
  dotted keys matching the `@a.b` search path, renders arrays as JSON,
  and decodes with `UseNumber` so large integer IDs stay exact.

At the time there was no JavaScript unit-test framework, and the
screenshot harness was the only thing that exercised `app.js` in a
browser.

## Post-Phase 16: UI test suite

Issue #34 turns the screenshot harness into the browser test suite that
Phase 12 deferred, delivering that piece of Phase 16. The harness moved
from `scripts/screenshots/` to `tests/ui/`, and
`docs/internals/screenshots.md` became `docs/internals/ui-tests.md`.

- **One Playwright suite, two projects.** `e2e` (behavioural specs) and
  `screenshots` (the documentation captures) share the compose stack,
  the `@playwright/test` pin and `fixtures.mjs`. The `consoleErrors`
  auto-fixture fails any test whose page logs a console error or throws,
  which on its own catches the Alpine load-order class of bug.
- **Vitest + happy-dom for `app.js`.** The tests load `app.js` unchanged
  into a happy-dom window behind a recording `Alpine.data` fake.
  `make ui-unit` runs them from a browserless `unit` stage of
  `Dockerfile.playwright` rather than a separate `docker run` of a Node
  image, so the harness keeps a single, Dependabot-watched Node pin and
  writes no `node_modules` on the host.
- **CI.** The `ui` workflow runs both on pushes and pull requests whose
  paths can affect the UI (`internal/**`, `cmd/**`, `tests/ui/**`, the
  Go module files and `scripts/vendor.sh`). It is not a required check,
  because a paths-filtered required check blocks the PRs that skip it.
  `ci` stays browser-free. `tests/` also holds the bats suite;
  `make unit-tests` runs `bats tests/.`, which does not recurse into
  `tests/ui/`.

### Bugs found by the suite

- **Facet clicks used the facet name.** The sidebar sent the facet's
  name (`endpoint:/api/orders`) instead of its search-syntax path
  (`@http.endpoint:/api/orders`), and ignored `value_type` when quoting.
  The checkbox now carries the path and value type in `data-*`
  attributes, `composeFacetToken` quotes anything the lexer would not
  read back as the same string, and `suggest.go` shares the same
  `facetQueryField` mapping.
- **Numeric equality on attributes failed in SQL.** The parser binds a
  bare `500` as int64, and case-insensitive `eq`/`in` wrapped it in
  `LOWER(?)`, which DuckDB rejects for BIGINT, so `@http.status_code:500`
  returned a 500. Numbers and bools now bind as text, the same way
  `Match` compares them for the live tail. That also gives the lenient
  coercion of PRD §7.3.4 (`"500"` matches `500`) and keeps large integer
  IDs exact.
- **The live count overwrote the results.** The count indicator sits
  inside the search form and inherited its `hx-target="#results"`, so
  every keystroke replaced the result list with the count. It now
  targets itself, and a template test requires every request element
  in the form to set its own `hx-target`.
- **Facet checkboxes reset after their own search.** Each search
  re-renders the sidebar unticked, so a ticked value could not be
  unticked. `searchView` now re-ticks boxes from the query after every
  htmx settle, and token lookup matches whole terms so `level:error`
  is not found inside `level:errors`.

## Phase 17 - Search workflow and search view completion

Each ticket writes its notes under its own heading below, so tickets
merged in any order never edit the same lines.

### #54 split the UI into per-feature files and template slots

The nine Phase 17 feature tickets all add to the same few files, so
#54 split those files first. [ui-layout.md](ui-layout.md) describes
the result for contributors. Behavior and markup are unchanged: the
search, tail and admin pages and the `/ui/query` fragment render byte
for byte the same HTML when no slot has a fragment.

- **Assets are concatenated by the server, not listed in the head.**
  `css/*.css` and `js/*.js` are joined in file name order into the
  existing `/static/css/app.css` and `/static/js/app.js` URLs at
  startup, each with an ETag over its content. This keeps one request
  per asset type, keeps the head template and its script order
  unchanged, and needs no template func. A globbed list in the head
  would have added a request per file. The CSS was cut into
  contiguous slices, so the new `app.css` is byte-identical to the old
  one. The JS files each got their own `alpine:init` listener and a
  header comment, which grows `app.js` from 3,786 to 4,029 bytes
  gzipped.
- **Slots are generated templates.** For each name in `slotNames`,
  `loadTemplates` defines a `slot/<name>` template that calls every
  fragment under `templates/slots/<name>/` in file name order. Hosts
  call it with `{{template "slot/<name>" .}}`, so html/template's
  contextual escaping applies to fragments as to any other template.
  An unknown slot folder is a startup error.
- **`row-attr-actions` gets the event as well as the row.** A fragment
  inside the attribute loop would otherwise only see the row's key and
  value. `attrSlotData` carries the event, the row's search-syntax
  field (`@a.b`, or `source` / `host`), its key and its value, and the
  slot also renders for the `source` and `host` rows.
- **Routes and icons register from `init`.** `registerRoutes` in
  `internal/ui` and `internal/api` adds feature routes after the core
  routes, on the same router and middleware. `registerIcons` adds
  icons; the same name with different markup panics at startup.
- **Shared test lists.** The Vitest registration test now checks that
  the core components are among those registered instead of the exact
  list, so a feature's components do not edit it. The screenshot
  `SHOTS` map has one comment line per ticket to add shots under.

### #37 saved queries

The saved-query API (§13.13-13.15) was documented but never built, so
this ticket adds it (`internal/api/saved_queries.go`,
`internal/catalog/saved_queries.go`) on the existing `saved_queries`
table, plus a "Save query" popover in the `search-toolbar` slot and a
"Saved" picker in a new `search-time-row` slot at the end of the time
range row. The UI calls the JSON API directly; there are no `/ui/`
routes.

- **Relative times.** `query.time_range.from`/`to` accept RFC 3339,
  `now` or `now-<duration>` (Go units plus `d`). `/api/query` itself
  still takes only absolute times; relative ends are resolved by the UI
  when a saved query is loaded. `time_range` is required, since a saved
  query without one cannot be loaded into the form.
- **freeze_times.** With `true`, relative ends are resolved at save
  time and stored as RFC 3339 (second precision); absolute ends are
  stored as given either way. The flag itself is not stored, and `GET`
  returns the §13.14 shape only.
- **Error codes.** A name collision returns `409 saved_query_conflict`
  (new; added to the stable list in `docs/api-reference.md`, mirroring
  `facet_conflict`). An unknown id returns `404 not_found`, as the facet
  endpoints already do. Names are trimmed, required and at most 200
  characters; the `UNIQUE` constraint makes them case-sensitive.
- **Ordering.** `GET` lists by name, ignoring case, so the picker is
  alphabetical. §13.14 does not specify an order.
- **Loading.** A relative range ending `now` whose length equals a
  preset (`now-60m` counts as 1 hour) selects that preset. Anything
  else loads as a custom range, in UTC, because the server reads the
  custom `datetime-local` inputs as UTC (`parseLocalOrRFC3339`). A
  custom range is saved the same way, so it round-trips.
- **Delete** has no confirmation, matching the design comp; a deleted
  query can be saved again in two clicks.
- **Payload.** Gzipped (`gzip -9`), `app.js` grows from 7,415 to 10,083
  bytes and `app.css` from 4,296 to 4,791 bytes.

### #38 filter-tree editor

The editor is design C from the comp, an inline token builder: leaves
are pills, groups are dashed brackets, and a popover edits a leaf. It
is one Alpine component (`filterTree`, `js/38-filter-tree.js`) plus a
`search-below-bar` fragment; the tree DOM is built by plain functions
from the tree JSON, since Alpine has no recursive templates. HTMX +
Alpine was enough, so Preact + htm (§11.6) was not used.

- **The tree is rendered client-side, not server-side.** §11.2 says
  the tree is rendered server-side at first. The editor is closed by
  default, so it parses the search bar with `POST /api/parse-query`
  when opened and on each search-bar change (250ms debounce) instead.
  This keeps one renderer and needs no Go change.
- **Searches submit `q`, not a hidden filter field.** §11.2 has the
  editor serialize the tree into a hidden form field. Instead every
  edit writes the tree back to the search bar as query text and
  submits the form as usual. The search bar stays the one source of
  truth for #43 (URL state), #37 (saved queries), #45 and the facets,
  and `/ui/query` needs no `filter` path. The text is exactly
  equivalent: the editor only offers operators the syntax can write
  (no `neq` / `not_in` / `case_sensitive`; NOT wraps a leaf the way
  the parser does), refuses a leaf it cannot write (for example
  `contains` with a space), and `TestFilterTreeRoundTrip` plus the
  Vitest suite check, over a shared fixture
  (`tests/ui/unit/38-filter-tree.roundtrip.json`), that the text for
  each parser tree parses back to the same tree.
- **Shapes the syntax cannot keep.** A group the editor creates with
  one condition is written as `(a)`, which parses to just `a`; the
  editor keeps showing the bracket until the search bar changes, so a
  second condition can be added to it. Switching the top-level group
  to OR wraps it in an AND root, the shape the parser returns for
  `a OR b`.
- **Parse errors** keep the last good tree, dimmed, with the error and
  column under it. Typing back the text the tree came from clears it.
- **Payload.** Gzipped (`gzip -9`, concatenated), `app.js` grows from
  11,475 to 16,911 bytes and `app.css` from 5,319 to 5,937 bytes.
  About 1.2KB of the JS growth is comments, which #64's minification
  removes.
- **Payload budget raised.** With #64's minification and #46 below it,
  `TestStaticPayload` measured 57,862 bytes gzipped, over the 54 KiB
  `payloadBudget`. The user decided on 2026-12-08 to raise the budget
  to 60 KiB (61,440 bytes), the PRD §3.1 target, instead of trimming
  the editor.

### #39 rehydrate banner

The banner from the §14.2 sketch sits in the `results-above-list` slot
(above the results, per the chosen design, where the sketch drew it at
the bottom of the list). `handleQuery` sets `resultsView.Rehydrate`
from `rehydrateBanner` (`internal/ui/rehydrate_banner.go`); it is nil
when every segment in the range is local.

- **What counts as archived.** `catalog.ArchivedOnlyInRange`: segments
  in state `archived` with no `local_path` whose `[time_start,
  time_end]` overlaps the search range, with the same inclusive bounds
  as `SegmentsInRange`. Sealed, rehydrated and archived-with-local-copy
  segments are already searchable; lost segments have no archive copy.
- **Cost.** One indexed SQLite query on catalog metadata, plus a query
  on unfinished `rehydrate` jobs only when something is archived. No
  segment data is read. `BenchmarkRehydrateBanner` (a year of hourly
  segments, the older half archived): 1.35 ms for a 1h or 7d range,
  2.5 ms for 200 days, 13 ms for the full year (where the banner holds
  4,380 segments). The range scan is the same one the executor runs
  for every search; a `(state, time_end)` index would make the common
  "nothing archived" case near free but needs a catalog migration, so
  it is left for a follow-up.
- **Wording.** "Older than `<max_age>` not in local storage." when
  `retention.max_age` is set and the whole archived span ends before
  `now - max_age`; otherwise "`<span>` is not in local storage." (for
  example after `max_size` eviction), so the banner never claims an
  age that does not explain the gap. The span is in UTC ("Apr 1-14",
  "Mar 28 - Apr 3", "Apr 1 10:00-14:00 UTC", with the year when it is
  not the current one); the button's tooltip has the exact RFC 3339
  bounds. The size is the sum of `size_bytes` (the Parquet size), the
  same total `POST /api/rehydrate` reports.
- **Rehydrate call.** The client posts the archived span (earliest
  `time_start` to latest `time_end`) to `POST /api/rehydrate` and polls
  `GET /api/jobs/:id` every second; no UI endpoint duplicates the
  rehydrate logic. Because the API selects every segment with an
  archive copy in the range, a rehydrated or archived-with-local
  segment inside the span is also touched (TTL bump or re-download);
  the estimate counts only the archived-only ones.
- **States.** The server renders `offer`, `running` (a pending or
  running rehydrate job covers one of the archived segments, so a
  search during the job resumes the progress bar) and `unsupported`
  (no backend, `none`, or `Capabilities().Retrieve` false, which for
  the script backend means the probe or a real call returned exit 64).
  The client adds `done` and `failed`, and switches to `unsupported` on
  a `501 rehydrate_unsupported` or a job that failed with that error.
- **Search again, not automatic.** When the job finishes the banner
  offers "Search again" rather than re-running the search under the
  reader.
- **e2e stack.** The main stack has no archive backend, so a
  test-only `logpond-archive` compose service runs two Logponds with a
  script backend (`tests/ui/archive/`): one that can retrieve (8080)
  and one whose `retrieve` exits 64 (8081). Retention alone would not
  produce archived-only segments right after seeding, since every
  seeded segment was just sealed and is protected for an hour, so
  `archive-old.sh` archives the old segments through `POST
  /api/archive` and then runs retention, which deletes their local
  files. Retention's interval is 24h so the segments the spec
  rehydrates stay local; the spec evicts them again when it ends.
- **Rehydrated segments and `max_age`.** Retention used to evict a
  segment rehydrated from beyond `max_age` on its next cycle; #69 made
  retention skip `max_age` for rehydrated segments, so a rehydrate from
  the banner stays searchable until its TTL.
- **Payload.** Gzipped (`gzip -9`), `app.js` grows from 11,757 to
  12,478 bytes and `app.css` from 5,509 to 5,677 bytes.

### #40 local/UTC toggle

A `Local | UTC` button group (`aria-pressed`) sits in the
`topbar-controls` slot, beside the theme toggle, on every page. The
mode lives on `themeController` as `tz` / `setTz` and is stored in
`localStorage` as `logpond.tz`, next to `logpond.theme`.

- **Zone abbreviation now shown.** §7.7 asks for local time with a
  zone abbreviation; `renderLocalTimes` used to print a bare
  `HH:MM:SS.mmm`. Both modes now append the zone (`10:55:33.882 EDT`,
  `14:55:33.882 UTC`), from `Intl.DateTimeFormat` in `en-US` so the
  abbreviation is stable (`EST`, `PDT`; zones with no English
  abbreviation show as `GMT+1`). The tooltip carries the date and time
  in the other zone. The server-rendered fallback text (no JS) is
  unchanged.
- **`htmx:load` instead of `htmx:afterSwap`.** Live tail rows arrive
  as out-of-band swaps from the WebSocket extension, which never fire
  `htmx:afterSwap`, so they kept the server's UTC text. `htmx:load`
  fires on every element htmx inserts, so load more and live tail rows
  both render in the current mode.
- **Wider timestamp column.** With the zone the time no longer fit the
  92px grid column in result and tail rows and wrapped onto two lines.
  The column is now 140px, and the text stays on one line with an
  ellipsis for long zone names such as `GMT+5:30`.
- **Payload.** Gzipped, `app.js` grows from 4,029 to 4,653 bytes and
  `app.css` from 3,386 to 3,680 bytes.
- **Theme icon (#57).** The theme button's icons used `$root.theme`
  inside an empty `x-data`, where `$root` is that div, so no icon ever
  showed. They now read `theme` from the `<html>` controller's scope.

### #43 shareable URLs and the live tail handoff

- **The URL is pushed with a response header, not `hx-push-url`.**
  §7.12.1 says the search pushes its state "via `hx-push-url`". The
  form posts to `/ui/query`, so `hx-push-url="true"` would push that
  path, and the attribute cannot build `/?q=...` from the form
  without client-side code. Instead `/ui/query` answers with htmx's
  `HX-Push-Url` header holding the canonical `/?q=&range=&sort=`
  URL. When `HX-Current-URL` already shows the same search (a reload
  or an opened link runs its search on load), it sends
  `HX-Replace-Url`, so back never lands on the same search twice.
  The URL logic is in Go (`search_url.go`) and tested there.
- **Back/forward reloads the page.** htmx's history cache restores a
  saved `innerHTML` snapshot, which loses Alpine state and the typed
  query. The head sets `historyCacheSize: 0` and
  `refreshOnHistoryMiss: true`, so back/forward reloads the URL and
  the server renders that search. The cost is a full page load per
  step.
- **URL format.** `range` is the form's preset (`15m` to `7d`, or
  `custom` with `from`/`to`). The range and sort are always spelled
  out so a link does not depend on defaults. A preset stays relative
  ("last hour" when opened); only a custom range shares a fixed
  window.
- **Sort.** `buildQueryRequest` read the form's `sort` field but never
  passed it on. It now maps `sort=asc` to `timestamp asc`. The page
  has no sort control yet, so the sort rides in a hidden input that
  the URL fills, and only a link can change it.
- **The search runs on load from a hidden element.** When the URL has a
  query or a range, a hidden `hx-trigger="load"` element in the
  `search-below-bar` slot posts the form. `searchView` now reads its
  initial range from the server-rendered form, since its `x-model`
  defaults would otherwise reset the select to the last hour.
- **Tail handoff starts the tail.** `/tail?q=` fills the filter and
  starts streaming, matching the design comp ("Streaming" after the
  handoff). The prefill is client-side in `43-search-share.js`, so
  `tail.html` and its page data are unchanged. "Tail this query" uses
  what is in the search bar, while "Copy link" copies the address,
  which is the last search run.
- **More menu and its slot.** The menu lives in the `search-toolbar`
  slot. A new `search-more-menu` slot inside it lets later features
  add `role="menuitem"` items without editing the menu.
- **Copy fallback.** `navigator.clipboard` only exists in secure
  contexts, and Logpond is often served over plain http on a private
  host. The copy falls back to a hidden textarea and
  `document.execCommand("copy")`.

### #44 view in context

PRD §7.12.2. Design pick: the side drawer (variant B), with "Open in
results" swapping the results area for the context list under a banner
with "Back to results" (variant A's banner).

- **A UI fragment endpoint, not a call to `POST /api/query`.**
  `GET /ui/context` (`internal/ui/view_context.go`) runs the same
  `query.Executor` that `POST /api/query` uses, with a canonical filter
  tree, and renders HTML for htmx like `/ui/query`. No query engine
  change.
- **Two queries over a fixed window.** N is 10 by default; "Show more
  around" adds 10, up to 100. Each side looks 15 minutes from the event
  (capped at `max_time_range`). One query takes the N newest events
  strictly before the event; the other takes the event, anything
  sharing its timestamp and the N events after it, oldest first. A
  quiet stream can come back with fewer than N on a side; the banner
  then shows both counts ("3 before and 10 after").
- **Same service and host, exactly.** Each field is an `eq` leaf with
  `case_sensitive` set, so `Worker` is not `worker`. A missing field
  matches events that are also missing it (`NOT exists`), rather than
  dropping that half of the filter.
- **Finding the event.** Events have no ID, so the row's button carries
  a hash of the event's timestamp, source, message and raw payload
  (`eventView.ContextKey`), and the handler looks for it among the
  events at that exact timestamp. Ties that sort ahead of it count as
  before it. If it is gone (retention, or more than 50 ties), the list
  shows the events around its time with a note, and nothing is
  highlighted.
- **Highlight without editing the row template.** The rows before, the
  event, and the rows after render as three `ul.result-rows` lists
  using `fragments/result_row.html`; CSS highlights the middle one.
- **Back to results keeps the results.** "Open in results" hides the
  results' elements and appends the context list, instead of removing
  them, so "Back to results" shows them again as they were (expanded
  rows and Load more pages included) without a request. The context
  list is fetched again into the results area rather than moving the
  drawer's nodes, which would make Alpine re-initialise its rows. A new
  search replaces `#results` and with it the hidden results. None of
  this changes the URL or browser history.
- **Drawer.** Non-modal `role="dialog"` with no backdrop, half the
  viewport wide (full width under 640px), so the results stay readable
  and usable. Focus moves to the drawer on open; Escape (while focus is
  in the drawer) and the close button close it and return focus to the
  button that opened it. The drawer hides the service and host columns
  of its rows, which its title already names.

### #45 quick filter actions

PRD §7.12.3. Design pick A: filter and exclude icons appear at the end
of the hovered or focused attribute, and "Copy raw JSON" sits above the
attributes.

- **No filter on `service`, `level` or `message`.** §7.12.3 says
  "each attribute". The `row-attr-actions` slot covers `source`, `host`
  and the attributes; `service` and `level` live in the row header and
  are already filterable from the facet sidebar, so the core row
  template is unchanged.
- **No filter on `null`, array or object values, or on keys the syntax
  cannot write.** `@a:null` would match the string `"null"`, and there
  is no single-value syntax for arrays or objects. A key with
  characters outside the lexer's identifier set, or a top-level key
  holding a dot (which `@a.b` would read as a nested path), gets no
  buttons either. `attrSlotData.QuickFilterType` decides this, so
  `view.go` is unchanged.
- **Numbers are bare only when they read back as the same text.** A
  bare number binds as its normalised text (`1.0` binds as `1`), so
  `1.0`, `1e3` and integers past int64 are quoted to match the stored
  text exactly.
- **Rewrite.** The token comes from `composeFacetToken`, the facet
  checkboxes' helper, prefixed with `-` for exclude. Adding a token
  first removes its opposite when that sits at the top level of the
  query (outside parentheses and quotes, not next to `AND`, `OR` or
  `NOT`), so exclude after filter swaps rather than matching nothing,
  and a token already present is not added twice. The input/submit
  steps repeat the four lines of `onFacetToggle` instead of extracting
  them from the core file.
- **Copy.** The Clipboard API needs a secure context, and the usual
  self-hosted deployment is plain http on a LAN name, so a refused or
  missing Clipboard API falls back to `execCommand("copy")`. The text is
  read from the row's existing raw `<pre>` rather than a second copy in
  the markup. The `row-detail-actions` slot renders after the raw
  payload; the feature CSS makes `.row-detail` a flex column and orders
  the button first to match the design.
- **Touch.** The design comp says "hidden on touch"; the buttons stay
  visible under `(hover: none)` instead, since otherwise touch users
  would have no way to reach them.

### #46 histogram

§7.12.5 asked for a count-by-bucket endpoint with its shape added to
§13. It is `POST /api/query/histogram` (§13.26), backed by
`Executor.Histogram` in `internal/query/histogram.go`, and the strip is
the "B" design: one accent colour, 32px, hover for the count.

- **Bucket width.** The smallest step of a fixed ladder (1s up to 30d)
  that splits the range into at most 60 buckets, so presets get 61
  (15m, 1h), 37 (6h), 49 (24h) and 57 (7d) bars. Edges are aligned to
  the width in UTC epoch time, so zooming lands on readable times; the
  first and last buckets are clipped to the range. The query is
  `GROUP BY epoch_ms("timestamp") // width` per segment, with the same
  compiled WHERE as Count, and empty buckets are filled in Go. An event
  exactly at `to` (the range is inclusive) is folded into the last
  bucket instead of opening a zero-width one.
- **`total` is exact.** It is the sum of the buckets, so unlike
  `/api/query/count` it has no 10,000 cap.
- **Loaded after the results.** The `results-above-list` fragment is a
  placeholder that posts the search form to `/ui/query/histogram` on
  `load`, so the strip is a second request once the rows are on the
  page and never holds them up. It re-reads the form, so a preset range
  is resolved again at that request's "now"; the strip can trail the
  results by the gap between the two requests (milliseconds). Passing
  the resolved range through would have meant new `resultsView` fields.
  A search with no matches shows no strip.
- **Server-drawn SVG.** The bars are `<rect>`s in a 1000 x 32 viewBox
  stretched to the width, drawn by the fragment; `46-histogram.js` only
  adds the tooltip, the axis labels and the zoom. Because the viewBox
  stretches, the gap between bars is 15% of a bucket rather than the
  comp's 1px.
- **Zooming.** A drag snaps outward to the bucket edges it covers. A
  click without a drag zooms to the bar under the pointer, the mouse
  version of Enter on a focused bar (not in the comp). The zoom writes
  the custom range into the existing `time_preset`, `from` and `to`
  fields in UTC (the server reads them as UTC, as #37 notes) and
  submits the form, so #43 pushes the URL and back returns to the
  previous range. Bucket edges under a minute need seconds, which the
  `datetime-local` inputs reject at their default 60s step, and htmx
  validates the form before sending it; the zoom sets `step=1` on an
  input when it writes seconds.
- **Accessibility.** The plot is one tab stop with `role="slider"`:
  arrow keys, Home and End move between buckets, `aria-valuetext` and
  the tooltip carry the bucket's range and count, and Enter zooms. A
  visually hidden paragraph gives the interval, the range, the total
  and the busiest bucket. Labels follow the Local/UTC toggle through
  the inherited `tz` (`x-effect`).
- **No new metric.** The endpoint is not timed into a Prometheus
  histogram; `cmd/querybench` covers it instead.
- **querybench.** New cases time the histogram over 1h and 24h
  (best-effort, no §8.1 target) and rerun the 1h and 24h searches with
  a histogram request sent at the same moment, against the search
  targets. On 24h of `demodata seed -per-minute 8000` (7.5M events,
  DuckDB limit raised to 1GB so the seed could seal), p95 was: 1h search
  47ms before, 46ms with the histogram alongside; 24h search 1,032ms
  before, 1,073ms alongside; histogram 13ms (1h) and 252ms (24h).
- **Payload.** Gzipped (`gzip -9`, before #64's minification), `app.js`
  grows from 10,083 to 12,804 bytes and `app.css` from 4,791 to 5,109.

### #47 export

PRD §7.12.6, endpoint in §13.27. Design pick A: an Export dropdown on
the results summary line with NDJSON and CSV and the cap noted.

- **`GET /api/query/export`, not a POST body.** A GET link lets the
  browser download and write the stream to disk itself, with no
  JavaScript holding the file. Parameters are `q`, `from`, `to`,
  `format` and `sort`; the filter-tree forms of §13.4 are not offered,
  since the search view only ever has `q`.
- **Row cap: 10,000, a constant (`query.ExportMaxRows`).** Go holds one
  row at a time, but each segment is still read with `ORDER BY ...
  LIMIT <rows left>`, a top-N that DuckDB keeps in memory, and the
  active segment's DuckDB shares its 128MB `memory_limit` with ingest
  (§8.2). At ~1KB a row, 10,000 rows is ~10MB, inside the 20MB query
  headroom; 100,000 would not be. It also matches the count indicator,
  which is exact up to 10,000, so "more than 10,000 events" there means
  the export is cut. Not a config setting: it would need new config,
  reload and wiring in `main.go` for a value with one sensible setting.
- **Truncation is a response header set before streaming.** NDJSON runs
  the §13.5 count with a guard of cap + 1 first; CSV's first pass reads
  up to cap + 1 rows anyway. A trailer or a last line would either be
  invisible to browsers or corrupt the file for other tools. The header
  can be stale if events land in the range during the export; the docs
  say so.
- **CSV columns.** Core columns, then the sorted union of flattened
  attribute keys (`attributes.http.status_code`) over every exported
  row, found by a first pass that reads only `timestamp, attributes`.
  Sampling the first N rows would silently drop later keys, and a
  single JSON column defeats the point of CSV. The prefix keeps an
  attribute named `message` apart from the core column and keeps
  headers from starting with `@`. No `raw` column (NDJSON has it).
- **Formula injection.** Text cells starting with `=`, `+`, `-`, `@`,
  tab or CR get a leading `'` (OWASP). Log text is attacker-written and
  the main use of the CSV is a spreadsheet. JSON numbers are left as is.
- **Order.** Rows are sorted per segment and segments read in time
  order, like `Executor.Run`, without Run's final in-memory sort.
  Overlapping segments (imports) can interleave.
- **Errors mid-stream** panic with `http.ErrAbortHandler` so the client
  sees a broken download instead of a short file.
- **Exact window.** The UI links carry the executed request's absolute
  `from`/`to` and sort, not the URL's preset, so the file matches the
  list being shown. This needs one field on `resultsView` (`Export`,
  view.go) and one line in `handleQuery`.
- **Memory.** `TestExport_MemoryBounded` exports from 200,000 rows in
  four sealed segments over a real HTTP connection: NDJSON 10,000 rows
  (7.0 MiB) with the Go heap +1.0 MiB and RSS +2 MiB; CSV +2.6 MiB heap,
  +3 MiB RSS. With the cap temporarily at 100,000 the NDJSON export
  grew RSS by 16 MiB (DuckDB's top-N), Go heap still +3 MiB. A test
  that put 200,000 ~1KB rows in one active segment (more than its 128MB
  DuckDB limit) hit DuckDB out-of-memory errors; normal 100-row queries
  on it worked, so the test seals its data, like a real hour would be.

### #69 rehydrated segments and max_age

PRD §7.8 counts rehydrated segments toward `max_size` but does not say
they are subject to `max_age`. The evaluator applied `max_age` to every
local segment, so a segment rehydrated from further back than `max_age`
went back to `archived` on the next cycle, regardless of its TTL.

- **Rehydrated segments skip the age check.** They leave through the
  TTL evictor (`api.Evictor`, §7.10), or stay forever when persistent.
  They still count toward `max_size` and are still evicted under size
  pressure, oldest `time_end` first like any other local segment, so a
  persistent segment is not exempt from `max_size` either.
- **A size eviction of a sideload goes to `lost`.** `decide()` sent
  every rehydrated segment to `archived`, which is wrong for an import
  with no `s3_url` or `archive_ref`. It now matches
  `evictRehydratedSegment`: `archived` when an archive copy exists,
  `lost` otherwise. The Phase 7 "State transitions on deletion" note
  predates sideload.
- **The manifest goes with the Parquet.** Retention's delete removes
  the rehydrated segment's manifest file as well, as the TTL evictor
  does, so a size eviction does not leave it behind in `rehydrated/`.

### #64 client payload

- **Minified at startup, not at build time.** PRD §11 rules out a build step, so `app.js` and `app.css` are minified once when the server starts, after the per-feature files are concatenated. The readable sources stay in the repo, and the Vitest unit tests keep loading them. The minifier is `github.com/tdewolff/minify/v2` (MIT, pure Go). Its JS minifier shortens only names local to a function or block and never renames a top-level declaration; `TestMinifyBundle_KeepsTopLevelNames` checks every top-level name and its kind survive, since files and templates call each other's globals.
- **Open Props is trimmed at startup too.** The tokens Logpond uses change with every feature's CSS, templates and JS, so the trim runs in the server rather than in `scripts/vendor.sh`, which would go stale after each CSS edit. A token is kept when its name appears anywhere in those sources, plus every token its value refers to; keyframes are dropped unless something names them. A fallback-free `var(--name)` that nothing defines stops the server at startup.
- **The trimmed Open Props is short-cached.** It keeps its path, `/static/vendor/open-props.min.css`, but its content now depends on Logpond's sources, so it gets the five-minute first-party `max-age` instead of the year-long `immutable` one. Otherwise a browser could keep a trim that lacks a token a newer release uses.
- **The CSS minifier lowercases font family names** (`"Segoe UI"` is served as `"segoe ui"`). Font family matching is case-insensitive, and a computed-style comparison of the Search, Live tail and Admin views in light and dark found no other difference.
- **The payload is measured with Go's default gzip level** (the level most proxies use). Logpond itself does not compress responses; the PRD §11.3 pre-compressed `.gz` and `.br` variants are still not implemented.

### #75 Parquet reader check

- **The fixture is a Go test, not `demodata seed`.** Sealing does not write a manifest (only archive does), so `TestParquetReadersFixture` seals a segment through `segments.Manager`, then builds the manifest from the catalog row with `segments.BuildManifest`, as the archive backends do. It skips unless `LOGPOND_PARQUET_FIXTURE_DIR` is set, so `go test ./...` is unchanged. Its 250 rows set every core column, leave every nullable one NULL on some rows, use two sources and carry nested attributes.
- **Types are checked as the readers report them.** pyarrow must see `timestamp[us]` and `string`, and duckdb `TIMESTAMP` and `VARCHAR`; the UTC-adjusted and JSON forms are accepted too. The check also compares the file's SHA-256 with the manifest, requires `source` to be non-NULL and `attributes` to parse as JSON, and requires timestamps to fall inside the manifest's time bounds.
- **Two PRD divergences are warnings for now.** The sealer writes `timestamp` with `isAdjustedToUTC=false` and `attributes` with the String logical type, where PRD §7.2 asks for `isAdjustedToUTC=true` and JSON. Both readers open the file either way, so the check prints a warning naming #86, the writer fix. #86 turns these warnings into failures.
- **`scripts/verify-parquet.sh` stays.** It is the operator-facing check for any Parquet file and needs no manifest; the new script is the stricter CI check.

### #81 segments index on (state, time_end)

- **Catalog migration 2** adds `idx_segments_state_time_end ON segments(state, time_end)`. It is the first migration after the v1 schema; `Open` applies it to existing catalogs on the next start, and building the index on a catalog of a few thousand segments is instant.
- **What the banner's range check used before.** `EXPLAIN QUERY PLAN` showed `ArchivedOnlyInRange` searching `idx_segments_state (state=?)`, not `idx_segments_time` as the #39 note says, so every search walked every archived segment and sorted the overlapping ones. With the new index the plan is `idx_segments_state_time_end (state=? AND time_end>?)`, which SQLite picks without a hint; a range with nothing archived is an empty index seek. `TestArchivedOnlyInRange_PlanUsesStateTimeEndIndex` pins the plan.
- **Why this column order.** `(state, time_start)` keeps the `ORDER BY time_start` sort away but bounds the seek by `time_start <= to`, which for a recent range is every archived segment, the case the index exists to make cheap. A partial index `ON segments(time_end) WHERE state = 'archived'` is never used, since the query binds the state as a parameter and SQLite only uses a partial index when the WHERE clause names the literal.
- **`idx_segments_state` stays.** The new index's prefix covers it, but other state queries are planned around it and dropping it is outside this ticket. `ListUnfinishedJobs` reads the `jobs` table, so the segments index does not help it and it is unchanged.
- **Runner tests.** The migration-runner tests used version 2 for a test-only migration; they now derive the core versions and the next free version from `CoreMigrations()`.
- **`BenchmarkRehydrateBanner`** (a year of hourly segments, the older half archived, median of 5 runs, Apple M1 Pro):

| Range | Before | After |
| --- | --- | --- |
| 1h, nothing archived | 1.33 ms | 0.023 ms |
| 7d, nothing archived | 1.33 ms | 0.023 ms |
| 200 days | 2.27 ms | 1.04 ms |
| Whole year (4,380 archived segments) | 11.1 ms | 11.0 ms |

  The whole-year case is unchanged because it reads and decodes every archived row either way.
