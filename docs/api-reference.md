# API reference

Logpond exposes a JSON HTTP API at `/api/*`, an ingest endpoint at `/ingest/<source>`, a Prometheus metrics endpoint at `/metrics`, a health endpoint at `/healthz`, and a WebSocket live stream at `/api/query/stream`.

These `/api/*` endpoints are the supported public contract for scripting. The web UI also calls a `/ui/*` set of endpoints that return HTML fragments for HTMX swapping; those are an internal detail and may change between minor versions - do not script against them.

## Conventions

- **Content type.** JSON request and response bodies are `application/json` unless noted. The ingest endpoint also accepts `application/x-ndjson`, `application/ndjson`, and an empty Content-Type (Vector compatibility).
- **Timestamps.** RFC 3339, microsecond precision, UTC.
- **Errors.** Uniform envelope:

  ```json
  {
    "error": {
      "code": "invalid_filter",
      "message": "Filter operator 'fuzzy_match' is not supported.",
      "details": { "field": "filters[2].op" }
    }
  }
  ```

  Stable error codes: `unknown_source`, `invalid_filter`, `invalid_query_syntax`, `filter_too_deep`, `filter_too_large`, `invalid_time_range`, `time_range_too_large`, `buffer_full`, `ingest_busy`, `disk_full`, `shutting_down`, `segment_busy`, `segment_conflict`, `segment_reopening`, `segment_sealing`, `seal_failed`, `seal_busy`, `segment_unavailable`, `sealed_reads_busy`, `timestamp_check_busy`, `segment_too_large`, `query_out_of_memory`, `s3_unavailable`, `script_unavailable`, `archive_unsupported`, `verify_unsupported`, `rehydrate_unsupported`, `jobs_unavailable`, `manifest_invalid`, `cursor_invalidated`, `invalid_event_id`, `event_not_found`, `event_archived`, `field_not_reloadable`, `facet_conflict`, `facet_set_conflict`, `saved_query_conflict`, `promoted_attribute_conflict`, `promoted_attribute_limit`, `invalid_ttl_days`, `segment_persistent`, `concurrent_update`, `invalid_retention_value`, `retention_conflict`, `confirmation_required`, `retention_unavailable`, `bad_request`, `invalid_from`, `invalid_to`, `invalid_limit`, `invalid_offset`, `not_found`, `payload_too_large`, `client_closed`, `unauthorized`, `forbidden`, `password_change_required`, `session_required`, `cross_origin`, `host_not_allowed`, `rate_limited`, `auth_disabled`, `user_conflict`, `token_conflict`, `token_limit`, `token_active`, `extract_stale`, `config_conflict`, `last_admin`, `internal_error`.

  `internal_error` is a failure of Logpond itself, such as a database error. Its message is a general one, and the server log has the full error.
- **Redirects.** Trailing slashes redirect with `308`. Wrong method returns `405` with `Allow`.
- **Requests from other sites.** Logpond sends no CORS headers and answers no preflight (`OPTIONS`) requests, so a page on another site can't read a response. A request that isn't a plain read, or a live tail WebSocket, that a browser sends from another site is refused with `403 cross_origin`, with sign-in off and on. That includes a `GET` that does costly work or writes an audit entry: `/api/query/export`, `/api/admin/audit`, `/api/admin/audit/export`, `/api/admin/promoted-attributes/suggest-type` and `/api/admin/retention/policy/preview`. A page of the UI is refused too unless the browser is opening it, as from a link. Ingest to a source that requires a token is the exception.
- **Frames.** Every response has `X-Frame-Options: SAMEORIGIN` and `Content-Security-Policy: frame-ancestors 'self'`, so only Logpond's own pages can frame it (see [Frames and links from other sites](authentication.md#frames-and-links-from-other-sites)).
- **Host names.** With sign-in off, a request for a host name other than `localhost`, an IP address or a name in `auth.allowed_hosts` is refused with `403 host_not_allowed`. `GET /healthz`, and `POST /ingest/:source_name` from anything but a browser, are answered whatever the host name (see [With sign-in off](authentication.md#with-sign-in-off)).
- **Authentication.** With sign-in on (see [Authentication](authentication.md)), every route except `POST /ingest/:source_name` and `GET /healthz` needs a principal: a browser session cookie, a trusted proxy's user header, or `Authorization: Bearer lp_...`. A request with none gets `401 unauthorized`; one without the role gets `403 forbidden`; a read-only token on a write gets `403 forbidden`; a user who must change their password gets `403 password_change_required`; a cross-site browser write gets `403 cross_origin`. `GET /metrics` takes a token only. The roles:

  | Routes | Needs |
  | --- | --- |
  | `GET /healthz`, `POST /ingest/:source_name` | nothing |
  | `GET /metrics` | any token |
  | every `GET` not listed below, and the read-only `POST`s (`/api/query`, `/api/query/count`, `/api/query/histogram`, `/api/parse-query`, `/api/search-suggest`) | viewer (read-only tokens allowed) |
  | saved queries, alerts (`PUT`/`DELETE /api/saved-queries/:id/alert`, `POST /api/alerts/test`), facet sets, and your own account and tokens (`/api/account/*`) | viewer |
  | `/api/admin/*` (including its `GET`s), `/api/segments`, `/api/jobs/:id`, `/api/archive`, `/api/rehydrate`, `/api/rehydrated/:id`, `/api/import`, and facet writes (`POST`/`PATCH`/`DELETE /api/facets`) | admin |
  | any other write | admin |

  Token creation, user management writes, ingest token writes, extraction rule writes and retention policy writes also need a browser sign-in (`403 session_required` for a bearer token). Saved queries, alerts and facet sets carry `created_by: {id, name}` (`null` when made with sign-in off; name `"deleted user"` after the creator is deleted).

## `POST /ingest/:source_name`

Ingest a batch of NDJSON events from a producer (typically Vector).

**Request headers:** `Content-Type: application/x-ndjson` (or `application/json`, `application/ndjson`, or empty). Optional `Content-Encoding: gzip`. **Optional** `Authorization: Bearer <token>` - required only when the source requires a token: it has `ingest_tokens` in the config, or its Require a token switch is on (see [Sources and Extraction](sources-and-extraction.md#authenticating-ingest-with-bearer-tokens) and [Ingest tokens](#ingest-tokens)). Other sources accept unauthenticated POSTs.

**Body:** NDJSON, decompressed size capped at 32 MB.

```
{"timestamp":"2026-05-12T14:32:01.123Z","level":"info","service":"api","message":"user 42 logged in","user_id":42}
{"timestamp":"2026-05-12T14:32:01.250Z","level":"error","service":"api","message":"db connection refused","err":"ECONNREFUSED"}
```

**Response `202 Accepted`:**

```json
{ "accepted": 2, "skipped": 0 }
```

**Errors:** `401 unauthorized` (when the source requires a token and the request lacks one of its active tokens as `Authorization: Bearer <token>`; response includes `WWW-Authenticate: Bearer`), `403 cross_origin` when a browser sends it from another website and the source doesn't require a token, `403 host_not_allowed` when a browser sends it with sign-in off to a host name that isn't in `auth.allowed_hosts` (see [Ingest from a browser](authentication.md#ingest-from-a-browser)), `404 unknown_source`, `413 payload_too_large`, `415` (bad content type), `429 buffer_full` with `Retry-After: 1` when the request's events would take the ingest buffer over `memory_limits.ring_buffer`, `429 ingest_busy` with `Retry-After: 1` when the decoded bodies of the requests already in flight leave no room for this one under `memory_limits.ingest_requests` (see [Configuration](configuration.md)), `429 disk_full` with `Retry-After: 30` when free disk space is at the reserve (see [Free disk space](configuration.md#free-disk-space)), and `503 shutting_down` with `Retry-After: 5` once Logpond has begun to stop (see [the ingest journal](troubleshooting.md#the-ingest-journal)). Both are decided before the body is read. `shutting_down` is answered without reading it; for `disk_full`, the body, up to about 32MB, is read and discarded before the answer is sent, so a sender that writes the whole request before reading the answer receives the `429` and its `Retry-After` rather than a dropped connection; a body declaring more than that is not read, and a client that sends `Expect: 100-continue` gets the `429` before it sends the body. The rest of the body must arrive within 5 minutes plus 4 seconds per remaining MiB, or the connection is closed. The token check comes first, so a request without a valid token gets `401`, not `disk_full`. A body with a `Content-Length` and no encoding is refused before it is read; a gzip or chunked body, whose decoded size is not known up front, can also be refused part way through reading it. Either way nothing from the request is kept, so retry the whole request. A single request larger than `memory_limits.ingest_requests` is served when no other ingest request is in flight.

## `POST /api/parse-query`

Parse a search-bar string into the canonical filter tree without executing.

**Body:**

```json
{ "q": "service:api (level:error OR @duration_ms:>1000) -host:debug-*" }
```

**Response `200 OK`:**

```json
{
  "filter": {
    "op": "and",
    "children": [
      { "field": "service", "op": "eq", "value": "api" },
      { "op": "or", "children": [
        { "field": "level", "op": "eq", "value": "error" },
        { "field": "attributes.duration_ms", "op": "gt", "value": 1000 }
      ] },
      { "op": "and", "not": true, "children": [
        { "field": "host", "op": "starts_with", "value": "debug-" }
      ] }
    ]
  },
  "search": null,
  "warnings": []
}
```

**Errors:** `400 invalid_query_syntax` (with a column number in `details`; also for parentheses nested more than 256 deep), `413 payload_too_large` for a body over 1MiB.

## `POST /api/query`

Execute a query across the time range. The body accepts one of three filter forms:

**Form A - search-bar string:**

```json
{
  "time_range": { "from": "2026-05-12T10:00:00Z", "to": "2026-05-12T11:00:00Z" },
  "q": "service:api level:(error OR warn) \"connection refused\"",
  "facets": ["service", "level", "host", "user_id"],
  "sort": [{ "field": "timestamp", "order": "desc" }],
  "limit": 100,
  "cursor": null
}
```

**Form B - canonical filter tree:**

```json
{
  "time_range": { "from": "...", "to": "..." },
  "filter": { "op": "and", "children": [
    { "field": "service", "op": "eq", "value": "api" },
    { "field": "level",   "op": "in", "value": ["error", "warn"] }
  ] },
  "search": "connection refused"
}
```

**Form C - legacy flat filters:**

```json
{
  "time_range": { "from": "...", "to": "..." },
  "filters": [
    { "field": "service", "op": "eq", "value": "api" }
  ]
}
```

`search` is free text in the search-bar syntax (see [Free text](search-syntax.md#free-text)): each word must appear in the event's message or raw line, and a phrase in double quotes must appear exactly, so `connection refused` above finds events holding both words in any order. In `search`, `OR`, `AND`, `NOT`, a leading `-` and `field:value` are plain words, and a backslash not followed by `*`, `?` or `\` is literal. With `q`, the free-text terms of `q` are added to `search`'s. A filter tree may also hold a free-text condition as a leaf with no `field`, `{"op": "search", "value": "timeout"}`, under `or` or `not` groups. A wildcard word too long to run (see [Wildcards in free text](search-syntax.md#wildcards-in-free-text)) in `search` or a `search` leaf is a 400 `invalid_query_syntax`; in `q` it is a parse error with its position.

A filter leaf's `field` is a core column or `attributes.` followed by a path in the search bar's syntax, so a key that contains dots is a quoted segment, with the quotes escaped in JSON: `{"field": "attributes.label.\"com.dokku.process-type\"", "op": "eq", "value": "web"}` (see [Keys that contain dots](search-syntax.md#keys-that-contain-dots)). A path with a key named `*`, an empty key (`attributes.a..b`) or brackets outside quotes (`attributes.items[0].id`; array elements can't be filtered on, so quote the key if it really holds brackets, `attributes."items[0]"`) is a `400 invalid_filter`.

A leaf's `value` can be text, a number or a boolean, and the comparison is lenient: `eq` with `200` also finds the text `"200"`. These values are a `400 invalid_filter` that names the field:

| Field | Operators | Refused values |
| --- | --- | --- |
| any | `in`, `not_in` | anything but a non-empty list, and a list holding an object or a list |
| any | the others, except `exists` | `null`, an object, a list |
| `service`, `level`, `message`, `host`, `source`, `raw` | `gt`, `gte`, `lt`, `lte` | a number or a boolean; these compare text, so send `"5"` |
| `attributes.*` | `gt`, `gte`, `lt`, `lte` | a boolean; use `eq` |
| `timestamp` | see below | anything but a time as a string |

A leaf on `timestamp` takes `gt`, `gte`, `lt`, `lte` and `exists`, and with `"case_sensitive": true` also `eq`, `neq`, `in` and `not_in`. Its values are times as strings, in RFC 3339 (`2026-05-12T14:00:00Z`) or another form DuckDB reads as a timestamp, such as `2026-05-12` or `2026-05-12 14:00:00`. One value can have at most 100 bytes, and a filter can compare `timestamp` with at most 1,000 values over all its leaves. Any other value or operator is a `400 invalid_filter`. A saved query that holds one still loads, and running it returns that error; an alert on it shows the error as its last check.

A query can hold at most 1,000 conditions, counted over its filter and its free text together: each comparison, each `and`/`or` group and each free-text word is one. An `in` or `not_in` list is one condition however long it is, and all lists together can hold at most 5,000 values. The free-text words together can take at most 256KiB as the search patterns they run as, where a letter takes 4 bytes, a letter outside ASCII up to about 20 and a `?` or `*` about 20, so about 65,000 letters. A `contains` value on `raw` that starts with a letter or digit a JSON escape ends in (such as `n`, `t` or a hex digit) counts toward the same 256KiB, with about its own length for each such escape. Past any of these the answer is `400 filter_too_large`, and past 32 levels of nesting `400 filter_too_deep`; the message gives the limit and what was sent. To match many values of one field, use one `in` list rather than an `or` of comparisons.

`q`, `filter`, and `filters` are mutually exclusive (one or none). `facets`, `sort`, `limit`, `cursor` and `body_limit` are optional. Limit defaults to 100, max 1000 (silently clamped). `sort` takes at most 5 keys, a facet named more than once in `facets` is computed once, and the body can be at most 1MiB (`413 payload_too_large`). The time range is required and its span cannot exceed `query.max_time_range` (default 7 days).

**Paging.** When more events match than `limit`, the response has a `next_cursor`; send it back as `cursor`, with the same query, time range and sort, for the next page. Events with the same timestamp always come back in the same order, so paging through them returns each event once. Events written after the first page that sort before the cursor are not shown. Every sort pages, on any keys: the cursor holds the last event's value for each sort key and its place among events with the same values. Events with no `service`, `level` or `host` sort after every value, in both directions. A sort whose first key is not `timestamp` reads every hour in the time range for each page, so over a long range it is much slower than a sort on `timestamp`: with a word term (free text, or a `message` or `raw` filter) it reads every event's message and raw in the range, and its span is capped by `query.max_term_sort_range` (default 24 hours, `400 time_range_too_large` past it); filtered only on other fields, attributes included, it is not capped but still reads every hour. While such a request runs it holds a place in the sealed-read queue, so several at once can make other searches answer `503 sealed_reads_busy`. A cursor sent with a different sort, another key or the other direction, gets `410 cursor_invalidated`, as does one that does not decode or whose segment was deleted. A cursor held while its hour's segment seals, or one from an older version of Logpond, can return events with the same sort values that an earlier page already showed, once; on a field with few values, such as `level`, that can be many events.

**Response `200 OK`:**

```json
{
  "events": [
    {
      "timestamp": "2026-05-12T10:58:14.221000Z",
      "service": "api",
      "level": "error",
      "message": "db connection refused",
      "host": "app-1",
      "source": "default",
      "attributes": { "user_id": 42, "request_id": "r-882" },
      "raw": "{...}",
      "id": "ev1.UBIyMDI2MDUxMjEwMDDn..."
    }
  ],
  "next_cursor": "eyJ0cyI6...",
  "stats": { "rows_scanned": 143821, "rows_returned": 100, "segments_read": 2, "duration_ms": 312 },
  "facets": {
    "service": {
      "values": [ { "value": "api", "count": 12420 }, { "value": "worker", "count": 3801 } ],
      "cardinality_cap": 100, "truncated": false, "sample_segments": 24
    },
    "level": {
      "values": [ { "value": "info", "count": 14210 }, { "value": "warn", "count": 2100 } ],
      "cardinality_cap": 10, "truncated": false, "sample_segments": 24
    }
  }
}
```

**Long bodies.** Each event's `message`, `raw` and every attribute string value longer than `body_limit` bytes is cut to that many, on a character boundary (a character drawn from several, such as an emoji with a skin-tone modifier, may still be split). `body_limit` defaults to `query.result_body_limit` (4KiB unless configured, see [Configuration](configuration.md)); `0` returns every body whole, and other values below 256 get `400 bad_request`. An event that had anything cut gets `truncated`, the full byte length of each cut body, with attribute values by their path (dot-separated; a key holding a dot or starting with a double quote is quoted, and an array element is its index; this is the [extraction path](sources-and-extraction.md#paths) form, which differs from a search field: there a key of digits is an array index and other keys are left unquoted). Attribute keys, numbers, booleans and nulls are never cut. Events with nothing cut have no `truncated` key.

```json
{
  "id": "ev1.UBIyMDI2MDUxMjEwMDDn...",
  "message": "panic: runtime error: index out of range [4096] with length 4096 goroutine 1 [running]: ...",
  "raw": "{\"ts\":\"2026-05-12T10:58:14.221Z\",\"msg\":\"panic: runtime...",
  "attributes": { "stack": "goroutine 1 [running]:\nmain.main()...", "user_id": 42 },
  "truncated": { "message": 32768, "raw": 33190, "attributes": { "stack": 18342, "\"http.body\"": 9120, "items.3.payload": 5000 } }
}
```

**Event ids.** Every event has an `id` that `GET /api/events/:id` reads the whole event with. Treat it as opaque: its form can change between versions. It stays valid while the event is stored, whatever `body_limit` the page used.

An open segment that cannot be read while the disk is full is skipped, and the response gets a `warnings` list naming it (the key is left out when there is nothing to warn about). The other segments' events are returned as usual. An open segment whose database is being reopened, for example after a background checkpoint or storing events ran out of memory, is not skipped: the request waits for the reopen, up to 30 seconds, and past that fails with `503 segment_reopening` and `Retry-After`:

```json
{
  "warnings": [
    {
      "code": "segment_unavailable",
      "message": "some open segments cannot be read while the disk is full; their events are missing from these results until space frees",
      "segments": ["202605121300"]
    }
  ]
}
```

An open segment that needs more memory to open than Logpond has is skipped the same way, in a `segment_unavailable` warning of its own whose message says what `memory_limits.duckdb` has to be above (see [troubleshooting](troubleshooting.md#an-open-hour-needs-more-memory-to-open)).

A segment whose file searches cannot read is skipped with a `segment_unavailable` warning of its own, whose message gives the reason and what to do: a `timestamp` that is missing or no timestamp, a column with a name Logpond uses itself, a damaged Parquet footer, or data that is damaged or missing, not UTF-8, or not JSON in a `JSON` column (see [Repairing a segment searches skip](rehydration-and-import.md#repairing-a-segment-searches-skip) and [Damaged data](rehydration-and-import.md#damaged-data)):

```json
{
  "code": "segment_unavailable",
  "message": "segment old-import cannot be searched: column \"timestamp\" is VARCHAR and must be a timestamp. Some or all of its events are missing from these results: copy the segment's Parquet out of rehydrated/, import a corrected file under another segment_id, and only then evict the segment",
  "segments": ["old-import"]
}
```

A sealed segment that needs more memory to read than `memory_limits.sealed_reads` holds is skipped the same way, with a `segment_too_large` warning whose message names the memory it needs and the size of its events. A segment the filter rules out by its column statistics is not read at all and gets no warning:

```json
{
  "code": "segment_too_large",
  "message": "segment 202605121000 needs about 709MB of memory to read (events of about 32KB), more than memory_limits.sealed_reads (128MB); their events are missing from these results",
  "segments": ["202605121000"]
}
```

`/api/query/count` and `/api/query/histogram` add the same `warnings`.

A facet over a field with many distinct values is approximate (see [Facets](facets.md#how-facets-are-computed)): its block has `approximate: true`, `truncated: true`, and `distinct_estimate`, the largest one segment's estimate of its distinct values, so "at least about" that many; its `values` have exact counts and it has no `truncated_count`. A facet that could not be computed has `values: []` and `unavailable`, with the code `out_of_memory` (its statements ran out of memory), `not_supported` (a facet on `message` or `raw`) or `invalid_field` (a facet whose field can't be searched, such as `attributes.a.*` or an unknown field; see [Facets](facets.md#how-facets-are-computed)), and the response gets a `facet_unavailable` warning naming it. The results and the other facets are complete.

```json
{
  "facets": {
    "request_id": {
      "values": [ { "value": "r-882", "count": 3 } ],
      "cardinality_cap": 25, "truncated": true, "sample_segments": 24,
      "approximate": true, "distinct_estimate": 3600000
    },
    "body": {
      "values": [], "cardinality_cap": 50, "truncated": false, "sample_segments": 0,
      "unavailable": { "code": "not_supported", "message": "Message and raw can't be used as facets." }
    }
  },
  "warnings": [
    { "code": "facet_unavailable", "message": "some facets could not be computed; the results and the other facets are complete", "facets": ["body"] }
  ]
}
```

**Errors:** `400 bad_request` (an unknown `sort` field or order, or more than 5 sort keys), `400 invalid_filter`, `400 invalid_query_syntax`, `400 time_range_too_large` (also a search with a word term sorted first on a field other than `timestamp` over more than `query.max_term_sort_range`), `400 filter_too_deep`, `400 filter_too_large`, `410 cursor_invalidated`, `413 payload_too_large`, `500 query_out_of_memory` (a statement on a sealed segment ran out of memory within its share of `memory_limits.sealed_reads`, again after a retry on one thread with the whole pool; or a statement on the open segment ran out of memory under `memory_limits.duckdb`, and the message names that setting), `503 sealed_reads_busy` with `Retry-After: 1` (the request's first statement on a sealed segment waited 30 seconds for memory while more than four other requests were queued ahead of it; otherwise it keeps waiting, so one Search page alone never gets it; see [Troubleshooting](troubleshooting.md#searches-are-busy)), and `503 timestamp_check_busy` with `Retry-After: 1` (the filter's `timestamp` values could not be checked within 2 seconds; retry, or write them in RFC 3339, which needs no wait). Count and histogram return the same errors.

## `GET /api/events/:id`

The whole event an `id` from `POST /api/query` (or the Search view) names, never cut by `query.result_body_limit`. The response is the event in the same shape as in `POST /api/query`, with no `truncated` key:

```json
{
  "timestamp": "2026-05-12T10:58:14.221000Z",
  "service": "api", "level": "error", "message": "...", "host": "app-1", "source": "default",
  "attributes": { "stack": "..." }, "raw": "{...}",
  "id": "ev1.UBIyMDI2MDUxMjEwMDDn..."
}
```

`?part=raw` returns only the raw line, as `text/plain; charset=utf-8`, with `X-Content-Type-Options: nosniff` and `Content-Security-Policy: sandbox; default-src 'none'; frame-ancestors 'self'`, so a browser opening it never runs anything in it. Every answer, found or not, has `Cache-Control: private, no-store`, so events never stay in the browser's cache.

An id names one stored event. An id from an open hour finds its event again after the hour seals. Two events whose raw lines are identical, from the same source at the same microsecond, can share an id from an open hour; the answer is then the first of them, and has `"matches": 2` (the number that fit) and an `X-Logpond-Event-Matches: 2` header.

**Errors:** `400 invalid_event_id` (not an id), `400 bad_request` (a `part` other than `raw`), `404 event_not_found` (the event is no longer stored: retention removed its hour), `409 event_archived` (the event's hour is archived and not on local disk; rehydrate it, see [Rehydration and import](rehydration-and-import.md), then ask again). The 409's `details` name the archived `segments`, and the second the event is in as `from` and `to`: a rehydrate of that range brings those segments back. For an id that does not name its segment, such as one from the live tail, a 409 means the event may be archived: the event is in none of the stored segments that cover its time, and one that covers it is archived, so if a rehydrate does not bring it back it was not stored there. `503 segment_sealing` (the open hour that may hold the event is being sealed and cannot be read now, which is rare since a sealing hour is read through its seal; ask again once the seal finishes), `503 segment_unavailable` (that open hour can't be read while the disk is full, or needs more memory to open than Logpond has) and `503 segment_reopening` (its database is being reopened) come with a `Retry-After` header: 30 seconds for a seal, which takes minutes, 60 for an hour that needs more memory, and 5 for the others. `503 segment_unavailable` without a `Retry-After` means that the event is in none of the segments that could be read, and that one which may hold it has a file searches cannot read; the message names it and says why. Plus the sealed-read errors of `POST /api/query`: `422 segment_too_large`, `500 query_out_of_memory`, `503 sealed_reads_busy`.

```json
{ "error": { "code": "event_archived", "message": "the event's segment is archived; rehydrate its time range to read it",
  "details": { "segments": ["202605121000"], "from": "2026-05-12T10:15:07Z", "to": "2026-05-12T10:15:08Z" } } }
```

A viewer can read events when sign-in is on.

## `GET /api/query/export`

Download the events matching a search as NDJSON or CSV. Logpond first chooses which rows the export holds, so the first byte waits until that is done, then streams the rows without holding the whole result in memory. It stops at a hard cap of 10,000 rows.

**Query parameters:**

| Parameter | Required | Description |
| --- | --- | --- |
| `from`, `to` | yes | RFC 3339 time range, as `time_range` in `/api/query`. Subject to `query.max_time_range`. |
| `q` | no | Search-bar string ([search syntax](search-syntax.md)), as `q` in `/api/query`. Empty matches everything in the range. |
| `format` | no | `ndjson` (default) or `csv`. |
| `sort` | no | Timestamp order: `desc` (newest first, default) or `asc`. |

```bash
curl -OJ -H "Authorization: Bearer $LOGPOND_TOKEN" 'http://localhost:8080/api/query/export?format=csv&q=level%3Aerror&from=2026-05-12T10:00:00Z&to=2026-05-12T11:00:00Z'
```

The `Authorization` header is needed only when sign-in is on; any token works.

**Response `200 OK`.** The body is a file download:

```
Content-Type: application/x-ndjson            (text/csv; charset=utf-8 for CSV)
Content-Disposition: attachment; filename="logpond-20260512T100000Z-20260512T110000Z.ndjson"
X-Logpond-Export-Truncated: false
X-Logpond-Export-Row-Cap: 10000
```

An open segment that cannot be read while the disk is full when the export starts is skipped and named in a header, `X-Logpond-Warning: segment_unavailable; segments=202605121300`. So are an open segment that needs more memory to open than Logpond has, and a segment whose file searches cannot read. One that becomes unreadable during the export fails it like any other read error: the connection ends before the file is complete. When it was the file's data that could not be read, the next export leaves that segment out and names it.

`X-Logpond-Export-Truncated` is `true` when the search matched more than 10,000 rows, so the file holds only the first 10,000 in sort order. It is worked out before the first row is sent, from the rows stored when the export started: rows ingested while it runs are not exported and do not change it. A segment that retention or a rehydrated delete removes in the moment before the export reads it is left out; once the export reads a segment, the segment is kept until the export ends.

**NDJSON.** One event per line, the same object as an element of `events` in `/api/query`, with `attributes` copied through as stored:

```
{"timestamp":"2026-05-12T10:58:14.221Z","service":"api","level":"error","message":"db connection refused","host":"app-1","source":"default","attributes":{"user_id":42,"http":{"status_code":503}},"raw":"{...}"}
```

**CSV.** RFC 4180, with a header row. The columns are `timestamp`, `level`, `service`, `host`, `source`, `message`, then one `attributes.<path>` column for every attribute key in the exported rows, sorted by their dotted name. Nested objects are flattened to dotted paths (`attributes.http.status_code`), and a key that contains dots is written as it is (`attributes.com.dokku.app-name`), so a key with a dot and the same path nested have the same name and share a column. When one event holds both, such as `{"a.b": 1, "a": {"b": 2}}`, that name gets one column per path instead, so both values are kept: the columns are named in the search bar's quoted form (see [Keys that contain dots](search-syntax.md#keys-that-contain-dots)), `attributes."a.b"` for the key with the dot and `attributes.a.b` for the nested path, and they sit together where the one column would be. In the rare case that one of those quoted names spells another attribute's name, which takes a key that holds a `"`, that attribute's column is written in the quoted form too, so no two columns share a name. Arrays and empty objects are written as compact JSON; `null` and missing attributes are empty cells. The raw payload is not included; use NDJSON for it. A text cell that starts with `=`, `+`, `-`, `@`, a tab or a carriage return, or with NUL bytes and then one of them, gets a leading `'` so spreadsheets do not run it as a formula.

```
timestamp,level,service,host,source,message,attributes.http.status_code,attributes.user_id
2026-05-12T10:58:14.221Z,error,api,app-1,default,db connection refused,503,42
```

Rows come out in the requested order across all segments, including segments whose time ranges overlap (late events, an [import](rehydration-and-import.md)), and rows with the same timestamp in the order search pages show them. A CSV export reads the rows twice, once to find its columns and once to write them.

**Errors:** returned with the usual envelope before any row is sent: `400 bad_request` (unknown `format` or `sort`), `400 invalid_time_range`, `400 time_range_too_large`, `400 invalid_query_syntax`, `400 invalid_filter`, `400 filter_too_deep`, `400 filter_too_large`, `503 segment_reopening` (an open segment's database is being reopened, as for `/api/query`), and `503 segment_sealing` (an open segment in the range is being sealed and cannot be read now, which is rare: a sealing hour is read through its seal and the switch to its Parquet; its rows can be read once the seal ends). Both `503`s carry `Retry-After: 5`. `422 segment_too_large` means a sealed segment the export would read needs more memory than `memory_limits.sealed_reads` holds; the message names it and what it needs. `503 sealed_reads_busy`, `503 timestamp_check_busy` and `500 query_out_of_memory` are as for `/api/query`. `503 sealed_reads_busy` can also answer for the open hour while it seals, since its reads take memory from the same pool. A failure after rows have been sent, such as a segment that cannot be read, an export still reading an hour 15 minutes after its seal, or a client that stops reading for 5 minutes, closes the connection without finishing the body, so the download fails instead of ending early as if it were complete.

## `POST /api/query/count`

Return just the matching event count for a query. Body shape matches `/api/query`; `sort`, `limit`, `cursor`, and `facets` are ignored.

**Response `200 OK`:**

```json
{ "count": 1243, "exact": true, "duration_ms": 42 }
```

Counts above 10,000 short-circuit:

```json
{ "count": 10000, "exact": false, "lower_bound": true, "duration_ms": 18 }
```

## `POST /api/query/histogram`

Count matching events per time bucket across the time range. This backs the search view's event-count histogram. Body shape matches `/api/query`, with the same filter forms and the same time range rules; `sort`, `limit`, `cursor`, and `facets` are ignored.

The bucket width is picked from the range: the smallest of 1, 2, 5, 10, 15 or 30 seconds, 1, 2, 5, 10, 15 or 30 minutes, 1, 2, 3, 6 or 12 hours, or 1, 2, 7, 14 or 30 days that splits the range into at most 60 buckets. A range over 1,800 days uses a multiple of 30 days. Bucket edges are aligned to the width in UTC (a 30 minute bucket starts on the hour or the half hour), so a range that does not start on an edge gets one more bucket. The first and last buckets are clipped to the range, and buckets with no events are included with a count of 0.

**Response `200 OK`:**

```json
{
  "time_range": { "from": "2026-05-12T10:00:30Z", "to": "2026-05-12T11:00:30Z" },
  "interval_ms": 60000,
  "buckets": [
    { "start": "2026-05-12T10:00:30Z", "end": "2026-05-12T10:01:00Z", "count": 12 },
    { "start": "2026-05-12T10:01:00Z", "end": "2026-05-12T10:02:00Z", "count": 0 },
    { "start": "2026-05-12T11:00:00Z", "end": "2026-05-12T11:00:30Z", "count": 3 }
  ],
  "total": 1243,
  "duration_ms": 38
}
```

`total` is the sum of the bucket counts, which is the exact number of matching events (it has no 10,000 cap, unlike `/api/query/count`). An event exactly at `to` is counted in the last bucket. Times are in UTC, except one that would leave the years 0 to 9999 there, which a range sent with an offset can reach: it comes back with an offset, as the same instant.

Each sealed segment keeps its events counted per minute and level. A histogram with no free-text terms, a filter that is absent or names only `level` with at most 1,000 values, and buckets of a minute or more adds up those counts instead of reading the segment. A sealed segment answered from its stored counts is not read, so it gives the histogram no `segment_too_large` or `segment_unavailable` warning even when the search over the same range warns about it; only a segment the histogram reads, or the partial minute it reads at each end of the range, can warn. The exception is a segment that a read has already found to have damaged data: the histogram leaves it out and warns, as every other read does.

**Errors:** `400 bad_request`, `400 invalid_time_range`, `400 invalid_filter`, `400 invalid_query_syntax`, `400 time_range_too_large`, `400 filter_too_deep`, `400 filter_too_large`, `413 payload_too_large`.

## `POST /api/search-suggest`

Context-aware autocomplete suggestions for a partial query.

**Body:**

```json
{ "q": "service:api level:", "cursor_pos": 18, "time_range": { "from": "now-1h", "to": "now" } }
```

The body can be at most 1MiB (`413 payload_too_large`).

**Response - value context (`200 OK`):**

```json
{
  "context": "value",
  "field": "level",
  "suggestions": [
    { "text": "info",  "kind": "value", "count": 14210 },
    { "text": "warn",  "kind": "value", "count": 2100 },
    { "text": "error", "kind": "value", "count": 1013 }
  ]
}
```

**Response - field context:**

```json
{
  "context": "field",
  "prefix": "le",
  "suggestions": [
    { "text": "level", "kind": "core", "description": "Log level" }
  ]
}
```

**Response - combinator context:**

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

## `GET /api/query/stream` (WebSocket)

Stream matching events as they ingest. See [Live Tail](live-tail.md) for the full protocol. Connection is HTTP GET upgraded to WebSocket; subscription messages take the same `q`/`filter`/`filters` shape as `/api/query`, `{"type":"pause"}` and `{"type":"resume"}` pause and resume the stream, and `{"type":"stop"}` ends the subscription until the next one. Event frames carry the event's `id` for `GET /api/events/{id}`, and cut long bodies at `query.result_body_limit` with `truncated` as in `POST /api/query`. Status frames report sampling under `live_tail.rate_cap` and `live_tail.byte_cap`. Close codes: `4001 filter_required`, `4002 invalid_filter` (also an unknown frame `type`), `4003 slow_client`, `4004 too_many_clients`.

## `GET /api/segments`

List segments with optional state and time filters. Backs the Admin view.

**Query parameters:** `state` (repeatable), `from`, `to`, `source`, `limit`, `offset`.

**Response `200 OK`:**

```json
{
  "segments": [
    {
      "id": "202605121400",
      "state": "sealed",
      "time_start": "2026-05-12T14:00:00.012Z",
      "time_end": "2026-05-12T14:59:59.981Z",
      "window_start": "2026-05-12T14:00:00Z",
      "window_end": "2026-05-12T15:00:00Z",
      "row_count": 3598221,
      "size_bytes": 1841299832,
      "size_compressed": 183921002,
      "local_path": "/data/segments/sealed/202605121400.parquet",
      "s3_url": null,
      "archive_ref": null,
      "source_names": ["default", "nginx"],
      "sealed_at": "2026-05-12T15:00:04Z",
      "archived_at": null,
      "rehydrated_at": null,
      "evict_after": null,
      "persistent": false,
      "overlaps": []
    }
  ],
  "total": 482, "limit": 100, "offset": 0
}
```

Segments are listed by `window_start`, newest first. `window_start` and `window_end` are the segment's window, the time range its ID names, which retention and the archive's key layout use. `time_start` and `time_end` are the window while the segment is active, and its earliest and latest event once it is sealed; they can lie outside the window when the segment holds late events. `from` and `to` select segments whose `time_start`-`time_end` overlaps them.

Possible `state` values: `active`, `sealed`, `archived`, `rehydrated`, `lost`. `evict_after` is a rehydrated segment's time limit; `persistent` is `true` for a rehydrated segment kept until removed (no `evict_after`).

## `POST /api/archive`

Trigger an archive job. Body has exactly one of `segment_id` or `older_than`.

```json
{ "segment_id": "202605121400" }
```

```json
{ "older_than": "30d" }
```

**Response `202 Accepted`:**

```json
{ "job_id": "arc-7c1f", "segments": ["202605121400"], "status_url": "/api/jobs/arc-7c1f" }
```

**Errors:** `400 bad_request`, `404 not_found` (no sealed segment matches), `501 archive_unsupported` (when `archive.backend: none`), `503 s3_unavailable` or `503 script_unavailable`.

## `POST /api/rehydrate`

Pull archived segments back to local disk.

```json
{
  "time_range": { "from": "2026-04-12T00:00:00Z", "to": "2026-04-13T00:00:00Z" },
  "ttl_days": 7,
  "persistent": false
}
```

**Response `202 Accepted`:**

```json
{
  "job_id": "reh-3a02",
  "segments": ["202604120000", "..."],
  "segment_count": 24,
  "total_bytes": 4423800000,
  "estimated_seconds": 90,
  "status_url": "/api/jobs/reh-3a02"
}
```

Give exactly one of `time_range` or `segment_id`. `ttl_days` is how long to keep the segments, from 1 to 365 days; leave it out (or send `0`) for the configured default, `rehydration.ttl_days`. `persistent: true` keeps them until removed and can't be combined with `ttl_days`. A segment that is already rehydrated is never shortened: a longer limit lengthens it, a shorter one leaves it, and a segment kept until removed stays that way. A segment evicted before the job reaches it is downloaded again.

**Errors:** `400 bad_request` (bad JSON, both `time_range` and `segment_id`, or `persistent: true` with `ttl_days`), `400 invalid_ttl_days` (`ttl_days` below 0 or above 365), `404 not_found` (no archived segments match), `429 disk_full` with `Retry-After: 30` (free disk space is at the reserve, or the segments' size would take it below the reserve plus the next seal's need; see [Free disk space](configuration.md#free-disk-space)), `501 rehydrate_unsupported` (when the configured backend cannot retrieve). A job that can't update a segment's limit after three tries because of concurrent changes fails with `concurrent_update`; one stopped because free disk space reached the reserve fails with `disk_full` and removes what it had downloaded of the segment it was on.

## `DELETE /api/rehydrated/:id`

Evict a rehydrated segment from local disk. The archive copy is untouched.

**Response:** `204 No Content`. **Errors:** `404 not_found`, `409 segment_busy` (a query is reading the segment, or a rehydrate job or the evictor is working on it: "segment is busy").

## `PATCH /api/rehydrated/:id`

Change a rehydrated segment's time limit. The body is one of:

| Body | Does | Audit action |
| --- | --- | --- |
| `{ "extend_days": 7 }` | Adds the days to the current limit, or to now when the limit has passed. | `rehydrated.extend` |
| `{ "persistent": true }` | Keeps the segment until removed. Already kept until removed is a no-op. | `rehydrated.pin` |
| `{ "persistent": false, "ttl_days": 3 }` | Sets the limit to the days from now, also on a segment kept until removed. | `rehydrated.set_limit` |

Days are 1 to 365, and the new limit can't end more than 365 days from now.

**Response `200 OK`:** the segment, as in `GET /api/segments`.

**Errors:** `400 bad_request` (any other body), `400 invalid_ttl_days` (days out of range, or a limit more than 365 days away), `404 not_found` (no such segment, or it isn't rehydrated), `409 segment_persistent` (`extend_days` on a segment kept until removed), `409 concurrent_update` (the limit changed under three tries in a row; try again).

## `POST /api/import`

Sideload a Parquet plus its manifest as a rehydrated segment.

**Request:** `multipart/form-data` with `parquet` and `manifest` parts. Optional `?persistent=true` query parameter. Body size cap 5 GB.

**Response `201 Created`:**

```json
{
  "segment_id": "202604120100",
  "state": "rehydrated",
  "row_count": 3601001,
  "size_bytes": 1842500000,
  "evict_after": "2026-05-19T12:00:00Z",
  "persistent": false,
  "overlaps": []
}
```

**Errors:** `400 manifest_invalid` (including a `segment_id` that is not 1 to 128 letters, digits, `-`, `_` and `.`, starting with a letter or a digit, a negative `row_count` or size, a manifest over 1MiB, a time outside the years 0 to 9999 in UTC, and a window that ends more than 24 hours after the server's clock), `400 bad_request` (missing PAR1 header or SHA mismatch), `409 segment_conflict` (segment ID already present, or a file with its name that belongs to something else; the message says which), `413 payload_too_large` (a `Content-Length` over 5GB, refused before the body is read), `429 disk_full` with `Retry-After: 30` (free disk space is at the reserve, or the upload's `Content-Length` would take it below the reserve plus the next seal's need, checked before anything is written; or the disk reached the reserve while the body was read, in which case nothing is kept). A refused upload with a `Content-Length` is read to its end and discarded before the answer is sent, so a client that sends its whole body before reading the answer gets it; the rest must arrive within 5 minutes plus 4 seconds per remaining MiB, or the connection is closed. A client that sends `Expect: 100-continue` gets the refusal before it sends the body.

## `POST /api/saved-queries`

Save a query by name for re-use.

```json
{
  "name": "api errors last 24h",
  "freeze_times": false,
  "query": { "time_range": { "from": "now-24h", "to": "now" }, "q": "service:api level:error" }
}
```

**Response `201 Created`:**

```json
{ "id": "sq-9a01", "name": "api errors last 24h", "created_at": "2026-05-12T14:35:00Z", "created_by": { "id": "1a2b...", "name": "admin" } }
```

**Errors:** `409 saved_query_conflict` on name collision. With `details.field: "query"`: `400 invalid_filter` for a filter that compares a field with a value of the wrong type, `400 filter_too_deep` and `400 filter_too_large` for one over a limit, and `400 invalid_query_syntax` for a wildcard word too long to run. Saving does not check everything: a `q` with a syntax error, a filter node of the wrong shape, a `timestamp` value that is no time, and `q` together with a filter are saved. Running such a query, or a refused one that an older version saved, returns the error, and an alert on it shows the error as its last check.

The body may also hold an `alert` object, the same as the body of [`PUT /api/saved-queries/:id/alert`](#put-apisaved-queriesidalert), to save the query and its alert together. The alert is checked before anything is stored: a bad alert returns `400 bad_request` with `details.field` such as `alert.target`, and no query is saved. The `201` response then has an `alert` field shaped like the alert responses below.

## `GET /api/saved-queries`

List saved queries.

```json
{
  "saved_queries": [
    { "id": "sq-9a01", "name": "...", "query": { "..." : "..." }, "created_at": "..." }
  ]
}
```

## `DELETE /api/saved-queries/:id`

Remove a saved query, and its alert if it has one.

**Response:** `204` or `404`.

## `GET /api/saved-queries/:id/alert`

The saved query's alert (see [Alerts](alerts.md)).

**Response `200 OK`:**

```json
{
  "saved_query_id": "sq-9a01",
  "name": "Worker errors",
  "q": "service:worker level:error",
  "enabled": true,
  "comparator": "above",
  "threshold": 50,
  "window": "5m",
  "delivery": "webhook",
  "target": "https://hooks.example.com/T0/abc",
  "state": "triggered",
  "triggered_at": "2026-12-08T14:32:00Z",
  "last_checked_at": "2026-12-08T14:33:00Z",
  "last_count": 73,
  "last_count_exact": true,
  "last_error": null,
  "last_notified_at": "2026-12-08T14:32:01Z",
  "last_delivery_error": null,
  "created_at": "2026-12-08T14:20:00Z",
  "updated_at": "2026-12-08T14:20:00Z"
}
```

`state` is `ok` or `triggered`. `last_error` is set when the last check failed; `last_delivery_error` when the last notification could not be delivered (it is retried at the next check).

**Errors:** `404 not_found` when the saved query has no alert.

## `PUT /api/saved-queries/:id/alert`

Create or replace the saved query's alert.

```json
{
  "enabled": true,
  "comparator": "above",
  "threshold": 50,
  "window": "5m",
  "delivery": "webhook",
  "target": "https://hooks.example.com/T0/abc"
}
```

| Field | Rules |
| --- | --- |
| `enabled` | Optional, default `true`. Turning an alert off resets its state to `ok` without a notification. |
| `comparator` | `above` (count > threshold) or `below` (count < threshold). |
| `threshold` | Required. A whole number from 0 to 1,000,000,000; at least 1 with `below`. |
| `window` | A duration such as `5m`, `1h` or `1d`, from `1m` to `query.max_time_range`. |
| `delivery` | `webhook` or `script`. |
| `target` | For `webhook`, an `http` or `https` URL. For `script`, an absolute, normalized path to an executable file on the Logpond host. |

Replacing a rule keeps the alert's state; the next check judges the new rule against it.

**Response `200 OK`:** the alert, as for `GET`.

**Errors:** `400 bad_request` with `details.field` naming the bad field (unknown fields are rejected too), `404 not_found` when the saved query does not exist.

## `DELETE /api/saved-queries/:id/alert`

Remove the saved query's alert. The saved query stays.

**Response:** `204` or `404`.

## `GET /api/alerts`

Every alert, ordered by saved query name, with the check interval.

```json
{
  "alerts": [ { "saved_query_id": "sq-9a01", "name": "Worker errors", "...": "..." } ],
  "check_interval": "1m"
}
```

## `POST /api/alerts/test`

Send test notifications (`"event": "test"`). They use the alert's last check (or a count of 0 before the first one) and run no query. Webhooks get one attempt.

The body picks what to test:

- `{"alert": {...}, "name": "...", "q": "..."}`: an alert that is not saved yet, as the save dialog's **Send test** does. `alert` is checked like the `PUT` body. Add `"saved_query_id"` to use a saved query's name and query instead.
- `{"saved_query_id": "sq-9a01"}`: that saved query's alert.
- An empty body or `{}`: every enabled alert, as the Alerts page's **Send test to all** does.

**Response `200 OK`**, also when a delivery fails:

```json
{
  "results": [
    { "saved_query_id": "sq-9a01", "name": "Worker errors", "delivery": "webhook", "ok": false, "error": "webhook returned HTTP 404" }
  ],
  "sent": 0,
  "failed": 1
}
```

**Errors:** `400 bad_request` for a bad `alert`, `404 not_found` for a `saved_query_id` without an alert.

## `GET /api/facets`

List configured facets, including built-ins.

```json
{
  "facets": [
    { "name": "service", "field": "service",            "kind": "builtin", "source": null, "cardinality_cap": 100, "cap_source": "default", "value_type": "string", "display_label": "Service" },
    { "name": "level",   "field": "level",              "kind": "builtin", "source": null, "cardinality_cap": 10,  "cap_source": "config", "ui_cardinality_cap": 25, "value_type": "string", "display_label": "Level" },
    { "name": "user_id", "field": "attributes.user.id", "kind": "custom",  "source": "ui",  "cardinality_cap": 25,  "value_type": "string", "display_label": "User ID", "created_at": "...", "updated_at": "..." }
  ]
}
```

Built-in facets carry `cap_source`, where `cardinality_cap` comes from: `default`, `config` (`facets.builtin.<name>.cap`, which wins) or `ui` (set with `PATCH`). `ui_cardinality_cap` is the cap set with `PATCH`, present only when there is one; next to `cap_source: "config"` it is saved but ignored until the config value is removed.

A config facet that hides a UI facet of the same name (config wins) carries `hidden_ui_facet`, with the hidden facet's `field`, `display_label` and `cardinality_cap`; `DELETE` on the name deletes the hidden facet. Other facets leave it out:

```json
{ "name": "user_id", "field": "attributes.user.id", "kind": "custom", "source": "config", "cardinality_cap": 50, "value_type": "string", "display_label": "User ID",
  "hidden_ui_facet": { "field": "attributes.user_id", "display_label": "User", "cardinality_cap": 25 } }
```

## `POST /api/facets`

Add a custom facet (UI-managed).

```json
{ "name": "user_id", "field": "attributes.user.id", "display_label": "User ID", "cardinality_cap": 25, "value_type": "string" }
```

`cardinality_cap` is from 1 to 1000; `0` or leaving it out uses `facets.default_cardinality_cap`.

**Response `201 Created`** (same shape as the list entry). **Errors:** `400 bad_request` with `details.field: "cardinality_cap"` for a cap below 0, above 1000 or not a whole number, or with `details.field: "field"` for a facet on `message` or `raw` ("message and raw can't be used as facets") or a field that is neither a core column nor an `attributes.` path that can be searched (a key named `*`, an empty key, brackets outside quotes); `409 facet_conflict` if the name is taken.

## `PATCH /api/facets/:name`

Edit a UI-managed facet. Body is a partial update.

```json
{ "cardinality_cap": 50, "display_label": "User" }
```

A `cardinality_cap` from 1 to 1000 sets the cap, and `0` goes back to `facets.default_cardinality_cap`. **Errors:** `400 bad_request` with `details.field: "cardinality_cap"` for a cap below 0, above 1000 or not a whole number; `409 facet_conflict` when the named facet is config-defined (edit it in the config), `404 not_found` when there is no such facet.

For a built-in facet (`service`, `level`, `host`, `source`) only the cap can change:

```json
{ "cardinality_cap": 25 }
```

A cap from 1 to 1000 is stored as the facet's UI cap, and `0` removes it. Sending the stored cap again, or no `cardinality_cap`, changes nothing. When config sets the cap, the UI cap is still stored: the response keeps the config value in `cardinality_cap`, with `cap_source: "config"` and the new `ui_cardinality_cap`. A `display_label` equal to the facet's label is ignored. **Errors:** `400 bad_request` with `details.field: "cardinality_cap"` for a cap below 0, above 1000 or not a whole number; `409 facet_conflict` with `details.field: "display_label"` for any other label.

## `DELETE /api/facets/:name`

Delete a UI-managed facet. On a config facet that hides a UI facet of the same name (see `hidden_ui_facet`), it deletes the hidden UI facet and the config facet stays. Either way the audit log records `facet.delete` with the deleted UI facet.

**Response:** `204`. **Errors:** `409 facet_conflict` for a built-in facet or a config facet that hides nothing, `404 not_found` when there is no such facet.

## `GET /api/facet-sets`

List saved facet sets, ordered by name. A set is a sidebar layout: the facets it shows, in order, and whether each starts expanded (see [Facets](facets.md#facet-sets)).

```json
{
  "facet_sets": [
    {
      "id": "fs-3c1d9a02",
      "name": "Incidents",
      "facets": [
        { "name": "level",   "expanded": true },
        { "name": "service", "expanded": false }
      ],
      "created_at": "2026-12-08T14:35:00Z",
      "updated_at": "2026-12-08T15:02:00Z"
    }
  ]
}
```

A set keeps the names it was saved with. If a custom facet is deleted later, its name stays in the list and the UI skips it when applying the set.

## `POST /api/facet-sets`

Save a facet set.

```json
{
  "name": "Incidents",
  "facets": [
    { "name": "level",   "expanded": true },
    { "name": "service", "expanded": false }
  ]
}
```

`name` is required, trimmed, at most 200 characters and unique. `facets` is required: up to 200 entries, each naming a facet that `GET /api/facets` lists, with no name twice. `expanded` defaults to `false`.

**Response `201 Created`:** the set, in the list entry's shape. **Errors:** `400 bad_request` (with `details.field`, such as `facets[1].name`), `409 facet_set_conflict` on name collision.

## `PATCH /api/facet-sets/:id`

Rename a set, replace its facets, or both. Body is a partial update with the same fields and rules as create.

```json
{ "name": "On call" }
```

**Response `200 OK`:** the updated set. **Errors:** `400 bad_request`, `404 not_found`, `409 facet_set_conflict`.

## `DELETE /api/facet-sets/:id`

Remove a facet set.

**Response:** `204` or `404`.

## `POST /api/admin/reload`

Apply hot-reloadable config changes.

**Body:** empty or `{"dry_run": true}`. A dry run validates the config file and reports what would change without applying anything; it does not run the archive script and does not report facet warnings.

```json
{ "reloaded": true, "changed_fields": ["retention.max_age", "facets.custom"], "warnings": [] }
```

A dry run returns `"reloaded": false` and `"dry_run": true`. `retention.*` changes apply from the next retention pass, and `archive.s3.*` or `archive.script.*` changes to archive jobs started after the reload. Source changes apply to ingest requests that start after the reload, and a source removed from the config answers `404 unknown_source`. See [What a reload changes](configuration.md#what-a-reload-changes).

`warnings` lists what the expected load would warn about on the host as detected at the reload (memory and CPUs are read again), and a "restart to apply" line when that host would give different ring buffer, in-flight or `GOMEMLIMIT` values and something no longer fits. A reload never changes those limits; see [Configuration](configuration.md#reloading-config-without-a-restart).

**Errors:** `400 bad_request` when the body is not valid JSON. `422 field_not_reloadable` when the new config changes a key that requires a restart. `500 internal_error` when the file does not load or the archive backend cannot be built from it; the running config is unchanged.

## `POST /api/admin/retention/run`

Run the retention evaluator manually.

```json
{ "dry_run": false }
```

**Response `200 OK`:**

```json
{
  "evaluated": 482,
  "actions": [
    { "segment_id": "202604120100", "action": "archive_then_delete", "reason": "age > 30d", "window_end": "2026-04-12T02:00:00Z", "executed": true }
  ]
}
```

`window_end` is the end of the segment's window, which `max_age` counts from; `time_end` is its latest event.

An action that failed has `error`. An action left for the next run has `skipped` instead, with `executed: false`: `"segment is being rehydrated"` when a rehydrate job is working on the segment, or `"segment changed since planning"` when its state or local file changed between planning and acting.

## `POST /api/admin/segments/seal`

Seal every open segment now, without waiting for its window to close, and wait for the seals to finish. `logpond seal` calls it (see [Sealing the open segments now](troubleshooting.md#sealing-the-open-segments-now)). It seals the current window's segment, a closed window's that is still waiting for its seal, and late segments, oldest first (a window's late segments by number), each through the normal seal; a seal already running is waited for and reported too. Unsealed files that no open segment holds are reported as not sealed, with the reason: a seal whose catalog write could not be confirmed (resolved on a later pass), a reopen that has not succeeded yet (for lack of disk, say), or a queued leftover job (a copy check or a late seal) on the seal loop. Events that arrive during and after the seal go to a new active segment, `<id>-late-<n>`, marked `attributes.logpond_late:true` like events for any sealed window. The request can take as long as the seals (minutes for a large hour); if the client goes away, the seals carry on. It needs an admin principal that can write, an admin API token included.

A request that waits for a seal has two entries in the audit log: `segment.seal_requested` when it is accepted, with the ids it waits for (`requested`), and, always after it, `segment.seal` when the last of them ends, with the `sealed`, `empty` and `failed` ids and the first `error`. Both are written at once and never merged with others, whether or not the client is still there, some seals fail or Logpond is stopping (error code `shutting_down`). A request that waits for none (refused, or nothing open) has one `segment.seal` entry.

**Body:** none.

**Response `200 OK`:**

```json
{
  "segments": [
    {
      "id": "202605121400",
      "status": "sealed",
      "segment": { "id": "202605121400", "state": "sealed", "row_count": 1754012, "size_bytes": 90211544, "local_path": "/data/segments/sealed/segment-202605121400.parquet", "...": "..." },
      "error": null
    }
  ],
  "message": "sealed 1 segment(s)"
}
```

`segment` is the sealed segment as [`GET /api/segments`](#get-apisegments) shows it. `status` is `sealed`, or `empty` for a segment that held no events, which is removed rather than sealed (`segment` is `null`). With nothing to seal, `segments` is empty and `message` is `no open segment to seal`.

**Errors:** `500 seal_failed` when any segment was not sealed: `message` names the first failure and `details.segments` lists every segment as above, a failed one with `status: "failed"` and its `error`. A segment whose seal failed stays open and searchable, and the seal loop retries it; one whose seal's catalog write could not be confirmed is not open for writes, and the seal loop resolves it on a later pass. A seal delayed for lack of free disk is a failure here, and so are the leftovers above. `429 seal_busy`, with `Retry-After: 30`, while 16 requests are unfinished, counting those whose client has gone but whose seals still run; the refused request asks for no seal. It is also the answer after 16 requests of the same caller (the user, or the client address with sign-in off) that failed or found nothing to seal, with `Retry-After` the seconds (30 at most) until the next one is let in: one more is let in every 30 seconds, and a request that seals its segments does not count. `503 shutting_down` once Logpond has begun stopping, including for a request still waiting when it does; that answer does not list segments the request had already sealed, which its `segment.seal` audit entry lists and [`GET /api/segments`](#get-apisegments) shows after the next start.

## Retention policy

The values of `max_age`, `max_size` and `archive_before_delete` and where each comes from, as the Admin Overview tab shows them (see [Retention](retention.md#changing-the-policy-from-the-admin-page)). These need an admin and work with sign-in off. With sign-in on, the two reads work with an admin token, read-only included, and the two writes (`PUT` and `DELETE`) need a browser sign-in: a bearer token gets `403 session_required`. A value in the config file or an env var wins over a stored one, field by field.

### `GET /api/admin/retention/policy`

```json
{
  "fields": {
    "max_age": { "value": "30d", "source": "ui", "ui_value": "30d", "ignored": false },
    "max_size": { "value": "20GB", "source": "env", "env_var": "LOGPOND_RETENTION_MAX_SIZE", "ui_value": "35GB", "ignored": true },
    "archive_before_delete": { "value": true, "source": "default", "ui_value": null, "ignored": false }
  },
  "evaluation_interval": "5m",
  "config_path": "/etc/logpond/config.yaml",
  "no_limit": false,
  "base": "8f6882ff5d55f321",
  "changed_by": "alice",
  "changed_at": "2026-05-12T14:03:11Z"
}
```

`source` is `file`, `env`, `ui` (set from the Admin page or this API) or `default`. `value` is the value in effect: for a field set in config it is the config's own string (such as `720h`), and `""` means no limit. `ui_value` is the stored value, `null` when there is none, and `ignored` is true when config overrides it. `env_var` is present when `source` is `env`. `no_limit` is true when neither `max_age` nor `max_size` has a value. `base` identifies this policy and changes with it. `changed_by` and `changed_at` describe the last stored change and are absent when there has been none.

### `GET /api/admin/retention/policy/preview`

What saving a policy would do at the next retention pass, from the catalog alone. Nothing is changed or recorded, and the answer has `Cache-Control: no-store`. The query parameters are the stored values to preview, as `PUT` takes them: `max_age`, `max_size` and `archive_before_delete` (`true` or `false`). A parameter left out, or empty, means no stored value for that field. `reset=true` alone previews `DELETE`. Any other parameter is `400 bad_request`.

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" 'http://localhost:8080/api/admin/retention/policy/preview?max_age=3d'
```

```json
{
  "changes": [
    { "field": "max_age", "from": "30d", "to": "3d", "effective": true, "ui_from": "30d", "ui_to": "3d" }
  ],
  "evaluated": 96,
  "totals": {
    "segments": 24, "bytes": 716462,
    "archived_first": { "segments": 0, "bytes": 0 },
    "already_archived": { "segments": 24, "bytes": 716462 },
    "no_archive_copy": { "segments": 0, "bytes": 0 }
  },
  "added": {
    "segments": 24, "bytes": 716462,
    "archived_first": { "segments": 0, "bytes": 0 },
    "already_archived": { "segments": 24, "bytes": 716462 },
    "no_archive_copy": { "segments": 0, "bytes": 0 }
  },
  "already_planned": 0,
  "protected_later": { "segments": 0, "bytes": 0, "no_archive_copy": { "segments": 0, "bytes": 0 } },
  "oldest_local_before": "2026-12-21T03:00:00Z",
  "oldest_local_after": "2026-12-22T03:00:00Z",
  "confirmation": "confirm",
  "base": "8f6882ff5d55f321",
  "actions": [
    { "segment_id": "202612210300", "action": "delete", "reason": "age > 72h0m0s", "size_bytes": 15145, "window_end": "2026-12-21T04:00:00Z", "state": "archived", "next_state": "archived", "executed": false }
  ],
  "generated_at": "2026-12-25T03:14:58Z"
}
```

`changes` lists the fields the change touches; `effective` is false when only a stored value changes and config still decides the field. `totals` is the whole next pass under the new policy, and `added` the part of it the current policy would not do; `already_planned` counts the actions both take. In each, `archived_first` is archived and then deleted, `already_archived` is a delete that leaves an archive copy, and `no_archive_copy` is a delete that leaves nothing. `protected_later` counts segments sealed within the last hour that follow once their hour is up. `oldest_local_before` and `oldest_local_after` are the earliest segment window on local disk now and after the next pass, `null` when there is none. `actions` are shaped as in [`POST /api/admin/retention/run`](#post-apiadminretentionrun), all of them, in the order a run takes them: rehydrated and imported segments, then collected ones, oldest window first in each.

`confirmation` says what a save needs: `none` when the change adds no archive or delete, `confirm` when it archives segments or deletes the local copy of archived ones, and `acknowledge` when it deletes segments with no archive copy or turns `archive_before_delete` off while an archive backend is configured.

### `PUT /api/admin/retention/policy`

Replace the stored values. The body is the whole set: a key left out, or `null`, removes that field's stored value.

```json
{ "max_age": "30d", "max_size": null, "archive_before_delete": true, "confirm": true }
```

`max_age` is a whole number of hours or days from `1h` to `3650d`, and `max_size` a whole number of MB or GB from `100MB` to `999999GB`. The body is capped at 4KB, and an unknown key is `400 bad_request`.

When the preview's `confirmation` is `confirm` or `acknowledge`, the save needs `"confirm": true`; without it the answer is `409 confirmation_required` with the preview in `details.preview`, and nothing is saved. The Admin page's two-step confirm is one flag here.

**Response `200 OK`:** `{ "policy": {...}, "preview": {...} }`, the policy after the save as `GET` returns it and the preview the save was checked against. The policy applies from the next retention pass that starts after the save. A save that changes nothing answers the same way and writes no audit entry.

**Errors:**

- `400 invalid_retention_value`: a value outside the grammar or limits above, with `details.field`.
- `409 retention_conflict`: the body sets or changes a value for a field that config sets, with `details.field`, `details.source` (`file` or `env`) and `details.env_var`. Sending an ignored stored value back unchanged, as a client that writes every `ui_value` it read does, is not a conflict, and removing one is allowed.
- `409 confirmation_required`: as above.
- `403 session_required`: a bearer token with sign-in on.
- `503 retention_unavailable`: this server has no retention policy to change. The two reads answer it too.

### `DELETE /api/admin/retention/policy`

Remove every stored value, so each field goes back to its config value or its default. It takes the confirmation as `?confirm=true` or a body of `{ "confirm": true }`, and answers and fails as `PUT` does. It is recorded as `retention.policy.reset`, and `PUT` as `retention.policy.update`.

## `POST /api/admin/archive/verify`

Compare the catalog against the archive backend.

**Body:** empty, to verify the whole archive, or `{ "segment_ids": ["..."] }` for at most 200 segments. An empty list also verifies everything, and an ID given twice is verified once.

Each ID must be in the catalog, in any state. If one isn't, or the list is too long, the request is refused and nothing is verified.

**S3 response:**

```json
{ "backend": "s3", "scanned": 458, "orphaned_parquets": [], "dangling_manifests": [], "missing_parquets": [] }
```

**Script response:**

```json
{
  "backend": "script",
  "scanned": 458,
  "verified": 455,
  "failed": [
    { "segment_id": "202604120100", "exit_code": 1, "note": "restic: snapshot abc123 not found" }
  ]
}
```

**Errors:** `400 bad_request` for a body that is not valid JSON, more than 200 IDs, or an ID that cannot be a file name (empty, or holding a `/` or a NUL); `404 not_found` for IDs that are not in the catalog, all of them listed in `details.segment_ids`; `500 internal_error` when the catalog can't be read; `501`; `503`.

## `GET /api/admin/archive/capabilities`

Report the script backend's probed capabilities (relevant only when `archive.backend: script`).

```json
{ "backend": "script", "archive": true, "verify": true, "retrieve": false }
```

## `POST /api/admin/archive/probe`

Re-probe the script backend's capabilities. Useful after editing the script.

**Response:** same shape as `GET /api/admin/archive/capabilities`.

## `GET /api/admin/config`

Return the config Logpond is running with and the internal limits it derived, with secrets hidden. Its `retention` block is the config's own, without the values set from the Admin page; [`GET /api/admin/retention/policy`](#get-apiadminretentionpolicy) returns the policy in effect. Admin only: with sign-in on it needs an admin (a read-only admin token is enough); with sign-in off, anyone who can reach the port can read it, as with every `/api/admin/*` route.

```json
{
  "config": {
    "archive": {
      "backend": "s3",
      "s3": { "access_key_id": "***", "bucket": "logs-archive", "endpoint": "https://***@minio.internal:9000", "prefix": "", "region": "us-east-1", "secret_access_key": "***" },
      "script": { "env": { "RESTIC_PASSWORD": "***" }, "path": "", "timeout": "1h" }
    },
    "auth": { "bootstrap_admin": "admin:***", "enabled": true, "session": { "idle_timeout": "24h", "secret": "***" } },
    "data_dir": "/data",
    "expected_load": { "event_size": "1KB", "events_per_second": 1000 },
    "memory_limits": { "duckdb": "", "ingest_requests": "64MB", "ring_buffer": "", "seal": "" },
    "port": 8080,
    "sources": [ { "extract": {}, "ingest_tokens": ["***"], "name": "default" } ]
  },
  "limits": {
    "expected_load": { "event_size": 1024, "events_per_second": 1000 },
    "host": { "memory_bytes": 2147483648, "cpus": 2 },
    "values": {
      "GOMEMLIMIT": { "value": 337641472, "unit": "bytes", "source": "derived" },
      "duckdb.open_threads": { "value": 2, "unit": "threads", "source": "capped" },
      "memory_limits.duckdb": { "value": 128000000, "unit": "bytes", "source": "derived", "setting": "128MB" },
      "memory_limits.ingest_requests": { "value": 67108864, "unit": "bytes", "source": "explicit" },
      "memory_limits.ring_buffer": { "value": 52428800, "unit": "bytes", "source": "derived" },
      "memory_limits.seal": { "value": 64000000, "unit": "bytes", "source": "derived", "setting": "64MB" },
      "memory_limits.sealed_reads": { "value": 109051904, "unit": "bytes", "source": "derived", "setting": "109052KB" },
      "duckdb.sealed_read_threads": { "value": 2, "unit": "threads", "source": "capped" },
      "duckdb.seal_threads": { "value": 1, "unit": "threads", "source": "derived" },
      "storage.active_row_group_rows": { "value": 16384, "unit": "rows", "source": "derived" },
      "storage.checkpoint_threshold": { "value": 64000000, "unit": "bytes", "source": "derived" },
      "storage.seal_checkpoint_threshold": { "value": 33554432, "unit": "bytes", "source": "derived" }
    },
    "lowered": [],
    "short": [],
    "warnings": []
  }
}
```

The example is shortened: `config` has every key of the [configuration reference](configuration.md#full-configuration-reference), nested as in the config file, with keys in alphabetical order.

**`config`** is the merged defaults, config file and `LOGPOND_*` environment variables, as of startup or the last reload that applied. A dry-run reload, or one that is refused or fails, does not change it. Sizes and durations are shown as written.

**Secrets.** A secret that is set is shown as `***`; one that is not set is `""`. The secrets are `archive.s3.access_key_id`, `archive.s3.secret_access_key`, every value of `archive.script.env` (its names are shown), every `sources[].ingest_tokens` entry, `auth.session.secret`, and the password in `auth.bootstrap_admin` (`name:***`). Credentials in `archive.s3.endpoint` and `alerts.base_url` are hidden too (`https://***@host`, or `***@host:9000` without a scheme), and so are the values in their query string, whose parameter names are kept, and their fragment (`https://host/?token=***#***`). A setting added in a later version under `archive`, `auth` or `sources` is hidden until it is known to be safe to show.

**`limits`** are the limits derived at startup (see [Sizing for your event size and rate](configuration.md#sizing-for-your-event-size-and-rate)). None of their settings can change on reload, so they are always the ones in effect. `host` is the memory and CPUs Logpond read at startup, `null` when unknown; a reload that finds a different host says so in its warnings and does not change these values.

Each entry of `values` is keyed by the setting that overrides it, with its `value` in `bytes`, `rows` or `threads`, and its `source`:

- `derived`: worked out from `expected_load`.
- `explicit`: set in the config or the environment.
- `capped`: derived, then lowered: the ring buffer or in-flight limit to fit the host's memory or an explicit `GOMEMLIMIT`, `GOMEMLIMIT` to 90% of the host's memory, or the thread count to the host's CPUs; for `duckdb.seal_threads`, a value you set above 4 or above the host's CPUs. A `capped` thread count is not a problem: it only means the host has fewer CPUs than the open limit has room for reader threads.

Two entries have no setting of their own. `GOMEMLIMIT` is the environment variable: `explicit` when you set it, and `value` `0` with `setting` `off` when it is `off` or a limit too large to matter. `duckdb.open_threads` is the number of DuckDB threads an open segment starts with at its limit; it runs one while it seals, and fewer when its limit is lowered. `duckdb.sealed_read_threads` is the most threads a statement on a sealed segment plans for: `memory_limits.sealed_reads` divided by 32,768 times the event size, at most the host's CPUs. With host CPUs unknown, the cap is the CPUs Go sees. `duckdb.seal_threads` is the threads a seal's final copy runs on at `memory_limits.seal` (see [the setting](configuration.md#full-configuration-reference)). `setting` is the value handed to DuckDB for the DuckDB limits.

`lowered` lists the limits the host cap lowered (`name`, `from`, `to` in bytes), `short` what the expected load lacks on this host (`cpu`, `writer`, `memory`, `go_memory`, `watchdog_off`), and `warnings` the startup warnings about the limits. `storage.disk_reserve` is not here; it changes with ingest's write rate, and `logpond_limit_bytes{limit="disk_reserve"}` shows it.

## Promoted attributes

Fields promoted from the UI, next to the ones in `promoted_attributes` in the config. See [Promoting attributes](configuration.md#promoting-attributes). Changes apply to segments sealed afterwards.

### `GET /api/admin/promoted-attributes`

List every promoted field, config and UI, oldest first. `used` counts the fields applied, out of `limit`.

```json
{
  "limit": 32,
  "used": 2,
  "promoted_attributes": [
    { "field": "attributes.http.status_code", "type": "number", "source": "config", "status": "applied" },
    { "field": "attributes.region", "type": "string", "source": "ui", "status": "applied", "created_at": "...", "updated_at": "..." },
    { "field": "attributes.Http.Status_Code", "type": "string", "source": "ui", "status": "config_wins", "config_type": "number", "created_at": "...", "updated_at": "..." }
  ]
}
```

`status` is `applied`, `config_wins` (the config promotes the same field, ignoring case, so this UI row isn't applied; `config_type` is the config's type) or `over_limit` (no slot is free; the row applies when one frees up).

### `POST /api/admin/promoted-attributes`

Promote a field.

```json
{ "field": "attributes.region", "type": "string" }
```

`field` is an `attributes.` path, with a key that contains dots as a quoted segment (`attributes.label."com.dokku.process-type"`), and `type` is `string`, `number` or `bool`. The field is stored in its canonical form, quoting only the segments that need it. **Response `201 Created`:** the entry, in the list's shape. **Errors:** `400 bad_request` with `details.field` naming the bad input, `409 promoted_attribute_conflict` when the field is already promoted, ignoring case (`details.source` is `config` or `ui` and `details.existing` the field as stored), `409 promoted_attribute_limit` when all 32 slots are in use (`details.limit`).

### `PATCH /api/admin/promoted-attributes/:field`

Change a UI-promoted field's type. The field matches ignoring case. Percent-encode `:field` in the path as `encodeURIComponent` does, so `attributes.label."app.kubernetes.io/name"` is `attributes.label.%22app.kubernetes.io%2Fname%22`; the same path written with other quoting (`attributes."region"`) finds `attributes.region`. `DELETE` takes the field the same way.

```json
{ "type": "number" }
```

**Response `200 OK`:** the updated entry. **Errors:** `400 bad_request`, `404 not_found`, `409 promoted_attribute_conflict` when the field is only in the config.

### `DELETE /api/admin/promoted-attributes/:field`

Stop promoting a UI-promoted field. **Response:** `204`, `404 not_found`, or `409 promoted_attribute_conflict` when the field is only in the config.

### `GET /api/admin/promoted-attributes/suggest-type?field=<field>`

Sample up to 2,000 recent values of a field and suggest a type. `wouldnt_fit` counts the sampled values that wouldn't convert to each type. `partial` is `true` when the sample stopped early or skipped segments, such as sealed segments of very large events; one sample runs at a time, and a request that can't start within five seconds gets an empty partial sample.

```json
{
  "field": "attributes.duration_ms",
  "sampled": 2000,
  "segments": 3,
  "partial": false,
  "suggested": "number",
  "types": [
    { "type": "string", "wouldnt_fit": 0 },
    { "type": "number", "wouldnt_fit": 0 },
    { "type": "bool", "wouldnt_fit": 2000 }
  ]
}
```

**Errors:** `400 bad_request` for a missing or invalid `field`.

## `GET /api/jobs/:id`

Poll job state. Used by the admin UI to display archive, rehydrate, and verify progress.

```json
{
  "job_id": "reh-3a02",
  "type": "rehydrate",
  "state": "running",
  "progress": { "completed": 14, "total": 24, "bytes_done": 2580000000, "bytes_total": 4423800000 },
  "started_at": "2026-05-12T14:40:00Z",
  "finished_at": null,
  "error": null,
  "script_stdout": null,
  "script_stderr": null
}
```

`state` is one of `pending`, `running`, `completed`, `failed`.

## Users and API tokens (admin)

These need an admin and answer `404 auth_disabled` while sign-in is off. Creating, changing, resetting and deleting users needs a browser sign-in: a bearer token gets `403 session_required`. Reading users and revoking tokens work with an admin token. Request bodies are capped at 16KB (`413 payload_too_large`). See [Authentication](authentication.md).

A `User` is:

```json
{
  "id": "6f1c...", "username": "vera", "kind": "person", "source": "builtin", "role": "viewer",
  "status": "must_change_password", "proxy_group_admin": false,
  "created_at": "2026-12-09T10:00:00Z", "created_by": { "id": "1a2b...", "name": "admin" }, "created_via": "admin",
  "last_seen_at": null, "token_count": 0, "tokens_last_used_at": null
}
```

`kind` is `person` or `service`, `source` is `builtin` or `proxy`, `status` is `active`, `must_change_password` or `disabled`, and `created_via` is `admin`, `bootstrap` or `proxy`. `created_by` is `null` for bootstrap and proxy users, with the name `"deleted user"` when the creator was deleted.

A `Token` is `{ "id", "name", "prefix", "read_only", "created_at", "created_by", "last_used_at" }`. The secret (`"token": "lp_..."`) is only in the create response.

### `GET /api/admin/users`

`{ "users": [User] }`.

### `POST /api/admin/users`

`{ "username": "vera", "kind": "person", "role": "viewer", "password": "a-temporary-password" }` creates a user who must change the password at first sign-in. Service accounts (`"kind": "service"`) take no password. **Response `201`** with the `User`. **Errors:** `409 user_conflict` for a name in use (without regard to case), `400 bad_request` for a bad name, role, kind or password.

### `GET /api/admin/users/:id`

The `User`.

### `PATCH /api/admin/users/:id`

`{ "role": "admin" }` and/or `{ "disabled": true }`. **Response `200`** with the `User`. **Errors:** `403 forbidden` for your own role or disable, `409 last_admin` when it would leave no enabled admin. Disabling signs the user out and stops their tokens.

### `POST /api/admin/users/:id/password`

`{ "password": "..." }` sets a temporary password, signs the user out and makes them change it at the next sign-in. Built-in people only, else `400 bad_request`. **Response `204`.**

### `DELETE /api/admin/users/:id`

`{ "confirm_username": "vera" }` (the exact stored name) deletes the user, their sessions and tokens. **Response `204`.** **Errors:** `400 bad_request` when the name doesn't match, `403 forbidden` for yourself, `409 last_admin`.

### `GET /api/admin/users/:id/tokens`

`{ "tokens": [Token] }`.

### `POST /api/admin/users/:id/tokens`

`{ "name": "deploy", "read_only": true }` creates a token for a service account. **Response `201`** with the `Token` and its `token`. **Errors:** `400 bad_request` for a person, `409 token_conflict` for a name in use, `409 token_limit` past 50 tokens.

### `DELETE /api/admin/users/:id/tokens/:token_id`

Revokes a token. **Response `204`.**

## Ingest tokens

Per-source ingest tokens and the Require a token switch, as the Admin Sources tab shows them (see [Sources and Extraction](sources-and-extraction.md#managing-tokens-from-the-sources-tab)). These need an admin and work with sign-in off. With sign-in on, the writes (`PATCH /api/admin/sources/:source` and every `/ingest-tokens` write) need a browser sign-in: an admin API token can read but gets `403 session_required` on a write. Automation should put tokens in the config file or `LOGPOND_INGEST_TOKEN__<source>` instead. Request bodies are capped at 4KB.

A `Source` is:

```json
{
  "name": "default", "configured": true, "endpoint": "/ingest/default",
  "require_token": true, "require_token_setting": false, "require_locked": true, "conflicts": 1,
  "tokens": [IngestToken], "config_tokens": [ConfigToken], "revoked": [IngestToken]
}
```

`require_token` is in effect: `true` when the config has tokens for the source (`require_locked`) or the stored switch (`require_token_setting`) is on. `configured` is `false` for a source removed from the config whose tokens are still stored; its tokens don't work until the source is configured again. `conflicts` counts active tokens whose secret is also in a config.

An `IngestToken` is `{ "id", "label", "prefix", "created_at", "created_by", "last_used_at", "also_in_config" }`, plus `revoked_at`, `revoked_by` and `deletes_at` (7 days after revoking) for revoked ones. `also_in_config` lists the sources whose config has the same secret. The secret (`"token": "lpk_live_..."`) is only in the create response, which is sent with `Cache-Control: no-store`.

A `ConfigToken` is `{ "origins", "env_var", "fingerprint", "last_used_at" }`. `origins` holds `file`, `env` or `sources_json`; `env_var` is set for `env`. The fingerprint is the first 8 hex characters of the token's sha256. The secret is never returned.

`last_used_at` has minute precision and is written to the catalog once a minute.

### `GET /api/admin/sources`

`{ "sources": [Source] }`: the configured sources in config order, then the sources not in the config that still have tokens or extraction rules. Each `Source` also has its `extract` (see [Extraction rules](#extraction-rules)).

### `GET /api/admin/sources/:source`

The `Source`. **Errors:** `404 unknown_source`.

### `PATCH /api/admin/sources/:source`

`{ "require_token": true }` stores the Require a token switch. It is stored even when the config's tokens keep the source on (`require_locked`). **Response `200`** with the `Source`. **Errors:** `400 bad_request`, `404 unknown_source`.

### `POST /api/admin/sources/:source/ingest-tokens`

`{ "label": "fluent-bit on web-1" }` creates a token (1-200 characters, unique among the source's active tokens). When the config already locks the source on, this also turns its stored switch on, so removing the config tokens later doesn't open it. **Response `201`** with the `IngestToken` and its `token`. **Errors:** `400 bad_request`, `404 unknown_source`, `409 token_conflict`, `409 token_limit` past 50 active tokens.

### `PATCH /api/admin/sources/:source/ingest-tokens/:id`

`{ "label": "..." }` renames an active token. **Response `200`** with the `IngestToken`. **Errors:** `400 bad_request` (also for a revoked token), `404 not_found`, `409 token_conflict`.

### `POST /api/admin/sources/:source/ingest-tokens/:id/revoke`

Revokes an active token; it can be restored for 7 days and is then deleted. **Response `200`** with the `IngestToken`. **Errors:** `404 not_found`.

### `POST /api/admin/sources/:source/ingest-tokens/:id/restore`

Restores a revoked token. **Response `200`** with the `IngestToken`. **Errors:** `404 not_found` (also once 7 days have passed since the revoke), `409 token_conflict` when an active token took its label, `409 token_limit`.

### `DELETE /api/admin/sources/:source/ingest-tokens/:id`

Deletes a revoked token, or any token of a source not in the config. **Response `204`.** **Errors:** `404 not_found`, `409 token_active` for an active token of a configured source (revoke it first).

## Extraction rules

A source's extraction rules, as the Admin Sources tab shows them (see [Sources and Extraction](sources-and-extraction.md#editing-extraction-rules-from-the-sources-tab)). These need an admin and work with sign-in off. With sign-in on, the writes (`PUT`, both `DELETE`s and the restore) need a browser sign-in: an admin API token gets `403 session_required`. The reads and the preview work with an admin API token, a read-only one included. Automation should put rules in the config's `sources[].extract`.

`GET /api/admin/sources` and `GET /api/admin/sources/:source` carry the rules as the `Source`'s `extract`:

```json
{
  "revision": 3, "updated_at": "2026-05-12T10:00:00Z", "updated_by": {"id": "...", "name": "admin"}, "conflicts": 0,
  "fields": {
    "timestamp": {"paths": ["ts"], "origin": "config", "config_origin": "file", "ui_paths": null, "ignored": false},
    "service": {"paths": ["app", "service"], "origin": "ui", "ui_paths": ["app", "service"], "ignored": false}
  }
}
```

`fields` has all five fields. `paths` is what applies and `origin` says where it comes from: `config` (with `config_origin` `file` or `sources_json`), `ui`, `default` (the built-in paths) or `none`. `ui_paths` is the stored UI rule, `null` when there is none; `ignored` is `true` when the config sets the field too, and `conflicts` counts those. A stored path that no longer parses is listed under the field's `invalid` and skipped. `revision` is the current version, `0` when no rules were ever saved. A source that is not in the config but still has stored rules is listed with `configured: false`.

Every write names the `revision` it read. When that is no longer the current one, the write answers `409 extract_stale` with `details.revision`, and nothing is stored. A write that changes nothing stores no version.

### `PUT /api/admin/sources/:source/extract`

`{ "revision": 3, "fields": { "service": ["app", "service"], "host": [] } }` replaces the UI rule of each field given and leaves the others. An empty list is a rule with no paths. A field takes up to 16 paths of up to 256 characters. **Response `200`** with the `Source`. **Errors:** `400 bad_request` (with `details.fields`, a list of `{ "field", "index", "message" }`), `404 unknown_source`, `409 extract_stale`, `409 config_conflict` when the config sets one of the fields (`details.fields` names them; nothing is saved), `413 payload_too_large` over 256KiB.

### `DELETE /api/admin/sources/:source/extract/:field?revision=N`

Removes one field's UI rule. **Response `200`** with the `Source`. **Errors:** `400 bad_request`, `404 unknown_source`, `409 extract_stale`.

### `DELETE /api/admin/sources/:source/extract?revision=N`

Removes every UI rule of the source, as a new version. **Response `200`** with the `Source`. For a source that is not in the config it deletes the stored rules and their history instead, needs no `revision`, and answers **`204`**. **Errors:** `400 bad_request`, `404 unknown_source`, `409 extract_stale`, `409 config_conflict` when a reload put the source back in the config before the delete.

### `GET /api/admin/sources/:source/extract/versions`

`{ "versions": [Version] }`, newest first: the last 10. A `Version` is `{ "revision", "action", "restored_from", "created_at", "created_by", "current", "fields", "changes" }`. `action` is `update`, `reset` or `restore`; `fields` is the whole set of UI rules at that version; `changes` maps each field that version changed to `{ "before", "after" }`, each a list of paths or `null` for no rule. **Errors:** `404 unknown_source`.

### `POST /api/admin/sources/:source/extract/versions/:revision/restore`

`{ "revision": 3 }` saves version `:revision` again as a new version. **Response `200`** with the `Source`. **Errors:** `400 bad_request`, `404 unknown_source`, `404 not_found` for a version that is not kept, `409 extract_stale`.

### `POST /api/admin/sources/:source/extract/preview`

Runs rules on sample events and saves nothing. It is a read: it is not audited as a change and works with a read-only admin token.

```json
{
  "fields": { "service": ["app", "service"] },
  "events": ["{\"app\":\"api\",\"msg\":\"hi\"}"],
  "limit": 20,
  "sample": { "to": "2026-05-12T10:00:00Z", "window": "24h" }
}
```

All keys are optional. `fields` are UI rules to try in place of the stored ones; `version` previews a kept version instead (not both). `events` are pasted lines: up to 50, and 256KiB in total. `limit` (1-20, default 20) is how many of the source's latest stored events to sample, from the last 24 hours, or the last 7 days when that has fewer. `sample` is the `sample` of an earlier answer, to preview the same events again with one search; one that is malformed or too old is replaced, and the answer says so with `sample.repinned`.

**Response `200`**, sent with `Cache-Control: no-store`:

```json
{
  "source": "default", "revision": 3,
  "sample": { "to": "2026-05-12T10:00:00Z", "window": "24h", "count": 20 },
  "totals": { "events": 21, "changed": 2, "missed": 1, "too_large": 0 },
  "fields": {
    "service": { "origin": "ui", "paths": [{"path": "app", "hits": 18}, {"path": "service", "hits": 2}],
                 "matched": 20, "total": 21, "matched_before": 18, "total_before": 20, "fallback": "empty" }
  },
  "events": [
    { "pasted": false, "timestamp": "2026-05-12T09:59:58Z", "changed": true,
      "fields": { "service": { "before": "", "after": "backup", "path": "service", "fallback_before": "empty", "changed": true } } }
  ]
}
```

`fields` has all five fields: `matched` of `total` previewed events got a value from a path, and `matched_before` of `total_before` is the same under the rules in effect, over the stored events only. `fallback` is what the field takes when no path matches (`ingest_time`, `info` or `empty`). Each event has the value each field would get (`after`), the path that gave it, and for stored events the value under the rules in effect (`before`). A pasted line that is not a JSON object has an `error`. A stored event whose line is over 64KiB has `too_large: true` and no fields. `sample.window` is `24h`, `7d`, or `none` when the source has no events in the last 7 days.

`totals.missed` counts the events where a field that has paths matched none of them; a field with no paths doesn't count. When the stored events can't be read, the answer is still `200`, with the pasted lines' results and a `samples_error` sentence. **Errors:** `400 bad_request` (a bad path, with `details.fields`; over 50 lines or 256KiB of lines; `fields` and `version` together), `404 unknown_source`, `404 not_found` for a version that is not kept, `413 payload_too_large` for a body over 2MiB.

## Account (signed-in user)

### `GET /api/account`

Your `User`.

### `POST /api/account/password`

`{ "current_password": "...", "new_password": "..." }` changes your password (no current password during a forced change). Built-in users with a browser session only: a bearer token gets `403 session_required` and a proxy user `404 not_found`. Your other sessions are signed out. **Response `204`.** **Errors:** `400 bad_request` (with `details.field`), `429 rate_limited` after repeated wrong current passwords. Body capped at 8KB.

### `GET /api/account/tokens`, `POST /api/account/tokens`, `DELETE /api/account/tokens/:id`

List, create (`{ "name", "read_only" }`, browser sign-in only) and revoke your own tokens, shaped as above.

## Audit log (admin)

### `GET /api/admin/audit`

Query parameters: `q` (the [audit query language](authentication.md#audit-log)), `from` and `to` (RFC 3339; default the last 7 days), `limit` (default 50, at most 500) and `before` (an event id, for the next page).

```json
{
  "events": [
    {
      "id": 412, "at": "2026-12-09T10:02:11Z", "last_at": null, "repeat_count": 1,
      "actor": { "user_id": "1a2b...", "name": "admin", "deleted": false, "kind": "person", "method": "session", "token_name": null, "client_ip": "203.0.113.7" },
      "action": "user.update", "result": "success", "status": 200, "error_code": null,
      "target": { "type": "user", "id": "6f1c...", "name": "vera" },
      "request": "PATCH /api/admin/users/{id}",
      "details": { "before": { "role": "viewer" }, "after": { "role": "admin" } }
    }
  ],
  "next_before": 411,
  "total": 1,
  "facets": { "who": { "values": [{ "value": "admin", "count": 1 }], "more": 0 }, "action": { "...": "..." }, "result": { "...": "..." } }
}
```

**Errors:** `400 invalid_query_syntax` (with `details.column`), `400 filter_too_deep`, `400 invalid_time_range`.

### `GET /api/admin/audit/:id`

One event. `details` is limited to 8KB: larger details have their long strings and lists cut and `truncated: true` added.

### `GET /api/admin/audit/export`

The same parameters as the list; the matching events as a CSV download, newest first, up to 100,000 rows. One export runs at a time (`429 rate_limited` otherwise). Each is recorded as `audit.export`; after the first 5 by the same user or client within 10 minutes, the rest are merged into an entry for each sign-in method, API token and address, whose `repeat_count` says how many it stands for and whose `details.queries` lists their queries, with `details.more_queries` when some were left out or cut. `403 cross_origin` when a browser sends the request from another site.

## `GET /healthz`

Liveness probe. Returns `200` when the service is healthy and `503` with a `reason` when it is not, such as `disk full: ingest paused (...)` or `recovery deferred: disk full`. A `200` has a `warnings` list when an open hour needs more memory to open. See [Metrics and Health](metrics-and-health.md#healthz).

```json
{ "status": "ok", "uptime_seconds": 84221, "version": "1.0.0" }
```

## `GET /metrics`

Prometheus exposition. See [Metrics and Health](metrics-and-health.md) for the names that matter. With sign-in on it needs a token (`Authorization: Bearer lp_...`); see [Prometheus](authentication.md#prometheus).
