# Configuration

Logpond reads its configuration from two places that you combine freely: a YAML file and environment variables. Environment variables always win on conflict, which is convenient on Dokku where `dokku config:set` is the natural way to change a value without rebuilding an image.

## Where the config file lives

By default Logpond reads `/etc/logpond/config.yaml`. Point it elsewhere with `LOGPOND_CONFIG`:

```bash
docker run --rm -p 8080:8080 \
  -e LOGPOND_CONFIG=/etc/logpond/myconfig.yaml \
  -v /path/to/myconfig.yaml:/etc/logpond/myconfig.yaml:ro \
  dokku/logpond:latest
```

The file is plain YAML. A complete minimal example:

```yaml
data_dir: /data
listen_address: 0.0.0.0
port: 8080
sources:
  - name: default
    extract:
      timestamp: [timestamp]
      level: [level]
      message: [message]
      service: [service]
      host: [host]
retention:
  max_age: 30d
  max_size: 10GB
archive:
  backend: none
```

## Environment variables

Every config key has a corresponding environment variable named `LOGPOND_<UPPERCASE_DOTTED_PATH>`. Dots become underscores:

```bash
LOGPOND_DATA_DIR=/data
LOGPOND_RETENTION_MAX_AGE=30d
LOGPOND_ARCHIVE_S3_BUCKET=logs-archive
```

Three settings - sources, custom facets and promoted attributes - are lists of objects, not scalars. Pass them as JSON strings:

```bash
LOGPOND_SOURCES_JSON='[{"name":"default","extract":{"timestamp":["timestamp"],"message":["message"]}}]'
LOGPOND_FACETS_JSON='[{"name":"user_id","field":"attributes.user.id","cardinality_cap":25}]'
LOGPOND_PROMOTED_ATTRIBUTES_JSON='[{"field":"attributes.http.status_code","type":"number"}]'
```

Pass-through env for archive scripts uses a double underscore between the prefix and the key name to keep the script's variable name unambiguous:

```bash
LOGPOND_ARCHIVE_SCRIPT_ENV__RESTIC_REPOSITORY=sftp:backup.example.com:/srv/logpond
LOGPOND_ARCHIVE_SCRIPT_ENV__RESTIC_PASSWORD=...
```

These become `RESTIC_REPOSITORY` and `RESTIC_PASSWORD` in the script's environment. See [Archival](archival.md#script-backend) for the full script contract.

`LOGPOND_AUTH_PROXY_TRUSTED_PROXIES` is a comma-separated list of addresses and CIDRs: `LOGPOND_AUTH_PROXY_TRUSTED_PROXIES=172.17.0.5,10.0.0.0/8`. Set to an empty value, Logpond trusts no forwarding headers.

`DUCKDB_JE_MALLOC_CONF` is not a Logpond setting but DuckDB's: it holds the options of jemalloc, the memory allocator DuckDB uses on 64-bit Linux, in jemalloc's `MALLOC_CONF` format. When it is unset, Logpond sets it to `dirty_decay_ms:0,muzzy_decay_ms:0` as the process starts, before jemalloc reads it, so memory DuckDB frees goes back to the operating system at once instead of staying in the process's resident memory. In a 2h20m run at 1,000 events a second this kept resident memory at a median of 170 MB, against 350 MB (and peaks near 600 MB) without it. Set it yourself, before Logpond starts, only to tune jemalloc further; your value replaces Logpond's, so include the two decay options if you want to keep them, and an empty value restores DuckDB's own defaults. macOS and Windows builds of DuckDB use the system allocator and ignore it.

## Full configuration reference

The **Reloadable** column says whether changing the value at runtime via `POST /api/admin/reload` (or `SIGHUP`) takes effect immediately. Non-reloadable values require restarting the process.

| Config key                              | Environment variable                       | Default              | Reloadable |
| --------------------------------------- | ------------------------------------------ | -------------------- | ---------- |
| `listen_address`                        | `LOGPOND_LISTEN_ADDRESS`                   | `0.0.0.0`            | No         |
| `port`                                  | `LOGPOND_PORT` (or `PORT`)                 | `8080`               | No         |
| `data_dir`                              | `LOGPOND_DATA_DIR`                         | `/data`              | No         |
| `segment_window`                        | `LOGPOND_SEGMENT_WINDOW`                   | `1h`                 | No         |
| `sealing_interval`                      | `LOGPOND_SEALING_INTERVAL`                 | `60s`                | No         |
| `log_level`                             | `LOGPOND_LOG_LEVEL`                        | `info`               | Yes        |
| `memory_limits.duckdb`                  | `LOGPOND_MEMORY_LIMITS_DUCKDB`             | `128MB`              | No         |
| `memory_limits.ring_buffer`             | `LOGPOND_MEMORY_LIMITS_RING_BUFFER`        | `50MB`               | No         |
| `memory_limits.ingest_requests`         | `LOGPOND_MEMORY_LIMITS_INGEST_REQUESTS`    | `32MB`               | No         |
| `query.max_time_range`                  | `LOGPOND_QUERY_MAX_TIME_RANGE`             | `7d`                 | Yes        |
| `facets.segment_sample_size`            | `LOGPOND_FACETS_SEGMENT_SAMPLE_SIZE`       | `24`                 | Yes        |
| `facets.default_cardinality_cap`        | `LOGPOND_FACETS_DEFAULT_CARDINALITY_CAP`   | `50`                 | Yes        |
| `facets.builtin.service.cap`            | `LOGPOND_FACETS_BUILTIN_SERVICE_CAP`       | `100`                | Yes        |
| `facets.builtin.level.cap`              | `LOGPOND_FACETS_BUILTIN_LEVEL_CAP`         | `10`                 | Yes        |
| `facets.builtin.host.cap`               | `LOGPOND_FACETS_BUILTIN_HOST_CAP`          | `50`                 | Yes        |
| `facets.builtin.source.cap`             | `LOGPOND_FACETS_BUILTIN_SOURCE_CAP`        | `50`                 | Yes        |
| `facets.custom`                         | `LOGPOND_FACETS_JSON`                      | (none)               | Yes        |
| `promoted_attributes`                   | `LOGPOND_PROMOTED_ATTRIBUTES_JSON`         | (none)               | Yes        |
| `live_tail.rate_cap`                    | `LOGPOND_LIVE_TAIL_RATE_CAP`               | `100`                | Yes        |
| `live_tail.max_clients`                 | `LOGPOND_LIVE_TAIL_MAX_CLIENTS`            | `20`                 | Yes        |
| `retention.max_age`                     | `LOGPOND_RETENTION_MAX_AGE`                | (unset)              | Yes        |
| `retention.max_size`                    | `LOGPOND_RETENTION_MAX_SIZE`               | (unset)              | Yes        |
| `retention.archive_before_delete`       | `LOGPOND_RETENTION_ARCHIVE_BEFORE_DELETE`  | `true`               | Yes        |
| `retention.evaluation_interval`         | `LOGPOND_RETENTION_EVALUATION_INTERVAL`    | `5m`                 | Yes        |
| `rehydration.ttl_days`                  | `LOGPOND_REHYDRATION_TTL_DAYS`             | `7`                  | Yes        |
| `archive.backend`                       | `LOGPOND_ARCHIVE_BACKEND`                  | `none`               | No         |
| `archive.s3.endpoint`                   | `LOGPOND_ARCHIVE_S3_ENDPOINT`              | (unset)              | Yes        |
| `archive.s3.bucket`                     | `LOGPOND_ARCHIVE_S3_BUCKET`                | (unset)              | Yes        |
| `archive.s3.prefix`                     | `LOGPOND_ARCHIVE_S3_PREFIX`                | `logpond/`           | Yes        |
| `archive.s3.region`                     | `LOGPOND_ARCHIVE_S3_REGION`                | `auto`               | Yes        |
| `archive.s3.access_key_id`              | `LOGPOND_ARCHIVE_S3_ACCESS_KEY_ID`         | (unset)              | Yes        |
| `archive.s3.secret_access_key`          | `LOGPOND_ARCHIVE_S3_SECRET_ACCESS_KEY`     | (unset)              | Yes        |
| `archive.script.path`                   | `LOGPOND_ARCHIVE_SCRIPT_PATH`              | (unset)              | Yes        |
| `archive.script.timeout`                | `LOGPOND_ARCHIVE_SCRIPT_TIMEOUT`           | `600s`               | Yes        |
| `archive.script.env.*`                  | `LOGPOND_ARCHIVE_SCRIPT_ENV__*`            | (none)               | Yes        |
| `sources`                               | `LOGPOND_SOURCES_JSON`                     | one `default` source | Yes        |
| `sources[].ingest_tokens`               | (see `LOGPOND_INGEST_TOKEN__*` below)      | (none)               | Yes        |
| (n/a)                                   | `LOGPOND_INGEST_TOKEN__<source>`           | (none)               | No         |
| `alerts.check_interval`                 | `LOGPOND_ALERTS_CHECK_INTERVAL`            | `1m`                 | No         |
| `alerts.max_concurrent_checks`          | `LOGPOND_ALERTS_MAX_CONCURRENT_CHECKS`     | `2`                  | No         |
| `alerts.webhook_timeout`                | `LOGPOND_ALERTS_WEBHOOK_TIMEOUT`           | `10s`                | No         |
| `alerts.script_timeout`                 | `LOGPOND_ALERTS_SCRIPT_TIMEOUT`            | `30s`                | No         |
| `alerts.base_url`                       | `LOGPOND_ALERTS_BASE_URL`                  | (unset)              | No         |
| `auth.enabled`                          | `LOGPOND_AUTH_ENABLED`                     | `false`              | No         |
| `auth.bootstrap_admin`                  | `LOGPOND_AUTH_BOOTSTRAP_ADMIN`             | (unset)              | No         |
| `auth.hide_unauthenticated_banner`      | `LOGPOND_AUTH_HIDE_UNAUTHENTICATED_BANNER` | `false`              | No         |
| `auth.session.idle_timeout`             | `LOGPOND_AUTH_SESSION_IDLE_TIMEOUT`        | `7d`                 | No         |
| `auth.session.max_lifetime`             | `LOGPOND_AUTH_SESSION_MAX_LIFETIME`        | `30d`                | No         |
| `auth.session.secure_cookie`            | `LOGPOND_AUTH_SESSION_SECURE_COOKIE`       | `auto`               | No         |
| `auth.session.secret`                   | `LOGPOND_AUTH_SESSION_SECRET`              | (generated)          | No         |
| `auth.proxy.user_header`                | `LOGPOND_AUTH_PROXY_USER_HEADER`           | (unset)              | No         |
| `auth.proxy.groups_header`              | `LOGPOND_AUTH_PROXY_GROUPS_HEADER`         | (unset)              | No         |
| `auth.proxy.admin_group`                | `LOGPOND_AUTH_PROXY_ADMIN_GROUP`           | (unset)              | No         |
| `auth.proxy.trusted_proxies`            | `LOGPOND_AUTH_PROXY_TRUSTED_PROXIES`       | loopback and private | No         |
| `audit.retention`                       | `LOGPOND_AUDIT_RETENTION`                  | `90d`                | Yes        |
| `theme.default`                         | `LOGPOND_THEME_DEFAULT`                    | `auto`               | Yes        |

A few of these need elaboration:

- **`data_dir`** is where Logpond writes the SQLite catalog (`catalog.db`), the active DuckDB segment, sealed Parquet files (`segments/sealed/`), rehydrated Parquet files (`rehydrated/`), and the watched import drop directory (`import/`). Use a host volume in production so it survives restarts.
- **`segment_window`** must divide 24 hours evenly. Valid values are `5m`, `10m`, `15m`, `30m`, `1h`, `2h`, `3h`, `4h`, `6h`, `8h`, `12h`, `24h`. Shorter windows mean more files; longer windows mean more in-flight data at any moment. Stick with `1h` unless you have a reason.
- **`memory_limits.duckdb`** sets DuckDB's `memory_limit` PRAGMA. Lower it on small hosts where 128MB is too much, but expect slower facet aggregations. Once a segment's window closes, and while it seals, its limit drops to 64MB (or stays at this value when that is lower), so it does not hold memory next to the new window's segment. Sealing stays within that by sorting in parts and spilling what doesn't fit to a temporary folder next to the active segment (`segments/active/<id>.duckdb.tmp`), removed when the seal finishes. A full hour at 1,000 events a second needs about 2-4 GB of free disk there while it seals. A segment of very large events (several KB each) that runs out of memory at 64MB is sealed again under this limit; one that still runs out needs a higher limit.
- **`memory_limits.ring_buffer`** is the in-memory ingest buffer between the HTTP handler and the segment writer, limited in bytes, not events. Each buffered event counts its estimated memory: its raw line, its extracted fields and its decoded attributes (about twice the line's length) plus a fixed overhead of a few hundred bytes, so the default `50MB` holds about 39,000 events of 500 bytes, about 200 of 128KB, or about 100 of 256KB. When appending a request's events would take the buffer over the limit, the ingest endpoint returns `429 Retry-After: 1` for the whole request instead of dropping events. A request whose events alone are larger than the limit is accepted when the buffer is empty, so the buffer can briefly hold up to one such request beyond the limit. `logpond_ring_buffer_fill_ratio` reports the bytes held against the limit. Raise it if you can afford the RAM and frequently see 429s.
- **`memory_limits.ingest_requests`** caps the decoded request bodies that ingest requests hold in memory at once, before their events reach the ring buffer. A request with a `Content-Length` and no encoding reserves its length before its body is read; a gzip or chunked body reserves its read buffer as it grows. When a request does not fit, the ingest endpoint returns `429 ingest_busy` with `Retry-After: 1`, before reading the body where the size is known and part way through otherwise. A request larger than the limit is served when it is the only ingest request in flight, so lowering the limit below the 32MB body cap never refuses a request forever. While a request is extracted it also holds its events, roughly twice its body, until they move into the ring buffer, so the memory a request uses at its peak is about three times what it counts here. The default `32MB` holds one maximum-size body, or hundreds of typical Vector batches. `logpond_ingest_inflight_bytes` reports the bytes held. Raise it if you see `ingest_busy` 429s and can afford the RAM, typically with large events or with many senders posting large batches at once.
- **`query.max_time_range`** caps the span of a single query. The default of seven days is a safety net against accidental "show me everything" queries.
- **`facets.builtin.<name>.cap`** caps how many values a built-in facet's sidebar section shows, from 1 to 1000; a larger value is used as 1000, with a warning in the log. The Default column is the cap used when neither config nor the Admin Facets tab sets one. A cap can also be set on the Facets tab or with `PATCH /api/facets/<name>`, and a cap set here wins over it; see [Changing a built-in facet's cap](facets.md#changing-a-built-in-facets-cap).
- **`promoted_attributes`** stores chosen attribute fields as their own typed columns in sealed segments, so filters, facets and autocomplete on them don't parse every event's attributes JSON. See [Promoting attributes](#promoting-attributes) below.
- **`retention.max_age` and `retention.max_size`** are independent. If both are set, whichever is hit first triggers archival or deletion. At least one is required for retention to do anything; leave both unset and Logpond will grow until the disk fills. See [Retention](retention.md).
- **`rehydration.ttl_days`** is the default time limit for rehydrated and imported segments, in days: the choice checked in the rehydrate dialog, and what `POST /api/rehydrate`, `POST /api/import` and the import watcher use when no limit is given. It can be at most 365; a larger value is a startup error, and a reload with one fails and keeps the old value. 0 or below means 7. It reloads: segments rehydrated after a reload get the new default, and segments already rehydrated keep their limits. See [Rehydration and import](rehydration-and-import.md#time-limits-and-persistence).
- **`archive.backend`** is one of `none`, `s3`, or `script` and is the only archive-related setting that requires a restart. The rest (credentials, endpoints, script paths) hot-reload, which is convenient for credential rotation.
- **`sources[].ingest_tokens`** opts a source into bearer-token auth on `POST /ingest/<source>`. An empty list (or omitted field) keeps the source unauthenticated, preserving the local-Vector default. See [Sources and Extraction](sources-and-extraction.md#authenticating-ingest-with-bearer-tokens) for the full rotation flow.
- **`LOGPOND_INGEST_TOKEN__<source>`** is a flat env-var sidecar for the bootstrap / single-token case. It accepts a single token or a comma-separated list and appends to whatever the YAML defines (deduped). Set-at-startup-only: rotating an env-set token requires a restart, because a Linux process's environment is fixed at exec time. For hot rotation, put tokens in the YAML file and reload.

## Promoting attributes

Filters on `@` fields read each event's attributes JSON, which is slower than filtering on a core column such as `service` or `level`. If you filter or facet on a few attribute fields all the time, promote them:

```yaml
promoted_attributes:
  - field: attributes.http.status_code
    type: number
  - field: attributes.http.endpoint
    type: string
  - field: attributes.cache_hit
    type: bool
```

Each entry names the field with its `attributes.` path (the same form as a custom facet's `field`) and a `type` of `string`, `number` or `bool`. You can promote up to 32 fields.

When a segment seals, Logpond writes each promoted field into a column of the Parquet file next to the core columns, named after the field (`attributes.http.status_code`). The value also stays inside `attributes`, so results, exports and the expanded row still show it, and nothing is lost if you later stop promoting the field. Searches, facets and value suggestions on the field read the column on segments that have it. On segments that don't - the active segment, and segments sealed before you promoted the field - they compute the same typed value from the JSON, so a search over a range that covers both gives the same results either way.

The type decides how the field compares:

- **`string`** compares the field's text the way an unpromoted `@` field does, case-insensitively. The one difference: `@field:*` does not match an explicit JSON `null`.
- **`number`** compares numbers. A stored `200`, `"200"`, `200.0` or `" 200 "` all match `@http.status_code:200`, and ranges such as `@http.status_code:[500 TO 599]` compare numerically. A stored value that isn't a number (`"n/a"`, `true`, an object) has no number, so it matches no comparison and `@field:*` skips it. A search value that isn't a number (`@http.status_code:abc`) matches nothing.
- **`bool`** matches the JSON booleans and the strings `"true"` and `"false"` in any case. Anything else (`1`, `"yes"`) has no bool value.

Wildcards (`@http.status_code:5*`) still match the field's text on every type. Pick `string` for identifiers that only look like numbers, such as large user IDs: a `number` stores a double, which loses precision past 2^53.

Promoted attributes reload. A change applies to segments sealed after the reload; sealed segments keep the columns they were written with, and a segment whose column has a different type than the current config reads the JSON instead. Each promoted field adds a little work to sealing, which extracts it from every event's JSON once.

### Promoting from the UI

You can also promote fields without editing the config: the Promoted fields card on Admin, Facets, and the Promote this field item in a facet's header menu on Search, both described in [Facets](facets.md#the-facet-header-menu). The API is `/api/admin/promoted-attributes` ([API reference](api-reference.md#promoted-attributes)). UI promotions are stored in the catalog, so they survive restarts and reloads, and they take effect like config ones: on segments sealed after the change. With [sign-in](authentication.md) on, promoting is for admins, and every change is recorded in the audit log.

Config and UI promotions share the 32-field limit. A field name matches either list ignoring case, since DuckDB treats column names that differ only in case as the same. When the config names a field the UI also promoted, the config entry wins and the UI row is kept but not applied; removing the field from the config applies the UI row again. Config fields can only be changed in the config. If config and UI together have more than 32 fields, the newest UI rows wait, not applied, until slots free up; Logpond logs a warning for each one at startup and on reload.

When you promote a field from the UI, Logpond suggests a type from up to 2,000 recent values: `bool` when every value is a boolean, `number` when every value is a number, otherwise `string`. It reads the active segment and the newest sealed segments, at most one sample at a time, within 32MB of memory and five seconds. Sealed segments of very large events (around 8KB or more per event) need more than that to read, so they are skipped and the suggestion is based on the active segment only, marked as a partial sample.

## Alerts

The `alerts` block sets how [alerts on saved queries](alerts.md) are checked and delivered. The alerts themselves are set in the UI or the API and stored in the catalog.

```yaml
alerts:
  check_interval: 1m
  max_concurrent_checks: 2
  webhook_timeout: 10s
  script_timeout: 30s
  base_url: https://logs.example.com
```

- **`alerts.check_interval`** is how often every enabled alert is checked, at least `10s`. Each check is one count over the alert's window. A cycle that takes longer than the interval delays the next one instead of overlapping it.
- **`alerts.max_concurrent_checks`** (1-16) is how many checks run at once. Each check is a count query like the Search page's live count, so keep it low on small hosts; with the default of 2, a cycle of a few hundred alerts on short windows takes a few seconds.
- **`alerts.webhook_timeout`** bounds each webhook request. A failed request is retried twice (1s and 2s later) for network errors, timeouts, 429 and 5xx.
- **`alerts.script_timeout`** bounds each alert script run. The script gets `SIGTERM` at the timeout and `SIGKILL` 5s later.
- **`alerts.base_url`** is the address users open Logpond at. It makes the `link` in notifications a full URL; unset, the link is a path such as `/?q=...`.

These settings need a restart.

## Authentication

The `auth` block turns on sign-in for the UI and API, and the `audit` block sets how long the audit log keeps entries. Both are described in [Authentication](authentication.md).

```yaml
auth:
  enabled: true
  bootstrap_admin: "admin:a-long-temporary-password"
audit:
  retention: 90d
```

The `auth.*` keys need a restart; a reload that changes one is refused with `field_not_reloadable`. `audit.retention` hot-reloads. `GET /api/admin/config` shows `auth.bootstrap_admin` with its password redacted and `auth.session.secret` redacted.

## Reloading config without a restart

For any row marked Reloadable, you can change the value and apply it without restarting:

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X POST http://localhost:8080/api/admin/reload
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

The response lists which fields changed and any warnings:

```json
{ "reloaded": true, "changed_fields": ["retention.max_age", "facets.custom"], "warnings": [] }
```

If you change a non-reloadable field and trigger a reload, you get a `422 field_not_reloadable` error and the change does not take effect until the next process start. To roll back a bad config, edit the YAML (or change the env var and recreate the container) and reload again. There is no separate "test config" subcommand; the reload itself validates the new file before applying it.

You can also reload by sending `SIGHUP` to the process, which is what `dokku ps:restart` will skip past - reload is for hot changes, restart is for the rest.

## Where to look for the current effective config

`GET /api/admin/config` returns the merged YAML-plus-env config that Logpond is actually using, with secrets (S3 keys and every `archive.script.env.*` value) redacted:

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" http://localhost:8080/api/admin/config
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

This is the safest thing to copy into a bug report.
