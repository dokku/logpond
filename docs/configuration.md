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

`LOGPOND_AUTH_ALLOWED_HOSTS` is a comma-separated list of the host names Logpond answers to while sign-in is off: `LOGPOND_AUTH_ALLOWED_HOSTS=logs.example.com,logpond.internal`. `localhost`, IP addresses and the server's own `listen_address` are always answered. `*.example.com` allows every name under `example.com`, and `*` any name. Without it, a Logpond reached by a host name answers `403 host_not_allowed` (see [With sign-in off](authentication.md#with-sign-in-off)).

`DUCKDB_JE_MALLOC_CONF` is not a Logpond setting but DuckDB's: it holds the options of jemalloc, the memory allocator DuckDB uses on 64-bit Linux, in jemalloc's `MALLOC_CONF` format. When it is unset, Logpond sets it to `dirty_decay_ms:0,muzzy_decay_ms:0` as the process starts, before jemalloc reads it, so memory DuckDB frees goes back to the operating system at once instead of staying in the process's resident memory. In a 2h20m run at 1,000 events a second this kept resident memory at a median of 170 MB, against 350 MB (and peaks near 600 MB) without it. Set it yourself, before Logpond starts, only to tune jemalloc further; your value replaces Logpond's, so include the two decay options if you want to keep them, and an empty value restores DuckDB's own defaults. macOS and Windows builds of DuckDB use the system allocator and ignore it.

`MALLOC_MMAP_THRESHOLD_` is not a Logpond setting either but glibc's: the size from which glibc's `malloc` serves a block with its own memory mapping, which it returns to the operating system when the block is freed. Only DuckDB's buffer-managed memory goes through jemalloc; the rest of DuckDB's allocations, such as the buffers its checkpoints use to compress strings, go through glibc. glibc starts with a 128KiB threshold but raises it each time a larger mapped block is freed, up to 32MiB, after which those buffers stay inside glibc's per-thread memory pools and leave free space there that resident memory keeps. So on Linux with glibc, when neither `MALLOC_MMAP_THRESHOLD_` nor `glibc.malloc.mmap_threshold` in `GLIBC_TUNABLES` is set, Logpond fixes the threshold at 128KiB as the process starts. At 1,000 events a second that kept resident memory 27-29MiB lower with 1KB events, 49MiB with 2KB and 52MiB with 4KB, for up to 8% more CPU outside seals and up to 6% longer seals, with a lower ingest p99 during seals (#362, #367). It costs about 30 `mmap` and `munmap` calls a second with 1KB events, and 10-60 with 2KB and 4KB. To choose your own threshold, set `MALLOC_MMAP_THRESHOLD_` (in bytes) or `GLIBC_TUNABLES=glibc.malloc.mmap_threshold=<bytes>` before Logpond starts; Logpond then leaves glibc's setting alone. An empty `MALLOC_MMAP_THRESHOLD_` is still yours: glibc reads it as a threshold of 0, so every block is mapped. Unsetting both does not bring back glibc's changing threshold, since Logpond then sets its own, and no setting does; a large value such as `33554432` (glibc's ceiling) comes closest. The startup log's `allocators` line says whether Logpond set it (`glibc_mmap_threshold_defaulted`). Builds on other C libraries, such as musl, are left alone.

`MALLOC_ARENA_MAX` is glibc's too: the most memory pools (arenas) its `malloc` creates. glibc gives each thread that needs one an arena of its own, up to 8 for each CPU, and each arena keeps the memory freed in it, so what the threshold above still leaves to the pools is spread over 8 to 11 of them, each with its own free space. So on Linux with glibc, when neither `MALLOC_ARENA_MAX` nor `glibc.malloc.arena_max` in `GLIBC_TUNABLES` is set, Logpond caps glibc at 2 arenas as the process starts. With 2KB events at 1,000 a second in a 1-CPU container, that kept resident memory 19-20MiB lower and full-hour seal peaks 13-27MiB lower, in two 3-hour runs with the CPUs swapped between them, with no CPU, seal time or ingest p99 difference that was worse in both runs; with 1KB events the median was 11MiB lower (#370). Every run was on one CPU, so with several CPUs, where more of DuckDB's threads share the two arenas, the cost is not measured. To choose your own cap, set `MALLOC_ARENA_MAX` or `GLIBC_TUNABLES=glibc.malloc.arena_max=<n>` before Logpond starts; Logpond then leaves glibc's setting alone. An empty `MALLOC_ARENA_MAX`, or `0`, is still yours, and glibc ignores it, so `MALLOC_ARENA_MAX=` is how to get glibc's own cap of 8 arenas for each CPU back. The startup log's `allocators` line says whether Logpond set it (`glibc_arena_max_defaulted`). Builds on other C libraries are left alone.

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
| `expected_load.event_size`              | `LOGPOND_EXPECTED_LOAD_EVENT_SIZE`         | `1KB`                | No         |
| `expected_load.events_per_second`       | `LOGPOND_EXPECTED_LOAD_EVENTS_PER_SECOND`  | `1000`               | No         |
| `memory_limits.duckdb`                  | `LOGPOND_MEMORY_LIMITS_DUCKDB`             | derived (`128MB`)    | No         |
| `memory_limits.seal`                    | `LOGPOND_MEMORY_LIMITS_SEAL`               | derived (`64MB`)     | No         |
| `memory_limits.sealed_reads`            | `LOGPOND_MEMORY_LIMITS_SEALED_READS`       | derived (`109MB`)    | No         |
| `memory_limits.ring_buffer`             | `LOGPOND_MEMORY_LIMITS_RING_BUFFER`        | derived (`50MB`)     | No         |
| `memory_limits.ingest_requests`         | `LOGPOND_MEMORY_LIMITS_INGEST_REQUESTS`    | derived (`32MB`)     | No         |
| `storage.checkpoint_threshold`          | `LOGPOND_STORAGE_CHECKPOINT_THRESHOLD`     | derived (`64000000`) | No         |
| `storage.seal_checkpoint_threshold`     | `LOGPOND_STORAGE_SEAL_CHECKPOINT_THRESHOLD`| derived (`32MB`)     | No         |
| `storage.active_row_group_rows`         | `LOGPOND_STORAGE_ACTIVE_ROW_GROUP_ROWS`    | derived (`16384`)    | No         |
| `storage.disk_reserve`                  | `LOGPOND_STORAGE_DISK_RESERVE`             | derived (`1GiB`)     | No         |
| `duckdb.seal_threads`                   | `LOGPOND_DUCKDB_SEAL_THREADS`              | derived (`1`)        | No         |
| `query.max_time_range`                  | `LOGPOND_QUERY_MAX_TIME_RANGE`             | `7d`                 | Yes        |
| `query.max_term_sort_range`             | `LOGPOND_QUERY_MAX_TERM_SORT_RANGE`        | `24h`                | No         |
| `query.result_body_limit`               | `LOGPOND_QUERY_RESULT_BODY_LIMIT`          | `4KiB`               | Yes        |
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
| `live_tail.byte_cap`                    | `LOGPOND_LIVE_TAIL_BYTE_CAP`               | `1MiB`               | Yes        |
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
| `sources[].extract`                     | (part of `LOGPOND_SOURCES_JSON`)           | (see sources)        | Yes        |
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
| `auth.allowed_hosts`                    | `LOGPOND_AUTH_ALLOWED_HOSTS`               | (none)               | No         |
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

`listen_address` can be an IPv6 address, with or without brackets: `listen_address: "::1"` or `listen_address: "[::1]"`. Quote it in YAML.

Facet caps (`facets.default_cardinality_cap` and each `facets.custom` entry's `cardinality_cap`) are from 1 to 1000, with `0` meaning the default (50 for `facets.default_cardinality_cap` itself). A value below 0 or above 1000 stops startup, and a reload with one is refused. A built-in cap above 1000 is used as 1000 with a warning instead.

A few of these need elaboration:

- **`data_dir`** is where Logpond writes the SQLite catalog (`catalog.db`), the active DuckDB segment (`segments/active/`: two files, `<id>.duckdb` and `<id>.duckdb.b`, their `.wal` files and a spill folder `<id>.duckdb.tmp`; while the clock is inside a window that has already sealed, also a late segment's `<id>-late-<n>.duckdb` and `<id>-late-<n>.duckdb.b`), sealed Parquet files (`segments/sealed/`, including late Parquets `segment-<id>-late-<n>.parquet`, from [a downgrade](troubleshooting.md#late-parquet-files-after-a-downgrade) or [the clock going back](troubleshooting.md#the-clock-is-inside-a-window-that-has-already-sealed-writing-its-events-to-a-late-segment)), rehydrated Parquet files (`rehydrated/`), and the watched import drop directory (`import/`). Use a host volume in production so it survives restarts.
- **`segment_window`** must divide 24 hours evenly. Valid values are `5m`, `10m`, `15m`, `30m`, `1h`, `2h`, `3h`, `4h`, `6h`, `8h`, `12h`, `24h`. Shorter windows mean more files; longer windows mean more in-flight data at any moment, and more memory: Logpond counts the window in the memory it [expects for `expected_load`](#sizing-for-your-event-size-and-rate). Stick with `1h` unless you have a reason. Each segment records its window, which [retention](retention.md#how-a-segments-age-is-measured) ages it by. Segments sealed before windows were recorded get theirs at the first start of this release from their ID and the `segment_window` set then, so if you had changed `segment_window` since they were sealed, their window's end is computed with the new width.
- **`expected_load.event_size` and `expected_load.events_per_second`** are the typical size of one log line and the steady rate you expect. Logpond derives the limits marked "derived" above from them; see [Sizing for your event size and rate](#sizing-for-your-event-size-and-rate). The defaults, 1KB at 1,000 events a second, give the values in brackets.
- **`memory_limits.duckdb`** sets DuckDB's `memory_limit` PRAGMA for the open segment. Derived, it is 128MB, or more when two row groups of large events need it, and at least room for one reader thread (134MB at 8KB, 537MB at 32KB). Lower it on small hosts where 128MB is too much, but expect slower searches and facet aggregations. Once a segment's window closes, and while another seals, its limit drops to the lower of this and `memory_limits.seal`, so it does not hold memory next to the new window's segment. One ingest flush is capped so that its transaction can be replayed under the lower of this limit and the seal's (45MB at the defaults), or at just over one row group of expected events when that is more; see `storage.active_row_group_rows` below. Opening a segment whose write-ahead log needs more than its limit gets more for that time, up to what the host has left; see [An open hour needs more memory to open](troubleshooting.md#an-open-hour-needs-more-memory-to-open). A search of the open segment that needs more than this limit fails with `500 query_out_of_memory`, which a free-text search can when events are much larger than `expected_load.event_size` and several run at once; raise this limit, which gives the open segment's database more memory for everything it does, or set `expected_load.event_size` (see [Troubleshooting](troubleshooting.md#search-or-export-fails-with-out-of-memory-error)). No memory limit covers the events a page of results returns: each returned line is held in memory for the response, so searches that return events of tens of megabytes need room for them in the container beside these limits.
- **Reader threads.** Each DuckDB thread that searches an open segment holds its own batches of the message and raw columns, about 16,384 times `expected_load.event_size` (at least 16MiB). The open segment runs as many threads as its memory limit holds, at least one and at most the host's CPUs, and fewer once its limit drops at the end of its window: 7 at 1KB on a host with 8 CPUs or more (3 once the window closes), 3 at 2KB (2), 1 from 4KB. There is no setting for it: it follows `memory_limits.duckdb` and `expected_load.event_size`.
- **`memory_limits.seal`** is the `memory_limit` a segment seals under. Derived, it is 64MB (or `memory_limits.duckdb` when that is lower) up to 2KB events, and room for eight vectors of raw and message beyond that (134MB at 4KB, 1.07GB at 32KB). Sealing stays within that by sorting in parts and spilling what doesn't fit to a temporary folder next to the active segment (`segments/active/<id>.duckdb.tmp`), removed when the seal finishes. A full hour at 1,000 events a second needs about 2-4 GB of free disk there while it seals. A segment that runs out of memory under the seal limit is sealed again under `memory_limits.duckdb` when that is higher; one that still runs out needs a higher limit.
- **`duckdb.seal_threads`** is the number of threads a seal's final copy runs on; the rest of a seal runs on one. It is the `duckdb` section's only setting, and the section is unrelated to `memory_limits.duckdb`. `duckdb.open_threads` and `duckdb.sealed_read_threads` in `GET /api/admin/config` are reported, not set, and a key for them under `duckdb:` is ignored. Derived (`0` or unset), it is 2 when `expected_load.event_size` is at least 32KB, a segment window holds at most 11,796,480,000 bytes of events (32KB at 100 a second for an hour; `event_size × events_per_second × segment_window`), `memory_limits.seal` is at least 1GB and the host has at least 2 CPUs beside what ingest takes; otherwise it is 1, and 1 when the host's CPUs are unknown. A seal on derived threads also cuts its slices at a sixteenth of `memory_limits.seal` instead of 8MB, so the sealed file has fewer, larger row groups: on a full hour of 32KB events at 100 a second that was 352 row groups against 174 on one thread, the seal took 588-681s against 1,072s, the light searches and page loads were within 0.5s of the file sealed on one thread, and the heavy searches, facets and exports were faster, except the count, about twice as slow. A read of such a file can use about 300MiB more memory than on the file sealed on one thread, within its grant from `memory_limits.sealed_reads`. A value from 1 to 64 is accepted; above 4, or above the host's CPUs, it is lowered to the smaller, with an info line at startup, and a value that leaves a thread less than 128MB of `memory_limits.seal` is warned about. A value you set keeps 8MB slices: the copy is about twice as fast on two threads (1.82 times on a full hour of 8KB events, 1.91 on two threads and 3.37 on four with 32KB events), but the sealed file has one row group for each 8MB slice, about four times the row groups of a file sealed on one thread at 8KB, and sixteen times at 32KB. Searches that read the whole file pay for each row group: on a full hour of 8KB events sealed on two threads the light searches took 2-6s longer and up to 166MiB more memory than on the file sealed on one thread, and on a full hour of 32KB events at 100 a second the light searches and page loads took 0.9-2.9s longer and the Search page loads used up to 261MiB more. Set it only where a faster seal matters more than those reads. If the copy runs out of memory on several threads, the seal copies again on one, logs a warning and counts it in `logpond_segment_seal_copy_fallbacks_total`; on 32KB events with sixteenth slices that happened in 3 of 5 seals on four threads and none of 5 on two, which is why four is never derived. Window seals and late seals use it; a seal retried at the open limit after running out of memory copies on one. Changing the host's CPUs takes a restart to change the clamp or the derived count.
- **`memory_limits.sealed_reads`** is the memory every read of a sealed or rehydrated Parquet segment shares: searches, facets, value suggestions, the histogram, the count, exports and type suggestions. Each request reads sealed segments on its own DuckDB instance, and before each statement Logpond takes a grant out of this pool and sets the statement's `memory_limit` and threads to it. A statement's grant is what it needs on one thread, read from the file's own footer (about one 2,048-row vector of each large column it reads: message, raw and attributes), plus that again for each further thread; a filter on `raw` of a segment that stores the message apart reads the message and the rest of the line and adds one line of the file's longest; facets, suggestions, the histogram and the count take at least 64MB for their first thread, and a request's facets on a segment share one grant. A statement that only filters on message or raw also takes room for two of each such column's pages on one thread, since DuckDB holds the previous row group's page while it reads the next. Statements that don't fit wait in turn, requests taking turns, and a request whose first statement waits 30 seconds is answered `503 sealed_reads_busy` when more than four other requests are queued ahead of it, and otherwise keeps waiting (see [Troubleshooting](troubleshooting.md#searches-are-busy)). A statement's first thread also counts the file's footer. A request keeps a file's parsed footer, about 3.4 times its size, for its later statements on that file when it fits in the pool's free memory with no statement waiting, up to the larger of an eighth of the pool and 32MiB, and counts it in the pool until it gives it back, which it does when another request's statement needs the memory. A segment that needs more than the whole pool on one thread is skipped as too large and named in a `segment_too_large` warning; an export fails before its first byte instead. Derived, it is the largest of 64MB, 32,768 times `expected_load.event_size`, and what a search's page fetch needs on a segment of events four times the expected size (up to 4KB) or 4KB larger (above 4KB): 109MB at 1KB, 193MB at 2KB, 361MB at 4KB, 294MB at 8KB, 537MB at 16KB and 1.07GB at 32KB. The smallest value accepted is 64MB. Logpond warns at startup when a value you set is below what one search needs on a segment of the expected event size, and names the event size it fits. Statements may spill to `data_dir/query-tmp`, all of them together at most 1GiB, and only while free disk space is above the [reserve](#free-disk-space), which holds that 1GiB; the folder is emptied at startup. Logpond checks a sealed Parquet's rows, time range and sources at startup for files the catalog doesn't know, and that check follows the same rule without taking from the pool: 64MB for its first thread and 16MiB for each further one, at most `memory_limits.sealed_reads`. If it runs out of memory it is retried once on one thread with the whole of `memory_limits.sealed_reads`. If that fails too, startup fails with an error naming the file (see [Troubleshooting](troubleshooting.md#startup-fails-checking-a-sealed-parquet)). The same check during a seal, a late seal, the check of leftover files against a sealed window or a delayed catalog write runs on one thread at 64MB (more for a file with a footer over 32MB), outside the pool, with no retry.
- **Sealed reader threads.** A statement on sealed segments runs on as many threads as its grant holds, at most the host's CPUs and the file's row groups, and on one thread rather than wait when the pool has less free. `duckdb.sealed_read_threads` in `GET /api/admin/config` is the most a statement plans for: the pool divided by 32,768 times the event size (at least 16MiB), from 1 to the host's CPUs (3 at 1KB, 2 at 4KB, 1 at 32KB). There is no setting for it.
- **`memory_limits.ring_buffer`** is the in-memory ingest buffer between the HTTP handler and the segment writer, limited in bytes, not events. Each buffered event counts its estimated memory: its raw line, its extracted fields and its decoded attributes (about twice the line's length) plus a fixed overhead of a few hundred bytes, so `50MB` holds about 39,000 events of 500 bytes, about 200 of 128KB, or about 100 of 256KB. Derived, it holds ten seconds of the expected load, at least 50MB. When appending a request's events would take the buffer over the limit, the ingest endpoint returns `429 Retry-After: 1` for the whole request instead of dropping events. A request whose events alone are larger than the limit is accepted when the buffer is empty, so the buffer can briefly hold up to one such request beyond the limit. `logpond_ring_buffer_fill_ratio` reports the bytes held against the limit. Raise it if you can afford the RAM and frequently see 429s.
- **`memory_limits.ingest_requests`** caps the decoded request bodies that ingest requests hold in memory at once, before their events reach the ring buffer. A request with a `Content-Length` and no encoding reserves its length before its body is read; a gzip or chunked body reserves its read buffer as it grows. When a request does not fit, the ingest endpoint returns `429 ingest_busy` with `Retry-After: 1`, before reading the body where the size is known and part way through otherwise. A request larger than the limit is served when it is the only ingest request in flight, so lowering the limit below the 32MB body cap never refuses a request forever. While a request is extracted it also holds its events, roughly twice its body, until they move into the ring buffer, so the memory a request uses at its peak is about three times what it counts here. `32MB` holds one maximum-size body, or hundreds of typical Vector batches. Derived, it holds one second of the expected load, at least 32MB. `logpond_ingest_inflight_bytes` reports the bytes held. Raise it if you see `ingest_busy` 429s and can afford the RAM, typically with large events or with many senders posting large batches at once.
- **`storage.disk_reserve`** is the free disk space at which ingest pauses (see [Free disk space](#free-disk-space)). Left empty or `0` it is derived: at least 1GiB, more for large events or a high write rate. Set it to a fixed size, such as `5GB`, to replace the derived value. Logpond warns at startup when it is below twice `memory_limits.ring_buffer`, since a stop on a full disk may then not have room to write its ingest journal.
- **`storage.checkpoint_threshold`** is the write-ahead log size at which the open segment checkpoints, and **`storage.seal_checkpoint_threshold`** the size while another segment seals. **`storage.active_row_group_rows`** is the rows per row group of the open segment's file: 16,384 up to 1KB events, fewer above, so a row group's raw and message stay near 32MB. It must be a multiple of 2,048 from 2,048 to 122,880. One ingest flush stores at most twice this many events (32,768 at the defaults, 8,192 at 4KB), and at most the open limit's row-group term in bytes; when a backlog fills the cap, the next flush follows at once. Set these only to experiment; `0` or an empty value means derived. With a checkpoint threshold below 4MB, an hour of events much larger than `expected_load.event_size` can run out of memory in its checkpoints.
- **`query.max_time_range`** caps the span of a single query. The default of seven days is a safety net against accidental "show me everything" queries.
- **`query.max_term_sort_range`** caps the span of a search that has a word term (free text, or a `message` or `raw` filter) and is sorted on a field other than `timestamp` first. Such a search reads every event's message in every hour of the range for each page, so a longer range gets `400 time_range_too_large`. Searches sorted on `timestamp`, and searches without a word term, are not capped by it. `0` removes the cap; an empty value is refused. Only the API sorts on other fields; the Search view always sorts on `timestamp`.
- **`query.result_body_limit`** is how much of each event's `message`, `raw` and each attribute string value `POST /api/query` returns, in bytes. A longer value is cut on a character boundary, and the event's `truncated` field gives the full length; `GET /api/events/{id}` returns the whole event (see the [API reference](api-reference.md#get-apieventsid)). A request's `body_limit` overrides it. An empty value means the default, `4KiB`; `0` returns every body whole; other values below 256 bytes are refused. A reload applies to requests that start after it. The Search view is not affected: its rows always show the start of the message and load the rest when opened.
- **`facets.builtin.<name>.cap`** caps how many values a built-in facet's sidebar section shows, from 1 to 1000; a larger value is used as 1000, with a warning in the log. The Default column is the cap used when neither config nor the Admin Facets tab sets one. A cap can also be set on the Facets tab or with `PATCH /api/facets/<name>`, and a cap set here wins over it; see [Changing a built-in facet's cap](facets.md#changing-a-built-in-facets-cap).
- **`promoted_attributes`** stores chosen attribute fields as their own typed columns in sealed segments, so filters, facets and autocomplete on them don't parse every event's attributes JSON. See [Promoting attributes](#promoting-attributes) below.
- **`retention.max_age` and `retention.max_size`** are independent. If both are set, whichever is hit first triggers archival or deletion. At least one is required for retention to do anything; leave both unset and Logpond will grow until the disk fills. `max_age`, `max_size` and `archive_before_delete` can also be set from the Admin page's Overview tab or `PUT /api/admin/retention/policy`, for the fields config leaves unset: a value in the config file or an env var wins, field by field, over one set there. `evaluation_interval` can only be set in config. Logpond no longer refuses to start when an archive backend is configured with `archive_before_delete` on and neither limit set, since a limit can now be set from the Admin page; it logs `retention: no max_age or max_size is set in config or from the Admin page; nothing is archived or deleted` at startup and returns it in a reload's `warnings`. At startup it also logs each field's value and where it comes from, and a warning for each stored value that config overrides. See [Retention](retention.md#changing-the-policy-from-the-admin-page).
- **`rehydration.ttl_days`** is the default time limit for rehydrated and imported segments, in days: the choice checked in the rehydrate dialog, and what `POST /api/rehydrate`, `POST /api/import` and the import watcher use when no limit is given. It can be at most 365; a larger value is a startup error, and a reload with one fails and keeps the old value. 0 or below means 7. It reloads: segments rehydrated after a reload get the new default, and segments already rehydrated keep their limits. See [Rehydration and import](rehydration-and-import.md#time-limits-and-persistence).
- **`archive.backend`** is one of `none`, `s3`, or `script` and is the only archive-related setting that requires a restart. The rest (credentials, endpoints, script paths) hot-reload, which is convenient for credential rotation when the credentials are in the config file; credentials set by env vars need a restart. See [What a reload changes](#what-a-reload-changes).
- **`archive.s3.endpoint`**, with `archive.backend: s3`, must be an `http://` or `https://` URL with a host, and no query string, fragment (`#`) or `@` in its path. Any other value stops startup, and a reload with one is refused; the error shows any credentials, query values and fragment in the value as `***`.
- **`sources[].ingest_tokens`** opts a source into bearer-token auth on `POST /ingest/<source>`. An empty list (or omitted field) keeps the source unauthenticated, preserving the local-Vector default. Tokens can also be created in Admin > Sources, where a source's Require a token switch makes it require a token without config tokens. See [Sources and Extraction](sources-and-extraction.md#authenticating-ingest-with-bearer-tokens) for the full rotation flow.
- **`LOGPOND_INGEST_TOKEN__<source>`** is a flat env-var sidecar for the bootstrap / single-token case. It accepts a single token or a comma-separated list and appends to whatever the YAML defines (deduped). The suffix must be the exact name of a configured source: one in the config file, one in `LOGPOND_SOURCES_JSON` when that is set, or `default` when neither defines sources. Source names are lowercase, so `LOGPOND_INGEST_TOKEN__PUBLIC` does not match a source named `public`. A variable for any other name stops Logpond from starting, and fails a reload, with an error that names the variable (see [Troubleshooting](troubleshooting.md)). Set-at-startup-only: rotating an env-set token requires a restart, because a Linux process's environment is fixed at exec time. For hot rotation, put tokens in the YAML file and reload.

## Sizing for your event size and rate

Logpond's internal limits depend on how large your events are and how many arrive each second. Set the two `expected_load` values and Logpond derives the rest at startup with the formulas in PRD §8.6.3:

```yaml
expected_load:
  event_size: 4KB
  events_per_second: 2000
```

| Limit                                | Derived as                                                         | 1KB at 1,000/s | 4KB at 1,000/s | 32KB at 1,000/s |
| ------------------------------------ | ------------------------------------------------------------------ | -------------- | -------------- | --------------- |
| `storage.active_row_group_rows`      | 32MiB / (2 × size), rounded down to 2,048s, from 2,048 to 16,384   | 16,384         | 4,096          | 2,048           |
| `memory_limits.duckdb`               | room for two row groups of raw and message, at least 128MB and one reader thread | 128MB | 128MB      | 537MB           |
| reader threads (no setting)          | as many as the open limit holds, from 1 to the host's CPUs         | 7              | 1              | 1               |
| `memory_limits.seal`                 | 64MB, or eight vectors of raw and message when larger              | 64MB           | 134MB          | 1.07GB          |
| `duckdb.seal_threads`                | 2 from 32KB within an hour at 100/s, a 1GB seal limit and 2 CPUs beside ingest; else 1 | 1           | 1              | 1               |
| `memory_limits.sealed_reads`         | 64MB, 32,768 × size, or a page fetch of larger events when larger  | 109MB          | 361MB          | 1.07GB          |
| `memory_limits.ring_buffer`          | ten seconds of events, at least 50MB                               | 50MB           | 78MB           | 625MB           |
| `memory_limits.ingest_requests`      | one second of events, at least 32MB                                | 32MB           | 32MB           | 32MB            |
| `storage.checkpoint_threshold`       | 16 seconds of events, at least 64,000,000 bytes, at most half the open limit's row-group term (at least 16MB) | 64,000,000 bytes | 64,000,000 bytes | 128MB |
| `storage.seal_checkpoint_threshold`  | twice that, at most half the lower DuckDB limit, at least 32MB     | 32MB           | 64,000,000 bytes | 128MB         |
| `GOMEMLIMIT`                         | 30MiB + 2 × ring buffer + 3 × in-flight, at least 240MiB           | 240MiB         | 282MiB         | 1.34GiB         |

DuckDB reads `MB` as 1,000,000 bytes, so the DuckDB limits are in decimal megabytes; the other sizes are in binary ones. An explicit value for any of these settings replaces its derived value, and `0` or an empty value means derived.

When the `GOMEMLIMIT` environment variable is not set, Logpond sets the Go memory limit to the derived value, capped at 90% of the host's memory. When you set it, Logpond keeps your value and lowers the derived ring buffer and in-flight limits until they fit inside it, with a warning when they had to be lowered or your value is over 90% of the host's memory. `GOMEMLIMIT=off` turns the memory watchdog off, and Logpond warns about it at startup and on every reload.

Logpond also reads the memory and CPUs it has: the container's cgroup limits (v1 or v2) where there are any, otherwise the machine's. When the model's worst case for the expected load, plus a quarter for headroom, does not fit the host's memory, Logpond lowers the derived ring buffer toward 50MB and then the derived in-flight limit toward 32MB, and logs an info line naming what it lowered. It never lowers the DuckDB limits, the row group or the checkpoint thresholds, and never lowers a value you set. When even the floors do not fit, or the load needs more CPUs than the host has, or the expected rate would keep the writer's one flusher thread busy more than 0.7 of the time at that event size on the host's CPUs (above about 5,600 4KB events a second on 4 CPUs, measured on a DigitalOcean block volume; on 1 CPU the core runs out first, #200), Logpond logs a warning that names what the load needs: CPUs, memory and disk for a day of sealed segments, as in PRD §8.6.4. The model's memory outside DuckDB and Go grows with the bytes one segment window holds, so a longer `segment_window` needs more memory: at the defaults, hosts with less than about 890MiB of memory get the warning with 1h windows, about 985MiB with 4h windows and about 1,621MiB with 24h windows. Windows longer than 1h are an estimate, and the seal time and spill figures in PRD §8.6 are for 1h windows. The model is fitted on glibc's allocator with the 128KiB mmap threshold Logpond sets (see `MALLOC_MMAP_THRESHOLD_` above), and at 2KB events with its cap of 2 arenas too (`MALLOC_ARENA_MAX` above); at other sizes it was fitted without the cap, so there the warning overestimates, by about 10MiB at 1KB events. A larger `MALLOC_ARENA_MAX` of your own (or `MALLOC_ARENA_MAX=`) with 2KB events, a larger `MALLOC_MMAP_THRESHOLD_` (or `glibc.malloc.mmap_threshold`) of your own, or a build on a C library other than glibc, can use more than the warning counts. When host memory is unknown, nothing is capped and Logpond logs that at info.

The startup log has a `limits` line with every value in effect, `GET /api/admin/config` lists each with where it came from (see [Where to look for the current effective config](#where-to-look-for-the-current-effective-config)), and `/metrics` has them as `logpond_limit_bytes`, `logpond_active_row_group_rows`, `logpond_host_memory_bytes` and `logpond_host_cpus` (see [Metrics and health](metrics-and-health.md)).

## CPU limits and ingest latency

How a container is limited to one CPU matters for ingest latency during a seal. A seal and the open segment's background checkpoints together want about 1.3 CPUs for the seal's duration. Under a CPU quota of one CPU, such as Docker's `--cpus 1` or a Kubernetes CPU limit of `1`, the container uses up its quota early in most 100ms periods of the seal, and the kernel then stops every one of its threads until the next period starts. That includes the threads that would read the next ingest request, so requests wait up to about 50ms before Logpond sees them. `logpond_ingest_request_duration_seconds` starts timing once the request is read, so it does not show that wait; clients do. With 2KB events at 1,000 a second and the data on a local disk, the client's p99 during a seal was 65-74ms, while Logpond's own handler time for the same requests had a p99 of 29-36ms.

With the data on a local disk, each of these kept the p99 at the client under the 50ms budget during a seal:

| Setting | Docker | Client p99 during a seal, local disk |
| --- | --- | --- |
| A whole core instead of a quota | `--cpuset-cpus 1 -e GOMAXPROCS=2` and no `--cpus` | 29ms |
| A second CPU of quota | `--cpus 2` | 29ms |
| A 10ms quota period, still one CPU | `--cpu-period 10000 --cpu-quota 10000` and no `--cpus` | 41ms |

With the data on a network block volume, the same settings lowered the p99 during a seal (from 106-149ms under `--cpus 1` to 74-127ms) but did not bring it under 50ms: the volume's own stalls hold up requests whatever the CPU setting. Keep the data on a local disk where the ingest p99 matters.

Docker refuses `--cpus` together with `--cpu-period`, so give the quota as `--cpu-quota` with the shorter period. On a one-core cpuset Go would run with `GOMAXPROCS=1`; the measurement set it to 2, as Go does under a quota. A cpuset keeps Logpond on that core but does not keep other processes off it; pick a core the host's other containers do not use. With `--cpus 2` the container used a median of 1.3 cores during the seal, and the seal itself was about a quarter shorter (521s against 671-767s), partly because Logpond derives two CPUs from that quota; with the cpuset or the 10ms period it took about as long as under `--cpus 1`.

On Kubernetes the quota period is set for the whole node by the kubelet, so the 10ms period is not available. A whole core is: a Guaranteed pod with an integer CPU request equal to its limit, on a node with the static CPU manager policy, and `GOMAXPROCS=2` in its environment. So is a CPU limit of `2`. Neither was measured on Kubernetes; they are the equivalents of the Docker settings above.

Between seals, 2KB events at 1,000 a second leave the quota unused most of the time, but the open segment's background checkpoints still use it up in some periods: in a run with no seal, the client p99 was 37-51ms, again mostly time spent waiting before Logpond read the request. The settings above should help there too; that was not measured. The measurements are in [`docs/internals/notes/228-ingest-p99-after-seals.md`](internals/notes/228-ingest-p99-after-seals.md).

## Free disk space

Logpond watches the free space of every filesystem it writes to: `data_dir` (the catalog, `rehydrated/`, `import/` and `orphans/`), `segments/active`, `segments/tmp`, `segments/sealed`, and the system temp folder, where an import upload over 32MB is buffered. All of `data_dir` must be on one filesystem, except `import/`, which may be on another or a link to one, as long as its `imported/` and `failed/` are inside it; its free space is then not watched. The temp folder may be elsewhere too and is measured on its own. It samples every 5 seconds, every second near a threshold.

It keeps a **reserve**: room for what has to be written after ingest stops, such as the events already accepted, the [ingest journal](troubleshooting.md#the-ingest-journal) a stop writes them to (twice `memory_limits.ring_buffer`), the open segment's next checkpoint and the spill of its write-ahead log, plus a minute of ingest. It is at least 1GiB, plus 1GiB for what sealed-segment reads may spill (see `memory_limits.sealed_reads`). It grows with the event size and with ingest's write rate: the highest one-minute rate in the last `segment_window` counts, so a burst keeps the reserve larger for the rest of the window. `logpond_limit_bytes{limit="disk_reserve"}` shows it, with `source` `derived`, `observed` (the write rate set it) or `explicit` (`storage.disk_reserve`). The startup log line `disk reserve` shows it too. The [dead-letter folder](troubleshooting.md#events-the-segment-refused) (`ingest-deadletter/`, at most 64MiB) is not part of the reserve.

Logpond acts on four levels:

| Level        | When                                                                                    | What happens |
| ------------ | --------------------------------------------------------------------------------------- | ------------ |
| `ok`         | none of the below                                                                       | Nothing. |
| `low`        | the open segment, at the size it is heading for at the end of its window, would not fit its seal plus the reserve | A warning, so you have most of a window to free space. Rehydrate and import are refused with `429 disk_full` (see below). |
| `seal_short` | a closed segment's seal does not fit beside the reserve                                 | That seal waits; Logpond runs one retention pass first, then tries again on each seal pass. The segment stays open and searchable. Ingest continues. Rehydrate and import are refused with `429 disk_full` (see below). |
| `flood`      | free space is below the reserve                                                         | Ingest, rehydrate and import are refused with `429 disk_full`; running rehydrates and imports stop and remove their partial files; `/healthz` returns `503`. Events already accepted are kept and stored once space frees. |

`flood` ends once free space is back above the reserve plus half of it (at least 512MiB more), so it does not flap. The reserve, and with it the `low` and `seal_short` thresholds and the room a seal needs before it starts, counts the ring buffer twice for the ingest journal: at 1,000 events a second the derived reserve is 2GiB up to 2KB events (the 1GiB floor plus 1GiB for sealed-segment reads), about 2.14GiB at 4KB, 2.77GiB at 8KB and 7.9GiB at 32KB with one open segment. A seal needs about three times the open segment's file size (the sort's spill and the Parquet file), plus what ingest writes while it runs. Logpond never deletes data beyond your [retention](retention.md) policy to make room.

A rehydrate or an import starts only when its size fits in free space beside the reserve and the larger of two seal needs: the closed segment waiting to seal, and the open segment's projected seal at the end of its window. So it is refused with `429 disk_full` at `low` and `seal_short` as well as at `flood`, and the message names the size, the reserve, the seal need it was checked against and how much is missing. The open segment's size at the end of its window is projected as what it holds now plus the rest of the window at ingest's observed write rate (the highest one-minute rate since start, up to the last `segment_window`), and once the window is old enough and has events, never less than its size so far scaled to the whole window. For a sixth of `segment_window` (10 minutes at the default, at least 2 minutes, and 4 hours at `24h`) after Logpond starts and after a `flood` ends, the rest of the window is projected at `expected_load` instead, since the observed rate means nothing yet. With no open segment, the window is the current UTC window. An idle instance therefore needs little more than the reserve free for a rehydrate, and a busy one keeps room for the hour-end seal. On platforms where free space cannot be measured, these checks are off and a line at startup says so.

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

A key that contains dots is written as a quoted segment, as in the search bar (see [Keys that contain dots](search-syntax.md#keys-that-contain-dots)). The quotes have to survive the config format, as for [extraction paths](sources-and-extraction.md#paths): wrap the whole field in single quotes in YAML, and escape them in `LOGPOND_PROMOTED_ATTRIBUTES_JSON`:

```yaml
promoted_attributes:
  - field: 'attributes.label."com.dokku.process-type"'
    type: string
```

```bash
LOGPOND_PROMOTED_ATTRIBUTES_JSON='[{"field":"attributes.label.\"app.kubernetes.io/name\"","type":"string"}]'
```

Logpond stores each field in one form, quoting only the segments that need it, so `attributes."http".status_code` and `attributes.http.status_code` are the same field (and a duplicate if both are listed). A key named `*`, an empty key, and brackets outside quotes can't be promoted.

When a segment seals, Logpond writes each promoted field into a column of the Parquet file next to the core columns, named after the field in that form (`attributes.http.status_code`, `attributes.label."com.dokku.process-type"`). The value also stays inside `attributes`, so results, exports and the expanded row still show it, and nothing is lost if you later stop promoting the field. Searches, facets and value suggestions on the field read the column on segments that have it. On segments that don't - the active segment, and segments sealed before you promoted the field - they compute the same typed value from the JSON, so a search over a range that covers both gives the same results either way.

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
- **`alerts.base_url`** is the address users open Logpond at. It makes the `link` in notifications a full URL; unset, the link is a path such as `/?q=...`. It must be an `http://` or `https://` URL with a host, and no user name or password, query string, fragment (`#`) or `@` in its path. Any other value stops startup, and a reload with one is refused; the error shows any credentials, query values and fragment in the value as `***`.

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

A reload reads the host's memory and CPUs again and checks the limits in effect against them, without changing any. The `warnings` list has what the expected load would warn about on the host as it is now, such as after a container's memory limit was lowered, and a "restart to apply" line when a restart would give different ring buffer, in-flight or `GOMEMLIMIT` values. That line is a warning when something no longer fits, and only an info log line otherwise. A `SIGHUP` reload records the warnings in its audit event.

If you change a non-reloadable field and trigger a reload, you get a `422 field_not_reloadable` error and the change does not take effect until the next process start. To roll back a bad config, edit the YAML (or change the env var and recreate the container) and reload again. A reload checks the whole file before it applies anything, so a reload that fails leaves the running config as it was.

To check a change without applying it, send a dry run:

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X POST http://localhost:8080/api/admin/reload \
  -H 'Content-Type: application/json' \
  -d '{"dry_run": true}'
```

A dry run reads and validates the file, refuses non-reloadable changes with the same `422`, builds the archive backend if its settings changed (without running the script), and reports what would change, applying nothing:

```json
{ "reloaded": false, "dry_run": true, "changed_fields": ["retention.max_size"], "warnings": [] }
```

Its `warnings` are the host limit checks; facet warnings come from loading the facets and only appear on a real reload. The audit log marks the entry as a dry run.

You can also reload by sending `SIGHUP` to the process, which is what `dokku ps:restart` will skip past - reload is for hot changes, restart is for the rest. Logpond catches `SIGHUP` from the moment it starts: one sent while it is still starting up reloads the config once startup finishes, and one sent while it shuts down does not end the process.

### What a reload changes

A reload re-reads the config file. A key set by an env var wins over the file (see the Environment variable column above), and the environment of a running process cannot change, so a reload never picks up an env var change: that needs a restart. On Dokku, `dokku config:set` restarts the app, so no reload is needed after it. Editing the file for a key that an env var also sets changes nothing, and the reload does not list it in `changed_fields`. To change a key without a restart, put it in the config file and do not set its env var.

- **`retention.*`** applies from the next retention pass that starts after the reload, scheduled or run by hand. A pass already running finishes with the old values. When `evaluation_interval` changes, or a policy is set where there was none, the next scheduled pass runs one new interval after the reload, or right after a running pass that outlasts that. Clearing both `max_age` and `max_size` pauses scheduled passes, unless one is set from the Admin page. A reload does not change the values stored from the Admin page, only which of them apply: a key added to config overrides a stored value, and a key removed from config hands the field back to the stored value if there is one, not to the default. The reload's `warnings` name each field that changed hands this way, and a dry run returns the same warnings (see [When config and the Admin page both set a value](retention.md#when-config-and-the-admin-page-both-set-a-value)). A reload does not run retention itself; to act on a new policy now, run it by hand (see [Running retention manually](retention.md#running-retention-manually)).
- **`sources`** apply to ingest requests that start after the reload. An added source accepts events right away, and a removed one answers `404 unknown_source`, with or without its old token. Changed `extract` rules and `ingest_tokens` apply to requests that start after the reload; a request already in progress, and events already accepted into the ring buffer, finish with the old ones. Events already stored keep the fields they were extracted with. Extraction rules saved in Admin > Sources are not part of the config and survive a reload: a field the config sets wins over a UI rule for it, and the UI rule applies again when the config stops setting the field. The reload logs `source extraction rules changed state` with the rules that became active or inactive. A source whose `ingest_tokens` are removed accepts requests without a token, unless its Require a token switch in Admin > Sources is on; the reload then logs `ingest source no longer requires a token`. Tokens created and extraction rules saved in Admin > Sources are kept when their source is removed. Renaming a source is removing one and adding another. When `LOGPOND_SOURCES_JSON` is set, it replaces the file's sources, so editing them in the file changes nothing until the env var is removed and Logpond restarted. Removing a source from the file while its `LOGPOND_INGEST_TOKEN__<source>` env var is set refuses the whole reload: nothing in that file edit applies, other sources, retention and facets included, and the source keeps its rules and tokens. Put the source back and reload, or unset the env var, which takes a restart, so the edited file applies at that start. The reload logs `sources reloaded` with the names of the sources added, removed and changed.
- **`live_tail.rate_cap`, `live_tail.byte_cap` and `live_tail.max_clients`** apply to both the API's `/api/query/stream` and the UI's live tail, and `max_clients` caps their clients together. `byte_cap` is the most frame bytes a second one client is sent; a value below 16KiB fails the reload and keeps the old value. Over either cap, a client is sent a random sample of its matches (see [Live tail](live-tail.md#rate-and-connection-limits)). A reload changes the rate and byte caps for connected clients from their next event, and `query.result_body_limit` changes how much of each body their event frames carry. A lower `max_clients` keeps the clients already connected and refuses new ones with `4004` until fewer are connected than the cap. For `rate_cap` and `max_clients`, 0 or below means the default; an empty `byte_cap` means the default. Each client's queue holds a second and a half of events at `expected_load`, 5MB at the defaults, so 20 clients can hold about 100MB. Each client's filter also runs on every incoming event, so a free-text tail costs CPU in proportion to the bytes coming in (see [Filter cost](live-tail.md#filter-cost)).
- **`query.result_body_limit`** applies to `POST /api/query` requests that start after the reload. A value below 256 bytes, other than `0`, fails the reload and keeps the old value.
- **`log_level`** is one of `debug`, `info`, `warn` or `error`, in any case; empty means `info`. A value Logpond doesn't recognise, such as `warning`, stops Logpond from starting, and fails a reload and keeps the running level. A reload applies the new level to every log line from then on. It logs `log level reloaded` with the old and new levels, shown when either the old or the new level includes `info`. A value that only differs in case, such as `INFO` for `info`, is listed in `changed_fields` but changes nothing.
- **`archive.s3.*` and `archive.script.*`** rebuild the archive backend when the settings of the backend in use change. Archive, rehydrate and verify jobs that started before the reload finish with the old settings; jobs started after it use the new ones. A config the backend cannot be built from, such as an empty bucket or a script path that does not exist, fails the reload and keeps the old backend. S3 credentials are not checked by the reload; use Verify on the Admin view's Overview tab. A new script is probed in the background after the reload, as described in [Changing archive settings](archival.md#changing-archive-settings).

## Where to look for the current effective config

`GET /api/admin/config` returns the merged YAML-plus-env config that Logpond is actually using, as of startup or the last reload that applied, with secrets shown as `***`: the S3 keys, every `archive.script.env` value, every source's `ingest_tokens`, `auth.session.secret`, the password in `auth.bootstrap_admin`, and any credentials, query-string values and fragment in `archive.s3.endpoint` or `alerts.base_url`. It also lists every internal limit derived at startup, with whether it was derived from `expected_load`, set explicitly, or lowered to fit the host (see [Sizing for your event size and rate](#sizing-for-your-event-size-and-rate) and the [API reference](api-reference.md#get-apiadminconfig)):

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" http://localhost:8080/api/admin/config
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

This is the safest thing to copy into a bug report.
