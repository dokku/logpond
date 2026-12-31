# Metrics and health

Logpond exposes two operations endpoints:

- **`GET /healthz`** for liveness probes and the front-of-rack health check.
- **`GET /metrics`** in Prometheus text format for everything else - throughput, latency, archive activity, memory pressure.

These are the right hooks for "is it up?" and "is it well?" respectively. The Admin view of the UI is also useful, but it pulls from the same metrics, so for any automated alerting wire your Prometheus / Grafana at `/metrics` directly.

## `/healthz`

```bash
curl http://localhost:8080/healthz
```

It needs no sign-in and answers whatever host name the request uses.

Returns `200 OK` when the service is healthy:

```json
{ "status": "ok", "uptime_seconds": 84221, "version": "1.0.0" }
```

A `200` can carry a `warnings` list of texts, for something that needs attention while the service works. It is left out when there is nothing to say. Today it says how many open hours [need more memory to open](troubleshooting.md#an-open-hour-needs-more-memory-to-open). It names none of them, since `/healthz` needs no sign-in.

Returns `503` with a `reason` when the health probe fails. The probe fails when the catalog cannot be read, the ingest buffer is full (`ingest ring buffer full`, or `ingest ring buffer full: replaying N journalled events` while a start stores the [ingest journal](troubleshooting.md#the-ingest-journal)), free disk space is at the reserve (`disk full: ingest paused (<free> bytes free, <reserve> reserved)`, where `<reserve>` is the reserve), startup put off catalog writes on a full disk (`recovery deferred: disk full`), or a similar fatal-but-recoverable condition holds. See [Free disk space](configuration.md#free-disk-space). A `503` from `/healthz` should take the instance out of rotation, not page someone immediately - retention and similar background work continues, and the service often recovers on the next cycle.

`/healthz` is for monitoring and load balancers. Do not add it as a Dokku `app.json` healthcheck: with checks disabled (the [recommended setup](dokku-deployment.md#step-1-create-the-app-and-persistent-storage)) Dokku does not run it at deploy, and with checks enabled a new container waiting for the [data directory lock](troubleshooting.md#waiting-for-the-data-directory-lock) cannot pass it, so the deploy fails and the old container keeps running.

## `/metrics`

Prometheus exposition. Scrape on a 15-second interval for a typical small deployment. With [sign-in](authentication.md) on, `/metrics` needs an API token (a browser session is not enough); give Prometheus a read-only token for a service account:

```yaml
scrape_configs:
  - job_name: logpond
    authorization:
      type: Bearer
      credentials_file: /etc/prometheus/logpond-token
    static_configs:
      - targets: ["logpond.internal:8080"]
```

With sign-in off, leave `authorization` out. A scrape by host name then gets `403 host_not_allowed` until the name is listed, `LOGPOND_AUTH_ALLOWED_HOSTS=logpond.internal` here; a scrape by IP address needs nothing (see [With sign-in off](authentication.md#with-sign-in-off)).

The metrics divide cleanly into a few groups:

### Ingest

| Metric                                           | What it tells you                                                                  |
| ------------------------------------------------ | ---------------------------------------------------------------------------------- |
| `logpond_ingest_events_total{source}`            | Counter, total events accepted. Rises with traffic; the rate is your QPS.          |
| `logpond_ingest_whole_line_events_total{source}` | Counter, accepted events whose line is stored whole beside the message because the message was not a JSON string written the way Logpond writes one (see [Attributes versus raw](sources-and-extraction.md#attributes-versus-raw)). A high share of `logpond_ingest_events_total` means the sender escapes strings another way, and those events take about twice the disk for their message. |
| `logpond_ingest_skipped_lines_total{source,reason}` | Counter, lines that failed to parse. A growing value means a producer is broken. |
| `logpond_ingest_timestamp_out_of_range_total{source}` | Counter, events whose numeric timestamp was outside the range Logpond stores, so they took the ingest time (see [`timestamp`](sources-and-extraction.md#timestamp)). A growing value means a producer sends timestamps in a unit or format Logpond can't read. |
| `logpond_ingest_events_dropped_total`            | Counter, events answered `202` that could not be stored and were dropped. When a write to the active segment fails, Logpond keeps the events and retries them, answering `429 buffer_full` while it waits. At a stop it tries once more and writes what is still held or buffered to the [ingest journal](troubleshooting.md#the-ingest-journal), which the next start stores. It drops only what the journal cannot take (past its cap of twice the ring buffer, or on a full disk) and the events of a journal file that cannot be read back, and logs `dropping accepted events that could not be stored`. Events the segment refuses for good that the [dead-letter folder](troubleshooting.md#events-the-segment-refused) cannot take (it is full, or the write fails) are counted here too. Anything above 0 means data was lost. |
| `logpond_ingest_auth_failures_total{source}`     | Counter, requests rejected with `401` for a missing or wrong token. A steady rate means a producer has a stale token. |
| `logpond_ingest_request_duration_seconds{code}`  | Histogram per HTTP status code (`202`, `401`, `429`, ...). Watch the `202` p99 - the budget is under 50 ms sustained. Its buckets around the budget are 25, 37.5, 50, 75, 100 and 150 ms. It times the ingest handler only: time spent before the handler starts, such as a request waiting while the container's CPU quota holds the process, is seen only by the client (see [CPU limits and ingest latency](configuration.md#cpu-limits-and-ingest-latency)). |
| `logpond_ring_buffer_fill_ratio`                 | Gauge, 0-1. Estimated bytes held by the ingest buffer against `memory_limits.ring_buffer`. Anything above ~0.5 sustained means the writer is not keeping up. |
| `logpond_ingest_inflight_bytes`                  | Gauge, bytes. Decoded request bodies held by ingest requests that are still being read or extracted, against `memory_limits.ingest_requests`. Near the limit means requests are getting `429 ingest_busy`. |
| `logpond_ingest_refused_total{reason}`           | Counter, ingest requests refused, by reason: `buffer_full` and `ingest_busy` (rate refusals, `429`), `disk_full` (free disk space at the reserve, `429`), `shutting_down` (Logpond is stopping, `503`), or `cross_origin` and `host_not_allowed` (sent by a browser from another website, `403`; see [Ingest from a browser](authentication.md#ingest-from-a-browser)). |
| `logpond_ingest_journal_pending_events`          | Gauge, events in the [ingest journal](troubleshooting.md#the-ingest-journal) not stored yet. Above 0 after a start that found events a stop could not store; falls to 0 as they are stored. |
| `logpond_ingest_journal_replayed_events_total`   | Counter, journalled events stored after a restart. |
| `logpond_ingest_journal_bytes`                   | Gauge, bytes of the ingest journal's files on disk, at most twice `memory_limits.ring_buffer` plus one segment file. |
| `logpond_ingest_journal_in_doubt_events_total`   | Counter, journalled events replayed again because Logpond was killed while storing them; they may be stored twice. |
| `logpond_ingest_journal_discarded_bytes_total`   | Counter, bytes of the ingest journal found damaged at startup and set aside. Anything above 0 means events in those bytes were lost. |
| `logpond_ingest_events_deadlettered_total{reason}` | Counter, events the segment refused for good and set aside in the [dead-letter folder](troubleshooting.md#events-the-segment-refused) so the rest of their batch was stored, by reason (`conversion`, `out_of_range`, `invalid_input`, `invalid_utf8`, `type_mismatch`, `constraint`, or `unknown` for a suspect set aside after repeated failures, or at once for a row failing alone with the same error as one already set aside as `unknown` in its segment). Anything above 0 means a producer sends rows Logpond cannot store; the folder holds their raw lines. Rows the folder could not take are counted here and in `logpond_ingest_events_dropped_total`. |
| `logpond_ingest_events_deadlettered_repeats_total` | Counter, events set aside as `unknown` at once because they failed alone with the same error as an event already set aside as `unknown` in the same segment, without waiting in the quarantine. They are also counted in `logpond_ingest_events_deadlettered_total{reason="unknown"}`. A steady rise means a producer keeps sending the same bad row; see [Events the segment refused](troubleshooting.md#events-the-segment-refused). |
| `logpond_ingest_deadletter_bytes`                | Gauge, bytes of the dead-letter folder's files, at most 64MiB; past that, refused rows are dropped. |
| `logpond_ingest_quarantined_events`              | Gauge, events the segment refused on their own for a reason not recognised, for lack of memory or with a DuckDB internal error, waiting to be retried alone (at most 16). |

### Query

| Metric                                       | What it tells you                                                          |
| -------------------------------------------- | -------------------------------------------------------------------------- |
| `logpond_query_duration_seconds`             | Histogram. p95 should be under 500 ms for 1-hour core-column queries.      |
| `logpond_facet_compute_duration_seconds`     | Histogram. The facet-aggregation slice of a query.                         |
| `logpond_search_suggest_duration_seconds`    | Histogram. Autocomplete p95 budget is 100 ms.                              |
| `logpond_query_count_duration_seconds`       | Histogram. Live-count indicator latency, same 100 ms p95 budget.           |
| `logpond_search_bar_parse_duration_seconds`  | Histogram. The Datadog-style parser. p99 budget is 5 ms.                   |
| `logpond_sealed_read_waits_total`            | Counter. Statements on sealed segments that waited for memory from `memory_limits.sealed_reads`. |
| `logpond_sealed_read_wait_seconds`           | Histogram. How long those statements waited. A request whose first statement waits 30 seconds gets `503 sealed_reads_busy` when more than four other requests are queued ahead of it. |
| `logpond_sealed_read_granted_bytes`          | Gauge, bytes. How much of `memory_limits.sealed_reads` running statements hold now, with what the last minute's searches keep of it to answer their histograms, counts and Load more (at most an eighth of the pool, given back to any statement that needs it). |
| `logpond_sealed_read_skipped_total{reason}`  | Counter. Sealed segments a read skipped; `reason` is `too_large` (reading it needs more than `memory_limits.sealed_reads`). |
| `logpond_sealed_read_out_of_memory_total{retried}` | Counter. Statements on sealed segments that ran out of memory within their grant: `retried="true"` when it was run again on one thread with the whole pool, `"false"` when it failed. Both log lines (`sealed read ran out of memory; retrying on one thread with the whole pool` and `sealed read ran out of memory`) carry the first line of DuckDB's error. A request's combined facet statement that runs out of memory and is replaced by the separate facet statements is logged, not counted. |
| `logpond_facet_unavailable_total{reason}`    | Counter. Facets a search could not compute: `out_of_memory`, `not_supported` (`message` and `raw`) or `invalid_field` (a facet whose field can't be searched). |
| `logpond_facet_approximate_total`            | Counter. Facets counted from each segment's top values because they have too many distinct values to count exactly. |
| `logpond_histogram_segments_total{path}`     | Counter. Sealed segments read by event-count histograms, by how they were read. `counts` means the histogram used the segment's stored per-minute counts and did not read its file. `filled` means the segment had no counts yet, so its file was counted first; it is counted once for each request that waited for that count, and also when the counts could not be stored. `scanned` means the segment was read as before #130, as a search reads it or from the matches a search just kept: the histogram has another filter or free text, its buckets are under a minute, or the segment's counts could not be used. `edge` counts statements, not segments. It is one statement that reads only the partial minute at each end of the range, run beside `counts` or `filled`, so one segment can count under both. |

### Segments and disk

| Metric                                  | What it tells you                                                            |
| --------------------------------------- | ---------------------------------------------------------------------------- |
| `logpond_segments{state}`               | Gauge per state (`active`, `sealed`, `archived`, `rehydrated`).              |
| `logpond_disk_bytes{state}`             | Gauge per state. The sum of these against your disk capacity is your headroom. |
| `logpond_segment_seal_duration_seconds{result}` | Histogram per outcome (`ok`, `error`). p95 budget is 30 s for an hourly segment at target rate. |
| `logpond_segments_needing_memory` | Gauge, open segments whose files need more memory to open than Logpond has. Their events are kept, and searches leave them out with a warning. Alert on anything above 0: see [An open hour needs more memory to open](troubleshooting.md#an-open-hour-needs-more-memory-to-open). |
| `logpond_segment_seals_pending` | Gauge, closed windows not yet sealed: an open segment whose window ended at least the seal grace ago (`sealing_interval`), including one waiting to retry a failed seal, the segment sealing, a segment whose seal and reopen both failed or whose catalog write is unconfirmed, one whose reopen at startup failed on a full disk, one that needs more memory to open, and each window with a late seal queued or running. It is 1 while a seal runs, and from a window's end plus the grace until the next seal pass; 2 or more for long means sealing is falling behind. |
| `logpond_segment_seal_lag_seconds` | Gauge, how long the oldest of those has waited: since its window's end plus the seal grace, or, for a late seal, since it was queued, so leftover files a restart finds don't count from their window's end hours ago. 0 when nothing is pending. Above `segment_window` means seals are not keeping up. |
| `logpond_segment_seal_threads` | Gauge, the threads the last seal's final copy finished on: `duckdb.seal_threads`, or 1 after a fallback. 0 before the first seal. |
| `logpond_segment_sealing_reads_total` | Counter, reads of a sealing or just-sealed segment through its read-only copy, by `outcome`: `ok`, `error`, or `closed` (the segment closed under the read, for example 15 minutes after its seal, at shutdown, or when a failed seal reopened it). |
| `logpond_segment_sealing_read_wait_seconds` | Histogram, how long a statement on a sealing segment waited for the one before it on the same segment (they run one at a time). The wait for memory is in `logpond_sealed_read_wait_seconds`. |
| `logpond_segment_seal_copy_fallbacks_total` | Counter, seals whose final copy ran out of memory on several threads and was copied again on one. An occasional one costs only time; frequent ones mean `duckdb.seal_threads` is too high for `memory_limits.seal`. |
| `logpond_segment_flush_duration_seconds{result}` | Histogram per outcome (`ok`, `error`). Time to write one ingest batch into the active segment. A batch holds at most twice `storage.active_row_group_rows` events, so under a backlog the flushes come back to back at about the same duration rather than growing with the ring buffer. Rising p95 means disk is the bottleneck. |
| `logpond_segment_checkpoint_duration_seconds{result}` | Histogram per outcome (`ok`, `error`). Time to checkpoint one of an active segment's two files. Checkpoints run in the background, so a slow one no longer holds up ingest; it only shows here. |
| `logpond_segment_checkpoint_waits_total` | Counter. Writes that waited because the file being written had grown to four times the checkpoint threshold while the other file's checkpoint was still running. |
| `logpond_segment_checkpoint_wait_seconds_total` | Counter. Total time those writes waited. A write waits at most 30 s. |
| `logpond_segment_checkpoint_over_cap_writes_total` | Counter. Writes that went ahead past that size, because the wait ran out or checkpoints are failing. Any increase means the disk cannot keep up with checkpoints; see [troubleshooting](troubleshooting.md#checkpoints-falling-behind). |
| `logpond_segment_held_read_waits_total` | Counter. Reopens and closes of an active segment that waited more than 30 s for reads still holding its database, while writes to it waited. See [troubleshooting](troubleshooting.md#reads-holding-a-segments-database). |

### Free disk space

See [Free disk space](configuration.md#free-disk-space) for the reserve and the levels.

| Metric                                        | What it tells you                                                            |
| --------------------------------------------- | ---------------------------------------------------------------------------- |
| `logpond_disk_free_bytes{dir}`                | Gauge, free bytes Logpond may use on the filesystem holding `dir`: `data`, and `active`, `tmp`, `sealed` or `upload_tmp` when on another filesystem. |
| `logpond_disk_total_bytes{dir}`               | Gauge, the size of that filesystem. |
| `logpond_disk_level`                          | Gauge: 0 `ok`, 1 `low`, 2 `seal_short`, 3 `flood` (ingest paused). |
| `logpond_disk_watermark_bytes{watermark}`     | Gauge, free space thresholds: `seal` (the next pending seal's need plus the reserve) and `low` (the open window's projected seal need plus the reserve; projected from ingest's observed write rate for the rest of the window, or from `expected_load` for a sixth of `segment_window` after a start or a `flood`, see [Free disk space](configuration.md#free-disk-space)). |
| `logpond_disk_reserved_bytes`                 | Gauge, bytes held for running rehydrates, imports, the running seal and recovery's background jobs. |
| `logpond_ingest_disk_write_rate_bytes`        | Gauge, ingest's write rate into the open segments in bytes a second, as the reserve uses it: the highest one-minute rate in the last `segment_window`. |
| `logpond_segment_seals_delayed_total{reason}` | Counter, seals not started for lack of free disk (`reason="disk"`). See [troubleshooting](troubleshooting.md#sealing-delayed-not-enough-free-disk). |
| `logpond_segment_windows_reopened_total`      | Counter, late segments opened because the clock went back into a window that had already sealed; the window's new events go to the late segment. See [troubleshooting](troubleshooting.md#the-clock-is-inside-a-window-that-has-already-sealed-writing-its-events-to-a-late-segment). |
| `logpond_segment_removals_pending`            | Gauge, sealed segments whose files could not all be removed yet; each holds its disk space until it goes. See [troubleshooting](troubleshooting.md#could-not-finish-removing-a-sealed-segments-files). |

### Archive

These cover the [script backend](archival.md#script-backend). The S3 backend has no metrics of its own; its failures show in the service log.

| Metric                                                       | What it tells you                                            |
| ------------------------------------------------------------ | ------------------------------------------------------------ |
| `logpond_archive_script_invocations_total{mode,exit}`        | Counter per script mode (`archive`, `verify`, `retrieve`) and exit code. `exit` is the script's [exit code](archival.md#exit-codes) (`0` success, `64` mode not supported), or `-1` for a timeout and `-2` when the script could not start. |
| `logpond_archive_script_duration_seconds{mode}`              | Histogram per script mode. Time per invocation, against the script timeout (600 s by default). |

### Alerts

| Metric                                                          | What it tells you                                            |
| --------------------------------------------------------------- | ------------------------------------------------------------ |
| `logpond_alert_checks_total{result}`                            | Counter of [alert](alerts.md) checks by result (`ok`, `triggered`, `error`). A steady `error` rate means a saved query or window no longer runs. |
| `logpond_alert_notifications_total{delivery,event,outcome}`     | Counter of notifications by delivery (`webhook`, `script`), event (`triggered`, `recovered`, `test`) and outcome (`ok`, `failed`). |
| `logpond_alert_check_duration_seconds`                          | Histogram. Time per check; a cycle takes about this times the number of alerts, divided by `alerts.max_concurrent_checks`. |

### Live tail and facets

| Metric                       | What it tells you                                                |
| ---------------------------- | ---------------------------------------------------------------- |
| `logpond_live_tail_clients`  | Gauge, current subscriber count, API and UI live tails together. Connection cap is 20 by default.|
| `logpond_facets{kind,source}`| Gauge per built-in / config / UI facet.                          |

### Memory and process

The standard Go process collector ships with `process_resident_memory_bytes`, `process_cpu_seconds_total`, and friends. The Logpond-specific:

| Metric                          | What it tells you                                                       |
| ------------------------------- | ----------------------------------------------------------------------- |
| `logpond_memory_inuse_bytes`    | Gauge, Go runtime in-use memory (heap, stacks and runtime structures). Compared against `GOMEMLIMIT`. Memory DuckDB allocates outside the Go heap is not included; `process_resident_memory_bytes` covers both. |
| `logpond_limit_bytes{limit,source}` | Gauge, bytes. The internal limits in effect: `duckdb_open`, `duckdb_seal`, `sealed_reads`, `ring_buffer`, `ingest_requests`, `checkpoint`, `checkpoint_during_seal`, `go_memory` and `disk_reserve`. `source` is `derived` (from `expected_load`), `explicit` (set in the config, or `GOMEMLIMIT` set in the environment) or `capped` (derived, then lowered to fit the host's memory or `GOMEMLIMIT`); `disk_reserve` can also be `observed`, when ingest's write rate sets it. `go_memory` is absent with `GOMEMLIMIT=off`. See [Sizing for your event size and rate](configuration.md#sizing-for-your-event-size-and-rate). |
| `logpond_active_row_group_rows{source}` | Gauge, rows per row group in the open segment's file, `derived` or `explicit`. |
| `logpond_host_memory_bytes`     | Gauge, the memory Logpond has: the container's cgroup limit, or the machine's memory. Read at startup and again on every reload; absent when unknown. |
| `logpond_host_cpus`             | Gauge, the CPUs Logpond has: the container's cgroup CPU quota, or the machine's CPUs. Read at startup and again on every reload. |

### Sign-in and audit log

| Metric                                           | What it tells you                                                                  |
| ------------------------------------------------ | ---------------------------------------------------------------------------------- |
| `logpond_auth_failures_total{kind}`              | Counter, failed UI and API sign-ins by `kind`: `password`, `token`, `proxy` and `rate_limited`. A burst of `password` failures is someone guessing. |
| `logpond_audit_events_total{result}`             | Counter, audit log entries written, by `result` (`success` or `failure`).         |
| `logpond_audit_dropped_total`                    | Counter, failed-request entries dropped because the audit queue was full. Anything above 0 means a flood of failing requests. |

## The memory watchdog

When the `GOMEMLIMIT` environment variable is not set, Logpond sets it from the expected load: 240MiB at the default 1KB and 1,000 events a second, more for larger loads, and at most 90% of the host's memory (see [Sizing for your event size and rate](configuration.md#sizing-for-your-event-size-and-rate)). `logpond_limit_bytes{limit="go_memory"}` shows the value in effect. A goroutine watches `logpond_memory_inuse_bytes`. When the value stays above **95 %** of `GOMEMLIMIT` for **30 seconds**, the watchdog sheds the oldest live-tail subscriber. The shed continues every 10 seconds as long as the threshold holds. Only `/api/query/stream` subscribers are shed and paused: the UI's live tail clients count toward `live_tail.max_clients` but are neither shed nor paused.

This is shedding, not crashing. The dropped client gets close code `1011` (server error) and reconnects on its own. The reason for choosing live-tail subscribers first is that each one holds memory for buffered events; ingest and query share the same pools and shedding them would lose data or break in-flight queries.

If you find the watchdog firing routinely:

- Lower `live_tail.max_clients` so you cap exposure before the watchdog has to step in.
- Tighten the live-tail filters - busy unfiltered subscriptions are the usual culprit.
- Raise `GOMEMLIMIT` if the host genuinely has more memory to give: set `expected_load` to match your traffic, or set the environment variable on the container, which replaces the derived value. `GOMEMLIMIT=off` turns the watchdog off.

## What to scrape and alert on

For a small deployment, four metrics carry most of the signal:

```promql
# QPS
rate(logpond_ingest_events_total[1m])

# p99 ingest latency
histogram_quantile(0.99, sum(rate(logpond_ingest_request_duration_seconds_bucket{code="202"}[5m])) by (le))

# Buffer pressure
logpond_ring_buffer_fill_ratio

# RSS
process_resident_memory_bytes
```

Suggested alerts:

- p99 ingest latency above 50 ms for 5 minutes.
- Buffer fill ratio above 0.7 for 5 minutes.
- RSS above 240 MB for 10 minutes (the watchdog will already be active).
- `logpond_segment_seal_duration_seconds` p95 above 30 s, or any `result="error"` observations.
- `logpond_segment_seal_lag_seconds` above your `segment_window` (3600 at the default).
- Any increase in `logpond_segment_checkpoint_over_cap_writes_total` or `logpond_segment_held_read_waits_total`, or `logpond_segment_checkpoint_duration_seconds{result="error"}` observations.
- `logpond_disk_level` at 1 or above for 10 minutes (free space is short of the next seal), and at 3 at all (ingest is paused).
- Any increase in `logpond_segment_seals_delayed_total`, or `logpond_segment_removals_pending` above 0.
- Archive script failure rate above zero (`sum(rate(logpond_archive_script_invocations_total{exit!~"0|64"}[10m])) > 0`).

For full soak-test instrumentation see [Soak Test](soak-test.md).
