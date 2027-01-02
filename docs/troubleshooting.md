# Troubleshooting

A symptom-indexed guide to the things that go wrong most often. Each section starts with what an operator typically sees, explains what is actually happening, and lists what to check.

For the underlying mechanics see the linked topic pages. For metrics names and what to scrape see [Metrics and Health](metrics-and-health.md).

## Ingest

### `429 Too Many Requests` from `/ingest/<source>`

Logpond's in-memory ingest buffer is full and the segment writer cannot drain it fast enough (error code `buffer_full`), or the requests already being read hold as much body memory as `memory_limits.ingest_requests` allows (error code `ingest_busy`). The response includes `Retry-After: 1`, and Vector (or any well-behaved client) retries automatically. Brief 429s during a burst are normal and not a cause for alarm.

A `429` with error code `disk_full` and `Retry-After: 30` is a different case: free disk space is at the reserve. See [`429 disk_full` from `/ingest/<source>`](#429-disk_full-from-ingestsource). `logpond_ingest_refused_total{reason}` counts each kind.

If 429s are sustained, check:

- `logpond_ring_buffer_fill_ratio`. Anything above 0.5 sustained means the writer is the bottleneck.
- `logpond_ingest_inflight_bytes`. Close to `memory_limits.ingest_requests` means many large requests arrive at once.
- `logpond_segment_flush_duration_seconds` p95. Rising values point at slow disk, or at slow searches of the open hour, which storing events waits for up to 5 seconds.
- `logpond_segment_flush_duration_seconds_count{result="error"}` and the log line `storing events failed; holding them for a retry`. When a write to the active segment fails, Logpond keeps the events, refuses new ones with `buffer_full` and retries with a growing wait, up to 30 seconds. Very large events (around 100KB or more) can make DuckDB run out of memory at the derived `memory_limits.duckdb` when they come in faster than the segment is checkpointed; the log then also shows `checkpointing segment failed; its rows stay in the WAL`.

Tunables that help:

- Check the startup log for `expected load does not fit this host`. It names the CPUs and memory your `expected_load` needs; sustained 429s are expected until the host has them.
- Set `expected_load` to your real event size and rate, so the ring buffer, in-flight limit and checkpoints are sized for it (see [Sizing for your event size and rate](configuration.md#sizing-for-your-event-size-and-rate)).
- Raise `memory_limits.ring_buffer` above its derived value if the host has spare RAM. Bigger buffer absorbs longer bursts. The limit is in bytes, so large events (tens of KB or more) fill it in far fewer events than small ones.
- Raise `memory_limits.ingest_requests` above its derived value if the 429s are `ingest_busy` and the host has spare RAM, typically with large events or large batches from many senders at once.
- Lower `segments.flush_interval` from `1s` if the disk is fast - smaller, more frequent writes can reduce contention. On slow disks, do the opposite.

### Ingest p99 is over 50ms at the client during seals but not in Logpond's histogram

Senders, or a load generator, see ingest requests take 50-100ms while a segment seals, but `logpond_ingest_request_duration_seconds{code="202"}` stays under 50ms. The container is limited to one CPU by a quota, and the seal with its background checkpoints uses it up early in each 100ms period; the kernel then holds every Logpond thread until the next period, and a request that arrives meanwhile waits before Logpond reads it. The histogram starts timing once the request is read, so it does not see the wait.

Check:

- The container's `cpu.stat` in its cgroup: `nr_throttled` and `throttled_usec` (cgroup v2; `throttled_time` in nanoseconds on cgroup v1) climb during seals.
- `scripts/soak-monitor.sh` reports the share of periods throttled and the time throttled every interval.

Give the container a whole core, two CPUs of quota or a 10ms quota period. With the data on a network volume, the volume's stalls can keep the p99 over 50ms anyway. See [CPU limits and ingest latency](configuration.md#cpu-limits-and-ingest-latency).

### `429 disk_full` from `/ingest/<source>`

Free disk space is below the [reserve](configuration.md#free-disk-space), so Logpond paused ingest before the disk filled. The log says `free disk space is at the reserve; ingest, rehydrate and import are refused`, `logpond_disk_level` is 3, and `/healthz` returns `503` with `disk full: ingest paused`. Rehydrate and import are refused the same way. Events accepted before the pause are kept in memory and stored once space frees; senders retry after `Retry-After: 30`. A restart does not lose them: at a stop they are written to the [ingest journal](#the-ingest-journal) and stored after the restart, though avoiding a restart is still quicker.

Free space, from the quickest to the slowest:

1. Set or lower `retention.max_size`, from the Admin page's Overview tab or in the config file followed by a reload with `POST /api/admin/reload`, then run retention now with `POST /api/admin/retention/run` and the body `{"dry_run": false}` (`true` previews it). See [Disk filling up](#disk-filling-up).
2. Archive sealed segments, or delete rehydrated ones from the Admin view.
3. Clear `orphans/` under `data_dir`. Each file there is a whole active segment file Logpond could not place; check what it holds first with the `duckdb` CLI, `SELECT count(*), min(timestamp), max(timestamp) FROM events` (`logpond read` reads only Parquet).
4. Free space used by other apps on the host.

Ingest resumes on its own once free space is back above the reserve plus half of it (at least 512MiB), and delayed seals run at once. If you restart, the held events go to the ingest journal; the reserve keeps room for it (twice `memory_limits.ring_buffer`). An explicit `storage.disk_reserve` below that may not leave room, and Logpond warns about it at startup.

### `recovery deferred: disk full` from `/healthz`

Logpond started on a full disk and could not write to its catalog, so it put those writes off: the log says `recovery: a catalog write failed on a full disk; it is retried once space frees, and ingest is paused meanwhile`. Ingest is paused until they are done. Free space as for [`429 disk_full`](#429-disk_full-from-ingestsource); Logpond finishes the writes (`recovery: finished a catalog write deferred for a full disk`) and resumes on its own. Do not restart, unless a write keeps failing because its check of a sealed Parquet runs out of memory (see [Startup fails checking a sealed Parquet](#startup-fails-checking-a-sealed-parquet)).

The same happens when an open segment could not be reopened at startup because its write-ahead log needs more free space than there is: the log says `recovery: reopening a segment failed on a full disk; it is reopened once space frees, and search reports it unavailable meanwhile`, with an error `replaying the WALs of <file> needs <size> free for its spill (...), and <size> is free`. This can happen with free space well above the reserve. Ingest stays paused until that much is free, not just the reserve plus half, and then Logpond reopens the segment and resumes on its own.

### `503 shutting_down` from `/ingest/<source>`

Logpond is stopping. Once a stop begins it refuses new ingest with `503 shutting_down` and `Retry-After: 5`, so nothing is accepted that the stop would not store or journal. `logpond_ingest_refused_total{reason="shutting_down"}` counts these. Vector and Fluent Bit retry them; the new process takes them once it is up.

### The ingest journal

Events Logpond accepted with `202` but could not store when it stopped, because the active segment refused them or the stop came before they were written, go to the ingest journal in `<data_dir>/ingest-journal/`. The stop logs `wrote accepted events that could not be stored to the ingest journal` with the count. The next start logs `replaying the ingest journal` and stores them, in the order they were accepted, before anything accepted after it; then it logs `stored every journalled event; removed the ingest journal` and the folder goes. `logpond_ingest_journal_pending_events` shows what is left and `logpond_ingest_journal_replayed_events_total` what was stored.

A replay of many large events can take a while. During it, ingest takes new events only into the ring buffer room the replay leaves and answers `429 buffer_full` once that fills, and `/healthz` returns `503` with `ingest ring buffer full: replaying N journalled events`. A health check with a short timeout can fail a deploy meanwhile. Replayed events whose window has sealed are stored in the current segment with `attributes.logpond_late:true`, like any late event.

The journal holds at most twice `memory_limits.ring_buffer` plus one segment file. Events past that, or that a full disk will not take at a stop, are dropped, logged as `dropping accepted events that could not be stored` and counted in `logpond_ingest_events_dropped_total`. A SIGKILL or an out-of-memory kill skips the stop, so the ring buffer's events, and quarantined suspects not yet in the journal (see [Events the segment refused](#events-the-segment-refused)), are lost then; Vector's disk buffer remains the durability layer for crashes.

If Logpond is killed while it stores a replayed batch, that batch is replayed again at the next start and may be stored twice. The start logs `replaying journalled events whose last store was interrupted; they may be stored twice` with the count and the range, and `logpond_ingest_journal_in_doubt_events_total` counts them. At most one batch is affected; nothing is lost.

### The ingest journal is damaged

A stop that was killed while it wrote the journal leaves a cut-off last record; the next start removes it with a warning, `cutting a torn write from the ingest journal`, and replays the rest. Anything else that does not read back (a checksum mismatch, a bad header) is logged as `the ingest journal is damaged; replaying the records before the damage` (or `...; moved aside` for a whole file) with the file and offset: the records before it are replayed, and the bytes from the damage on are copied to `<file>.damaged-<time>` in the journal folder (moved there whole for a bad header) and counted in `logpond_ingest_journal_discarded_bytes_total`. Events in those bytes are lost. Damage in the journal's `ledger` loses its record of what was already stored after the damage, so those events are stored again. Logpond starts either way. A segment that cannot be read during the replay is retried for a while, with `reading the ingest journal failed; retrying`, and newer events wait behind it; if it keeps failing, or a record in it does not decode, it is set aside the same way, `reading the ingest journal failed; setting the segment aside`, its events are counted in `logpond_ingest_events_dropped_total`, and the replay goes on with the next segment. Once you have looked at a `.damaged-` file, delete it.

### Events the segment refused

A segment can refuse a row for good because of what is in it, for example a timestamp DuckDB cannot store. Retried as it is, such a batch would fail for ever, holding back every event accepted after it. So Logpond looks for the rows that cause it, by storing halves of the batch, down to single rows, and stores the rest.

A row refused for a reason Logpond recognises is set aside at once in the dead-letter folder, `<data_dir>/ingest-deadletter/`, and logged once per batch at error level, `set aside events the segment refuses for good; the rest of the batch was stored`, with the count, the reason, the source, the error and the folder. `logpond_ingest_events_deadlettered_total{reason}` counts them. The reasons are `conversion`, `out_of_range`, `invalid_input`, `invalid_utf8`, `type_mismatch` and `constraint`, plus `unknown` for suspects (below).

A row that fails on its own for a reason Logpond does not recognise is a suspect. It goes to a small quarantine (`quarantined an event the segment refused on its own; retrying it alone`, `logpond_ingest_quarantined_events`) and newer events keep flowing past it. It is retried alone, after 1 second and then twice as long each time up to 30 seconds. It is set aside with reason `unknown` only once it has failed 5 times while other rows were stored in the same segment between its tries, and at least a minute after it was quarantined, so a store that is down or flapping does not set rows aside. If it stores in the meantime, it is stored after the newer events, the one exception to Logpond storing events in the order it accepted them. A suspect that failed for lack of memory or with a DuckDB internal error is never set aside; it is retried every 5 minutes at most. The quarantine's limits:

- It holds at most 16 events and a quarter of `memory_limits.ring_buffer` (one larger event fits when it is empty, counted as a quarter). While it is full, a batch with a new suspect is held and retried as before, so a fault that hits many different rows still costs availability rather than data. Suspects count against the ring buffer while they wait, so `logpond_ring_buffer_fill_ratio` and `/healthz`'s buffer-full reason include them.
- Once a suspect is set aside as `unknown`, a later row in the same segment that fails on its own with exactly the same error is set aside at once, without the quarantine, logged once as `rows failing alone with this error in this segment will be set aside at once` and counted in `logpond_ingest_events_deadlettered_repeats_total` as well. So a sender that keeps sending the same bad row costs one minute of evidence per segment, and then ingest keeps flowing. The error must match byte for byte: when it quotes the row's value and the values differ, each row is a suspect of its own, and such rows drain at about 16 a minute (each needs a minute, and the quarantine holds 16). Logpond remembers these errors in memory only, so after a restart, or in the next segment, the first such row needs the evidence again. If a store that is down failed every row with exactly such an error, every row would be set aside rather than held; watch that counter.
- At a stop, suspects are written to the ingest journal and never set aside; the next start replays them and they begin again. A suspect from the journal keeps its journal file, and `logpond_ingest_journal_pending_events` above 0, until it resolves, and up to 16 such files count against the next stop's journal cap. A SIGKILL or an out-of-memory kill loses suspects that are not in the journal, with the ring buffer.

Errors that pass with time are not rows: a full or failing disk, an interrupted or conflicting write, an invalidated database being reopened, a segment that is sealing, a cancelled write. Their events are held and retried as before, with nothing set aside.

Each line in the folder's `.ndjson` files is one event: `time` (when it was set aside), `reason`, `error`, `source`, `timestamp` (the event's time as Logpond read it), `raw` (the line as received, and `raw_base64` too when it is not valid UTF-8). The raw lines can hold anything your applications log, secrets included, so treat the folder like the logs themselves. Files roll at 8MiB. The folder holds at most 64MiB; Logpond never deletes from it. Once it is full, further refused rows are dropped, logged at error level as `dropping events the segment refuses: the dead-letter folder could not take them` and counted in `logpond_ingest_events_dropped_total`; a failed write to the folder drops them the same way. So a bug that made every row refused would lose the rows past 64MiB, and a sender repeating a row set aside as `unknown` fills the folder at its own rate (10 rows a second of 1KiB lines take under 2 hours); watch `logpond_ingest_events_deadlettered_total` and `logpond_ingest_deadletter_bytes`. Deleting files frees room at once. The folder is not part of the disk reserve.

To send set-aside events again once the cause is fixed, take their raw lines per source and post them in bodies under the 32MiB limit:

```sh
cd /data/ingest-deadletter
jq -r 'select(.source=="web") | .raw' *.ndjson | split -C 30m - web-
for f in web-*; do
  curl --fail --data-binary @"$f" -H 'Content-Type: application/x-ndjson' \
    -H 'Authorization: Bearer <web token>' http://logpond:8080/ingest/web
done
```

Then delete the files you sent.

### `401 unauthorized` from `/ingest/<source>`

The source requires a token: its config has `ingest_tokens`, or its Require a token switch is on in Admin > Sources. The request sent no `Authorization: Bearer <token>`, or one that isn't an active token of that source. A revoked token, or a token of another source, is refused.

Logpond logs `ingest auth rejected` at most once a minute per source, with `token_fingerprint` set to the first 8 hex characters of the offered token's sha256 (`#3e1a07c2`), or `(none)` without a token. Admin > Sources shows the same fingerprint for config tokens, so a failure from a sender with an old config token can be matched to its row. Last used on each token shows which senders already have a working one.

### `403 cross_origin` from `/ingest/<source>`

A web page on another site sent the request from a browser, and the source doesn't require a token. To accept logs from a web app, require a token on the source and send it. See [Ingest from a browser](authentication.md#ingest-from-a-browser). Log shippers and `curl` don't get this.

### `415 Unsupported Media Type`

A client is sending an unrecognized `Content-Type`. Logpond accepts `application/x-ndjson`, `application/json`, `application/ndjson`, and an empty Content-Type (some Vector versions omit the header). Anything else is rejected. Set the header on the client side; if you cannot, configure the producer to send NDJSON with no header.

### `413 Payload Too Large`

One ingest body decoded to more than 32 MB. Split the upload into smaller batches - 50 events per request is a healthy default. The 32 MB limit caps decompressed body size, so a heavily-compressed gzip body that decompresses past the limit still trips it.

### `404 unknown_source` after adding a source

The source is not in the config Logpond is running with. After adding it to the config file, reload with `POST /api/admin/reload` (or `SIGHUP`) and check that the response's `changed_fields` lists `sources`; Logpond also logs `sources reloaded` with the added source's name. If `sources` is not listed, Logpond did not see a changed file:

- **`LOGPOND_SOURCES_JSON` is set.** It replaces the file's sources, and an env var changes only with a restart. Add the source to the env var and restart, or move the sources to the file.
- **The file was replaced under a single-file mount.** A container that mounts the config file by itself (`-v logpond.yaml:/etc/logpond/config.yaml`) can keep seeing the old file after an editor or tool replaces it with a new one. Mount the directory that holds the file instead, or restart.

The `logpond starting` line in the startup log shows the config Logpond started with, with secrets redacted; it does not reflect later reloads. `GET /api/admin/config` shows the config as of the last reload that applied.

### `LOGPOND_INGEST_TOKEN__<name>: no source named "<name>" is configured`

Logpond refuses to start, or a reload fails, because a `LOGPOND_INGEST_TOKEN__<name>` env var names a source the config does not define. The suffix must be the exact name of a configured source: one in the config file, or in `LOGPOND_SOURCES_JSON` when that is set (the error then says `is in LOGPOND_SOURCES_JSON`). The error lists the configured sources and never shows the token. Common causes:

- **The source was removed or renamed in the file.** The reload is refused and the running config is unchanged. Put the source back and reload, or unset the variable. Unsetting an env var takes a restart (`dokku config:unset` restarts the app), and the edited file applies at that start.
- **The suffix is uppercase.** Source names are lowercase; the error suggests the matching variable, for example `did you mean LOGPOND_INGEST_TOKEN__public?`.
- **`LOGPOND_SOURCES_JSON` is set without the source.** It replaces the file's sources, including the built-in `default`.

### A field is empty, or `level` is always `info`, on new events

No path in the source's rule for that field resolves in the events. Open **Admin > Sources**, pick the source and look at **Extraction rules**: the last column counts how many of the latest 20 stored events each field's paths matched. **Edit rules** previews a change on those events, and on lines you paste, before it is saved; open an event there to see its keys. A field marked "config file" is set in `sources[].extract` and has to be changed there. A rule marked as a conflict was saved in the tab for a field the config now sets, and is ignored. See [Editing extraction rules from the Sources tab](sources-and-extraction.md#editing-extraction-rules-from-the-sources-tab).

### Events accepted but missing from the UI

The endpoint returns `{"accepted": N, "skipped": 0}` but the UI shows nothing in the time range. Likely causes:

- **Time range too narrow.** The default search-bar time range is "Last 5 minutes." If events are timestamped in the future or in the past, they will not show. Widen the range or check `attributes.logpond_timestamp_fallback` to see if Logpond fell back to ingest time.
- **Wrong source name.** The search bar's `source` facet shows what is configured. Confirm with `GET /api/admin/sources`.
- **Filtered out.** Try `service:*` to remove all predicates and confirm events exist.

## Query

### Queries return no events, but live tail shows traffic

Live tail watches the ingest path; queries scan stored segments. If live tail works and queries do not, the difference is usually the time range or the predicate. Widen the time range; try `service:*` to remove all field predicates and check whether events exist at all.

If they do exist but a specific filter excludes them, run `POST /api/parse-query` with your query string to see how it parsed. The output often reveals an unexpected interpretation (a free-text term where you meant a predicate, for example).

### Search warns that an open hour is unavailable while the disk is full

An open segment's database had to be reopened (after a failed seal or a failed checkpoint, or at startup) and the reopen failed on the full disk, so search cannot read it. A reopen also waits when the segment's write-ahead log holds rows not yet written to its database, for example after checkpoints kept failing, and the free space is less than about the log's size: opening the segment needs that much room to spill the log's rows that do not fit its memory limit. The log names the space needed and the space free (`replaying the WALs of ... needs ... free`). A reopen that is still in progress, such as the one after a background checkpoint runs out of memory on a disk with space, is not reported here: searches wait for it (see [Reads holding a segment's database](#reads-holding-a-segments-database)), a reopen that needs more memory than there is gives a warning of its own (see [An open hour needs more memory to open](#an-open-hour-needs-more-memory-to-open)), and a reopen that fails for another reason fails the search instead (see [`the database could not be reopened`](#search-fails-with-the-database-could-not-be-reopened)). Its rows are safe in its files. Search, the histogram and the count return everything else, with a `segment_unavailable` warning naming the segment; the Search view shows a banner, and an export skips it with an `X-Logpond-Warning` header. Saved-query [alerts](alerts.md) skip their check while it lasts, so they neither fire nor resolve on a partial count. Once space frees, Logpond reopens it (`reopened a segment whose reopen was deferred for a full disk; it is searchable again`) and searches include it again. Free space as for [`429 disk_full`](#429-disk_full-from-ingestsource).

### An open hour needs more memory to open

The log says `an open segment needs more memory to open than Logpond can give it`, with the segment's id, the memory it was `given` and, when Logpond can tell, an `estimated_need`. Search, the histogram and the count return everything else with a `segment_unavailable` warning that names the hour, and the Search view shows a banner; an export names it in its `X-Logpond-Warning` header. The Admin view's Segments tab lists the hour with the same figures, `/healthz` stays `200` and says in `warnings` how many such hours there are, and `logpond_segments_needing_memory` counts them. Saved-query [alerts](alerts.md) over the hour fail their check and keep their state, so a missing hour is never taken for zero events.

After a restart Logpond doesn't know the times of the events in such an hour, and late ones can be of any time before it. A search of an older range then names the hour too, since some of its events could be in there. A late event with a time after the hour's end is the exception: a search of that time leaves it out without a warning.

Opening a segment first replays its write-ahead log, which needs memory for the largest single write in the log, and then writes the result to the segment's database. Logpond gives both more than the segment's normal limit when they need it: at a start up to what the host has beside the segments already open, and later up to what is left beside everything Logpond may use at its busiest. The segment then runs under its normal limit again. When only the second step doesn't fit, the hour opens anyway, and Logpond tries that step again later. On a host with less memory than `expected_load` needs, there is nothing to add to the normal limit.

Nothing is lost. The hour's files stay as they are, and Logpond starts and takes events as usual: new events of that hour go to a late segment, `<id>-late-<n>`, which is searchable and seals into its own Parquet. Logpond tries the hour again after a minute, then less and less often, up to every 30 minutes.

A late segment can run out of memory too, when its events are very large, and the next one then takes the writes. After four in one hour Logpond waits before it opens another, a minute at first and at most four. The events wait in the ring buffer meanwhile, and ingest answers `429 buffer_full` only if it fills. The log then has `several open segments of this hour ran out of memory; the next one waits`.

To open the hour, do one of these and restart:

- Set `memory_limits.duckdb` above the memory the log says the hour was given. A lower value changes nothing, since Logpond already tried with more. Use the estimated need when there is one. When there is none, the hour ran out with all it was given, so go well above that figure, and again if it isn't enough. Logpond uses what you set, even when the host is short of memory for it. Put the setting back once the hour is open: a higher limit leaves memory for fewer segments of an hour at once. On a host with 2GB, up to 7 can be open beside the first at 128MB, 3 at 256MB and 1 at 512MB.
- Give the container or the host more memory. A container's limit raised while Logpond runs is picked up at the next try.

If the hour closed while Logpond was running, a restart alone can be enough: a start has more memory to give than a running server.

If your events are much larger than `expected_load.event_size`, set that too: it sizes the writes and the limits, so that a log can always be replayed.

#### `left an open segment closed: there is no memory to have it open beside the others of its hour`

An hour that ran out of memory has several segments. A start opens the one that takes the writes and as many of the others as the host has memory for, at least one. Searches name the rest like an hour that needs more memory, and the Admin view lists them. Once the hour has ended Logpond opens each one when another has sealed, and it needs nothing from you.

When the open ones can't seal, they take turns. After a segment's seal has failed, or has been delayed for free disk for 10 minutes, Logpond closes it, logs `closed a segment whose seal failed, to give another a turn`, and opens the one that has waited the longest, which can be one of another hour. So one that can seal does, and the rest go on taking turns, some of them missing from searches at any time, until their seals succeed. No event is lost, but this doesn't end by itself: find the cause in the `sealing segment failed` lines. When it is `Out of Memory`, raise `memory_limits.seal` and `memory_limits.duckdb`, or give Logpond more memory, and restart. When the host has memory for more of them, a start opens more at once.

#### `Logpond ended during each of the last tries to open a segment with more memory`

While Logpond replays with more memory, a marker file is next to the segment: `<id>.duckdb.replaying` or `<id>.duckdb.b.replaying`. When the process ends during two such replays in a row, Logpond leaves the hour closed for an hour, and for twice as long after each further one, up to a day. The cause can be DuckDB stopping the process, the kernel's out-of-memory killer, or only a restart in the middle, by a start timeout for example. The log line and the Admin view name the marker and say when the next try is.

To try again at once, stop Logpond, delete the marker in `segments/active/` and start it. If the hour is large, give the start more time first.

### Search fails with `the database could not be reopened`

A search, count, histogram, facet or export over the open hour fails with `500 internal_error`, and the log has `querying active segment <id>: the database could not be reopened`. The segment's database was closed and opened again, after a background checkpoint failed or a seal failed, and opening the files failed for a reason other than a full disk or [too little memory](#an-open-hour-needs-more-memory-to-open), such as file permissions or a damaged file. Its rows are safe in its files. The log names the cause: `reopening a segment after a failed checkpoint failed; searches of it fail until the next write reopens it`, with the segment id, `disk_full=false` and the error, or for a failed seal `reopening a segment whose seal failed; its rows are hidden from search until it reopens`. The next write to the segment, or the next seal pass, opens it again, and searches include it from then on. Saved-query [alerts](alerts.md) over the hour fail their check while it lasts and keep their state. `/healthz` does not report it.

### Search fails with `503 segment_reopening`

A search, count, histogram, facet or export over the open hour waited 30 seconds for the segment's database to be reopened, and the reopen was still in progress (see [Reads holding a segment's database](#reads-holding-a-segments-database)). A search that runs for more than 5 seconds gets the same answer when a reopen stopped it a second time. The response has `Retry-After`; retry it, and give a long search a shorter time range or more filters. A search that fails with `a background checkpoint failed during the read; try again` ran beside checkpoints that kept failing: 16 reopens in a row, or 4 failed checkpoints that did not reopen the database; retry it, and see [Checkpoints falling behind](#checkpoints-falling-behind).

### Search or export fails with `Out of Memory Error`

A search, count, histogram or export on the open hour answers `500 query_out_of_memory` with a message such as `the query needs more memory than memory_limits.duckdb (128MB) allows on the open segment 202605121200; raise memory_limits.duckdb or narrow the search`. Before this release it failed with `internal_error`, and the log had DuckDB's `Out of Memory Error: failed to allocate data`; the log still has that line. A facet that runs out of memory there only loses its own values. While the hour is being sealed its searches run with memory sized from `expected_load.event_size`, not `memory_limits.duckdb`, and the message says `the query needs more memory than the 34MB a search gets on segment 202605121200 while it is sealed; try again once it is sealed, or narrow the search`. A `raw` filter there also builds no line longer than one thread's share of that memory (16MiB, or 16,384 times `expected_load.event_size` when that is more), and fails the same way on a longer one. (On sealed segments, see [`query_out_of_memory`](#search-fails-with-query_out_of_memory).) Each DuckDB thread that reads the open segment holds batches of its message and raw columns, so the memory a search needs grows with the event size and the number of threads. Logpond sizes both from `expected_load.event_size`: the open segment's memory limit holds at least one reader thread, and it runs only as many threads as the limit holds (see [Sizing for your event size and rate](configuration.md#sizing-for-your-event-size-and-rate)).

Check `expected_load.event_size` first: when your events are larger than it says, the limit and the threads are sized for smaller events. Set it to the typical size of your events and restart. If you set `memory_limits.duckdb` yourself, a value below the derived one leaves less room for each thread; remove it or raise it. Raising `memory_limits.duckdb` gives the open hour's database more memory for everything it does, ingest and checkpoints included, so count it in the memory you give the container.

A free-text search reads an event's message and the rest of its line, and DuckDB counts that against the limit. When events are much larger than `expected_load.event_size` and several such searches run at once, some of them get this error: with the limits for 1KB events, an open hour of 2,048 events of 32KB and 8 free-text counts at once, 6 of the 8 failed, and none did with the limits for 32KB events. A filter on `raw` on the open hour uses memory outside `memory_limits.duckdb`, so count it in the memory you give the container: on the same hour with the limits for 1KB events (128MB), 8 `raw` counts at once were all answered and the process took about 330MB, where it took about 510MB before this release. The lines of over 1MB that the `raw` filters of an open hour's searches are building at one time are held to `memory_limits.duckdb` together: a search whose line has no room beside the others fails with this error at once, and events with shorter lines are not counted. On an open hour with 4 events whose lines are 33MB long, 48 `raw` counts at once were all answered and the process took about 350MB; with 16 such events every one of 8 at once failed with this error at the 128MB limit, and one alone was answered. None of these limits covers the events a page returns: Logpond holds each returned line in memory for the response, so many searches at once that return events of tens of megabytes can take more memory than the limits add up to (48 at once that each returned one 33MB event took about 1GB).

### Searches are busy

A search, count, histogram, facet or export answers `503 sealed_reads_busy` with `Retry-After: 1`, and the Search view shows "Searches are busy. Try again in a few seconds." Every read of a sealed segment takes its memory from one pool, `memory_limits.sealed_reads`, and this request's first statement waited 30 seconds for room in it while more than four other requests were queued ahead of it. With four or fewer ahead of it, it keeps waiting instead, so the five requests of one Search page are never answered busy, though they can be slow; two or more pages at once can be. Later statements of a request that has started wait as long as the request lasts. Retry it. When it happens often, `logpond_sealed_read_waits_total` and `logpond_sealed_read_wait_seconds` show how often and how long statements wait, and `logpond_sealed_read_granted_bytes` how much of the pool is in use: raise `memory_limits.sealed_reads` if the host has the memory, or narrow the searches' time ranges. Value suggestions in the search bar show nothing while the pool is busy, and type suggestions in the promote dialog give a partial sample.

### Search warns that a segment is too large to read

Search, the histogram and the count return everything else, with a `segment_too_large` warning naming the sealed segments they skipped, and the Search view shows a banner: reading one of them needs more memory on one thread than the whole of `memory_limits.sealed_reads`. That happens when its events are much larger than `expected_load.event_size`, which the derived pool is sized from. An export that would read such a segment fails before its first byte with `422 segment_too_large`, and a saved-query [alert](alerts.md) skips its check and keeps its state. The message names the memory each segment needs and the size of its events. Set `expected_load.event_size` to the size of your events, or set `memory_limits.sealed_reads` to at least the memory named, and restart. `logpond_sealed_read_skipped_total{reason="too_large"}` counts the skips.

### Search fails with `query_out_of_memory`

A search, count, histogram or export answers `500 query_out_of_memory`: a statement on a sealed segment ran out of memory within its grant from `memory_limits.sealed_reads`, was run again on one thread with the whole pool, and ran out again. A message that ends `and the disk is too full to spill` means free disk space was at the [reserve](configuration.md#free-disk-space), which holds 1GiB for spilling, so the statement could not spill; free disk space. Otherwise raise `memory_limits.sealed_reads`, or set `expected_load.event_size` to the size of your events and restart. `logpond_sealed_read_out_of_memory_total{retried}` counts the retries (`true`) and the failures (`false`), and the log line `sealed read ran out of memory` names the segment, the grant, the size of its largest columns and DuckDB's error.

### A facet shows "Too many values to count in memory"

One facet in the sidebar shows "Too many values to count in memory. Narrow the search or the time range." in place of its values, and the API's facet block has `unavailable` with the code `out_of_memory` and a `facet_unavailable` warning. Its statements ran out of memory; the results, the other facets, the histogram and the count are complete. Narrow the search or the time range, or raise `memory_limits.sealed_reads`. A facet on `message` or `raw` shows "Message and raw can't be used as facets." instead: those fields can't be faceted (see [Facets](facets.md#how-facets-are-computed)). `logpond_facet_unavailable_total{reason}` counts both.

### `saved query free text may match differently since this upgrade` at startup

Free text changed meaning: each word now matches on its own and quotes mean an exact phrase (see [Free text](search-syntax.md#free-text)). On the first start after the upgrade, Logpond logs this warning once for each saved query whose free text may now find other events, with its id, name, whether it has an alert, the reasons, and its search text, then a line with the total. It does not log them again on later starts.

The reasons are `terms` (several words, which now match apart), `padded phrase` (a lone quoted phrase with spaces at either end, which some paths dropped before), `nested term` (a word under `OR` or `NOT`, which now also reads the raw line), `wildcard` (a word with `*` or `?`, now a wildcard, or a word of only stars such as `*`, which was the literal `*` and now adds no condition), `search syntax` (raw API `search` text holding a quote or a backslash, which it took literally before) and `no longer parses` (a query that is a syntax error now). Pick each query in the **Saved** menu and check that it finds what you meant; quote a phrase to keep matching its words together. A saved query can't be edited in place: to change one, delete it with the trash icon in the **Saved** menu (which also deletes its alert), then save the corrected query under the same name, with **Alert on this query** ticked if it had an alert.

A second warning with the same first words, ending `check whether a term relied on the line around an event's message`, is logged once on the first start of a release that stores each message once. It names each saved query with a free-text term that may match differently, with its id, name, whether it has an alert, and the terms: a term with a `"` or a `\` in it, a wildcard word with a `?` or with a `*` between other characters, and a term with `u00` and two hex digits. Such a term may have matched the raw line where the message meets the JSON around it, or the characters of an escape such as `\n` or `\u001b`, and no longer does on events whose message is stored apart from the rest of the line (see [Free text](search-syntax.md#free-text)). Most named queries need no change: one does only when a term was meant to match across the message's edge or the line's spelling of an escape. Search for the message's own text instead.

### Query latency spikes after a seal

How long a seal of an hourly segment takes depends on the event size and the disk: about 12-17 seconds for events of about 480 bytes at 1,000 events/s on a fast disk, and 2.5-5.5 minutes for 1KB events on a small droplet ([PRD §8.6](internals/PRD.md)). During the seal the segment stays searchable: its reads go to a read-only copy of its files, one statement at a time, with memory from `memory_limits.sealed_reads`, so a request on the sealing hour can get `503 sealed_reads_busy` when that pool is busy. Seals much longer than these point at disk pressure.

Do not open an active segment's files (`segments/active/*.duckdb`) with the DuckDB CLI while Logpond runs: a read-write attach is not always refused, and writing them under Logpond corrupts reads. Copy the files first, or use `logpond read` on sealed segments.

If `opening a sealing segment's reader failed; its rows are out of search until it opens` is logged, the sealing hour is listed as unavailable in search and its export and event lookups answer `503 segment_sealing` until the seal finishes; the `err` says why. `closing a sealed segment that queries still hold` means a query read a just-sealed hour for more than 15 minutes; that query fails and can be retried.

Check `logpond_segment_seal_duration_seconds` p95 and disk IOPS. A slow disk affects both the seal and concurrent queries.

### Facets show stale values

Facets are sampled from the N most recent segments overlapping the time range (`facets.segment_sample_size`, default 24). A value that only exists in older segments will not appear in the sidebar - that is by design, to keep facet computation fast. The value is still queryable; just type it in the search bar manually.

If a custom facet you just added does not show up, hit `POST /api/admin/reload`. Facets registered through the admin UI take effect on the next query without a reload.

## Archive

### `503 archive_unavailable` from `POST /api/archive`

`archive.backend: none` is configured. The endpoint exists but is wired to a no-op backend. Check with `GET /api/admin/archive/capabilities` to confirm. To enable, set `LOGPOND_ARCHIVE_BACKEND=s3` (or `script`) and restart.

### Script backend reports `retrieve` unsupported

The script's `--probe` returned exit 64 for the retrieve mode (or the probe has not been refreshed since you implemented retrieve). Confirm by running the script manually:

```bash
./archive.sh retrieve --probe
echo $?
```

Exit `0` means it supports retrieve; `64` means it does not. If your script now supports retrieve, refresh the cached capability:

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X POST http://localhost:8080/api/admin/archive/probe
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

### `Script backend: Path ... must be absolute / must be normalized`

`archive.script.path` must be an absolute path with no `..` and no `//`. Edit the config (or `dokku config:set logpond LOGPOND_ARCHIVE_SCRIPT_PATH=/full/path/to/script.sh`) to a fully qualified path inside the container.

### Archive subprocess does not see expected credentials

The script subprocess inherits the parent environment **minus** the `AWS_*` and `LOGPOND_*` namespaces. This prevents leaking Logpond's own S3 credentials into a script that does not need them. Pass any variables the script needs through `archive.script.env.*` config keys (or `LOGPOND_ARCHIVE_SCRIPT_ENV__<KEY>` env vars):

```bash
LOGPOND_ARCHIVE_SCRIPT_ENV__RESTIC_REPOSITORY=...
LOGPOND_ARCHIVE_SCRIPT_ENV__RESTIC_PASSWORD=...
```

`PATH`, `HOME`, `USER`, `TZ`, and other non-Logpond variables still pass through.

## Rehydrate and import

### `POST /api/import` returns `400 not a Parquet file: missing PAR1 header`

Logpond checks the file's magic header (`PAR1`) before computing the SHA-256. The uploaded `parquet` part either is not actually a Parquet file or was truncated in transit. Re-upload, and verify the file locally first:

```bash
scripts/verify-parquet.sh path/to/segment.parquet
```

The script tries DuckDB, pyarrow, and pandas and reports per-tool success. If none of them can read the file, fix the file before retrying the upload.

### An import is refused with `the Parquet cannot be searched: column ... is ... and must be ...`

A required column is missing or has a type an import does not accept. Write the file again with the [types an import accepts](rehydration-and-import.md#columns), and see [Repairing a segment searches skip](rehydration-and-import.md#repairing-a-segment-searches-skip) for a cast.

### An import is refused with `the Parquet cannot be searched: its footer is damaged`

The file is cut short, or is not a Parquet. Write or copy it again. The other limits on a footer are under [Columns](rehydration-and-import.md#columns).

### An import is refused with `has fewer values than its footer says` or `the pages of its column ... are damaged`

The file's footer is fine, but the data it describes is not all there. Write or copy the file again.

### A refused import's `error.txt` says `Logpond stopped 2 times while it checked this file`

Logpond ended twice while it read the footer of this Parquet, so it does not read it a third time. The file may be what ended it, for example by taking more memory than the container has. If Logpond ended for another reason, move the three files back from `import/failed/` to `import/`, the `.ready` file last.

### An import answers `the Parquet could not be checked now`

Something that can pass kept Logpond from reading the file, such as too many open files or a very busy host. The log has the reason. Send the import again. The watched directory tries again by itself, after a minute at first and at most an hour, or at once when the files change.

### A search says `segment ... cannot be searched: ...`

Searches cannot read that segment's file, for the reason the message gives: an older version imported it with the wrong columns, or its data is damaged. Searches skip that segment and return the other segments' events, and the message ends with what to do, which depends on whether the segment was imported, rehydrated or sealed by Logpond (see [Damaged data](rehydration-and-import.md#damaged-data)). The Admin view's **Segments** tab gives the path of a damaged file.

Don't evict an imported segment first: the Parquet in `rehydrated/` may be the only copy. Copy it out, import a corrected file under another segment ID, check that one, and then evict the old segment (see [Repairing a segment searches skip](rehydration-and-import.md#repairing-a-segment-searches-skip)). A saved query's alert whose time range covers the segment keeps its state until then, with this message as its error.

### An import is refused with `... already exists in rehydrated/ ...`

A file with the name the import needs is in `rehydrated/`, belongs to no segment and has other content than the import. Move it out of `rehydrated/` and import again. See [Existing segments and files](rehydration-and-import.md#existing-segments-and-files).

### An import is refused with `the segment's window ... ends in the future`

The segment's window ends more than 24 hours after this server's clock. The message gives the window and what the clock says. If the server's time is wrong, fix its clock. Files from the watched directory that were refused meanwhile stay in `import/failed/`: move the three files of each back to `import/`, the `.ready` file last. If the window is, correct `window_start` and `window_end` in the manifest, or add them when it has none. See [Via the HTTP endpoint](rehydration-and-import.md#via-the-http-endpoint).

### Watched-import dropped a triplet into `import/failed/<id>/`

Look at `error.txt` in that directory. A later attempt with the same file names is in `import/failed/<id>-<time>/`, with its own `error.txt`. The most common cause is a `parquet_sha256` mismatch between the manifest and the file - the SHA-256 in the manifest does not match the actual Parquet's hash. Recompute manually:

```bash
sha256sum segment-202604120100.parquet
```

Compare with `parquet_sha256` in the manifest JSON. If they disagree, either the manifest was generated from a different file or the file was modified after the manifest was written. Regenerate the manifest from the current file and retry.

`manifest segment_id ... is not allowed` means the ID is not a plain file name: use 1 to 128 letters, digits, `-`, `_` and `.`, starting with a letter or a digit. `... is not a regular file` means one of the three files is a symbolic link, a named pipe or a folder: copy the file itself into `import/`.

### `the folder "import/failed" cannot take files from import/` in the log

`import/failed` or `import/imported` (or a folder in `import/imported`) is a link that leads out of `import/`, a mount, a file, or a folder Logpond cannot write to. Nothing is imported meanwhile, or, for a folder in `imported/`, that triplet is not. Replace it with a plain folder, or remove it and Logpond creates it; the triplets in `import/` are then picked up on the next scan. See [Watched directory](rehydration-and-import.md#via-the-watched-directory).

### `not deleting a segment's local file` in the log

The segment was imported by an older version under an ID with a `/` in it, so the file at the logged path may belong to something else, and Logpond leaves it alone. The segment itself is gone from searches. Check the file and delete it yourself if nothing else needs it. See [Segment IDs](rehydration-and-import.md#segment-ids).

## Live tail

### Connection closed with code `4003`

Slow client. The server's per-client send queue stalled past the grace period (30 seconds). Browsers usually self-heal on the next page focus; if it keeps happening, check the tab's CPU load or the network path.

### Connection closed with code `4004`

The global subscriber cap is hit. The default is 20 concurrent live-tail subscribers (`live_tail.max_clients`). Raise it carefully - each subscriber consumes memory and a goroutine. The right answer is often to share a tail rather than open a new one.

### Connection closed with code `4001`

`filter_required`: your subscription had no leaf predicates. Live tail rejects unfiltered streams because they would saturate the rate cap immediately. Send a subscription with at least one `field:value` predicate or a free-text term. Empty quotes (`""`) and a word of only stars (`*`) are no terms.

## Active segments

### Checkpoints falling behind

Each open segment is two DuckDB files. Writes go to one while the other is checkpointed in the background, so ingest does not wait for checkpoints. It only waits when the file being written has grown to four times the checkpoint threshold before the other file's checkpoint has finished, and then for at most 30 seconds.

Storing events also waits for the searches that are reading the open segment, for at most 5 seconds, and searches that start meanwhile wait until the events are stored (#449). A search that takes longer is waited for once. A batch can therefore be stored up to 5 seconds late, and the searches that start in that time wait as long: one with a short deadline of its own, such as a client that gives up after 2 seconds, can run out of time. At a high rate of events the ingest buffer can fill in those 5 seconds, and ingest then answers `429`.

A checkpoint waits for running searches in the same way, sets the segment to one DuckDB thread and runs on it (#449). Searches of the open hour run on one thread too until the checkpoint ends, so they take longer then. While a search of more than 5 seconds runs, the checkpoint is put off and tried again every second. Once the file's write-ahead log has reached twice the checkpoint threshold, it runs beside the search on every thread, and Logpond logs the warning `checkpointing on every thread beside a slow search`. If such a checkpoint runs out of memory, it can crash Logpond.

- A rising `logpond_segment_checkpoint_waits_total` (and `logpond_segment_checkpoint_wait_seconds_total`) means checkpoints are not keeping up with ingest, usually because the CPU or the disk is busy, for example during a seal. Compare `logpond_segment_checkpoint_duration_seconds` with ingest's rate.
- A rising `logpond_segment_checkpoint_over_cap_writes_total`, with the warning `writing past the WAL cap; checkpoints are falling behind or failing`, means writes went ahead past that size, because the wait ran out or checkpoints are failing. The warning carries the last checkpoint error. While checkpoints fail, the segment's WAL (`segments/active/<id>.duckdb.wal` or `<id>.duckdb.b.wal`) and its spill folder (`<id>.duckdb.tmp`) keep growing, so check free disk and the error. Nothing is lost: the rows are in the WAL, and the segment seals as usual.

### Reads holding a segment's database

When a checkpoint fails, or storing a batch of events fails for lack of memory, Logpond closes the segment's database and opens it again, and when a segment seals or Logpond stops it closes it. Each first waits for the reads of that segment still in progress, since opening or removing the files while an old read still holds them crashes the process. To open it again, Logpond waits at most 5 seconds for running searches and then stops them (#449). It doesn't wait for a search that storing events has already waited for. A stopped search starts again by itself on the new database, once: when that happens to it a second time, it fails with `503 segment_reopening`. While storing events keeps failing, searches of the open hour that need more than 5 seconds may keep getting that answer. A stopped search never returns part of its results, and rows an export has already sent are not sent again. Writes to the segment wait meanwhile, so a long wait fills the ring buffer and ingest answers `429` until it ends; nothing already accepted is lost. While the database is being reopened, searches, counts, histograms, facets and exports of that hour wait too, up to 30 seconds, and then fail with [`503 segment_reopening`](#search-fails-with-503-segment_reopening); the Search view shows `the open hour's database is being reopened; search again in a few seconds`. Past 30 seconds Logpond logs `reads still hold the segment's old database; its reopen or close waits for them, and writes wait meanwhile`, with the segment id and the reads still open, and counts it in `logpond_segment_held_read_waits_total`. The reads it names are the queries that were still open.

### Stopping takes longer

Stopping Logpond waits for a running background checkpoint, which DuckDB cannot interrupt, before it closes the segment files. It also waits up to 20 seconds for a background job of startup recovery (a late seal, or a check of leftover files), then for one checkpoint of each open segment, and for reads still holding a segment's database. Before that, the ingest flusher gets up to 10 seconds to store what is held or buffered, plus the write already under way, at most one flush batch (4,096 events, about 256MiB of the ring buffer, at 32KB events), and then writes what is left to the [ingest journal](#the-ingest-journal), at most twice the ring buffer (100MiB at the defaults, under a second; 1.25GiB at 32KB, a few seconds).

| Step | Defaults (1KB events) | 32KB events |
| --- | --- | --- |
| The write under way when the stop begins | under a second | up to one flush batch, about 256MiB of the 625MiB ring buffer |
| Storing what is held or buffered | up to 10s | up to 10s |
| Writing the ingest journal | under a second | a few seconds for 1.25GiB |
| Recovery's background job | up to 20s | up to 20s |
| One checkpoint per open segment | seconds | up to about a minute (51s measured) |

So a stop takes about 32 seconds plus the checkpoints at the defaults, and about 37 seconds plus the write under way and the checkpoints at 32KB. Give the container up to 60 seconds to stop, so it is not killed mid-checkpoint: `docker stop -t 60`, `stop_grace_period: 60s` in Compose, or `dokku ps:set logpond stop-timeout-seconds 60`. A container killed earlier loses nothing that was written, since the WAL is replayed on the next start, but that start takes longer; killed while it writes the journal, it keeps the events written so far.

A new process started before the old one has stopped waits for the [data directory lock](#waiting-for-the-data-directory-lock) until the old one has written its journal and exited. On Dokku, `dokku checks:disable logpond` makes Dokku stop the old container before it starts the new one (see [Dokku deployment](dokku-deployment.md)).

### Waiting for the data directory lock

Only one Logpond process uses a data directory at a time. At startup, before it opens the catalog, the segments or the ingest journal, Logpond locks `<data_dir>/logpond.lock` (an exclusive `flock`). When another process holds it, the start logs `waiting for the data directory lock; another Logpond process is using it` with the holder's `holder_pid`, `holder_host` (under Docker, the container id), `holder_locked_at` (when it took the lock) and `holder_version`, logs `still waiting for the data directory lock` every 30 seconds, and waits for as long as it takes. Once the other process has stopped, it logs `data directory lock taken` with the time it waited, and starts as usual: it recovers the segments and stores the journal the other process left. It does not listen on its port while it waits. `SIGTERM` during the wait stops it at once, with exit code 0 and nothing touched but the lock file.

The lock ends with the process that holds it, however it ends (a crash or `SIGKILL` included), so there is no stale lock to clear; `logpond.lock` stays in the data directory and is not removed. Do not delete it while Logpond runs: a process started afterwards would lock a new file. If a start waits and you expect no other process, look for one using the same data directory, for example a second `web` container (`dokku ps:scale logpond web=1`) or another app mounting the same storage. `logpond read` does not take the lock and works beside a running server.

On a filesystem that does not support file locks (an NFS mount without a lock service, some FUSE filesystems), the start logs `the data directory's filesystem does not support file locks; starting without the data directory lock, so nothing stops a second Logpond process from using it` with the error, and starts without the lock; make sure only one process uses the directory. A data directory shared between hosts over a network filesystem is not supported: some mounts (NFS with `nolock`) accept the lock but enforce it on one host only.

### Sealing the open segments now

A segment seals once its window has closed and the seal grace has passed. Sealing is one step of a downgrade and is not enough on its own: an older Logpond started inside a window that is already sealed can seal its own file over that window's Parquet, so follow the steps in the release notes of the version you leave. To seal now, run `logpond seal` next to the running server, or call [`POST /api/admin/segments/seal`](api-reference.md#post-apiadminsegmentsseal):

```bash
dokku enter logpond web logpond seal
```

`dokku enter` runs it inside the running container. Without `-url` or `LOGPOND_URL`, the command reads the same config as the server (`LOGPOND_CONFIG`, or `/etc/logpond/config.yaml`, with the `LOGPOND_*` variables and Dokku's `PORT`) and connects to the server's `port` and `listen_address`, on `127.0.0.1` when the server listens on every address. Elsewhere pass `-url` or set `LOGPOND_URL`; with sign-in off, a host name there has to be in `auth.allowed_hosts`. The command follows no redirects, and uses a proxy from the environment (`HTTP_PROXY` and so on) only with a URL you gave it. Percent-encode special characters in a user name or password in the URL (`/` is `%2F`, `#` is `%23`, `%` is `%25`); the error for a URL that is not valid never repeats a part of it.

With sign-in on, the command needs an admin API token that can write (a read-only token gets `403 forbidden`). Run it in a terminal with `-token-file -` and paste the token at the prompt, which does not show it:

```bash
dokku enter logpond web logpond seal -token-file -
```

From a script, put the token in a file the container can read, for example in the `/data` mount, and remove it afterwards:

```bash
sudo install -m 600 seal-token /var/lib/dokku/data/storage/logpond/seal-token
dokku enter logpond web logpond seal -token-file /data/seal-token
sudo rm /var/lib/dokku/data/storage/logpond/seal-token
```

Without a terminal `dokku enter` does not pass on its standard input, so a token piped to it never arrives (`no API token in standard input`); elsewhere `-token-file -` reads a piped token too. The command also takes the token from `LOGPOND_API_TOKEN`. Do not set that in the command line (`dokku enter logpond web env LOGPOND_API_TOKEN=lp_... logpond seal`): the token is then in the host's process list and your shell history.

The command seals every open segment, oldest first: the current window's, a closed window's that is still waiting for its seal, and late segments (by number). A seal that is already running is waited for and reported too. Each seal is a normal seal, with the same memory limits, disk check and catalog write, and the sealed segment is then archived and deleted by retention like any other. The command waits until the seals are done and prints one line for each segment, for example `sealed 202605121400: 3598221 events, 183921002 bytes /data/segments/sealed/segment-202605121400.parquet`. A segment that held no events is removed instead (`removed <id>: it held no events`). With nothing to seal it prints `no open segment to seal` and exits 0. If any seal fails, the command prints the error for that segment and exits 1. A segment whose seal failed stays open and searchable, and the seal loop retries it as usual. A seal whose catalog write could not be confirmed is reported as such: the segment is not open for writes, and the seal loop resolves it on a later pass. A seal delayed for lack of free disk counts as a failure here and is not waited for. Files that are waiting to be sealed but are not an open segment are reported as not sealed too, with the reason: a seal whose catalog write is awaiting resolution, a reopen that has not succeeded yet (for lack of disk, say), or a leftover job (a copy check or a late seal) queued on the seal loop; run the command again once that clears. The command does not report files Logpond has set aside in `orphans/`, files in `segments/active/` whose name is not a segment id (Logpond ignores them), or events not yet written to a segment. When Logpond stops while the command waits, it gets `503 shutting_down`, which does not list the segments the call had already sealed; the audit log and, after the next start, the Segments view show them. At most 16 calls can be unfinished at once, counting those whose caller gave up while their seals still run; one more gets `429 seal_busy`. Calls that keep failing, or keep finding nothing to seal, get it too: after 16 of them from one user (or one address, with sign-in off) one more is let in every 30 seconds, and the error says how long to wait. Calls that seal do not count. `-timeout` (default `1h`, `0` for no limit) sets how long the command waits; when it gives up, or when you interrupt it, the seals it started still run. `-json` prints the API's JSON response. Control and invisible characters in what the server sends are printed escaped.

The seal of the current window does not stop ingest. Events that arrive while it runs, and after it, go to a new active segment, a late segment `<id>-late-<n>` for the same window, which seals into its own Parquet when the window closes (or at the next `logpond seal`). As with any window that has sealed, those events are marked `attributes.logpond_late:true` with the window as `attributes.logpond_intended_segment`, and the switch is logged at info as `the current window was sealed on demand; writing its new events to a late segment`. The audit log records each request that waits for a seal twice, with who made it: `segment.seal_requested` when it is accepted, with the segment ids, and `segment.seal` when its last seal ends, with the ids that were sealed, empty and failed, also when the caller has gone or Logpond is stopping.

### Late Parquet files after a downgrade

A Logpond from before the two-file segments reads only `<id>.duckdb`. After a downgrade it does not search the rows in an open segment's second file, `<id>.duckdb.b`, and if it seals that segment it leaves the second file behind. The next start of a newer Logpond seals that file into its own Parquet, `segments/sealed/segment-<id>-late-<n>.parquet`, with each row marked `attributes.logpond_late:true` and `attributes.logpond_intended_segment:"<id>"`. It shows in the Segments view as segment `<id>-late-<n>`, and its rows are found by their event time as usual. To avoid the gap in searches, let the open segments seal before you downgrade.

If that file cannot be sealed (it is damaged, or the disk is full), Logpond logs `sealing an open segment's second file late failed; leaving it for the next start` with the file's path, leaves the file where it is and starts anyway. The next start tries again. To give up on those rows, stop Logpond and move the file out of `segments/active/`.

The clock going back into a sealed window is the other source of late Parquets; see [the clock is inside a window that has already sealed](#the-clock-is-inside-a-window-that-has-already-sealed-writing-its-events-to-a-late-segment).

### `sealing delayed: not enough free disk`

A closed segment's seal does not fit in free space beside the reserve. A seal needs about three times the segment's file size while it runs (the sort's spill and the Parquet file). Logpond ran one retention pass, which did not free enough, and left the segment open and searchable; it tries again on every seal pass and at once when space frees. `logpond_segment_seals_delayed_total{reason="disk"}` counts each delay and `logpond_disk_level` is 2. Ingest continues, but the open segments keep growing, and after a few windows of delayed seals free space reaches the reserve and ingest pauses. Free space as for [`429 disk_full`](#429-disk_full-from-ingestsource); retention never deletes beyond your policy to make room.

Since the ingest journal, the reserve counts the ring buffer twice, so with large events (4KB and up at 1,000 events a second) seals are delayed, and the `low` warning comes, that much earlier than before: about 78MiB at 4KB, 156MiB at 8KB and 625MiB at 32KB.

The earlier warning `free disk space is short of the open window's projected seal; free space or set retention.max_size` (`logpond_disk_level` 1) means the open segment, at the size it is heading for, will not fit its seal at the end of the window. Its `projection` field says what the size was projected from: `window` (its size so far, scaled to the whole window), `observed` (ingest's observed write rate for the time left) or `expected_load` (in the first sixth of `segment_window` after a start or after the disk was at the reserve). It is logged at most once per window, and so is the line saying the level is back to `ok`.

### `429 disk_full` from a rehydrate or an import

A rehydrate or import is refused when its size does not fit beside the reserve and the next seal's need, not only when the disk is at the reserve. The message gives each part: `not enough free disk for this rehydrate: it needs 4.4GiB, and 2GiB must stay free for the reserve plus 5.3GiB for the open window's seal (projected from ingest's observed rate for the 50 minutes left), but 9.1GiB is free, short by 2.6GiB; rehydrate refused`. Free at least the shortfall, rehydrate fewer segments at a time, or wait: the open window's projected seal shrinks as its window runs out, and a closed window's seal frees its room once it runs. The Admin view's import form checks before it uploads, so its refusal shows at once, before any of the files is sent. Right after a start, or after the disk was at the reserve, the open window is projected at `expected_load` for a sixth of `segment_window` (10 minutes at the default), which on a busy-sized `expected_load` can be much more than an idle instance needs; waiting that long lets the observed rate take over. See [Free disk space](configuration.md#free-disk-space).

### `could not finish removing a sealed segment's files`

After a seal, Logpond removes the segment's files, and one of them could not go. The warning names the file and the error, usually a permission or I/O problem; it repeats at most every 10 minutes, and `logpond_segment_removals_pending` is above 0. The files keep their disk space until they go. Fix the file's permissions or the volume, and Logpond finishes the removal on its next seal pass. Its rows are already in the Parquet; the leftover is marked so a restart never seals it again.

### Files in `orphans/`

At startup Logpond moves into `data_dir/orphans/` the files it cannot place: an active segment's files whose rows do not match the window's Parquet, a Parquet in `segments/sealed/` that cannot be read (`a Parquet at a segment's path cannot be read or registered; moved it to orphans/`, also logged by a seal that finds one at its path), a reserved late file (`<id>-late-<n>.duckdb.b`) that is damaged although a segment with its ID is already sealed (`recovery: a reserved late file cannot be read`), and a WAL (`*.duckdb.wal` or `*.duckdb.b.wal`) with no database file next to it (`recovery: moved a WAL with no database file to orphans/; it may hold rows`). They are kept since they can hold rows. When a file of the same name is already there, the new one gets a timestamp suffix, so nothing in `orphans/` is overwritten. Check them with the `duckdb` CLI before you delete them.

### `a sealed Parquet has the id of an imported segment` in the log

A file in `segments/sealed/` has the same ID as a segment that was imported, so Logpond cannot add it to the catalog, and searches do not find its events. An earlier build could leave such a file, and it can be the only copy of those events. Logpond logs the error with the file's `path` at each start and keeps the file.

Compare its events with the other segments of the same hour first, for example with [`logpond read`](reading-segments.md). If they are in no other segment, stop Logpond, rename the file to `segment-<window>-late-<n>.parquet`, where `<window>` is the `window` in the log line and `<n>` is a number that no segment of that window has (`GET /api/segments` lists them) and no file in `segments/active/` or `segments/sealed/` uses, and start Logpond again. It adds the file at startup. If another segment has them, move the file out of `segments/sealed/`: renaming it would make every event show up twice.

When the log line says that leftover files of the same window are about to be sealed, wait until that has happened before you compare: those files can hold the same events.

### Startup fails checking a sealed Parquet

At startup Logpond reads the rows, time range and sources of each Parquet in `segments/sealed/` that the catalog doesn't know, under `memory_limits.sealed_reads`. When that runs out of memory, even on a retry with the whole of `memory_limits.sealed_reads`, startup fails with `checking the sealed parquet <path> ran out of memory at <limit> (memory_limits.sealed_reads is <value>)`. Running out of memory is never taken as a damaged file, so the Parquet stays where it is. Raise `memory_limits.sealed_reads` and start again. A damaged file whose footer claims huge sizes can also fail this way: if raising the limit doesn't help, move the file out of `segments/sealed/` and check it with the `duckdb` CLI. It isn't registered while it's out.

The same check runs during a seal, a late seal, the check of leftover files against a sealed window, or a catalog write delayed by a full disk, on one thread at 64MB with no retry. When a delayed catalog write's check runs out of memory, the write stays queued and Logpond logs `a deferred catalog write could not check its sealed parquet in memory` at error level, naming the file. Seals wait and ingest stays paused (`/healthz` reports `recovery deferred: disk full`) until the write succeeds, even once the disk has room. Restart Logpond: startup's check can use all of `memory_limits.sealed_reads`, so raise it if that runs out too. Or, if the file is damaged, move it out of `segments/sealed/` and restart Logpond: moving it alone leaves the write queued. The leftover-files check is different: it runs at 64MB after a restart too, whatever `memory_limits.sealed_reads` is. Reading two narrow columns at 64MB fails only on a damaged file, so move that file out of `segments/sealed/` and restart Logpond. Until then the check is retried with a growing delay, and the leftover files stay where they are.

### Restoring `segments/active/` from a backup

Files restored into `segments/active/` for a window that is already archived or rehydrated are counted against the window's row count at startup. When they match, they are copies and are removed. When they do not, they are sealed into a late Parquet (`segment-<id>-late-<n>.parquet`), marked `attributes.logpond_late:true` with the window as `attributes.logpond_intended_segment`. If the backup was an older copy of the window, its rows are then in search twice: once from the window and once from the late Parquet. The late seal runs in the background after startup, so a large one can take a while, and it waits for free space like a seal. Startup itself never waits for it.

### `the clock is inside a window that has already sealed; writing its events to a late segment`

The system clock went back into a window Logpond had already sealed, archived, rehydrated or marked lost (a VM restored from a snapshot, or NTP stepping the clock back). Logpond never reopens a sealed window: the window's catalog row and Parquet stay as they are, and its new events go to a late segment, `<id>-late-<n>`, with its own files in `segments/active/` (`<id>-late-<n>.duckdb` and `<id>-late-<n>.duckdb.b`). Each event is marked `attributes.logpond_late:true` with the window as `attributes.logpond_intended_segment`, so `@logpond_intended_segment:"<id>"` finds them. Ingest goes on and nothing is lost. The late segment is searchable while it is open, shows in the Segments view as segment `<id>-late-<n>`, and seals into its own Parquet, `segment-<id>-late-<n>.parquet`, once the window has closed again. The warning has the window's `id`, the `late_id`, the window's `row_state` (or `sealing` or `queued`), the time `now` and the newest window Logpond had seen (`newest_window`); `logpond_segment_windows_reopened_total` counts it. It is logged once per late segment; if the clock goes back into the same window again later, the next one is `<id>-late-<n+1>`.

The segment Logpond was writing before the clock went back stays open until the clock reaches its window again, at a lower memory limit meanwhile. If Logpond restarts inside such a window, files the window still had in `segments/active/` are checked against its copy or sealed late in the background ([Restoring `segments/active/` from a backup](#restoring-segmentsactive-from-a-backup)), and ingest does not wait for that.

Fix the system clock (check NTP). Nothing else needs doing.

When there is no later window (the window's files were removed by hand and Logpond restarted within the hour, say), Logpond logs `the current window is not writable; writing its events to a late segment` instead, writes the same way, and does not count it.

## Disk filling up

Retention is what keeps the disk in check. If it is filling:

1. Set or lower `retention.max_size` (or `retention.max_age`): from the Admin page's Overview tab when the config does not set it (see [Changing the policy from the Admin page](retention.md#changing-the-policy-from-the-admin-page)), or in the config file followed by a reload with `POST /api/admin/reload`. The new policy applies from the next retention pass; check the Admin view's Overview tab shows it. If the key is set with an env var instead, change it with `dokku config:set`, which restarts the app.
2. To free space now rather than at the next scheduled pass, run retention by hand: `POST /api/admin/retention/run` with the body `{"dry_run": true}` to see what it would delete, then `{"dry_run": false}`. The Overview tab's Dry run and Run now buttons do the same.

Retention never deletes the active segment or segments sealed within the last hour. See [Retention](retention.md).

## Memory pressure

The watchdog drops the oldest live-tail subscriber when in-use memory stays above 95 % of `GOMEMLIMIT` for 30 seconds. If subscribers vanish without explanation, check:

- `logpond_memory_inuse_bytes` over time.
- The current `GOMEMLIMIT` value, `logpond_limit_bytes{limit="go_memory"}`. When the environment does not set it, Logpond derives it from `expected_load` (240MiB at the defaults) and caps it at 90% of the host's memory; set it with `dokku config:set` to replace the derived value.
- Warnings at startup or in a reload's `warnings`: `expected load does not fit this host` names what the load needs, and a `GOMEMLIMIT` warning means the ring buffer and in-flight limits were lowered to fit inside it.
- The metrics in [Metrics and Health](metrics-and-health.md) for what is using the memory.

The watchdog never sheds ingest or query work; only live-tail subscribers. So if every subscriber is being shed, something else (a huge query, a sealing segment) is using the memory and tightening the live-tail max-clients is not the fix.

## Where to look

| Question                                      | Command                                       |
| --------------------------------------------- | --------------------------------------------- |
| Is the service up?                            | `curl http://localhost:8080/healthz`          |
| What's the effective config (secrets hidden)? | `curl -H "Authorization: Bearer $LOGPOND_TOKEN" http://localhost:8080/api/admin/config` |
| Recent jobs (archive, rehydrate, verify)?     | The Admin view, or `GET /api/jobs/<id>`.      |
| Current segment list?                         | `curl -H "Authorization: Bearer $LOGPOND_TOKEN" http://localhost:8080/api/segments` |
| All metrics in one place?                     | `curl -H "Authorization: Bearer $LOGPOND_TOKEN" http://localhost:8080/metrics` |

The `Authorization` header is needed only when sign-in is on: an admin's token for the admin routes, any token for `/metrics`.

## `403 host_not_allowed`, or "Host name not allowed"

Sign-in is off and you opened Logpond by a host name it doesn't know. Add the name in the message to `auth.allowed_hosts` and restart, for example `LOGPOND_AUTH_ALLOWED_HOSTS=logs.example.com`, or on Dokku `dokku config:set logpond LOGPOND_AUTH_ALLOWED_HOSTS=logs.example.com`. `localhost` and IP addresses always work. See [With sign-in off](authentication.md#with-sign-in-off).

## `403 cross_origin` in the UI, or an empty search behind a proxy

The page loads, but search, counts, suggestions, the live tail and changes are refused, and the page says "cross-origin request refused". A reverse proxy changed the `Host` header, so over plain HTTP Logpond can't tell that the page is its own. In nginx this happens without a `Host` line, and with `proxy_set_header Host $host;` on a port other than 80, since `$host` drops the port. Use this line:

```nginx
proxy_set_header Host $http_host;
```

Or have a trusted proxy set `X-Forwarded-Host` to the original `Host`. If you followed a link on another site to an export, open it from Logpond instead. See [With sign-in off](authentication.md#with-sign-in-off).

## Locked out of the admin account

If nobody can sign in as an admin (the last admin forgot their password, or every admin is disabled), set `LOGPOND_AUTH_BOOTSTRAP_ADMIN=name:password` and restart. With no enabled admin, Logpond creates that admin, or re-enables and promotes the existing built-in user by that name with that password (which they must change at the next sign-in, and whose old tokens are revoked). See [Authentication](authentication.md#locked-out).

A user who is only rate-limited waits: 1 minute after 5 failed sign-ins, doubling with each further 5, up to 15 minutes.

## When to file a bug

Open an issue if:

- The `/healthz` endpoint returns 503 with a reason you cannot reconcile from this page.
- An event was returned `202 Accepted` by the ingest endpoint but does not appear in any segment afterwards.
- The UI displays inconsistent state between the facet sidebar and the result list for the same query and time range.
- A documented error code returns with no useful `details`.

Include in the report:

- `GET /api/admin/config` (secrets are redacted automatically).
- `GET /healthz`.
- The last ~50 lines of stdout JSON logs (`docker logs <container>` or `dokku logs logpond`).
- The exact request and response that reproduced the issue, if applicable.
