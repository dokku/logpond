# Rehydration and import

Once a segment is archived, its Parquet file is no longer on local disk. A query for that time range will return nothing because Logpond only searches local segments. To get archived data back into the UI, you **rehydrate** it - pull the Parquet down from the archive backend - or **import** (sideload) a Parquet file you already have from somewhere else.

To look at a few archived segments without loading them into the service at all, download them and search them with [`logpond read`](reading-segments.md).

Rehydrating, importing and deleting rehydrated segments are admin actions when [sign-in](authentication.md) is on, and each is recorded in the audit log; the evictor and the import watcher are recorded as `system`.

Both paths put the segment into the `rehydrated` state. The catalog tracks it and queries pick it up immediately. Each rehydrated segment has a time limit (7 days unless you choose otherwise), after which it is evicted from local disk again, or it is kept until you remove it. The original archive is untouched throughout - rehydration is a download, not a move.

## Rehydration

### From the UI

In the Search view, if your time range reaches archived segments that are no longer on local disk, a banner appears above the results:

```
Older than 30d not in local storage.  [ Rehydrate Apr 1-14 (~2.6 GB) ]
```

Click the button and choose how long to keep the data. The dialog offers 1 day, 7 days, 30 days and **Until removed**, with the configured default (`rehydration.ttl_days`, 7 days unless you change it) checked; a default other than 1, 7 or 30 days appears as its own choice marked "(default)". Each choice shows the date it ends, in UTC, and the dialog says how much it downloads and from where. Click **Rehydrate** to start: it calls `POST /api/rehydrate` (below) with the archived span and your choice, and the banner follows the job with a progress bar. When it finishes, click **Search again** and the events appear. If the job fails, **Retry** uses the same choice. If the backend can't retrieve, the banner says so instead of showing the button. See [Archived time ranges](search-view.md#archived-time-ranges) in the Search view guide.

You can also rehydrate a single segment from the segment list on the Admin view's **Segments** tab (`/admin/segments`): an archived segment with no local copy has a **Rehydrate** button that opens the same dialog.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/rehydrate-dialog-dark.webp">
  <img alt="The rehydrate dialog for one segment, with Keep it for choices of 1 day, 7 days (checked), 30 days and Until removed, each with its end date, and a line saying how much it downloads from the archive" src="images/rehydrate-dialog-light.webp">
</picture>

On the Segments tab, a rehydrated segment shows its limit under its state, such as "until Dec 16, 09:12" (UTC, with the year when it isn't this year), "kept until removed", or "expired, evicting soon" when the limit has passed and the evictor hasn't removed it yet.

### From the API

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X POST http://localhost:8080/api/rehydrate \
  -H 'Content-Type: application/json' \
  -d '{
    "time_range": { "from": "2026-04-12T00:00:00Z", "to": "2026-04-13T00:00:00Z" },
    "ttl_days": 7,
    "persistent": false
  }'
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

Response (`202 Accepted`):

```json
{
  "job_id": "reh-3a02",
  "segments": ["202604120000", "202604120100", "202604120200"],
  "segment_count": 24,
  "total_bytes": 4423800000,
  "estimated_seconds": 90,
  "status_url": "/api/jobs/reh-3a02"
}
```

Poll the status URL for progress:

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" http://localhost:8080/api/jobs/reh-3a02
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

```json
{
  "job_id": "reh-3a02",
  "type": "rehydrate",
  "state": "running",
  "progress": { "completed": 14, "total": 24, "bytes_done": 2580000000, "bytes_total": 4423800000 }
}
```

### Time limits and persistence

Each rehydrated segment has its own time limit. When you rehydrate, you choose it: a number of days from 1 to 365, or until removed. The dialog offers 1, 7 and 30 days and **Until removed**; the API takes `ttl_days` (1 to 365) or `persistent: true`. Without a choice, the default is `rehydration.ttl_days` (7 days unless you change it; see [Configuration](configuration.md)). When the limit passes, the evictor removes the local copy. One that a search or export is reading then is left for the evictor's next pass. The original archive is untouched.

Rehydrating a segment that is already rehydrated never shortens its limit: a longer choice lengthens it, a shorter one leaves it as it is, and a segment kept until removed stays that way.

Segments kept until removed still count toward `retention.max_size`, so do not pin so many that retention starts deleting your fresh sealed segments to make room.

### Extending or pinning a rehydrated segment

On the Segments tab, a rehydrated segment with a time limit has an **Extend** button. It opens the dialog with **Add** choices of 1, 7 and 30 days, each showing the date it would end, and **Until removed**. Extending adds the days to the current limit, so a segment kept until Dec 16 and extended by 7 days is kept until Dec 23. If the limit has already passed and the evictor hasn't removed the segment yet, the days count from now. A limit can't end more than 365 days from now, so a choice that would go past that is disabled. A segment kept until removed has no **Extend** button.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/rehydrate-extend-dark.webp">
  <img alt="The Extend dialog for a rehydrated segment on the Segments tab, showing the current limit and Add choices of 1, 7 and 30 days with their new end dates, next to a segment kept until removed" src="images/rehydrate-extend-light.webp">
</picture>

From the API, `PATCH /api/rehydrated/:id` takes one of three bodies:

```bash
# add 7 days to the current limit
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X PATCH http://localhost:8080/api/rehydrated/202604120100 \
  -H 'Content-Type: application/json' -d '{"extend_days": 7}'

# keep it until removed
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X PATCH http://localhost:8080/api/rehydrated/202604120100 \
  -H 'Content-Type: application/json' -d '{"persistent": true}'

# give it a limit of 3 days from now (also for a segment kept until removed)
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X PATCH http://localhost:8080/api/rehydrated/202604120100 \
  -H 'Content-Type: application/json' -d '{"persistent": false, "ttl_days": 3}'
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)). See [`PATCH /api/rehydrated/:id`](api-reference.md#patch-apirehydratedid) for the response and errors.

Retention's `max_age` does not apply to rehydrated or imported segments, so data older than `max_age` stays searchable until its time limit ends. Only `max_size` pressure can remove it sooner: retention deletes the local segments with the oldest windows first, rehydrated ones included, and a rehydrated segment it removes goes back to `archived` (or to `lost` for an import with no archive copy). See [Retention](retention.md).

To evict a rehydrated segment immediately:

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X DELETE http://localhost:8080/api/rehydrated/202604120100
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

This deletes the local Parquet copy. The archive is untouched and you can rehydrate again later. The Segments tab's **Evict** button does the same. While a rehydrate job is working on the segment, or a search or export is reading it, evicting it answers `409 segment_busy`; try again when the job or the read is done.

### When the backend cannot retrieve

The S3 backend always supports retrieve. The script backend may or may not - it depends on whether the script implements the `retrieve` mode (see [Archival](archival.md#script-backend)). If your script reported `retrieve: ✗` during capability probing, `POST /api/rehydrate` returns `501 rehydrate_unsupported`:

```json
{ "error": { "code": "rehydrate_unsupported", "message": "archive backend does not support retrieve" } }
```

In that case, retrieve the Parquet manually using whatever tooling your script wraps, then sideload it via import.

### When the disk is nearly full

A rehydrate is refused with `429 disk_full` when free disk space is at the [reserve](configuration.md#free-disk-space), or when the segments' size would take it below the reserve plus what the next seal needs, so a rehydrate never takes the room the end of the hour's seal will need. The open hour's seal is projected from what it holds and ingest's observed write rate for the rest of the hour (see [Free disk space](configuration.md#free-disk-space)), so an idle instance needs little more than the reserve free. The message says what was missing, for example `not enough free disk for this rehydrate: it needs 4.4GiB, and 2GiB must stay free for the reserve plus 5.3GiB for the open window's seal (projected from ingest's observed rate for the 50 minutes left), but 9.1GiB is free, short by 2.6GiB; rehydrate refused`, or at the reserve `disk is nearly full: 1.2GiB free, below the 2GiB reserve; rehydrate refused`. On the Segments tab the refusal shows on the segment's row. The space is held for the job until it ends, so two rehydrates started back to back don't both count the same free space.

A running rehydrate stops if free space reaches the reserve: the job fails with `disk_full`, and what it had downloaded of the segment it was on is removed. Segments it had already finished stay rehydrated. Free space and start it again.

## Import (sideload)

Importing lets you put any Parquet file into Logpond as a rehydrated segment, no archive backend required. Two transport paths exist: the HTTP endpoint, and a watched directory.

### Via the HTTP endpoint

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X POST http://localhost:8080/api/import \
  -F 'parquet=@segment-202604120100.parquet' \
  -F 'manifest=@manifest-202604120100.json'
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

The multipart request takes a `parquet` part and a `manifest` part. The manifest must be the JSON shape Logpond produces during sealing (see [Archival](archival.md#what-gets-archived)). Logpond validates the manifest's schema version, checks that the Parquet's SHA-256 matches the manifest's `parquet_sha256`, and verifies the file actually starts with the Parquet magic header (`PAR1`).

The imported segment takes the manifest's `window_start` and `window_end` as its window, the time range shown on the Segments tab and used to order segments under `max_size`. A manifest without them, such as one written before they were added, takes the window its segment ID names at the configured `segment_window`; one whose ID names no window takes its `time_start` and `time_end`. This applies to the HTTP endpoint, the Admin view's import form and the watched directory alike.

Use the `persistent` query parameter to pin the segment indefinitely:

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X POST 'http://localhost:8080/api/import?persistent=true' \
  -F parquet=@segment.parquet -F manifest=@manifest.json
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

Response (`201 Created`):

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

If the segment ID overlaps an existing segment's time window, the response includes the overlapping segment IDs in `overlaps`. Logpond accepts the overlap - rejecting would block legitimate "merge logs from two environments" use cases - and the UI flags it with a yellow indicator so you know.

Body size cap on `/api/import` is 5 GB. An upload whose `Content-Length` is larger is refused with `413 payload_too_large` before anything is read.

An import is checked against free disk space the same way as a rehydrate, from the upload's `Content-Length`, before anything is written: it is refused with `429 disk_full` when it would not fit. An upload over 32MB is buffered in the system temp folder before it is copied into `rehydrated/`, so when that folder is on the data disk the upload counts twice, and the message says so (`it needs 8GiB (twice the 4GiB upload, which is buffered on the data disk before it is copied)`). When the temp folder is on another filesystem, the upload must also fit there (`not enough free disk in the system temp folder for this import`). An import that is being read when free space reaches the reserve stops writing, leaves nothing behind and answers `429 disk_full`.

A refused upload that declares its `Content-Length`, as browsers always do, is still read to its end and discarded, without writing any of it, so that a client that sends its whole body before it reads the answer, as browsers do, gets the refusal rather than a dropped connection. The rest of the upload must arrive within 5 minutes plus 4 seconds per remaining MiB, or the connection is closed. A client that sends `Expect: 100-continue`, as curl does for large files, gets the refusal before it sends the body.

On the Admin view, the import form shows the same messages as its error: `not enough free disk for this import: …` when the upload does not fit, `disk is nearly full: …` at the reserve or when the disk reached it while the upload was read. The form asks Logpond with the files' sizes before it uploads them, so an import that would be refused, for disk space or for being over 5GB, is answered at once rather than after the upload; if the disk fills between that check and the upload, the upload is refused as above.

### Via the watched directory

For large or repeated imports, dropping files into `<data_dir>/import/` is friendlier than a multipart upload. Every 30 seconds Logpond scans the directory for **complete triplets** of files:

```
import/segment-202604120100.parquet
import/segment-202604120100.manifest.json
import/segment-202604120100.ready
```

The `.ready` marker tells Logpond the other two files have finished transferring. Write the parquet and manifest first (use a temp filename, then rename in place), and only when both are on disk write the empty `.ready` file. This avoids partially-written imports being picked up mid-transfer.

On successful import:

```
imported/202604120100/segment-202604120100.parquet
imported/202604120100/manifest.json
imported/202604120100/ready
```

The triplet is moved into `imported/<id>/` so the watcher does not pick it up again.

On failure:

```
failed/202604120100/segment-202604120100.parquet
failed/202604120100/manifest.json
failed/202604120100/error.txt
```

`error.txt` contains the rejection reason - typically a SHA-256 mismatch between the manifest's `parquet_sha256` and the actual file. Recompute the hash locally and verify:

```bash
sha256sum segment-202604120100.parquet
```

The watched path is more forgiving than the HTTP endpoint: it does not enforce the multipart upload limits, so locally-produced Parquet from any tool is accepted as long as it parses, the schema matches, and the SHA-256 is right.

### A worked migration

You have NDJSON files from a previous log system and want them in Logpond. The straightforward path is to push them through the ingest endpoint in batches:

```bash
split -l 50 old-logs.ndjson chunk-
for f in chunk-*; do
  curl -X POST http://localhost:8080/ingest/default \
    -H 'Content-Type: application/x-ndjson' \
    --data-binary @"$f"
done
```

50 lines per request keeps the ingest path's p99 latency healthy. The events flow into the active segment as if they had just been generated.

For larger migrations - or when you need to preserve the original event timestamps without re-sealing - convert the NDJSON to Parquet with the right schema and drop it into the watched `import/` directory. The row schema is fixed: `timestamp` (microsecond UTC), `service`, `level`, `message`, `host`, `source` (all `VARCHAR`), `attributes` (JSON-encoded `VARCHAR`), and `raw` (`VARCHAR`). Logpond writes `timestamp` with `isAdjustedToUTC=true` and `attributes` with the Parquet `JSON` logical type; an imported file with a plain timestamp or a plain string `attributes` column also works, and its timestamps are read as UTC. The full spec is in [the storage-layout section of the PRD](internals/PRD.md#72-storage-layout) if you need to verify column types and Parquet metadata.
