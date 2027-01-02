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

Segments kept until removed still count toward `retention.max_size`, and it deletes them, like all rehydrated and imported segments, before the segments this server collected. Leave room for them under the cap.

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

Retention's `max_age` does not apply to rehydrated or imported segments, so data older than `max_age` stays searchable until its time limit ends. Only `max_size` pressure can remove it sooner: retention deletes rehydrated and imported segments before the ones this server collected, the oldest windows first, and a rehydrated segment it removes goes back to `archived`. An import with no archive copy becomes `lost`, and its data is gone. See [What `max_size` deletes first](retention.md#what-max_size-deletes-first).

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

The multipart request takes a `parquet` part and a `manifest` part. The manifest must be the JSON shape Logpond produces during sealing (see [Archival](archival.md#what-gets-archived)). Manifest versions `1` and `2` are accepted; any other `manifest_version` or `schema_version` is refused with `manifest_invalid`, and so is a manifest that names a bodies file. Logpond validates the manifest's schema version, refuses a `schema_version` that does not match the Parquet's columns, refuses a Parquet whose [required columns](#columns) are missing or have the wrong type, checks that the Parquet's SHA-256 matches the manifest's `parquet_sha256`, and verifies the file actually starts with the Parquet magic header (`PAR1`).

The imported segment takes the manifest's `window_start` and `window_end` as its window, the time range shown on the Segments tab and used to order segments under `max_size`. A manifest without them, such as one written before they were added, takes the window its segment ID names at the configured `segment_window`; one whose ID names no window takes its `time_start` and `time_end`. This applies to the HTTP endpoint, the Admin view's import form and the watched directory alike.

An import whose window ends more than 24 hours after the server's clock is refused, by all three, with a message that gives the window and the server's time. The 24 hours allow for clocks that are slightly off. Correct `window_start` and `window_end` in the manifest, or add them when it has none, or fix the clock that is wrong. Only the window counts: a segment that holds an event dated far ahead is accepted when its window is not in the future.

`time_start`, `time_end`, `window_start` and `window_end` must also be within the years 0 to 9999 once they are converted to UTC. An import with a time outside them is refused with a message that names the field.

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
rehydrated/segment-202604120100.parquet
rehydrated/segment-202604120100.manifest.json
import/imported/202604120100/segment-202604120100.ready
```

The Parquet and the manifest you dropped are deleted from `import/`, and the marker moves to `imported/<id>/`, which confirms the import.

Logpond copies each file into a private folder in `rehydrated/`, checks the copy and registers that copy, so a process that still has the original open cannot change the segment afterwards. Until the import finishes, a watched Parquet therefore takes its size twice on disk, and importing it takes one read and one write of the file. The copy keeps the original's permissions, less any beyond `0644`: a file dropped as `0600` is stored as `0600`, owned by the account Logpond runs as. The copy is checked against [free disk space](configuration.md#free-disk-space) like an upload: when it does not fit, the triplet stays in `import/`, the log says so, and Logpond tries again on the next scan. `import/` itself may be on another filesystem, or a link to one.

All three files must be regular files. A symbolic link, a named pipe or a folder in place of one of them is refused, so copy the file itself into `import/`. A hard link works, but only where whoever can write to `import/` cannot make one to a file they may not read: Linux ensures that with `fs.protected_hardlinks=1`, the default on most distributions (`sysctl fs.protected_hardlinks`). With `0`, someone who can write to `import/` could have Logpond read such a file for them.

`imported/` and `failed/` must be writable folders inside `import/`, on the same filesystem as it. When one of them is a link that leads out of `import/`, a mount or a file, nothing is imported until it is fixed: the triplets wait in `import/`, and every scan logs which folder it is. Replace it with a folder, or remove it and let Logpond create it. A triplet that cannot be moved out of `import/` for another reason is logged once and left alone until its files change or Logpond restarts.

If Logpond stops after it has stored a segment but before it has moved the marker, the next start recognizes the triplet by its hash and finishes the import. For the same reason, dropping a triplet again while its segment is still there counts as imported. Logpond reads both the dropped Parquet and the stored one in full to be sure, only in this case, and moves the triplet to `failed/` when the segment or its stored file is no longer the same. While it reads the stored file, a second or two per GB on an SSD, evicting that segment answers `409` and a rehydrate of it waits; searches go on.

A triplet whose segment is busy, for example because it is being rehydrated, stays in `import/` and is tried again on the next scan, while the other triplets are imported. So does one whose result the catalog could not confirm. One whose Parquet could not be checked for a passing reason, such as too many open files, is tried again after a minute, and then after twice as long each time, up to an hour, or at once when its files change. When Logpond itself ends twice during the check of a Parquet, the triplet moves to `failed/` at the next start.

On failure:

```
import/failed/segment-202604120100/segment-202604120100.parquet
import/failed/segment-202604120100/segment-202604120100.manifest.json
import/failed/segment-202604120100/segment-202604120100.ready
import/failed/segment-202604120100/error.txt
```

The folder is named after the files. When `failed/` already has something by that name, such as an earlier attempt, the new one goes next to it with the time in UTC added, `import/failed/segment-202604120100-20260512T143000Z/`, so every attempt keeps its own files and reason. Logpond never deletes these folders.

`error.txt` contains the rejection reason - typically a SHA-256 mismatch between the manifest's `parquet_sha256` and the actual file. It does not give the file's hash, which is in Logpond's log (`parquet sha mismatch`). Recompute it and compare:

```bash
sha256sum segment-202604120100.parquet
```

The watched path is more forgiving than the HTTP endpoint: it does not enforce the multipart upload limits, so locally-produced Parquet from any tool is accepted as long as it parses, the schema matches, and the SHA-256 is right.

### Columns

An import refuses a Parquet that searches could not read as it is, and names each column at fault, for example `the Parquet cannot be searched: column "host" is DOUBLE and must be a string`, with the type as DuckDB names it. The columns it needs are:

| Column | Type |
| --- | --- |
| `timestamp` | A timestamp of any unit, with or without a time zone (without one it is read as UTC), or a date |
| `service`, `level`, `message`, `host`, `source`, `raw` | A string, including dictionary, categorical and `ENUM` columns |
| `attributes` | A string of JSON, or the Parquet `JSON` type |

The order of the columns, the case of their names, further columns, the compression and the Parquet version do not matter. A string column that is always null may have no type at all, as pyarrow writes it. A segment of [schema version](reading-segments.md#schema-versions) 2 has `rest`, a string, and `message_at` and `line_bytes`, integers, in place of `raw`.

An import also refuses a Parquet that:

- has a damaged footer, or one with more than one schema
- has fewer values in one of the columns above than its footer says, or pages of data that cannot be found: `its column "message" has fewer values than its footer says`, or `the pages of its column "message" are damaged`. The check reads where each page starts and how many values it has, not what is in it, and takes about 1.5ms per 1,000 pages. It stops after 10 seconds, 1,048,576 pages or 64MiB of page headers and accepts the rest unchecked
- has a column named `file_row_number`, in any case, which searches use themselves
- has a footer with a size, a row count or an offset that cannot be right: a negative one, compressed data that is larger than the file or lies outside it, or more than 1TiB or 2^40 rows in one row group
- has more than 10,000 columns, nested ones included, or columns nested more than 100 deep
- has a column of the `GEOMETRY` or `GEOGRAPHY` type, also one that Logpond would not read. Write it as text or binary instead
- has a footer that takes more than about 120MiB of memory to read, which is about 9,000 row groups with the columns above, and fewer with more columns or longer texts in them: write it with larger row groups. The message gives the estimate and the limit

Two causes are common. pandas writes a string column whose every value is `NaN` as numbers: use `None`, or convert it with `astype("string")`. A column written as binary needs a cast to a string.

Versions up to v0.1.4 did not check this, and what they imported stays:

- A segment without one of the text columns or `attributes`, or with one of another type, is still read. A missing column is empty in every event, as if the file held `NULL` there, a number or binary column is read as text, and a list, a struct or a map as JSON. Filters, sorts and facets on the column work, and there is no warning. An import of the same file is refused, so that whoever makes it can put it right.
- A segment that cannot be read is skipped: `timestamp` is missing or is no timestamp, a column is named `file_row_number`, `message_at` or `line_bytes` of schema version 2 is missing or no integer, or the footer is damaged or over a limit above (256MiB of memory rather than 120MiB, for segments that are already stored). [Damaged data](#damaged-data) has the same effect. The search page and the API's `segment_unavailable` warning name it with the reason, and an alert whose time range covers it keeps its state. Before, most searches that read such a segment failed; one with a column named `file_row_number` still answered counts and histograms, which it no longer does. [Repair it](#repairing-a-segment-searches-skip) to get its events back.

### Damaged data

An import does not read every value, so it can accept a file whose footer is fine and whose data is not, and any file can be damaged on the disk later. Logpond finds out when a search reads that data, which can be long after a search that did not need it worked. This is the same for a segment that Logpond sealed itself.

A search, count, histogram, facet list or export then skips the segment, returns the other segments' events and names it with one of these reasons, in the same warning as above:

| Reason | What it means |
| --- | --- |
| `some of its data is damaged or missing` | A page does not decompress or decode, or the file ends before its data does |
| `a text column holds bytes that are not UTF-8` | Another tool wrote text in another encoding |
| `its attributes hold text that is not JSON` | A column of the Parquet `JSON` type holds something else |
| `its footer is damaged` | See [Columns](#columns) |

Logpond reads the file a second time before it decides that, and only does so for errors that say that the data is at fault. A search that runs out of time or memory, a full disk or a file that is being removed is still an error, and nothing is held against the segment. So is an error Logpond does not recognize, except about the footer of a rehydrated or imported segment, which is skipped then too. Once a segment is skipped, nothing reads its file for an hour, or until the file changes or Logpond restarts. After the hour the next search tries it again. The Admin view's **Segments** tab lists the segments found so far with the path of their file, and the log has `a segment's file cannot be read; searches skip it`.

What to do depends on where a good copy can be, and the warning says which applies:

- **An imported segment**: copy its Parquet out of `rehydrated/` and import a corrected file, as under [Repairing a segment searches skip](#repairing-a-segment-searches-skip).
- **A segment rehydrated from the archive**: the copy in the archive may be good. Evict the segment and rehydrate it.
- **A segment that Logpond sealed and has archived**: fetch its Parquet from the archive and put it in place of the file.
- **A segment that Logpond sealed and has not archived**: there is no other copy. Put one from a backup in place of the file.

A file put in place is read by the next search, with no restart, also when the copy kept its old modification time.

Where `attributes` is a plain string, a value that is not JSON does not cost the segment: that event is shown, counted and exported without its attributes, and matches a filter that excludes an attribute's value. The log says `a segment has attributes that are not JSON; searches read them as none`.

A file whose footer says that every line is stored whole is read that way by a filter on `raw`, which then needs no memory for the messages. If the footer says so with values of `message_at` below 0, and a row of it has its message stored apart all the same, the search that meets it reads the file again with the messages, and later searches do so from the start. The log says `a segment's footer says it holds whole lines only, and a row of it is split; filters on raw read its messages from now on`.

A footer that wrongly says that every value of a column is `NULL` is not noticed. DuckDB then does not read the column, so its values are missing from events, and filters leave out the rows that hold one, without a warning. For `message_at` that means that lines come without their message, and a filter on `raw` does not find what is in it. Logpond does not write such a footer, so check the tool that wrote the file.

Not every damage can be found. A changed byte can still decode to a value, just another one, and some damaged pages end Logpond itself, because DuckDB, which reads the Parquet, crashes on them (#444). If Logpond stops each time you search a certain time range, move that range's Parquet away and compare it with its manifest's `parquet_sha256`.

### Repairing a segment searches skip

The Parquet in `rehydrated/` may be the only copy: evicting an import that has no archive copy deletes it, and the watched directory removes what it imported. So evict the segment last. Here the segment is `old-import`, its `timestamp` is text such as `2026-04-12T01:10:00Z`, and its corrected copy gets the ID `old-import-fixed`.

1. Copy the Parquet and its manifest out of `rehydrated/`:

   ```bash
   cp /data/rehydrated/segment-old-import.* .
   ```

2. Write a corrected Parquet, here with the [DuckDB command line](https://duckdb.org/docs/stable/clients/cli/overview):

   ```bash
   duckdb -c "SET TimeZone = 'UTC'; COPY (
     SELECT * REPLACE (timestamp::TIMESTAMPTZ AS timestamp)
     FROM 'segment-old-import.parquet'
   ) TO 'fixed.parquet' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 8192)"
   ```

   `ROW_GROUP_SIZE` is in events. DuckDB's default is so large that searches would skip the segment as [too large to read](troubleshooting.md#search-warns-that-a-segment-is-too-large-to-read). Go lower for large events: 4096 at about 1KB each, 2048 from 2KB.

   `SET TimeZone` makes a time without a zone UTC, rather than the time zone of the machine. What to select depends on the reason in the warning:

   | Reason | Select |
   | --- | --- |
   | `timestamp` is text | `* REPLACE (timestamp::TIMESTAMPTZ AS timestamp)` |
   | `timestamp` is a number of seconds | `* REPLACE (to_timestamp(timestamp) AS timestamp)` |
   | `timestamp` is a number of milliseconds | `* REPLACE (to_timestamp(timestamp / 1000) AS timestamp)` |
   | Another column of another type | `* REPLACE (host::VARCHAR AS host)` |
   | A binary column that holds text | `* REPLACE (decode(host) AS host)` |
   | A struct, a list or a map | `* REPLACE (to_json(host)::VARCHAR AS host)` |
   | A missing column other than `timestamp` | `*, NULL::VARCHAR AS host` |
   | A column named `file_row_number` | `* EXCLUDE (file_row_number)` |

   A Parquet whose footer takes too much memory needs larger row groups or fewer columns: select `*`, and take a larger `ROW_GROUP_SIZE` than the file has, up to the sizes above.

   A Parquet with a damaged footer has nothing to cast. Write it again from where its events came from, or fetch another copy of it.

3. Write a manifest with the new ID, hash and size:

   ```bash
   jq --arg sha "$(sha256sum fixed.parquet | cut -d ' ' -f 1)" --argjson size "$(wc -c < fixed.parquet)" \
     '.segment_id = "old-import-fixed" | .parquet_filename = "segment-old-import-fixed.parquet"
      | .parquet_sha256 = $sha | .size_bytes = $size | .size_compressed = $size' \
     segment-old-import.manifest.json > fixed.manifest.json
   ```

4. Import it:

   ```bash
   curl -X POST http://localhost:8080/api/import \
     -F 'parquet=@fixed.parquet' \
     -F 'manifest=@fixed.manifest.json'
   ```

5. Search its time range and check that the events are there. Then evict the old segment, with **Evict** on the Admin view's Segments tab or:

   ```bash
   curl -X DELETE http://localhost:8080/api/rehydrated/old-import
   ```

With sign-in on, add `-H "Authorization: Bearer $LOGPOND_TOKEN"` to the `curl` commands. An import gets a time limit unless you [pin it](#extending-or-pinning-a-rehydrated-segment), so keep `fixed.parquet` or pin the segment.

### Existing segments and files

An import never replaces a segment or a file. When the segment ID is in the catalog, in any state, the import is refused as already existing (`409 segment_conflict` from the endpoint). Of several imports of one ID at the same time, through any mix of the endpoint, the Admin view and the watched directory, one is stored and the others are refused this way. Imports of other IDs do not wait for them.

On a disk that ignores the case of file names, as macOS does by default, `Prod-1` and `prod-1` would share a file, so the second is refused; on other disks they are two segments.

A process that stopped in the middle of an import can leave a file in `rehydrated/` that belongs to no segment. Importing the same Parquet again takes its place. A file with any other content is left alone and the import is refused, with a message that names it (`segment-prod-1.parquet already exists in rehydrated/ and holds something else than this import, though it belongs to no segment`): move the file out of `rehydrated/`, then import again.

### Segment IDs

The manifest's `segment_id` names the segment's files, so an import accepts only 1 to 128 letters, digits, `-`, `_` and `.`, starting with a letter or a digit. Every ID Logpond writes fits, such as `202604120100` and `202604120100-late-1`, and so does one you make up, such as `staging-2026-04-12`. Anything else is refused before the segment is stored: `400 manifest_invalid` from the endpoint, an error in the Admin view's import form, and `import/failed/` in the watched directory.

An ID imported by an older version that breaks this rule keeps working, unless it holds a `/` and so names another folder. Such a segment can still be searched, but Logpond does not archive or rehydrate it, and removing or evicting it updates the catalog and leaves its file on disk with a warning in the log (`not deleting a segment's local file`) that gives the path. Check that file and delete it yourself. Its **Evict** button in the Admin view works as usual; in the API, percent-encode the ID (`DELETE /api/rehydrated/x%2Fy`).

### Sizes and limits

Logpond records the size of the Parquet it received, not the manifest's `size_bytes` and `size_compressed`, because [`max_size`](retention.md) adds up the recorded sizes. A manifest whose sizes differ, for example one that gives the uncompressed size, is still imported, and the difference is logged (`the manifest's sizes are not its Parquet file's`). A negative `row_count`, `size_bytes` or `size_compressed` is refused, and so is a manifest over 1MiB, which is room for more than 14,000 source names.

### Checking for earlier imports

Versions up to v0.1.4 did not check segment IDs, followed symbolic links in `import/`, and registered the dropped file itself. If people you don't fully trust could import, or write to `import/`, look for what that may have left. Run these on the host, in the folder mounted at `/data` (the image has no `curl`, `jq` or `sqlite3`):

1. List the imported segments. `GET /api/segments` gives every segment's `id`, `state`, `size_bytes` and `local_path`, at most 1,000 at a time. Repeat the command with `offset=1000`, `offset=2000` and so on until you have passed the `total` in the answer.

   ```bash
   curl -s 'http://localhost:8080/api/segments?limit=1000&offset=0' \
     | jq -ac '.total, (.segments[] | select(.id | test("^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$") | not) | [.id, .state, .local_path])'
   ```

   The first line is the total. The `-a` and `-c` options keep the names quoted and escaped, since one can hold characters that control your terminal.

   Look at every state, `lost` included: a segment that was evicted has no `local_path` any more, but its ID still says which file it was, `rehydrated/segment-<id>.parquet`. That import wrote or replaced this file, and an older version deleted it on the eviction. With sign-in on, add `-H "Authorization: Bearer $LOGPOND_TOKEN"`.

2. Look for links and for files that belong to another account in `rehydrated/`:

   ```bash
   find rehydrated -type l
   find rehydrated -type f -printf '%u %p\n'
   ```

   Searches still follow such a link, and the owner of a file that isn't Logpond's account (`root` in the image) can still change it. [Replace the segment](#replacing-a-segment-you-dont-trust).

3. Compare the sealed files with the hashes in the catalog, since an import could replace one:

   ```bash
   sqlite3 -readonly catalog.db "SELECT parquet_sha256 || '  ' || replace(local_path, '/data/', '') FROM segments WHERE local_path != '' AND parquet_sha256 != '';" | sha256sum --check --quiet | cat -v
   ```

   A file reported as `FAILED` is not the one that was sealed or imported. Restore it from the [archive](archival.md) or a backup.

Segments imported through the watched directory by an older version were registered without a copy, so whoever dropped them could change them afterwards. [Replace](#replacing-a-segment-you-dont-trust) the ones you don't trust.

The Admin view, `GET /api/segments` and the metrics show the sizes the catalog has, so a segment an older version imported with a false size in its manifest still shows that size there, and in their totals. `max_size` uses the size on disk instead. The shown size goes away when you replace the segment.

A segment an older version imported with a window in the future is kept, stays searchable, and leaves at its time limit. `max_size` deletes it before any collected segment, but after the other imported and rehydrated ones, whose windows are older. If its dates are wrong, copy its Parquet out of `rehydrated/`, evict it and import it again with a corrected manifest and a new ID.

### Replacing a segment you don't trust

You need the Parquet and its manifest from a source you trust, not the copy in `rehydrated/`. An evicted segment with no archive copy stays in the catalog as `lost` and keeps its ID, so the same ID is refused with `409 segment_conflict`: give the replacement a new one. Here the old ID is `202604120100` and the new one `202604120100-replaced`.

1. Write a manifest with the new ID. Everything else in it stays as it is:

   ```bash
   jq '.segment_id = "202604120100-replaced"' segment-202604120100.manifest.json > replaced.manifest.json
   ```

2. Evict the old segment, with **Evict** on the Admin view's Segments tab or:

   ```bash
   curl -X DELETE http://localhost:8080/api/rehydrated/202604120100
   ```

   If this leaves it `archived` rather than `lost`, it has an archive copy: when you trust that one, [rehydrate](#rehydration) it and stop here.

3. Import the Parquet with the new manifest, through the endpoint:

   ```bash
   curl -X POST http://localhost:8080/api/import \
     -F 'parquet=@segment-202604120100.parquet' \
     -F 'manifest=@replaced.manifest.json'
   ```

   Don't use the watched directory for this while people you don't trust can write to `import/`: they could swap the files before Logpond reads them, or leave a link there that makes your copy overwrite another file.

With sign-in on, add `-H "Authorization: Bearer $LOGPOND_TOKEN"` to the `curl` commands.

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
