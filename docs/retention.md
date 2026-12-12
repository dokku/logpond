# Retention

Without retention, Logpond keeps every event you ingest forever, and your disk eventually fills. Retention is the policy that decides which sealed segments get archived (if you have an archive backend configured) and which then get deleted from local disk.

You set retention by **age**, by **total local size**, or both. At least one is required for retention to do anything.

Running retention by hand is an admin action when [sign-in](authentication.md) is on. Manual runs are recorded in the audit log under the admin's name, and scheduled runs that archive or delete under `system`.

The admin view's **Overview** tab (`/admin`) shows the active policy and lets you dry-run or run retention on demand, and its **Segments** tab (`/admin/segments`) lists every segment with its state, time range, row count and size:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/admin-dark.webp">
  <img alt="The Admin Overview tab with the storage summary, a retention policy of max age 7d and max size 5GB with Dry run and Run now buttons, and the archive backend" src="images/admin-light.webp">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="images/admin-segments-dark.webp">
  <img alt="The Admin Segments tab listing the active segment and sealed segments with their state, time range, row count and size, and an Archive button on each" src="images/admin-segments-light.webp">
</picture>

## The two policy axes

```yaml
retention:
  max_age: 30d
  max_size: 20GB
  archive_before_delete: true
  evaluation_interval: 5m
```

- **`max_age`** deletes sealed and archived segments older than the given duration. Common units: `s`, `m`, `h`, `d`. So `30d` keeps a rolling 30 days of logs. Rehydrated and imported segments are exempt (see [Rehydrated segments](#rehydrated-segments)).
- **`max_size`** deletes the oldest segments until total local sealed-plus-rehydrated size is under the cap. Supports `KB`, `MB`, `GB`. So `20GB` keeps a rolling 20 GB of logs.
- If both are set, whichever is hit first triggers. Most operators set `max_age` for predictability and `max_size` as a safety net on smaller disks.
- **`archive_before_delete`** is `true` by default. When an archive backend is configured (`archive.backend: s3` or `archive.backend: script`), each segment is archived first and only deleted after the archive succeeds. With `archive.backend: none`, the flag has no effect - there is nowhere to archive to, so retention just deletes.
- **`evaluation_interval`** controls how often retention runs. Default `5m`. Lower for fast feedback when testing; you do not normally need to touch this.

## How a segment's age is measured

A segment's age is measured from the end of its **window**, the time range its ID names (for example `202605121400` covers 14:00 to 15:00 with the default one-hour `segment_window`), not from the times of the events it holds. `max_age` deletes a segment once its window ended longer ago than `max_age`, and `max_size` deletes the segment with the oldest window first.

A segment can hold events from outside its window: late events (an event dated before a window that has already sealed, or one dated ahead of the server's clock) are stored in the segment that is open when they arrive. They age with that segment. An event dated a year ahead does not keep its segment on disk for a year, and an old late event can stay on disk past `max_age` until the segment it was stored in ages out. Search still finds every event by its own time.

The Admin view's Segments tab shows each segment's window in its time range column, and the retention run's actions report it as `window_end`.

`max_size` counts **sealed plus rehydrated local segments**. The active segment (the one currently being written) and segments that have been archived-only (with no local Parquet remaining) are not counted - active is volatile and capped by the segment window, archived-only is already off-disk.

## Rehydrated segments

Rehydrated and imported segments are not subject to `max_age`. You usually rehydrate data precisely because it is older than `max_age`, so applying the age rule would delete it again on the next evaluation. Instead, a rehydrated segment stays on local disk until its own time limit ends, or until you remove it if it is kept until removed. You choose the limit when you rehydrate (the default is `rehydration.ttl_days`, 7 days), and you can extend it later. See [Rehydration and import](rehydration-and-import.md#time-limits-and-persistence).

Rehydrated segments still count toward `max_size`, and `max_size` can still delete them. When the total is over the cap, retention deletes the local segments with the oldest windows first, so rehydrated data from far back is usually the first to go. A rehydrated segment deleted this way returns to `archived` (the archive copy is untouched and you can rehydrate it again), or to `lost` if it was imported and has no archive copy.

## A worked example

A modest setup that keeps recent logs hot and pushes everything older than a month to S3:

```yaml
retention:
  max_age: 30d
  max_size: 50GB
archive:
  backend: s3
  s3:
    bucket: my-logs-archive
    region: us-east-1
    access_key_id: ...
    secret_access_key: ...
```

What happens, second by second:

1. Vector ships events into Logpond every second. They land in the active segment.
2. Once an hour, the active segment closes and a new one opens. The just-closed segment seals - that is, gets written out as a sealed Parquet file with zstd compression.
3. Every 5 minutes, retention evaluates. If any sealed segment is older than 30 days, it is uploaded to S3 (because `archive.backend: s3`) and then deleted from local disk.
4. If at any point the local disk usage exceeds 50 GB, retention starts deleting the oldest segments to bring it back down, archiving them first since `archive_before_delete: true`.

## Protected segments

Two classes of segments are never deleted by retention, regardless of policy:

- **Active segments.** The one currently accepting writes.
- **Segments sealed within the last hour.** Even if `max_age` is `5m` and a segment just sealed, retention leaves it alone for an hour. This bounds the worst-case "I just sealed and now I'm deleting it" race and gives a window for any in-flight queries against the segment to complete.

These protections cannot be turned off. If you find yourself wanting to delete a freshly sealed segment, evict it manually from the admin UI instead.

## Running retention manually

Retention runs on its `evaluation_interval` automatically. You can also kick it off manually, which is the right move when you have just changed the policy and want to see what it would do:

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X POST http://localhost:8080/api/admin/retention/run \
  -H 'Content-Type: application/json' \
  -d '{"dry_run": true}'
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

`dry_run: true` evaluates the policy and reports the actions it would take without taking them:

```json
{
  "evaluated": 482,
  "actions": [
    { "segment_id": "202604120100", "action": "archive_then_delete", "reason": "age > 30d", "window_end": "2026-04-12T02:00:00Z" },
    { "segment_id": "202604120200", "action": "archive_then_delete", "reason": "age > 30d", "window_end": "2026-04-12T03:00:00Z" }
  ]
}
```

The same call with `dry_run: false` (the default) takes the actions. You see the same response shape; the actions are executed instead of just planned, each with `executed: true`, or with an `error` if it failed.

A segment that a rehydrate job is working on at that moment is left for the next run: its action has `executed: false` and `"skipped": "segment is being rehydrated"`, and the Overview tab shows it as "skipped: being rehydrated". A segment whose state or local file changed between the run's planning and its turn, for example one a rehydrate finished on in between, is left the same way with `"skipped": "segment changed since planning"` ("skipped: changed since planning" on the Overview tab), and the next run plans it afresh. A segment a query is reading, such as an export that is downloading it, is left the same way with `"skipped": "segment is being read by a query"` ("skipped: being read" on the Overview tab): its file stays until a later run finds it free. For `archive_then_delete` the archive is still made, and only the local copy is kept until then. Under `max_size` the run does not delete other segments in its place, so the data stays over the cap until a later run. The run's audit entry counts it twice, under its action (such as `delete`) and under `skipped`.

The Retention policy section on the Admin view's Overview tab has a "Run now" button (real) and a "Dry run" button (predictive) that hit the same endpoint.

Only one retention run happens at a time. A manual run that starts while a scheduled one is still going waits for it to finish.

## When a seal is short of disk

Before Logpond seals a closed segment it checks that the seal fits in free disk space beside the [reserve](configuration.md#free-disk-space). When it does not, it runs one retention pass at once, recorded in the audit log like a scheduled one, and checks again. If the seal still does not fit, it waits: the segment stays open and searchable, the log says `sealing delayed: not enough free disk`, and the seal is tried again on each seal pass. Retention never deletes beyond your policy to make room; free space yourself, or lower `max_size` and [reload](#reloading-retention-policy). See [troubleshooting](troubleshooting.md#sealing-delayed-not-enough-free-disk).

## Tuning to a small disk

If you run on a 2 GB Dokku host and only have a few GB of disk to spare, the right pattern is:

- Keep `max_age` modest (`7d` or `14d`).
- Set `max_size` to about 60-70% of your free disk - leave headroom for the active segment, its seal (about three times the active segment's size while it runs), rehydration, and other Dokku apps' data.
- Configure an archive backend so old data is not lost, just moved.
- Set the segment window to `1h` (the default) so individual segments stay around 180 MB sealed.

If you have no archive backend and `archive_before_delete: true` (which is the default), and you also configure `archive.backend: none`, retention will silently behave like `archive_before_delete: false`. There is nowhere to archive to, so segments just get deleted when retention says.

## Reloading retention policy

All four retention keys reload. Edit them in the config file, then reload:

```bash
curl -H "Authorization: Bearer $LOGPOND_TOKEN" -X POST http://localhost:8080/api/admin/reload
```

The `Authorization` header is needed only when sign-in is on, with an admin's token (see [Authentication](authentication.md)).

- The new policy applies from the next retention pass that starts after the reload, scheduled or run by hand. A pass that is already running finishes with the old policy.
- When `evaluation_interval` changes, the next scheduled pass runs one new interval after the reload, or right after a running pass that outlasts that.
- Setting `max_age` or `max_size` where neither was set starts scheduled passes, one interval after the reload. Clearing both pauses them.
- The reload does not run retention itself. To act on the new policy now, [run retention manually](#running-retention-manually), with a dry run first.
- The Overview tab shows the policy from the last reload.

A key set by an env var, such as `LOGPOND_RETENTION_MAX_AGE`, wins over the file and changes only with a restart. On Dokku, `dokku config:set logpond LOGPOND_RETENTION_MAX_AGE=14d` restarts the app, so the new value applies without a reload. See [What a reload changes](configuration.md#what-a-reload-changes).
