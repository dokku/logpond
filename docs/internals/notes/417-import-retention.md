# #417 keep imports from pushing out real segments

## What was wrong

`max_size` deleted the oldest window first, whatever the segment was, and an import chooses its window. With three collected segments and an import dated 2099 over the cap, the pass deleted all collected ones and kept the import.

## The order

The user decided: imported and rehydrated segments before collected ones, oldest first in each group. The group is the row's state, `rehydrated`, since every import has it, nothing archives a rehydrated segment, and the way out of the state removes the local file.

`PlanSegments` sorts, so a pass, a dry run and the policy preview cannot differ. Its actions come in that order, which is the order the pass takes them in.

What `max_age` removes is now counted before anything is chosen for size. Before, both followed one order, so the aged segments, being the oldest, mostly came first by themselves. With imports in front, one could have gone for room the aged segments make anyway.

## What `max_size` did before, and still does

| Case | What happens |
| --- | --- |
| Size of a rehydrated segment | What its file takes on disk (#410) |
| Time limit left, or kept until removed | Not looked at: both can go |
| An import with no archive copy | Deleted, `lost`, whatever `archive_before_delete` says |
| Read by a query, or held by a rehydrate job | Skipped until a later pass, and nothing goes in its place |
| Sealed within the last hour | Not touched. It applies to collected segments only |
| `archive_before_delete` | Collected segments only: archived first, kept when that fails |

The new order makes the third row matter more: an import's only copy used to go when its window was old, and now goes before any collected segment. Archiving such an import first is left out here. It would write to a key made of the window and the id, both the import's choice. An id with a row in this catalog can't be imported, but a bucket can hold objects the catalog has no row for, after a rebuilt catalog or when two servers share a prefix. The S3 backend overwrites a Parquet with another hash, and always the manifest, and the script contract has no way to refuse.

## Segments that count for nothing

A rehydrated segment whose file is missing, a link or without blocks counts 0 bytes. It used to be deleted when its window was old, freeing nothing. With imports first, every such segment would go before the first collected one, which on a filesystem that reports no blocks is all of them. They now stay until their time limit, and one that is pinned until someone evicts it.

## Hard links

The watcher of v0.1.4 registered the dropped file itself, so rows can share one inode. The order alone keeps them from pushing out collected segments: once all imports are gone, what is left over the cap is the collected segments' own size. Counting each link in full would still delete other imports for space that isn't used, so a file counts once, with the newest of its rows. The others count only their manifest, and all go when the newest one's turn comes, because only that frees the space. Links are found by `os.SameFile` among rehydrated files of the same size and time.

A link to a collected segment's file still counts twice, once for each. Finding it would take a stat of every sealed file on each pass, and it errs to the side of the collected segment: the import goes first.

## Manifests

A manifest may take 1MiB, and 20 imports with such ones took 20MB that counted as 3KB. A rehydrated segment now counts its manifest beside its Parquet. Writing the manifest again from its known fields would not bound it, since the source names are one of them.

## Times the catalog cannot read back

The catalog stores a time as text in UTC, and the driver parses years 0 to 9999. A manifest's time with an offset can pass that: `9999-12-31T23:59:59-23:59` is in year 10000. One such row failed `ListSegments`, `ListLocalSegments` and `GetSegment`, so every retention pass and the next start.

- `ReadImportManifest` refuses it for each of the four times. The lower bound is year 0 and not 1970: ingest takes events with early dates, such as one in 1900, and the export of a segment that holds one must import.
- `scanSegment` reads such a time as the nearest one it can hold (`segmentTime`), so a server that has the row starts again without a migration. The row can be listed, evicted, archived and removed. It is done on reading because an event does the same: ingest takes the years DuckDB stores, up to 294246, and a seal copies the event's time to the row. The clamped time also fits a manifest, which JSON limits to the same years, so that segment can be archived.
- The text in the row stays, and SQL compares it as text. A sealed segment with an event past year 9999 has a `time_end` that sorts before 2026, so searches do not select it. That was so before and is not changed here; #435 does (see [435-event-years.md](435-event-years.md)).

## The window check

`ReadImportManifest` is the one place all three routes read a manifest, so the check is there, before the watcher copies a Parquet. It takes the window the row would get (`ImportWindow`), so also one that comes from the id or, without either, from the events. The clock is the server's, `importClock`.

- The allowance is 24 hours. The longest `segment_window` is as long, so a window sealed by hand just after it opened passes when the clocks agree.
- Event times are not checked. A collected segment can hold an event dated a year ahead (#231), and its export must import.
- A triplet with such a window that an older version registered, but was stopped before it finished, goes to `failed/` at the first start. Its segment stays in the catalog.

## Imported before the upgrade

A segment with a window in the future is kept until its time limit. It is the last of the imports to go under `max_size`, before any collected segment.

## Other false dates, left alone

- A window in the far past makes an import the first to go. It harms only itself, and moves the "oldest data" line of the preview.
- A window that ends before it starts is refused when the manifest gives it. One taken from events whose `time_end` is before `time_start` is not, and such a segment is never found by a search.
- `time_start` and `time_end` decide which searches open a segment. Set over many years, every search opens it, up to its footer. Set wrong, its events are not found. Neither is compared with the events in the file.
- A collected segment gets its window from this server's clock. One that was sealed while the clock was far ahead is the last of all to go.
