# #229 fix: handle the clock going back into a sealed window

**What happened before.** Flush opened `CurrentSegmentID()` whatever its row said. When the clock went back into a sealed window it opened fresh files next to the `sealed` row. Those events were invisible to search, because the executor reads only the Parquet for a non-active row. The window's seal then renamed its export over the window's Parquet, failed `MarkSegmentSealed` (`ErrNotActive`) and rolled back by deleting the file now at that path, so the original rows were gone. An archived window looped on that failure forever, and at restart the copy check could remove the new rows as "copies" when the counts matched.

**Decision (the user, on the issue).** A window that is `sealed`, `archived`, `rehydrated` or `lost`, or that is sealing, parked, waiting for a reopen or queued for recovery, takes its writes in a new active late segment `<window>-late-<n>`. That id family is shared with #204's late Parquets. The window's row and Parquet are never touched. Logpond does not refuse ingest. It warns and counts `logpond_segment_windows_reopened_total` only when there is evidence of a later window (an open, sealing or catalog id whose window starts after it). Otherwise, for example files removed by hand, it logs a neutral line that is not counted. The observer is wired explicitly in `cmd/logpond/main.go`. #219's rule stays: recovery revives a `lost` row as `active` when the window's files are found inside its open window.

**Alternatives not taken.** Treating the events as late events of the newest open segment would have made that segment as long as the jump back (a day, after a VM snapshot restore), past what the seal memory and disk budgets are sized for. Refusing ingest until the clock passes the window would fill the ring buffer and drop events at the sources.

**Late segment.** A late segment is a full active segment: its own A and B files, an `active` row covering the window, bounds as #210, searchable through `QueryActive`/`ActiveBounds`. The query layer needed no change. A `lateFor` map keeps the hot path free of catalog reads. `lateMu` serializes picking numbers in `openLate` and `reserveLateFile`. A number is free only when no row, Parquet, file, tombstone or held segment uses it.

**Seal backstops.** A seal reads the segment's row first. A non-active row hands the files to a late seal (`sealHandedOff`), and the segment leaves `sealing` and is marked queued in one critical section. The Parquet is placed with `Lstat` then `Rename`, never over an existing file. No hard link is used, so filesystems without them work. That is safe because only the seal loop writes `segments/sealed/` and #234 locks the data directory. When a Parquet is already at the path, the seal compares its SHA-256 with its own export:
- Byte for byte the same: it is registered and the seal is done.
- Another readable Parquet: it stays, is registered when the segment's row is still active, and the segment's files are handed to a late seal. With no row it stays unregistered, and out of search, until the next start registers it as an unknown sealed Parquet. Row counts are never compared here: the seal has just shown the file is not its own, so the segment's rows are new data.
- Unreadable: it moves to `orphans/` with an error naming it, and the seal places its own Parquet. Only a failed `read_parquet` query counts as unreadable. A failure to open DuckDB's in-memory instance, or any failure after the context is cancelled, is never the file's fault: the seal is retried and a start fails, as before, so a good Parquet is never orphaned under memory pressure or a stop during startup.

A rollback removes the Parquet only if `os.SameFile` matches what the seal placed. A late seal whose row insert fails takes back the Parquet it placed when no row exists, so its retry starts clean without a restart. The reserved-file job never removes a file whose late row is `active`.

**Recovery.** The recovery rules for late ids:
- A late id's A file is scanned like a window's.
- A late B counts as live when its A is present or its row is `active`. Only the rest are reserved files, so `renameStrayLate` and the reserved-file seal never see a live segment.
- For each id, the first matching rule applies:
  1. A live late id with its own Parquet: register the Parquet and copy-check the files. Here, unlike at seal time, the files may be the very source of that Parquet (a crash between its rename and its catalog write, or a parked seal), so the #219 rule holds: a matching row count is a copy and is removed, and a mismatch goes to `orphans/`.
  2. A `lost` row inside its open window: revive it.
  3. Live: reopen.
  4. A non-active row with an A: copy check or late seal, as for a window id.
  5. Otherwise: a reserved file.
- A Parquet next to files is registered before the cases above. One that cannot be read moves to `orphans/` and the files are classified as if it were not there; an unreadable Parquet with no files moves there too. Either way the start goes on.
- Late tombstones are finished.
- A live late A's WAL is not moved to `orphans/`.
- Leftover jobs carry the file id (it keys `queued`) and the window (it names the late ids and sets the current window's priority). So the leftovers of `<w>-late-1` become `<w>-late-<m>`, never `<w>-late-1-late-1`.

**#221's refusal.** #221's refusal path is removed. Every way recovery queues the current window means the window had sealed, so its events now go to a late segment and ingest no longer waits for the job. The "ingest waiting" warning, its record and the seal-loop kick are gone. `errQueued` stays in `open` as a backstop. The current window's job keeps its priority, because its leftover rows are not searchable until it runs.

**Memory and the disk forecast.** The segment the clock was in before it went back is shrunk while its window is ahead of the clock. It gets its full limit back when the clock reaches it, including when the clock reaches it while the background shrink is still applying the cap. In the disk forecast it counts as pending. `Current` sums the window and its late segment, and `Elapsed` stays measured from the window's start.
