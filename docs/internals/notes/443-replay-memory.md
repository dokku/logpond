# #443 Start when an open hour needs more memory

Opening a segment replays its WALs under the segment's own limit (#236). When that ran out of memory the open failed, and a failed open of an active segment stopped the start. This supersedes the part of `236-wal-replay-memory.md` that says a replay under a limit spills rather than running out: what is spilled is committed rows, and a transaction being replayed stays in memory.

## What a replay needs

Measured with DuckDB 1.4.1 on a laptop (macOS, Apple Silicon), events with `message` and `raw` of the same size and random text, each try in a process of its own. "Replays from" is the lowest limit tried that worked.

| Events | WAL | Largest transaction | Replays from |
| --- | --- | --- | --- |
| 32KB | 51.2MB in transactions of 50 | 3.2MB | 9MB |
| 32KB | 51.2MB in one | 51.2MB | 60MB |
| 32KB | 25.6MB in one | 25.6MB | 32MB |
| 32KB | 12.8MB in one | 12.8MB | 14MB |
| 32KB | 6.4MB in one | 6.4MB | 12MB |
| 16KB | 51.2MB in one | 51.2MB | 60MB |
| 1KB | 32MB in one | 32MB | 12MB |

So the largest transaction decides, at up to 1.25 times its bytes in the WAL. The WAL's total size, the row group's size and the number of threads make no difference. `limits.ReplayNeed` is 1.25 times that transaction plus 8MiB, which covers every row above. The first transaction into an empty table needs far less.

That is the least a replay may need, not what is enough for any rows. With strings of `<`, which JSON writes at six times the size, each transaction after the first needs about twice its bytes in the WAL:

| Rows of one transaction | Largest transaction | Replays from, one transaction | From two on |
| --- | --- | --- | --- |
| One event of 2MB, `raw` and an attribute | 14.5MB | 16MB | 28MB |
| One event of 8MB, `raw` and an attribute | 58MB | 56MB | 112MB |
| 64 events of 32KB | 14.5MB | 12MB | 24MB |

So there are two numbers. Under `limits.ReplayNeed` no replay is tried, and over the ceiling it refuses one. `limits.ReplayRoom`, twice the transaction plus 8MiB, decides whether an open needs no raise and where the first raised try starts. A raise that starts lower would run out more often, and the abort below comes from running out.

The checkpoint after the replay has a need of its own, set by the large rows in the file's last row group: 26MB with 400 rows of 32KB, 40MB with 800, 64MB with 1,600, and 72 to 80MB with a full row group of 2,048. That is over the 64MB seal limit of a default server, and nothing in the WAL shows it, so it is only found by running out.

## Can a default server get there?

Yes, when its events are much larger than `expected_load.event_size` says. At the defaults the ring buffer is 50MiB, so one flush could write up to about 52MB in one transaction, and replaying that takes 61 to 65MB. That fits the open segment's 128MB. It is at the edge of the 64MB a segment has once its window has closed or its seal starts, and that is where a reopen after a failed checkpoint happens. Events of the expected size do not get there: a flush over a row group's rows skips the WAL (#381), and small events need well under their size.

## Smaller transactions

`FlushBatchFor` now also holds a flush to what replays under the lower of the open and seal limits: 45MB at the defaults instead of 128MB, 96MB instead of 128MB at 4KB, unchanged at 32KB. The cap stays over one row group of expected events, so a backlog still takes the path past the WAL that #381 chose. Nothing new can be lost or stored twice: a flush was already cut into separate transactions, a failed one is held and retried as before, and the ingest journal records each chunk on its own. The journal's chunk was the smaller of a quarter of the ring buffer and the flush batch, about 13MB at the defaults, and is unchanged there.

The cap counts an attribute's strings as they are written. JSON writes `<`, `>`, `&` and control characters as 6 bytes, so a flush counted as 32MB could write 109MB. Only the drain is counted this way (`writtenSize`); the ring buffer's own limit and the journal's charge stay `EventSize`. One event can't be split, so a single event of tens of MB still writes one transaction of its size.

The cap doesn't cover the checkpoint's need, a WAL from an older version, a limit that was lowered since, or explicit limits too small for one row group of expected events. Those need the rest of this change.

## Raising the memory

`openFiles` and the private replays of leftover files compare the estimate with the limit before the ATTACH. When it doesn't fit, or a replay or checkpoint ran out at the limit, the WALs are folded first in a private instance on one thread: ATTACH, CHECKPOINT, DETACH, starting at the larger of the estimate and twice the limit that failed, and doubling up to a ceiling. The segment then opens as always, under its normal limit, with no WAL.

A segment is closed for memory only when its replay doesn't fit. When the fold is refused, or its checkpoint fails for any reason, the segment opens with its WAL: under its own limit where the replay fits that, as every reopen did before, and otherwise with the ceiling set on its instance for the replay and its own limit put back right after, which makes DuckDB spill the difference. The connection remembers the limit the checkpoint ran out at until one succeeds, so a checkpoint that keeps failing doesn't fold again and again; it is retried with the backoff it always had. The first version of this change closed the hour there. On a host with nothing to spare that lost sight of 32KB events that main kept searchable. The second replayed under the estimate instead of the ceiling when the fold was refused only for its checkpoint, and closed an hour of six 8MB events of `<` at 512MB: it needs 112MB there, the estimate was 81MB and the ceiling 128MB. The grant is held for the whole open, so the ceiling is the server's to give there too.

The ceiling is `limits.ReplayCeiling`: the host's memory over the headroom, less the model's worst case for everything else at that moment, and never under the normal limits. One raised replay runs at a time. At the defaults:

| Host | At a start | From the seal loop | For the current hour |
| --- | --- | --- | --- |
| 512MB | 128MB | 128MB | 128MB |
| 1GB | 462MB | 225MB | 241MB |
| 2GB | 1,321MB | 1,084MB | 1,100MB |
| unknown | 512MB | 512MB | 512MB |

At 512MB the model's worst case is already over the host, so there is nothing to give. While the server runs, `memory_limits.sealed_reads` stays part of what everything else may use. That pool is what searches, exports and reads of rehydrated segments run in, so a raised replay neither waits for them nor takes from them, and they don't wait for it. Go's share stays subtracted too.

## Reading the WAL

The estimate needs the largest transaction, which DuckDB does not report. `wal_scan.go` reads the frames of the WAL: a size, a checksum and an entry, with a flush entry at each commit. The format is DuckDB's own and undocumented. Anything the scan does not know (another version, a cut or damaged tail, a size past the end, bytes after the last flush) makes it count everything after the last flush entry before it as one transaction, which can only overestimate: the replay stops there. When that is at the start of the file it is the whole WAL. No size read from the file is allocated. `TestLargestTransaction443_ReadsDuckDBsWAL` fails when a DuckDB upgrade changes the format.

An overestimate matters while the server runs, where a replay over the ceiling isn't tried. A torn tail, from a kill or a full disk, counts only for its own size, so it doesn't close an hour whose replay fits.

## The abort

DuckDB 1.4.1 can abort the process instead of returning an error when a replay runs out of memory as it crosses the end of a row group (duckdb/duckdb#22861, open). It was seen at 8MB and at 28 to 30MB with 32KB events, and at 8 to 11MB with 1KB events. It was not seen for a checkpoint.

- While the server runs, a replay is tried only when the estimate, with its margin, fits the ceiling, and it starts at the estimate or above.
- At a start, one that doesn't fit is tried once, at the ceiling. The alternative is to leave the hour closed on an estimate that may be too high.
- A raised replay leaves `<file>.replaying` beside the file while it runs. One found by a later try means the process ended during it, whatever the reason. After one, the next try goes straight to the ceiling. After two in a row there is none for an hour, and each further death doubles that, up to a day. An hour whose replay fits its own limit opens without a raise meanwhile.
- The marker records the ceiling of a start with nothing open yet, not that of its own try, which falls with each open segment. Segments are also opened in a fixed order, the current window first.
- The count starts again when that ceiling is higher, another build of Logpond (its executable's size and time), a WAL that shrank, which means it was folded, or after 24 hours. A WAL that grew keeps it, or a process that ends each time it folds after a failed checkpoint would never be counted twice. So a marker left by kills or power cuts can keep a healthy hour closed for one hour, and one never does.
- The marker is removed when the replay ends or the segment opens with no WAL, and is deleted when its segment is gone. The log and the Admin view name it, and deleting it and restarting tries at once.

What is left: a replay that needs more than the estimate and crosses a row group's end can still abort. The estimate covers everything measured, but it is a measurement and not a promise of DuckDB's. An ordinary open whose estimate fits the normal limit leaves no marker.

## A stop during a fold

The replay writes nothing to the files. DuckDB's checkpoint writes new blocks, then the file's header, then empties the WAL. `TestFold443_StoppedAtEachStep` stops a child process before each statement, with DuckDB's `debug_checkpoint_abort` inside the checkpoint after the free list, before the header and before the WAL is emptied, and with a disk that fills up during the checkpoint. Each time the files open again with every event once, by a normal open and by another raised replay.

## An hour that stays closed

It goes in `m.unopened`, apart from `openPending`, which holds ingest and seals back until the disk has room. Memory does not come back that way, so nothing waits for this one.

- Its files are not written, replaced or deleted. New events of its window go to a late segment, by the path #229 made for a window that can't be written.
- The seal loop tries it again after 1, 2, 4 and up to 30 minutes, folding outside `openMu` so that writes don't wait. Two deaths stop a raise, not an open: one closed under its seal's lower limit opens when its replay fits the open limit.
- Late segments can close too. What costs memory is how many are open, so that is what is capped: a start opens the write target and at most `limits.SpareOpen` more than one per window (1 at 512MB and 1GB, 7 at 2GB). The rest wait, reported unavailable, and the seal loop opens them as the others seal. One is always allowed beside the target, over the model on a small host, or the common case of one closed hour and one late segment would hide a part of it after every restart; it drops to the seal limit with the first flush.
- Waiting for the others to seal is not enough when their seals keep failing, and large events cause both. Once its window has ended, an open one whose seal failed since it was opened gives its place to the closed one that waited the longest (`leavingLocked`, `givePlace`). The spare places are for all windows together, so one that is open beside another of its own window also makes room for one of another window: otherwise two segments of an ended hour that can't seal kept the late one of the next hour closed until that hour had ended. Each has its own try at a seal in every turn, and a failed seal backs off for up to 30 minutes, so places change no faster than seals are tried. The replay of the one that opens is folded before the other closes, so one that doesn't fit costs nobody a place. The one that leaves is frozen as for a seal, which ends its reads and sends its late events to the current segment. A seal delayed for disk has no backoff, so there the place changes after 10 minutes. The current window doesn't take turns, even after a failed seal on demand: its segments are not due to seal yet.
- Raising `memory_limits.duckdb` lowers `limits.SpareOpen`, which counts in open limits (2GB: 7 at 128MB, 3 at 256MB, 1 at 512MB). The docs say to put it back.
- Closed segments cost only disk, and a fixed cap on them would refuse events for the rest of the hour. So there is a pace instead: four at once, then one after 1, 2, 4 and 4 minutes. Events are held meanwhile and ingest is refused only when the ring buffer fills. That bounds an hour at about 20.
- Searches treat it like a segment on a full disk (`ErrSegmentUnavailable`), with `ErrNeedsMemory` to word the reason. An alert's check fails and keeps its state.
- After a start its events' times aren't known. It is then taken to hold events from any time up to its window's end, so a search of an older range names it. An alert looks back from now, and one whose range starts after the hour's end is evaluated as always. Taking in later times too would have every search and alert name the hour for as long as it is closed; a late event ahead of its window is rare, and is missing without a warning. An event's page goes by the segment its id names, whatever the times.
- `/healthz` stays 200, with a `warnings` list that gives the number of such hours and no ids, since it needs no sign-in. A 503 would take an instance that works out of rotation, and a restart by itself changes nothing.

- The texts say to go above the memory it was given, since the ceiling is often far over the setting (462MB at a start on 1GB), and a value below it changes nothing.

Only memory is handled. A damaged file, or any other error, stops the start as before. The set of closed segments holds an error and a retry time and would take other reasons, but `needsMemory` is the only way in.

## Where each open and reopen ends

"Closed" is `m.unopened`. "Broken" is an open segment whose database is closed until the next write or seal pass reopens it; searches of it wait or fail, except on a full disk, where they skip and name it.

| Where | Full disk | Replay doesn't fit in memory | Damaged file, or another error | Cancelled |
| --- | --- | --- | --- | --- |
| The start (`Recover`) | `openPending`: ingest and seals wait for space | Closed; the start goes on | The start stops, as on main | The start stops |
| A pass over `openPending` (`retryDeferred`) | Stays there | Leaves it and is closed; ingest and seals go on | Stays there, as on main | Not cancelled part way |
| A write opens the window or its late segment (`pickTarget`, `openNextLate`) | The flush is held and retried | Closed; the write goes to the next late segment | The flush is held and retried | The flush is held and retried |
| The seal loop tries a closed hour (`retryUnopened`) | Stays closed, tried again in a minute | Stays closed, with a longer wait | Stays closed, tried again in a minute, with a warning | Not cancelled part way |
| Reopen after a background checkpoint failed (`runOp`) | Broken, skipped by searches | Broken and listed as closed; the next write or seal pass closes it | Broken | Never cancelled |
| Reopen after a write failed fatally (`insertFile`) | Broken; the flush is held | Closed; the write goes to a late segment | Broken; the flush is held | Broken until the next write |
| Reopen after the checkpoint at a seal's start, or for the spill cap (`checkpointAtFreeze`, `sealOne`) | The seal fails, then the row below | The seal fails and the hour is closed | The seal fails, then the row below | Not cancelled part way |
| Reopen after a failed seal (`reopenAndRestore`, from `failSeal`, `resolveSeals`, `retryReopens`) | `reopenPending`, tried each pass, skipped by searches | Closed | `reopenPending`, tried each pass, searches fail | Not cancelled part way |
| The reader of a sealing hour (`OpenReader`) | That read reports it unavailable | That read reports it unavailable | That read reports it unavailable | The read ends |
| Leftover files (`copyCheck`, `reserveLate`, `sealReserved`) | The job waits | The job stays queued with a backoff, its files left in place | The same | Stays queued |

"Doesn't fit" is the end of the way described above: raised as far as the ceiling goes, or refused because the estimate is over it. An open that fails only in its checkpoint is not in the table, because it succeeds.

An hour that waited for disk at the start and then needs memory gets the seal loop's ceiling. It does not get the single try over the estimate that a start makes: by then the server is running, and that try is the one that could take it down. The next start makes it.

A leftover file whose estimate is over the ceiling is not tried either, where main tried it and could have ended the process. It is kept, and a higher `memory_limits.seal` or `memory_limits.duckdb` lets it through.

## On a droplet

A kept data directory with the error of this issue, on a droplet with 2 CPUs and 4GB: one open hour whose window has ended, two files of 416MB and a WAL of 138MB. Each start ran in a container with that much memory and was followed by a restart. main is 226313b, the fix da5b872.

| Container | main, both starts | The fix | Peak memory, first start and restart |
| --- | --- | --- | --- |
| 512MB | exits with 1 after 2 to 3s | answers after 3s; the hour stays closed, its files unchanged, `/healthz` warns | 486MB, 424MB |
| 1GB | exits with 1 after 2s | answers after 3s; the hour opens and its WAL is folded | 430MB, 333MB |
| 2GB | exits with 1 after 2 to 3s | the same as at 1GB | 459MB, 332MB |

main ran out at 122.0 of 122.0MiB each time. No process was killed by the kernel. The restarts at 1GB and 2GB, with nothing left to replay, answer after 1s, and a count at 1GB gave all 10,000 events. The hour can't be sealed at either size: the copy runs out at the seal limit of 64MB and again at 128MB (`failed to allocate data of size 8.0 MiB (116.1 MiB/122.0 MiB used)`). It stays searchable and is retried (#448).

## Handles

A pass through what uses a handle while an instance is closed or replaced found two faults of go-duckdb 2.4.3 and one in how the drain counted. All three are on main too, and are met more often when checkpoints fail and segments take turns.

- `Connector.Close` frees the database handle while `Connect` may be using it. `database/sql` calls the two side by side: a read that opens a new connection of the pool has only passed the closed check when a reopen, a seal or a turn closes the pool. A loop of just that in a container on 2 CPUs ended with a SIGSEGV in `duckdb_connect` in 10 of 20 runs. `connector.go` makes the close wait for the connects in progress, and 25 runs with it passed.
- A connection whose init fails is dropped without being closed, so its instance lives for good: with file A attached when file B's replay runs out of memory, and when a read opens a connection of an instance that a checkpoint invalidated. It keeps the memory it took, and the files are opened again in another instance beside it. `connector.go` closes the connection.
- The drain waited for the pool's own count of open connections to reach zero. `database/sql` counts a connection it means to open for a waiting read when another one breaks, as they do on an instance that a checkpoint invalidated. When the pool is closed before its opener starts, that count never goes down, so the reopen, and with it every write, search and seal of the segment, waited for good. It was seen in a container with searches beside failing checkpoints. The connector counts the open connections itself now.

A fourth is DuckDB's own and still there: while a write adds strings over 4,096 bytes to an open segment, a search of the same column can crash the process (SIGSEGV in `UncompressedStringStorage::ReadOverflowString`). The driver alone shows it, with one table, one writer and four readers, in every one of 6 runs with 8KB strings and none of 6 with 4,000 bytes. DuckDB 1.4.5 crashes the same way and 1.5.6 didn't in 6 runs. It doesn't need a checkpoint, a reopen or little memory.

`ReopenState` took the segment's lock, which a write or a replay holds for as long as it runs, so `/healthz` and `/metrics` waited for both. It now reads what the last change of the state left (`noteStateLocked`).

## Not done

- The crash of a search beside a write of strings over 4,096 bytes (Handles, above), which needs a newer DuckDB or searches that don't overlap with writes.
- A checkpoint that fails without invalidating the database leaves the sealing reader to replay the WAL under its own limit.
- The table of what a replay needs is from macOS. On Linux only the one directory above was tried.
- A closed or raised hour that opens can still fail to seal for lack of memory: #448.
