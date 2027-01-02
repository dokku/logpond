# #449 Stop searches from crashing on large new events

Logpond moves from DuckDB 1.4.1 (`github.com/marcboeker/go-duckdb/v2` v2.4.3) to 1.5.6 (`github.com/duckdb/duckdb-go/v2` v2.10506.0, the same driver under its new home). DuckDB 1.4 kept the map of a column's overflow blocks, which hold strings of 4,096 bytes and more, without a lock, so a read beside a commit that grew the map could crash the process (duckdb/duckdb#20595, fixed by duckdb/duckdb#20597 in 1.5.0 and in no 1.4 release). A patched 1.4 and DuckDB 2.0 were looked at and not chosen. 1.5.6 still has a second way to the same crash, which the next section is about.

`TestInsertBatch_LargeStringsBesideReads` writes 8KB messages beside four readers, eight times, each in a child process. One child in two or three crashed with 1.4.1.

## Commits wait for searches

A `COMMIT` puts its rows into the table before it writes the WAL. When the WAL write then runs out of memory, DuckDB takes the rows out again and frees them, also under a search that has already reached them, which crashes the process (duckdb/duckdb#30370, open, in 1.4.1 and 1.5.6). Searches share the segment's memory limit with the commit, so a commit runs out just when searches run. One commit also reads back up to 2,047 earlier events (duckdb/duckdb#29842), so its need is not bounded by its batch.

`commitGate` in `internal/storage/duckdb/commit_gate.go` keeps the two apart. A commit closes the gate, waits for the searches running and stores its batch; searches that come meanwhile wait behind it, and all of them go in when it opens. That is for at most 5 seconds in all (`commitReadWait`, the user's decision; not a setting). After that the commit goes ahead beside the searches left and the gate opens. A search that outlasted one wait is not waited for by later commits.

- The wait is before `BEGIN` and holds no lock. A freeze, a reopen and a close open the gate, so none of them waits for it. The flushes at a shutdown wait for no search.
- Every read of an open segment goes through `Query`, `CountUnordered` or `QueryUnordered`, which enter the gate for their statement only: the rows are computed when it returns, so a client that reads slowly holds nothing. A new way to read a segment must enter it too (`enterRead`). Reads on the writer's own connection cannot run beside its commit, and the reader of a sealing segment has an instance of its own that nobody writes to.
- Every write to an open or a late segment goes through `insertFile`. Folds run in instances that nobody reads, and dead letters are not in DuckDB.
- **What is left:** a search of more than 5 seconds that still runs when a batch runs out of memory can still crash the process. The gate can go once the DuckDB that Logpond uses has the fix for #30370.

Measured on bench-a (2 CPUs, 4GB) at the default settings. The crash runs last 60 seconds each and use large events, many searches and overwritten freed memory:

| | Runs | Crashes in a search | Failed commits | Wrong, doubled or missing events |
| --- | --- | --- | --- | --- |
| 1.4.1 | 5 | 4 | 19 | the crashed runs lost events |
| 1.5.6, reopening after a failed commit only | 39 | 2 | 248 | none in the runs that ended |
| 1.5.6 with the gate | 40 | 0 | 2 | none |

One of the 40 runs crashed in a checkpoint instead.

Steady and busy loads of small and large events ran at the same speed with and without the gate, within the runs' noise. Beside slow searches (1.5M events of the open hour, a store every second):

| | Longest time between stores, one slow search | Four slow searches | Longest short search, one slow search |
| --- | --- | --- | --- |
| 1.4.1 | 1.1s | 30.9s | 20.0s |
| 1.5.6 without the gate | 1.1s | 1.3s | 2.6s |
| 1.5.6 with the gate | 6.0s | 6.1s | 5.1s |

No request was answered 429. With four slow searches a short one waited for minutes in all three (288s, 132s and 189s), since a segment has few reader connections. Waiting without a limit was tried too: one search of 65s held a store for 64s, with 334 answers of 429.

Raising the limit for the length of the commit was tried as well. Commits still ran out, since searches take the raised part too, and the raise reached 184MiB, which a small host does not have.

## Checkpoints run on one thread

When a checkpoint on several threads runs out of memory, one thread frees segments that another still writes, and the process crashes (duckdb/duckdb#28847, fixed after 1.5.6). A program that checkpoints one table just below the memory it needs crashed in 43 of 269 failed checkpoints on two and four threads with 1.5.6, in none of 119 on one thread, and in none of 273 with 1.4.1 on two and four. The code has the same fault in 1.4.1 by reading. Open segments run several threads only at the default event size, on hosts with more than one CPU.

DuckDB has no setting for a checkpoint's threads alone, and `SET threads=1` waits until every running task ends, with new statements waiting behind it: 1.2 and 2.9 seconds beside searches. So a checkpoint takes its turn at the commit gate (`checkpointTurn`). It waits for the running searches at most 5 seconds, lowers the threads while none runs, opens the gate, checkpoints beside the new searches, which have one thread as well until it ends, and raises the threads again, whatever came of it. Raising starts threads and waits for nothing. The `oneThread` flag in `settings` keeps a limit that is set meanwhile from raising them early.

- **Skipping.** A checkpoint that finds a search which outlasted a wait is skipped and tried again each second (`skipLocked`). At twice the checkpoint threshold (`mustCheckpointFactor`) it runs on every thread instead. A replay needs memory by the largest transaction, not by the WAL's size, so a longer WAL does not touch #445's limits.
- The turn is waited for without the connection's lock, so a reopen or a freeze can come and go meanwhile and drop a signalled operation. Whoever takes a turn looks at the state again afterwards, and signals or starts its operation only then. `TestReleaseMemory_ReopenDuringTurn` checks this for a release.
- When `SET threads=1` fails, the checkpoint counts as failed and is tried again later. While it keeps failing, the WAL grows past its cap, as with any checkpoint that keeps failing: 144MB at a threshold of 1MB.
- A release of a closed segment's memory takes one turn for both files. It is not tried again, so without a turn it runs on every thread.
- The checkpoint before a seal, the one at a close and the folds of late segments run on one thread, without a turn: no search runs there, or the close waits for it anyway.
- **What is left:** a checkpoint beside a search of more than 5 seconds that runs on every thread, because the WAL reached twice the threshold or the segment's memory is released, can still crash when it runs out of memory. Stopping such a search before the checkpoint was considered and not done: it would end long searches with a 503 at every 128MB of WAL, to avoid a crash that did not show in 18 such checkpoints at 36MB of memory. This section's code can go once the DuckDB that Logpond uses has the fix for #28847.

Beside slow searches, stores wait no longer than with the gate alone: 6.0s and 6.1s at most, beside one slow search and beside four. One slow search held up no checkpoint until twice the threshold. Four at once, over about six minutes, led to 3 checkpoints on every thread in each of 3 runs. The longest short search beside four took 230 to 241s, against 153s to over 300s with the gate alone.

Two other ways were measured against the gate alone, on direct searches of 800,000 events of 1KB on two threads. Lowering the threads beside running searches, with `scheduler_process_partial` so that tasks yield, made eight newest-first pages at once 27% slower, one alone 10% and eight histograms 8%. One thread at all times made single searches 69% to 91% slower.

**Checkpoints take longer than with 1.4.1.** With 1KB events at full speed on 2 CPUs (about 15,000 a second, 12 rounds of 40 seconds each), a checkpoint took 4.0s with 1.4.1, 7.1s with 1.5.6 on both threads and 7.2s on one, as medians. As many events were stored, within the runs' noise. The longest store beside a checkpoint went from 1.4s to 3.2s, and in 2 of the 12 rounds that filled the ingest buffer near the end of a long checkpoint: 122 and 371 events were refused with `429 buffer_full`. 1.4.1 refused none. The cause in DuckDB was not looked into.

Rounds with a 4MB threshold and limits of 40 to 64MB, 60 seconds each with 12 searchers and overwritten freed memory, had 85 failed checkpoints on one thread and 111 on two. The server never crashed with either, so they only show that the threads come back and that no event is lost, doubled or changed. The evidence for one thread is the DuckDB-only program above: 0 crashes in 119 failed checkpoints on one thread against 43 in 269 on several.

## What changed in DuckDB, and what Logpond does about it

**Text that is not UTF-8 became NULL.** The 1.5 driver's appender stores NULL, without an error, where 1.4 refused the row. `appendRow` in `internal/storage/duckdb/duckdb.go` now checks every value of a row and refuses it as `invalid_utf8`, so it goes to the dead letters as before. It is the only place that appends to a segment: a new append must go through it. A test writes every code point and reads it back, so nothing Go takes for UTF-8 is lost. The other ways in (bound values, SQL text, `COPY`, Parquet reads, `decode`) return an error on both versions.

**A bound list with invalid UTF-8 ends the process**, on both versions. No request can reach the two lists Logpond binds: `q` with invalid UTF-8 is refused, JSON bodies are decoded to U+FFFD, and facet candidates come from DuckDB. Both places check anyway, which is one line each.

**A second WAL.** A commit to a database that is being checkpointed, while an older read is open, now goes to `<file>.wal.checkpoint`, and an open after a crash joins the two through `<file>.wal.recovery`. Logpond never writes to the file it checkpoints (#204), so neither is ever there and `FilePaths` doesn't list them. `TestCheckpoint_NoSecondWAL` checks this with checkpoints slowed down, and shows on a plain database that the file would be seen.

**The WAL threshold moved by one row.** DuckDB writes a commit of `ROW_GROUP_SIZE` rows straight into the file; 1.4.1 still logged one of exactly that many (#381). A flush over a row group behaves as before, and the blocks are still synced before the WAL names them.

**`created_by`.** The rule that skips sealed files by their statistics (#305) trusts only the versions it was tested with. It now trusts 1.5.6 and 1.4.1, and `testdata/rule-duckdb-1.4.1.parquet`, written by 1.4.1, goes through the same tests, so hours sealed before the upgrade are still skipped.

**`min` and `max` come from the footer.** 1.5 answers `count(*)`, `min` and `max` of a Parquet file from its statistics and reads no page. Recovery's check of a sealed file (`inspectParquet`) asked just that, so a file with damaged timestamps would have passed, and the copy check would have deleted the open files it came from. The statement now also asks for `bit_xor(epoch_us(timestamp))`, which only the values can answer. A statement that is meant to read data must not be one that statistics can answer; `damaged_pages_449_test.go` damages the pages and leaves the footer whole.

**A failed checkpoint invalidates only its own database.** Later statements then say `Database "a" has been invalidated because checkpointing failed`. `IsInvalidated` knows that text as well, so Logpond reopens the segment when it is the first sign of the failure.

**Event ids.** The id of a sealed event holds the start of its Parquet's sha256, and 1.5.6 writes other bytes for the same rows. A sealed file is not written again, so no id changes with the upgrade, and an id of another file finds its event by time and content.

**Texts.** The Parquet reader has new messages for damaged data, which are listed in `unreadable.go`, a file that cannot be looked at says `Failed to get stats for file`, and an unknown converted type now fails as damaged data instead of an unlisted text. The driver puts `failed to set value: at row N, col M` before a refused value, which is stripped before the refusal is classified.

**`parquet_kv_metadata` needs more memory.** It copies each value into a buffer of the next power of two: a footer with 8.5MB of metadata needs 17MB instead of 9MB, and one of 20MB needs 34MB instead of 21MB. The footer reader uses `parquet_metadata`, whose need did not grow. Only the check of a file's compression level reads `parquet_kv_metadata`, under 64MB.

**The driver closes a connection whose init fails**, so `connector.go` no longer does.

**A commit that fails part way is not undone.** When a commit runs out of memory while it appends, 1.5.6 keeps the columns it had finished (duckdb/duckdb#27764, fixed after 1.5.6). Later rows are then mixed up, without an error. With 1.4.1 the WAL no longer replayed instead. `insertFile` now reopens the segment after any failed `COMMIT`. What the failed commit left is only in memory, and the WAL ends at the last commit that worked, so replaying it brings back exactly the stored events. The error is not a refusal of the events: the flusher holds the batch and tries again as before, nothing goes to the dead letters, and the count of stores does not change. With 2.0.1 a failed `COMMIT` can have stored its batch, which the reopen now finds out (#453, `453-duckdb-2.0.1.md`).

**A reopen stops long reads.** A reopen waits for every connection to the old instance, and used to wait however long a search took: one long search beside one failed commit held stores and other searches for 41s. A reopen, after a failed commit or a failed checkpoint, now stops the statements that run for more than 5 seconds (`reopenReadWait`), and at once those that a commit has waited for already, so the two waits don't add up for one search. `readRetrying` runs a stopped read again on the new instance, once: the second time it loses a try of 5 seconds or more, it fails with `ErrReopening`, which is `503 segment_reopening`. The read keeps its mark when it runs again, so later commits and reopens don't wait for it. While commits keep failing, a search of the open hour that needs more than 5 seconds may therefore keep getting the 503.

Only statements are stopped. Rows that a statement has returned are whole and stay whole, and `drain` still waits for their readers, which copy them without waiting for a client. An export reads its rows in pages and sends a page only once its statement is closed, so a stopped page has sent nothing. A close and a shutdown wait as before.

**An instance no longer checkpoints as it closes, unless `Close` closes it.** That checkpoint would write what the failed commit left to the file, and it runs without an error to act on. So every segment is opened with `disable_checkpoint_on_shutdown`, and `Close` turns the checkpoint on again just before. The pragma cannot be left until the commit fails, since it can run out of memory then as well. `TestInsertBatch_CommitOutOfMemory` fails commits at 90 limits and compares every column of every event afterwards.

The replay needs memory by the largest transaction in the WAL, not by the WAL's size. A flush is capped at about 45MB, which needs 61MiB, below the 128MB limit of an open segment, so #445's limits don't close the hour for it. The other writes that can fail half way were read as well: a checkpoint puts its state in place with its last write and invalidates the database when it fails, which already led to a reopen; folds and late segments run in instances of their own on files that nobody else has open; a seal writes a new file.

**`geo` metadata.** 1.5 parses the `geo` text in a Parquet footer by default, outside the memory limit: a file of 26MB took 1.2GB. Every connection now runs `SET GLOBAL enable_geoparquet_conversion=false` in its init, and the import check refuses columns of the `GEOMETRY` and `GEOGRAPHY` types.

**Damaged text.** A damaged page can now give `INTERNAL Error: invalid code point detected in Utf8Proc::UTF8ToCodepoint`, which is listed as damaged data. Such an error invalidates the instance, so the read's second try runs on a fresh one, and that one is closed as well when it fails the same way.

## Hours whose events share one timestamp

A seal sorts the hour in slices cut between timestamps, so events of one timestamp are always one slice, however many they are. 1.5 merges a sort that spilled in steps of 122,880 rows, which takes more memory than 1.4.1's: such an hour could fail at both the seal's limit and the retry's. 1.4.1 failed at the first limit as well for many of them.

`planSeal` now notes the timestamps that fill a slice or more, which are the quantiles that come up twice. The rows of such a timestamp need no sort, so they are read as they are stored, and only the rest of the slice is sorted. Both go to the same part, so there are as many parts as before. The order of events with equal times was never fixed by the sort, and nothing relies on it. It differs from 1.4.1's in ordinary hours too, and the sizes of row groups shift a little.

Measured on bench-a in a 2GB container, at the seal's first limit, with hours of 128MB and 256MB:

| Events | All at one time | Half at one time | One time beside spread ones | 1.4.1 at the first limit |
| --- | --- | --- | --- | --- |
| 1KB | 3.7s, 7.0s | 4.1s, 8.2s | 4.2s, 8.5s | fails for one time at both sizes, half at 128MB, beside at 256MB |
| 4KB | 4.1s, 6.9s | 4.2s, 7.6s | 4.3s, 7.3s | fails for one time at both sizes, half at 256MB |

Hours with many timestamps of about a slice each, with thousands of small ones and with spread ones have the same row groups, parts, order and time as before.

## Memory against 1.4.1

The least `memory_limit` that each statement needs, searched for on both versions, on bench-a, without spilling except for the seal. Open hours were measured at 1KB, 4KB and 32KB with the statements' threads as derived, sealed files at 1KB, 4KB, 32KB in `message` and 32KB in `attributes` on one and two threads.

- **Sealed reads** need the same or up to 2MB more on one thread (`keys_term` at 1KB and 4KB, `keys_all` and the newest rows by 1MB), and up to 4MB more on two (`keys_term` at 32KB, 321MB to 325MB). Counts, facets, the histogram and the page fetch need the same. `facet_scan` did not change, so #240's calibration was not repeated.
- **The open hour** needs 13MB instead of 10MB for the newest rows at 1KB and 114MB instead of 112MB at 32KB. Everything else needs the same or less. All of it is far below the derived limits (128MB, 537MB at 32KB): the most is the count at 32KB, 205MB.
- **Replaying one large transaction** needs 10MB at 1KB, 15MB at 4KB and 77MB at 32KB. 1.4.1 has no figure for it: it aborted the process in each of 6 runs while a replay ran out of memory (`Segment tree index not found for row number`), where 1.5.6 returned the error.

The searches above ran on files opened fresh. On rows that the running instance wrote and checkpointed itself (see the next section), a page of 16 rows by time needs 102MB instead of 5MB at 32KB. That is below the 110MB that the newest 50 rows need on both versions. At 1KB and 4KB, and for every other statement, the need is the same or less, or up to 3MB more (the newest rows at 1KB, 11MB to 14MB). These, too, come from the full search for the least limit.

Every read path of #173's harness, run once at the server's derived limits, passed on both versions, 55 of 55. One retried on 1.5.6 (the sampler, 32KB in `attributes`).

## Checkpointed rows are read in whole blocks

A filtered read of rows that the same instance has checkpointed reads every string of each block of 2,048 rows, also when one row matches. 1.4.1 read only the matching rows. Reading DuckDB's source gives the cause: a checkpoint in 1.5.6 builds each column anew and appends its segments to the column's segment tree directly (`column_checkpoint_state.cpp`), so the column never learns its compression function, and without one `StandardColumnData::Select` falls back to a scan of the whole block. 1.4.1 went through `ColumnData::AppendSegment`, which sets it. DuckDB's main branch still has the same line on 2026-12-27. The files are the same: either version reads a file that either wrote at the same speed, once it is opened again.

Read on one thread, 5,000 rows of 32KB, best of 5:

| Read | 1.4.1 | 1.5.6 | 1.5.6, file opened again |
| --- | --- | --- | --- |
| 16 rows by row number | 0.003s | 0.11-0.15s | 0.003s |
| 16 rows by time | 0.004-0.005s | 0.10-0.16s | 0.006s |

**The seal** reads the open segment in slices by time, so it met this in each slice. `checkpointAtFreeze` now opens the writer's database again after its checkpoint. No new read runs on that instance then and the reader is not open yet, so it stops no search; it waits only for rows a search was given before the freeze, for as long as that search takes to read them. After a checkpoint that failed without invalidating the database it stays as it is, since the WAL would have to be replayed. A reopen that fails fails the seal, which is tried again. Seals of one hour, medians of 3 on bench-a:

| Events | 1.4.1 | 1.5.6 | 1.5.6 with the reopen |
| --- | --- | --- | --- |
| 400,000 of 1KB | 28.2s | 28.7s | 28.7s |
| 100,000 of 4KB | 30.5s | 37.0s | 31.7s |
| 10,000 of 32KB | 20.1s | 37.3s | 19.6s |

What is left at 4KB is the checkpoint at the seal's start, 5.9s on 1.4.1 and 8.7s now. It runs on one thread because of duckdb/duckdb#28847, which is the likely reason; two threads were not timed.

**Searches of the open hour** meet it as well. That is accepted: the open hour's database is not opened again after a checkpoint. Medians of 3 rounds in ms, through the executor at the server's limits, on 120,000, 40,000 and 6,000 events that the process wrote itself:

| Search | 1KB, 1.4.1 | 1KB | 4KB, 1.4.1 | 4KB | 32KB, 1.4.1 | 32KB |
| --- | --- | --- | --- | --- | --- | --- |
| 20 single events | 73 | 69 | 59 | 533 | 108 | 109 |
| page of one minute | 170 | 163 | 619 | 587 | 28 | 354 |
| page, UI | 181 | 186 | 602 | 600 | 544 | 541 |
| page, API | 183 | 170 | 616 | 630 | 359 | 389 |
| page, term | 515 | 416 | 1466 | 1406 | 2274 | 2135 |
| facets, term | 686 | 726 | 2032 | 1974 | 2189 | 2265 |
| histogram, term | 470 | 489 | 1349 | 1283 | 1429 | 1368 |
| export, term | 2126 | 2283 | 3366 | 3376 | 2480 | 2419 |

Through the server, medians of 3 rounds in ms for 32KB events, 260MB of them checkpointed by the running server:

| Search | 1.4.1 | 1.5.6 | 1.5.6 after a restart |
| --- | --- | --- | --- |
| 10 single events | 56 | 1,677 | 55 |
| page of a 5-second range | 55 | 224 | 53 |

Pages, a term, a level, an attribute, facets, the histogram, the count, an export and the peak memory are about the same or lower than on 1.4.1. A restart cures it until later rows are checkpointed: with 100MB more events after the restart, one round of three was slow again (1,735ms and 205ms). At 1KB and 4KB the two versions are level within the spread between rounds, which is wide: 10 single events at 4KB took 61 to 455ms on 1.4.1 and 50 to 447ms on 1.5.6, so a slowdown like the 59 to 533ms of the table above would not show there. The level and attribute pages at 1KB had higher medians on 1.5.6, with rounds of 308 to 809ms on 1.4.1 and 353 to 707ms on 1.5.6.

**Opening the file again** took 54ms for 100MB of events, 60ms for 400MB and 80ms for 1.5GB (4KB events, one run). The first searches after it read from the disk, on both versions: in 2 rounds, 20 single events at 1KB took 207 and 268ms on 1.4.1 after it instead of 63 and 77ms, and a page at 32KB 444 and 511ms instead of 348 and 356ms.

**Other ways around it.** By the source no setting avoids it. A run of statement shapes, optimizer settings and forced compressions on 4KB events found none that helped, but it says little, since it did not show the difference between the versions either.

## Speed against 1.4.1

On bench-a (2 CPUs, 4GB), at the server's derived limits for each event size.

- **Ingest** costs the same CPU, medians of 8 rounds in µs per event for the request and for storing: 1KB 56.9 and 105.6 on 1.4.1, 56.6 and 104.0 on 1.5.6; 4KB 180.9 and 200.2, 181.3 and 197.2; 32KB 902 and 828, 885 and 837. The check for UTF-8 is within 3%.
- **Sealed reads** that take under about 300ms, median change of 10 paired rounds: at 1KB between 16% faster and 5% slower (the whole page, +4.8%; the API page, +2.5%), at 4KB all faster or equal. 1.4.1 against itself moved the pages by up to 0.3%. Longer reads ran in one full round only, in which two runs of 1.4.1 differed by up to 23%, and showed nothing beyond that.
