# #453 DuckDB 2.0.1

Logpond moves from DuckDB 1.5.6 (`github.com/duckdb/duckdb-go/v2` v2.10506.0) to 2.0.1 (v2.20001.0). This file has what changed in DuckDB and what Logpond does about it.

## Files and the way back

DuckDB 2.0 writes new database files in storage version 69 by default. 1.5.6 opens versions 64 to 68, so with that default an open hour could not be opened again after going back. Every instance now sets `storage_compatibility_version=v1.3.0`, so new files have version 66. 1.5.6 wrote version 64 by default, but 2.0.1 needs far more memory for a checkpoint of such a file (see below). From version 66 on the WAL's header has two more fields, which `wal_scan.go`, the reader that sizes a replay, now knows.

An open hour and its WAL were written, killed, opened, added to and killed again, first by 1.5.6 and then by 2.0.1 and the other way around. Every row count and every checksum over all columns was the same. v0.1.4, with 1.4.1, also opened the database files and the WAL that 2.0.1 left, with the same checksum. A Parquet file that 2.0.1 wrote reads the same in both. `storage_format_453_test.go` keeps this: a new file has version 66, and an open hour that 1.5.6 left behind (`testdata/open-hour-1.5.6.*`) opens with its WAL and keeps its version through a checkpoint.

This was run on the event layout before #394. With #394 v0.1.4 cannot store in an open segment or read a sealed one of this release, so users have no way back to it whatever DuckDB writes (see the upgrade notes in `RELEASE-NOTES.md`). What is left is going back to a build of main with 1.5.6.

After going back, 1.5.6 does not trust the statistics of files that 2.0.1 sealed (see `created_by` below), so it reads them in searches it could have skipped them for. The answers are the same.

## Times

**`epoch_ms` rounds.** 1.5.6 cut a time to the millisecond, 2.0 rounds it. The histogram, the minute counts stored at a seal and the match cache all used it, and compare it with Go's times, which are cut. An event in the last half millisecond of a minute was counted in the next one, and a cached search could leave out an event between two pages. All of them now use `duckdb.EpochMsSQL`, `epoch_us("timestamp") // 1000`, which gives what 1.5.6 gave. Counts that are stored already stay right. Before 1970 the division goes toward zero and `UnixMilli` down, so the cursor of a cached page left out events there, with 1.5.6 too. Go now takes the cursor's time from `duckdb.EpochMs`, which divides as the SQL does. The SQL was left as it is, so that no count changes. For the same reason a histogram's bars before 1970 are one bar late, as they were with 1.5.6.

**`epoch_ms` fails on other timestamp types.** `SELECT epoch_ms(TIMESTAMP_NS '2026-05-12 10:00:00.999')` gives `Unimplemented type for cast (INT64 -> INT64)`, and so do `TIMESTAMP_MS` and `TIMESTAMP_S` (duckdb/duckdb#29262, open). An imported file with such a column could not be searched with a histogram. `EpochMsSQL` avoids it.

**Casts from nanoseconds round.** The cast of a `TIMESTAMP_NS` to microseconds cut, and now rounds, while the text of the file's statistics is still cut. The rule that skips files by their statistics could then have skipped a file with a matching row. Statements now read such a column through `query.MicrosSQL`, which rounds down, so rows and statistics agree again. Before 1970 that is the microsecond before the one that 1.5.6 gave, which cut toward zero and did not agree with the statistics: `logpond read` would have left out the events at the end of such a file. A nanosecond column with a zone has a new type, `TIMESTAMPTZ_NS`, which the rule, searches and `logpond read` now accept as they did when it was read as microseconds. `epoch_us` does not take the type, so the startup check of a sealed file without a catalog row reads the column through `duckdb.MicrosAnyTypeSQL`. `time_types_453_test.go` puts each timestamp type, in 1969 and 2026, through an import, searches, histograms, cached pages, a recovery and `logpond read`.

## Imported files

- A column whose every value is null and that has no type is described as `"NULL"`, not `INTEGER`. Such a column is still read as NULL, and the extra query that told it from a real integer is gone.
- A footer whose root names fewer columns than the file has is now refused by DuckDB, so an import refuses it as damaged. 1.5.6 read it without the columns that were left out. A search skips such a file with a warning if an older version imported it.
- Damaged data has a new error type, `Data Corruption`, which the driver does not know and gives as `Invalid`, and new texts. `unreadable.go` lists them. `TestUnreadable425_DuckDBTexts`, run once with 1,500 damaged files for each of the six codecs instead of 60, found no text that is not listed. Two new texts are left out of `passingErrors` on purpose: `Could not stat file` comes only from opening a database as a memory map, and `Failed to open file` only from the file functions of the C API. Neither is used to read a Parquet file.

## `created_by`

The rule trusts the numbers in the statistics only of DuckDB versions it was tested with. It now trusts 2.0.1, 1.5.6 and 1.4.1. `testdata/rule-duckdb-1.5.6.parquet`, written by 1.5.6, goes through the same tests, so hours sealed before the upgrade are still skipped.

## Background work

**Async threads.** Every instance of 2.0 starts four threads for each CPU beside its own, to read and write in the background (`async_threads`). Five instances had 200 of them on a laptop with 10 cores, where 1.5.6 starts none. Logpond has an instance for each open hour and each request, plans memory by the threads it gives them, and checkpoints on one thread. Every instance is opened with `async_threads=0`, and DuckDB then works on the statement's threads, as before.

With them, a read of several files also opened the next ones ahead of it and held their footers. `logpond read` of five or six files with footers of 40MB ran out of memory in 60 of 60 runs in a trial merge with #422, against 2 of 120 with 1.5.6. This is not the cause that #455 suspects. 2.0.1 has a new `EvictObjectCacheEntries`, which looks at the memory in use again before it gives up, and with `async_threads=0` none of 120 runs failed.

**Prefetching.** 2.0 prefetches local Parquet files as well as remote ones, which holds each column chunk a second time, compressed. Sealed reads then need more than the executor counts for them. The least `memory_limit` on files of about 100MB, one thread:

| Statement | Events | 1.5.6 | 2.0.1 | 2.0.1 as Logpond sets it |
| --- | --- | --- | --- | --- |
| Count with a text filter on `raw` | 1KB | 13MB | 17MB | 13MB |
| | 4KB | 68MB | 84MB | 68MB |
| | 8KB | 202MB | 243MB | 202MB |
| Newest 50 rows | 4KB | 49MB | 63MB | 48MB |
| | 8KB | 343MB | 424MB | 343MB |
| Four rows by number | 4KB | 102MB | 135MB | 102MB |
| | 8KB | 337MB | 419MB | 337MB |

`disable_parquet_prefetching=true`, set on each connection, takes this away. The facet and histogram statements, and two threads, gave the same picture. No existing test showed it, so `parquet_prefetch_453_test.go` reads a file under a limit that prefetching goes over. What either setting does to speed is not measured.

**Syncs.** The libraries that the Go driver links show what each version calls. On Linux 1.5.6 called `fsync` and 2.0.1 calls `fdatasync`, which leaves out only metadata that reading the file does not need. On macOS both call `fsync`. The source of 1.5.6 has `F_FULLFSYNC` for macOS, but nothing defines the macro it stands behind, and 2.0.1 uses it only with `fsync_mode=FULL`. So a power loss on macOS can lose the last writes, as before.

**Chunks that are all NULL** are no longer read when the file's statistics say so (`AllValuesAreNull` in DuckDB's `column_reader.cpp`). A file from elsewhere with false statistics of that kind gives NULL without an error, where 1.5.6 read the values. DuckDB has no setting for it. For a version 2 file whose footer wrongly says that `message_at` is all NULL, #394 noticed the claim when it read a value, and no value comes any more: a filter on `raw` found 55 rows instead of 600, without a warning. The user accepted this on 2026-12-31, since Logpond never writes such a footer. Three tests of #394 expect it now: `TestRawForeign394_FooterOnDiskThatSaysWholeLines`, `TestRawForeign394_OffsetTypes` and `TestSealedNeed394_FalseOffsetStatistics` compare such a file with one whose offsets really are NULL. A footer that wrongly says that the offsets are below 0 is noticed as before, and the same tests cover it for imported and rehydrated files and `logpond read`. So the code that drops a claim and runs the statement again (`splitFound`, `wholeLinesOnly`) is still reached.

## Memory of open segments

The least `memory_limit` for opening a file with a WAL, and for opening and checkpointing it, searched for on both versions on a laptop:

| WAL | Replay, 1.5.6 | Replay, 2.0.1 | With checkpoint, 1.5.6 | With checkpoint, 2.0.1 |
| --- | --- | --- | --- | --- |
| 1 transaction of 100 events of 32KB | 12MB | 8MB | 16MB | 8MB |
| 1 of 400 of 32KB | 31MB | 28MB | 36MB | 28MB |
| 8 of 50 of 32KB | 9MB | 5MB | 36MB | 29MB |
| 60 of 50 of 20KB | 8MB | 4MB | 93MB | 86MB |
| 60 of 200 of 5KB | 8MB | 5MB | 31MB | 25MB |
| 16 of 1,000 of 1KB | 8MB | 5MB | 8MB | 5MB |
| 128 of 1,000 of 1KB | 9MB | 7MB | 9MB | 7MB |
| 200 of 1,000 of 300 bytes | 10MB | 7MB | 10MB | 7MB |

- The first replay into a file with no rows needs about 4MB more than the transaction's size now, where it needed 4MB in all (200 events of 32KB: 4MB to 15MB). `limits.ReplayNeed` was above the need in every case, so it stays.

**Compression.** To choose a compression method, a checkpoint tries several on the strings of a row group. For files before version 66 these are dictionary and FSST, which collect strings as they go. 1.5.6 kept them outside `memory_limit`, and 2.0.1 counts them. In the format of 1.0 storing and checkpointing then needed 38MB instead of 13MB for 1KB events of random letters, and 104MB instead of 22MB for 4KB events, which is more than an open segment can have. A failed checkpoint invalidates the database, so this had to go. `TestSeal_TempCapRetriedAtOpenLimit` showed it, in 11 of 20 runs.

From version 66 on one method, `DICT_FSST`, replaces both and needs less than 1.5.6 did. The files are about as large. A file that 1.5.6 left open keeps version 64, so both old methods are turned off (`disabled_compression_methods`), and the rest of that one hour is stored uncompressed. The least `memory_limit` for storing events and checkpointing every 32MB, and the size of the files:

| Events | 1.5.6 | 2.0.1, new file | 1.5.6, hour half full | 2.0.1, the same hour |
| --- | --- | --- | --- | --- |
| 150,000 of 300 bytes, log text | 8MB, 16MB | 6MB, 17MB | 8MB, 32MB | 6MB, 78MB |
| 80,000 of 1KB, log text | 8MB, 22MB | 6MB, 22MB | 8MB, 43MB | 6MB, 107MB |
| 80,000 of 1KB, random letters | 14MB, 112MB | 8MB, 103MB | 14MB, 206MB | 8MB, 229MB |
| 20,000 of 4KB, log text | 14MB, 21MB | 10MB, 20MB | 14MB, 50MB | 10MB, 134MB |

**ZSTD.** The format of 1.3 also allows ZSTD, and 2.0.1 considers it on its own for a text column whose values average 4,096 bytes or more (`zstd_min_string_length`). It wins for larger values: columns of 4,096, 8,000 and 8,192 bytes were stored with `DICT_FSST`, and those of 16,384 and 32,768 with ZSTD. It packs 2,048 values as one stream, and reading one unpacks all before it. #453 was merged with it on, and the measurements on bench-a (2 CPUs) found it. The user decided on 2027-01-01 to turn it off, with the same setting as the other two. In no release was it on.

| Events of 32KB | 1.5.6 | 2.0.1, ZSTD on | 2.0.1, ZSTD off |
| --- | --- | --- | --- |
| Seal of 16,000 events | 14.5-15.9s | 58-62s | 14.2s, 14.6s |
| Seal of 64,000 events, one run | 59.5s | 174.9s | 60.0s |
| Open 10 single events of the open hour, one after the other | 32ms | 2,119ms | 55ms |
| Newest page of the open hour | 17ms | 222ms | 26ms |
| Least `memory_limit` to store and checkpoint, random text | 93MB | 42MB | 42MB |
| Open file for about 250MB of events | 249MB | 78MB | 249MB |

The least `memory_limit` for storing random letters with a checkpoint about every 32MB, searched for on a laptop:

| Events | 1.5.6 | 2.0.1, ZSTD on | 2.0.1, ZSTD off |
| --- | --- | --- | --- |
| 2,560 of 32KB | 83MB | 70MB | 70MB |
| 640 of 128KB | 100MB | 100MB | 70MB |
| 320 of 256KB | 100MB | 100MB | 69MB |
| 96 of 1MB, 2 at a time | 146MB | 105MB | 139MB |
| 96 of 1MB, 8 at a time | 170MB | 122MB | 163MB |
| 24 of 4MB | 157MB | 114MB | 149MB |

So events of 1MB and more need more than with ZSTD on, and no size needs more than with 1.5.6. These figures are from before the next part.

**Merging row groups.** With the limits for 1KB events (128MB, a checkpoint every 64MB) a burst of 1MB events ran out of memory in a checkpoint after 160 events, and after 224 with ZSTD on. Neither the WAL nor the size of an event was the cause. Every checkpoint leaves a part-filled row group, and the next one merges those at the end of the file. From 2,048 rows on DuckDB does that only when it doubles the first of them, but below that it does it each time. A file of 1MB events stays below 2,048 rows for a long time, so every checkpoint read and rewrote all of it, with the rows in memory together. The least `memory_limit` for one file's checkpoints with 64MB of WAL each, searched for in a Linux container:

| Events, each with its line and message | 1st | 3rd | 6th | 6th or later, not merged |
| --- | --- | --- | --- | --- |
| 32KB | 22MB | 22MB | 78MB | merged as before |
| 256KB | 37MB | 138MB | 343MB | not measured |
| 1MB | 35MB | 137MB | 340MB | 35MB |
| 4MB | 35MB | 140MB | 342MB | not measured |

With the message alone, 1MB events need 69MB for the first, 137MB for the third and 340MB for the sixth, and 69MB for the sixth when nothing is merged.

`row_group_merge.go` turns the merge off (`max_vacuum_tasks=0`) for a checkpoint when twice the text of 2,048 events as large as the file's largest, and 4MB, are more than the limit. The size of an event here is its stored text, which counts the line and the message where both are kept. So merging is off from 14.6KB at 64MB, which an open hour has while another seals, 30KB at 128MB, 61KB at 256MB and 130KB at 537MB, the limit for 32KB events. The size comes from the file's column statistics, which takes one read of one row (about 1.5ms) and is still there after a restart. So events of 1KB to 32KB with the limits for their size are merged as before. Folds of a WAL in their own instance never merge. Nothing gets a higher limit, so this also holds on a host with no memory to spare.

The first version compared the text alone with the limit, and bursts just below that still ran out, as they do on main. DuckDB puts strings of 4,096 bytes and more into blocks of 256KB and starts a new one when the next doesn't fit. Two blocks in a row hold more than one block of text, so the blocks are at most twice the text. The least limit for bursts of 5,000 messages and more, merged every time:

| Message | Text of 2,048 | Least limit |
| --- | --- | --- |
| 15,600 bytes | 32MB | 36MB |
| 31,000 bytes | 63MB | 70MB |
| 52,500 bytes, 4 in a block | 108MB | 137MB |
| 62,000 bytes, 4 in a block | 127MB | 137MB |
| 131,000 bytes, 2 in a block | 268MB | 275MB |
| 135,000 bytes, 1 in a block | 276MB | 500MB |

Bursts of 5,000 messages and more just below and just above the new size, at each of the four limits, and of the sizes that had failed, had no failed checkpoint.

A row group that is not merged can take up to 280KB beside its rows. After one event of 100KB, 999 of 1KB with a `storage.checkpoint_threshold` of 1KB left 501 row groups and 139MB, against 2 and 6.8MB when merged. So background checkpoints merge as before when the threshold is below 4MB. About 200MB of 1KB events after one of 100KB, in one file:

| Threshold | Random text, merged | Not merged | Log text, merged | Not merged |
| --- | --- | --- | --- | --- |
| 1MB | 223MB, 13 groups | 201MB, 190 groups | 68MB, 43 groups | 107MB, 200 groups |
| 4MB | 192MB, 13 groups | 197MB, 50 groups | 69MB, 50 groups | 69MB, 50 groups |
| 16MB | 195MB, 13 groups | 195MB, 13 groups | 64MB, 52 groups | 64MB, 52 groups |

The derived thresholds are 32MB and more, or 16MB with a small explicit limit. Checkpoints before a seal and at a close, and folds, can have a small WAL too, but there is one for each seal, restart or reopen, and the file they would merge can be large. They go by the size of the events alone.

Bursts at 128MB, as checkpoints that ran out of all that ran:

| Burst | Before | After |
| --- | --- | --- |
| 320 of 1MB, line and message | 6 of 10 | 0 of 10 |
| 800 of 1MB, line and message | not run | 0 of 25 |
| 640 of 1MB, message alone | 6 of 8 | 0 of 10 |
| 2,560 of 256KB, message alone | 5 of 9, and 2 batches refused | 0 of 10 |
| 200 of 4MB, message alone | not run | 0 of 12 |

Raising the limit for a while was the other choice. It only moves the failure, as the need grows with the file, and a host without spare memory has nothing to raise it with.

What is left: with a threshold below 4MB, large events still run out of memory as on main. A checkpoint still holds a column of the events new in its WAL. With the message alone and a WAL of 128MB, twice the threshold, it needs 132MB. It then fails as before: the segment is reopened and nothing is lost. A commit that no longer fits is refused and tried again. The seal needs as much as before, 855MB for 160 events of 1MB, whether their row groups were merged or not. One event over the size turns merging off for the rest of its file; with 1KB events the file had the same size and row groups with and without one. The size adds up the longest value of each column, also when they come from different events, so ordinary events with long values in different columns can count as large. Each close and reopen then leaves a row group of its own: in the review of #457, three events of 32KB before each of 12 restarts left 12 groups and 16MB, against one and 0.8MB before #457. The user accepted that, since an hour rarely has that many restarts and the file goes away with the seal.

With 1KB, 4KB and 8KB events the open hour is stored with `DICT_FSST` either way, with the same need and size. In the profile of a slow seal 52% of the samples were in ZSTD's decompression. An hour that a build with ZSTD began opened with it turned off, took more events and sealed with the same rows, at 8KB and 32KB; what was stored with ZSTD stays so, and slow, until the seal. Sealed Parquet files are still compressed with zstd, which this setting does not reach.

The tests of #443 rely on a WAL that does not replay, or whose checkpoint does not fit, under a small limit. With the smaller need they no longer ran out, so their WALs are larger or have more transactions. Three of them, with stored events of 32KB, ran out only because the checkpoint unpacked ZSTD, and have other events since it is off. What they expect is the same.

With less merging some of them no longer ran out either, nor did four older tests of failed checkpoints (#165, #204), of which two skipped themselves and one passed without testing anything. Their events are larger now, or the checkpoint that has to fail runs under a lower limit than the writes. Those four now fail when no checkpoint does.

## A failed commit that was stored

2.0.1 can return an error for a `COMMIT` that it stored. The flusher would then try the batch again, and its events would be in the hour twice. It was found in `TestInsertBatch_CommitOutOfMemory`, in 3 of about 24,000 failed commits, each time while the other file was being checkpointed.

The cause is that DuckDB allocates the result of the statement only once the transaction is committed and its WAL is synced. The stack of the error, caught where it is thrown, is `Executor::FinishExecution`, `Executor::NextExecutor`, `PipelineExecutor`, `DataChunk::Initialize`: 2,048 bytes for the one column of `COMMIT`'s result. When something else has taken the memory by then, the statement fails with `failed to allocate data of size 2.0 KiB`, and nothing undoes the commit. To show it, a second connection lowered `memory_limit` to what was in use while the WAL of a plain table was synced, without a spill folder:

| DuckDB | Commits | Errors | Of them stored |
| --- | --- | --- | --- |
| 2.0.1 | 300 | 40 | 40 |
| 1.5.6 | 300 | 0 | 0 |
| 1.4.1 | 300 | 0 | 0 |

So no release of Logpond is known to have this. That the checkpoint is what takes the memory in Logpond fits all that was seen, but it was not caught in the act there.

**What Logpond does.** `insertFile` already reopened the segment after a failed `COMMIT` (#449), and the replay of the WAL decides what is stored. `Connection.rows` holds how many events each file has: every open counts them, and a store adds its own. After the reopen a file either has as many as before or as many as before and the batch. In the second case `InsertBatch` logs a warning and returns no error, and everything after it goes on as for any other store: the live tail gets the events, the journal marks them as stored, and events in a file from before #143 are marked as whole lines. The count is exact, since a commit is stored whole or not at all and nothing else is written between the commit and the count. It doesn't depend on which file it was, on a checkpoint in the reopen or on how DuckDB wrote the batch, as the size of the WAL would. An ordinary store adds one number. A `count(*)` for each file is added to every open and reopen, which took 0.2 to 0.3ms for 3.6 million rows on a laptop.

`TestInsertBatch_CommitOutOfMemory` ran 360 times with this and passed. One of its 16,080 failed commits was stored, and the warning shows that it was noticed. `commit_stored_453_internal_test.go` has the cases that do not depend on timing.

The reopen after a failed `COMMIT` is no longer cancelled with the store, as the commit itself isn't, so a stop that runs out of time waits for it.

**What is left.** When that reopen fails too, as for a full disk or too little memory, nobody knows whether the batch is stored. It is then an error as before: the events are tried again, or go to a late segment when the hour was closed for memory, and can be there twice. Losing them would be worse. A kill between the commit and the answer was and is at least once for events from the ingest journal, which warns about them at the next start (#166). In-memory connections, which only tests write to, return the error as it is.

**The same elsewhere.** Any statement can fail like this after it has done its work. A `CHECKPOINT` that reports such an error has emptied the WAL, so at most it runs again. A seal, a fold and a late export write a new file or repeat the work. The catalog is SQLite. A `SET threads=1` before a checkpoint can have taken effect although it failed: that checkpoint is then put off, and searches of the hour run on one thread until the next one that works. This was read in the code, not seen, and is left as it is.

## Query plans

`leaf_columns.go` (#394) matches the footer's figures to columns by position. The source of 2.0.1 still allows that: the columns of a hive folder, `file_row_number` and `filename` come after the file's own, a repeated name is renamed in place, leaves are counted in the order of the schema, and `column_id` is that count.

`EXPLAIN` prints operators in another form, and a join shows the bit test of `facet_positions` as a second condition beside the block's. The plans are still hash joins, and the two tests read the new form. The semi join on the block and the bit, which was a nested loop with 1.5.6 (43s at 8M rows) and served as the counterexample, is a hash join now, so the test's counterexample is a semi join on the bit alone.

## Crash workarounds

All of them stay:

- The commit gate, for duckdb/duckdb#30370, which is open. 2.0.1 still frees the rows of a failed commit in place.
- One thread for checkpoints and folds, for duckdb/duckdb#28847, which was merged on 2026-12-17, after 2.0.1.
- duckdb/duckdb#29842, merged the same day, is not in 2.0.1 either.

`cmd/soakseg` with `-services 0` divided by zero, which gave NULL and is an error now. It refuses the value.

## Still to measure

Nothing here says how fast 2.0.1 is. The user decided on 2026-12-31 to merge first and measure on bench-a afterwards:

- Storing 15,000 and 900 events a second of 1KB on 2 CPUs: checkpoint times and `429 buffer_full`.
- Replay, checkpoint and seal: time and memory with events of 1KB, 4KB, 8KB and 32KB.
- Searches against 1.5.6, in sealed and open hours, with prefetching and async threads on and off, among them opening a single event and a short time range with 32KB events.
- The least memory of sealed reads against `footer.need`, with filters on `raw` (#394).
- The memory runs of #173, the process's memory outside `memory_limit`, the crash runs of #449, and a soak.
