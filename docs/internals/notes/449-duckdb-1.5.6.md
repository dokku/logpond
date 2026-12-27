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

Raising the limit for the length of the commit was tried as well. Commits still ran out, since searches take the raised part too, and the raise reached 184MiB, which a small host does not have.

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

**A commit that fails part way is not undone.** When a commit runs out of memory while it appends, 1.5.6 keeps the columns it had finished (duckdb/duckdb#27764, fixed after 1.5.6). Later rows are then mixed up, without an error. With 1.4.1 the WAL no longer replayed instead. `insertFile` now reopens the segment after any failed `COMMIT`. What the failed commit left is only in memory, and the WAL ends at the last commit that worked, so replaying it brings back exactly the stored events. The error is not a refusal of the events: the flusher holds the batch and tries again as before, nothing goes to the dead letters, and the count of stores does not change.

**An instance no longer checkpoints as it closes, unless `Close` closes it.** That checkpoint would write what the failed commit left to the file, and it runs without an error to act on. So every segment is opened with `disable_checkpoint_on_shutdown`, and `Close` turns the checkpoint on again just before. The pragma cannot be left until the commit fails, since it can run out of memory then as well. `TestInsertBatch_CommitOutOfMemory` fails commits at 90 limits and compares every column of every event afterwards.

The replay needs memory by the largest transaction in the WAL, not by the WAL's size. A flush is capped at about 45MB, which needs 61MiB, below the 128MB limit of an open segment, so #445's limits don't close the hour for it. The other writes that can fail half way were read as well: a checkpoint puts its state in place with its last write and invalidates the database when it fails, which already led to a reopen; folds and late segments run in instances of their own on files that nobody else has open; a seal writes a new file.

**`geo` metadata.** 1.5 parses the `geo` text in a Parquet footer by default, outside the memory limit: a file of 26MB took 1.2GB. Every connection now runs `SET GLOBAL enable_geoparquet_conversion=false` in its init, and the import check refuses columns of the `GEOMETRY` and `GEOGRAPHY` types.

**Damaged text.** A damaged page can now give `INTERNAL Error: invalid code point detected in Utf8Proc::UTF8ToCodepoint`, which is listed as damaged data. Such an error invalidates the instance, so the read's second try runs on a fresh one, and that one is closed as well when it fails the same way.

## Hours whose events share one timestamp

A seal sorts the hour in slices cut between timestamps, so events of one timestamp are always one slice, however many they are. 1.5 merges a sort that spilled in steps of 122,880 rows, which takes more memory than 1.4.1's: such an hour could fail at both the seal's limit and the retry's. 1.4.1 failed at the first limit as well for many of them.

`planSeal` now notes the timestamps that fill a slice or more, which are the quantiles that come up twice. The rows of such a timestamp need no sort, so they are read as they are stored, and only the rest of the slice is sorted. Both go to the same part, so there are as many parts as before. The order of events with equal times was never fixed by the sort, and nothing relies on it.

Measured on bench-a in a 2GB container, at the seal's first limit, with hours of 128MB and 256MB:

| Events | All at one time | Half at one time | One time beside spread ones | 1.4.1 at the first limit |
| --- | --- | --- | --- | --- |
| 1KB | 3.7s, 7.0s | 4.1s, 8.2s | 4.2s, 8.5s | fails for one time at both sizes, half at 128MB, beside at 256MB |
| 4KB | 4.1s, 6.9s | 4.2s, 7.6s | 4.3s, 7.3s | fails for one time at both sizes, half at 256MB |

Hours with many timestamps of about a slice each, with thousands of small ones and with spread ones have the same row groups, parts, order and time as before.
