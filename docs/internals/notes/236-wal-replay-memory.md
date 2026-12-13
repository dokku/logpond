# #236 perf: replay a segment's WAL within its memory limit

**Limit before the ATTACH.** Opening a segment attaches its two files, and the ATTACH replays their WALs. The connector used to set `memory_limit` and `threads` only after the ATTACHes, so the replay ran under DuckDB's default limit of 80% of RAM. It now applies them before the ATTACHes as well as after: the replay runs under the segment's limit and spills the rest to `{id}.duckdb.tmp`. The apply after the ATTACHes is now a full one (it sets or resets both values), since the instance is no longer at DuckDB's defaults by then. Every reopen goes through the same connector, so a reopen replays under the limit in effect: the 64MB of a closed window, or the seal's limit on one thread (`sealThreads`) when a sealing segment is reopened, for example on the seal's temp-cap retry.

**Measured locally** (macOS on Apple Silicon, 10 cores, with `TestWALReplayMeasure` and `-wal-replay-rows 3600000`; RSS on Linux, with jemalloc, may differ). The fixture is a full hour of about 1KB events, 3.6M rows, every one still in the WAL: a 3,599MiB WAL beside an empty database file. Each open runs in its own process on a copy-on-write clone, at the open segment's 128MB limit with the derived thread count. Peak RSS is read right after `OpenWith` returns. Three opens on each side, one at 64MB:

| | Open | Peak RSS after the open | Peak spill |
| --- | --- | --- | --- |
| Before (b4bc84f) | 11.4s (10.9-12.1) | 4,471MiB (3,720-4,480) | 1,730-1,805MiB |
| After | 10.4s (10.2-10.8) | 182MiB (182-183) | 1,915-1,942MiB |
| After, at 64MB | 10.1s | 118MiB | 1,952MiB |

One more after run with the free-space check in place: 182MiB peak RSS, 17.2s to open, with the machine under other load (load average 21).

The first background checkpoint after the open starts only after a write on a first open (a reopen starts it right away), so the harness writes one row. Measured once per side, it took 3.1s before and 3.7s after. Peak RSS after it was 4,483MiB before (the open's peak) and 317MiB after. That checkpoint's code is unchanged.

**The spill is not new disk use.** Before this change the `SET memory_limit` after the ATTACH evicted the same overflow to the same folder. A reopen empties the folder before it attaches (`finishReopen`), and recovery removes spill folders before the first open.

**No unlimited retry.** The plan first proposed retrying a replay that ran out of memory without a limit. It was dropped: a replay under a limit spills rather than running out of memory, so the retry would almost never run. When it did run, putting the limit back would need the same spill that had just failed. And an unlimited replay is the out-of-memory kill this ticket removes. A replay that cannot spill fails the open instead, which goes through the existing full-disk paths.

**DuckDB aborts on a replay that cannot spill.** With the limit before the ATTACH, a replay that runs past `max_temp_directory_size` usually fails the ATTACH with `TransactionContext Error: Failure while replaying WAL file ...: Failed to commit: failed to offload data block ... This limit was set by the 'max_temp_directory_size' setting.` The WAL is left whole, and a later open with room gets every row back. But in 7 of 20 runs (5 of 20 with `threads=1`), DuckDB 1.4.1 instead aborted the process inside the ATTACH:

```
libc++abi: terminating due to uncaught exception of type duckdb::InternalException: {"exception_type":"INTERNAL","exception_message":"Segment tree index not found for row number 16000\nSegments:Start 16384 Count 0", ...}
```

The old order (ATTACH with no limit, then `SET memory_limit`) failed cleanly in 15 of 15 runs, with `Out of Memory Error: failed to offload data block ...` from the SET. Both errors name `max_temp_directory_size`, so `diskspace.IsFull` and `duckdb.IsTempSpaceExhausted` match either one, but the replay's error is not an out-of-memory error. Repro: `go test ./internal/storage/duckdb -run ReplayCannotSpillRepro -v -wal-replay-abort-repro 20`, which runs each replay in a child process and reports how many aborted (7 of 12 in one run). It writes a 46MB WAL of about 1KB rows, then opens it at a 16MB limit with `SET max_temp_directory_size='1MB'` before the ATTACH.

**Free space checked before the replay.** Because of that abort, an open, first or reopen, checks the free space next to the files before it builds the DuckDB instance (`checkReplaySpace` in `openDB`). It needs the WALs' total size plus a tenth (DuckDB caps the spill at 90% of the free space) plus 256MiB. If there is less free space, the open fails with an error that wraps `diskspace.ErrDiskFull` and states the need, its parts and the free space. Recovery then defers the open and puts the id in `openPending`, and a runtime reopen leaves the segment broken with a full-disk `reopenErr` (`segment_unavailable`), as on a full disk. The check is skipped when there is no limit, when the WALs are at most half the limit (a limit that does not parse is checked), and where free space cannot be read. Taking the whole WAL as the spill errs on the safe side. Replays measured here spilled about half their WAL, but replayed rows can take more memory than their WAL (r1 review: 1.14 times), and a wrong guess crashes the process. The private replays use the same rule (`admitWALs` needs the WAL's size beyond the reserve).

**The check is stricter than before.** Before #236, the `SET memory_limit` after an unlimited replay needed room only for the real spill, about half the WAL. An open now needs about the whole WAL free, so a disk with between about half and all of a WAL's size free (2-4GB for a full hour of 1KB events) now defers an open that used to succeed. At startup a deferred open counts as a deferred recovery action: the disk level stays at flood and ingest, rehydrate and import are refused with `429 disk_full` until the space is there, even when free space is above the reserve. The retries cost one statfs each. A large WAL left behind usually means checkpoints kept failing, and a nearly full disk is one cause, so this band is reachable. The pause is the price of never starting a replay that can abort the process.

**The check is a snapshot.** Other writers can still use up space during a replay. Recovery reopens the open windows one after another, and the startup journal replay and the first writes start checkpoints that write an earlier segment's database file (about 3GB for a full hour) while a later one may still be replaying. A runtime reopen runs while ingest writes. The 256MiB margin does not cover a concurrent checkpoint; a disk that tight is already at flood for other reasons. The private replays (`FoldWALWith`, `CountFiles`) already replayed with their limit before the ATTACH, under a temp cap, so they can hit the same abort; `admitWALs` guards them the same way.

**Superseded notes.** In `144-disk-space.md` ("Blocked spill folder"), "DuckDB wrote nothing there during the replay" held only because the replay ran at DuckDB's default limit. In `165-flush-loss.md`, "a reopen at the same 64MB limit" replayed its WAL with no limit; only the instance after the replay ran at 64MB.

**Wide events, unchanged.** With events of about 67KB, the first checkpoint after a replay fails FATAL at 64MB (`failed to pin block`) in both orders, as in #165 and #138.

## Draft DuckDB issue (not filed)

Title: InternalException "Segment tree index not found" aborts the process when WAL replay cannot offload under memory_limit

DuckDB 1.4.1 (duckdb-go-bindings v0.1.21, go-duckdb v2.4.3), macOS arm64.

When an ATTACH replays a WAL that does not fit `memory_limit` and the replay cannot offload blocks because `max_temp_directory_size` is reached, the ATTACH usually fails with a TransactionContext error ("Failure while replaying WAL file ... failed to offload data block"). About one time in three it instead throws an InternalException that is not caught, and the process aborts:

```
libc++abi: terminating due to uncaught exception of type duckdb::InternalException: {"exception_type":"INTERNAL","exception_message":"Segment tree index not found for row number 16000\nSegments:Start 16384 Count 0", ...}
```

Steps, all on one connection of an in-memory database:

1. Write the WAL: `SET checkpoint_threshold='1TB'`, `PRAGMA disable_checkpoint_on_shutdown`, `ATTACH 'seg.duckdb' AS a (ROW_GROUP_SIZE 16384)`, `CREATE TABLE a.events (timestamp TIMESTAMP NOT NULL, service VARCHAR, level VARCHAR, message VARCHAR, host VARCHAR, source VARCHAR NOT NULL, attributes VARCHAR, raw VARCHAR)`, then 25 times `INSERT INTO a.events SELECT TIMESTAMP '2026-05-12 14:00:00' + to_microseconds(range + i), 'web', 'info', 'GET / ' || range, 'host', 'default', '{}', repeat('x', 900) || (range + i) FROM range(2000)` (a WAL of about 46MB), then close the database.
2. In a new process: `SET memory_limit='16MB'`, `SET temp_directory='seg.duckdb.tmp'`, `SET checkpoint_threshold='1TB'`, `SET max_temp_directory_size='1MB'`, `ATTACH 'seg.duckdb' AS a (ROW_GROUP_SIZE 16384)`.

Expected: the ATTACH fails with an error, as it does in most runs, leaving the WAL intact.
Actual: in 7 of 20 runs of exactly these steps (a standalone Go program; 5 of 20 inside Logpond's connector with `threads=1`), the process aborts with the exception above. With the limit set after the ATTACH instead, the `SET memory_limit` fails cleanly every time (15 of 15).
