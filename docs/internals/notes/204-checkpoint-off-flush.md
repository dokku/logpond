# #204 Ingest never waits on a checkpoint

The soak in [204-soak-2kb-rerun.md](204-soak-2kb-rerun.md) (PR #213) is the measurement before this change: with 2KB events at 1,000/s, the open segment's checkpoints during a seal took 10-19s, the writer waited on each, and the 50MiB ring buffer (about 12s of 2KB events) filled and refused requests with `429 buffer_full`. This change takes checkpoints off the writer's path. The validation soak runs after it merges, and its figures go into PRD §8.2 and §8.6 and the 2KB section of `docs/soak-test.md` then.

## Why one file could not work

Experiments with DuckDB 1.4.1 through go-duckdb v2.4.3, about 2KB events and a 77MB WAL:

- A `CHECKPOINT` blocks every write to the same database, from any connection of the instance, for its whole length; even `BEGIN` and the appends wait, not only the `COMMIT`. A background goroutine running `CHECKPOINT` on the segment's one file would not help.
- A `CHECKPOINT` refuses to run while another write transaction is open.
- Two files attached to one instance: a checkpoint of one does not block writes to the other. While `CHECKPOINT` of one ran for 330-440ms, 82-117 insert transactions into the other committed, the slowest in under 5ms. A `UNION ALL` view over both counts every row, and the appender can target a named catalog.
- `sql.DB.Close` does not wait for a running checkpoint, and a second instance could attach the files and replay the WAL while the first was still checkpointing. Cancelling the context does not shorten a checkpoint either: it ran to completion and returned `Interrupted!` after.
- Rows past `memory_limit` spill to `<id>.duckdb.tmp`; the seal's existing steps over the view export every row of both files in timestamp order.

## What was built

- An active segment is two files, `<id>.duckdb` (catalog `a`) and `<id>.duckdb.b` (catalog `b`), attached to an in-memory DuckDB instance, with a `memory.main.events` view over both. Reads, facets and the seal go through the view; only the writer and the checkpointer name a file. An in-memory connection (an empty path) keeps the single `events` table.
- Writes go to one file until its WAL passes the checkpoint threshold; the connection then switches files and a checkpointer goroutine, on its own `sql.Conn` outside the read pool, checkpoints the full one.
- **The WAL cap.** A file's WAL may grow to 4 × the threshold while the other file's checkpoint runs. Past that, a write waits for that checkpoint, at most 30s, and every wait is counted. After 30s, or at once while checkpoints are failing, it writes past the cap, counts it, and logs a warning at most once a minute per file. It never stalls.
- **A failed checkpoint** is retried with a backoff from 1s to 30s. One that leaves DuckDB invalidated reopens the connection from the files, as before.
- **Stopping.** A reopen or `Close` sets a stopping flag, waits outside the lock for a running checkpoint, and only then closes the instance, so two instances never have the same files open. Inserts, reopens and freezes that arrive meanwhile wait and then re-check the connection's state. `Close` does not cancel the checkpoint, since that does not shorten it; the docs give a 60-second stop timeout instead.
- **Freeze (#208)** waits for a running checkpoint, and no checkpoint starts on a frozen connection, from a write or from the retry timer.
- **`ReleaseMemory`** runs on the checkpointer, so it never overlaps a checkpoint: it checkpoints the file not taking writes, switches, checkpoints the other, re-checks the freeze, then lowers the limit and evicts.
- The manager no longer calls `CheckpointIfDue` after an insert, and the shrink of closed segments after a flush runs in a single-flight goroutine, so `Flush` returns without waiting for either.
- A seal removes B's WAL, B, A's WAL and A, in that order.
- **Late Parquet.** Recovery seals a lone `<id>.duckdb.b` whose window is sealed, archived or lost, or has no catalog row and has closed, into `segment-<id>-late-<n>.parquet`. It folds B's WAL into B in a private instance, renames B once to `<id>-late-<n>.duckdb.b` (which reserves the number), exports with `attributes` marked `logpond_late` and `logpond_intended_segment` (an existing intended segment is kept), and inserts a sealed catalog row. Each step can be resumed after a crash; a WAL left behind by a crash between the fold and the rename is moved to the highest-numbered reserved file. With an active row and a local Parquet, the window's Parquet is registered first. A lone B for an open window is reopened as the segment.
- Four metrics: `logpond_segment_checkpoint_duration_seconds{result}`, `logpond_segment_checkpoint_waits_total`, `logpond_segment_checkpoint_wait_seconds_total` and `logpond_segment_checkpoint_over_cap_writes_total`.

## Divergences from the plan

- `SetMemoryLimit`, which #161's cap on open segments during a seal uses, is not routed through the checkpointer, so it can run beside a background checkpoint. It only sets DuckDB's `memory_limit` and does not evict; `ReleaseMemory`, which does evict, is routed. The validation soak runs seals beside checkpoints and shows whether that needs to change.
- The plan's troubleshooting item for the orphan check with both files is left to #144, which adds that check; no doc describes it today.
- `docs/dokku-deployment.md` sets the 60-second stop timeout with `dokku ps:set logpond stop-timeout-seconds 60`, besides the troubleshooting and release notes the plan named.
- `scripts/soak-analyze.py` prints the checkpoint failure and over-cap warnings with the seal lines, and summarises `checkpointed segment` durations when the log is at debug. The soak reads checkpoint durations from the `/metrics` scrape otherwise.
- The #165 flush-loss test writes 40 batches instead of 20, since each file holds about half the rows and checkpoints only fail at the larger row groups.
- **The switch rule.** The plan switched writes to the other file only if that file was not past the WAL cap. The checkpointer switches whenever the file being written is due, even onto a file that is past the cap and waiting out a backoff after a failed checkpoint. While one file's checkpoints fail, the other one is still checkpointed at every alternation; under the plan's rule the file being written could never be checkpointed, and both files would grow.
- **A failed late seal at startup** (the user's decision on the PR review) logs a warning naming the file, skips it and leaves it in place, so the next start tries again; startup goes on. The plan stopped startup, as the other recovery rules do for a bad Parquet.
- The stray-WAL rule never renames back a reserved late file whose late id already has its catalog row or Parquet, which would seal its rows twice; when every reserved file is sealed it leaves the files and logs.

## Reads beside a checkpoint that fails fatally

CI on the first push (run 48529429696) failed `TestManager_FlushLosesNoStoredEvent`: a count after the last flush read 180 of 440 stored events, after checkpoints of both files had failed with `FATAL ... failed to pin block`. Nothing was lost on disk. A read that runs beside a checkpoint which fails fatally can come back from DuckDB short, with no error: the rows of the file being checkpointed are missing. Reads that start after the failure get DuckDB's "database has been invalidated" error, and the reopen brings every row back from the files and WALs. Reproduced at 48MB on macOS, where 64MB does not fail: the timing showed the short read starting right after the checkpoint started and returning just before it failed. Before #204 the checkpoint ran inside `Flush`, so a count after `Flush` never overlapped one.

- `Connection.Query`, which `Manager.QueryActive` now uses, checks the background checkpoints a read ran beside. DuckDB computes the whole result before `QueryContext` returns, so the check runs right after it: it waits for a checkpoint the read ran beside to end (reads already wait for most of a checkpoint), and if that checkpoint invalidated the database it discards the result and reads again once the reopen is done. A read that fails because the database was invalidated or reopened under it is retried the same way, up to four attempts in all.
- On the way, a second fault: the reopen closed the old `sql.DB` while a read still held one of its connections. `database/sql` closes a connection in use only when it is released, and the DuckDB instance lives until its last connection closes, so the new instance attached the files while the old one was still open, and tearing the old one down crashed DuckDB (`SIGBUS`). Retried reads made it frequent; it was possible before for any read held across a reopen. A reopen and `Close` now wait for the old pool's connections to close, for at most 30 seconds, so rows a caller never closes cannot stop ingest for good.
- A checkpoint that invalidates the database now sets the stopping flag in the same critical section that records its result, and `Freeze` waits for a reopen in progress, so a seal never starts on an instance that is about to be closed (PR review finding 1).
