# #241 Keep the bounded count parallel

**The cause.** `Executor.Count` counts an open segment with `SELECT 1 FROM events WHERE <filter> LIMIT n`, n being what is left of the guard (10,001 by default; alerts use `max(10001, threshold + 2)`). With `preserve_insertion_order` on, DuckDB's default and what the seal needs, DuckDB keeps a LIMIT in insertion order and picks one of two operators (`EXPLAIN ANALYZE`, DuckDB 1.4.1):

- Above 10,000 rows, `STREAMING_LIMIT`, which runs on one thread whatever `threads` is. A search of 200,000 events of 2KB took 1.00s, 1.02s and 0.97s at 1, 2 and 3 threads, where `count(*)` of the same filter took 0.35s at 3.
- At 10,000 rows or less with two or more threads, the batch `LIMIT`, which runs on every thread but reads every row: `LIMIT 500` read 99,500 + 97,288 rows (the whole segment) at 2 threads, against 52,384 + 2,048 rows with `STREAMING_LIMIT` at 1 thread. Such a limit only happens as the rest of a guard that earlier segments of the same count used up.

That is why the count's time for a small limit moved with the thread count before (0.26s at 1 thread, 0.50s at 2, 0.37s at 3 on 2KB).

**The fix.** With insertion order off, DuckDB plans a `STREAMING_LIMIT` that runs on every thread and still stops at its limit, for every n. `Connection.CountUnordered` (`internal/storage/duckdb/count.go`) runs the count, wrapped as `SELECT count(*) FROM (SELECT 1 ... LIMIT n)`, on a pool connection it pins: `SET SESSION preserve_insertion_order=false`, the count, then `RESET SESSION preserve_insertion_order` with a context the count's cancellation does not end. The setting is per connection with `SESSION`; a plain `SET` is instance-wide, and would also change the order of the writer's `INSERT ... SELECT` for late events and race the seal's own setting. If the `SET` or the reset fails, the connection's state is unknown and it is closed instead of going back to the pool (`conn.Raw` returning `driver.ErrBadConn`). `Manager.CountActive` answers as `QueryActive` does (not open, unavailable, reopening, broken); the two share the lookup and error mapping. `countSegment` uses it through an optional interface, like `activeBounds`; a source without it counts the limited rows in Go as before. Sealed segments are unchanged: their count runs on one thread on purpose (#173's sealed-read pool).

**Retries.** `Query`'s retry loop (torn reads beside a failed checkpoint, invalidated or reopened instances, its attempt and reopen bounds) is now `readRetrying`, which both use. Each count attempt pins, sets, reads, resets and closes its connection before it returns, so a retry never waits for a reopen while it holds a connection of the old instance, which the reopen's `drain` would wait for in turn. A count that finished on the old instance stands, as a `Query` result does. While it holds its connection the count is listed among the held reads, so a reopen that waits for it names it.

**Why not counting in rowid ranges.** The plan's other candidate counted with `count(*)` over growing rowid ranges of `events_keyed`, which is parallel without session state. Measured by hand it was about as fast at the cap, up to twice as slow on small limits at 2 threads, needed a one-thread fallback, a row-group accessor and a thread-count read, and changed behaviour: a count at the marks rather than at one moment, and a seal starting between two ranges counted 0. The user picked the session setting, to land after #236.

**Measured** with `measure241` (`internal/query/measure241_test.go`, build tag `measure241`) through `Executor.Count`, on main (6a7e60b) and on the change, best of 5, on an Apple-silicon Mac. Fixtures: 200,000 events of 1,900B random message and 2,100B random raw, expected at 2KB (row group 8,192, cap 3 threads at 128MB), and 400,000 events of 450B + 500B at 1KB (row group 16,384, cap 7); a term in 1% of events (sparse), another in the last 15,000 only (late), and the time filter alone (dense). Thread counts are set with the manager's `MaxThreads` and checked, since a `SET threads` does not hold across the pool's new connections. Counts were identical before and after, and equal to `min(count(*), guard)`, in every cell.

| fixture | case | threads | before | after | count(*) |
|---|---|---|---|---|---|
| 2KB | sparse, guard 10,001 | 1 | 1.00s | 0.95s | 0.95s |
| | | 2 | 1.02s | 0.50s | 0.50s |
| | | 3 | 0.97s | 0.35s | 0.34s |
| | sparse, guard 500 | 1 | 0.26s | 0.28s | |
| | | 2 | 0.50s | 0.15s | |
| | | 3 | 0.37s | 0.11s | |
| | late, guard 10,001 | 1 | 0.98s | 0.90s | 0.91s |
| | | 3 | 0.93s | 0.33s | 0.32s |
| | dense, guard 10,001 | 1-3 | 0.9ms | 0.5-0.6ms | 0.4ms |
| 1KB | sparse, guard 10,001 | 1 | 0.46s | 0.45s | 0.45s |
| | | 2 | 0.47s | 0.24s | 0.24s |
| | | 4 | 0.46s | 0.13s | 0.12s |
| | | 7 | 0.45s | 0.08s | 0.08s |
| | sparse, guard 500 | 1 | 0.06s | 0.06s | |
| | | 7 | 0.08s | 0.02s | |
| | late, guard 10,001 | 7 | 0.44s | 0.08s | 0.07s |

Late with guard 500 has to read nearly every row either way, so it is the same before and after (2KB 0.35 / 0.33s at 3 threads). Dense counts got faster at every thread count because one row comes back to Go instead of 10,001.

**Test fakes.** Two API test fakes embed `*segments.Manager` (`sealingManager`, `goneManager`), so they would pick up the manager's `CountActive` and count a segment they answer as sealing or gone. They, the unavailable fakes in both packages and the reopening one now have a `CountActive` with the same fault; `reopeningSource` embeds `unavailableSource` and needs its own, or it would answer unavailable. A fake without `CountActive` still counts through `QueryActive`.
