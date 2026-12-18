# #326 Isolate a batch the segment refuses for good

## What happened before the fix

A segment stores a batch in one transaction, so one row DuckDB refuses fails the whole batch. The flusher held it and retried it for ever: nothing after it was stored, the ring buffer filled and every source got `429 buffer_full`, and the journal written at a stop failed its replay at every start. #323 and #324 removed the two known causes in Extract; any other refused row would wedge ingest the same way.

## How the errors look

Probed against go-duckdb v2.4.3 and DuckDB 1.4.1. An `AppendRow` error is text only (the driver formats it with `%s`), so it carries no DuckDB error type: a year past 294246 gives `could not append row: conversion error`, invalid UTF-8 gives `Invalid unicode ...`. An appender `Close` error is a `*duckdb.Error` typed `Invalid` with its own prefix lost behind `Failed to append:`. A 300MiB row at a 64MB memory limit gives `could not allocate block ...`. So the type cannot be trusted and the classifier reads the message and the stage. DuckDB's `INTERNAL` errors, which invalidate the database, were not provoked on 1.4.1 (no cheap way found); the markers for them stand on the documented message forms.

## Classification

Only errors from the two appender stages (`AppendRow` and the appender's flush) are classified; every other error from a store (sealing, invalidation, open, checkpoint) passes through as before and holds the batch. `classifyAppendError` in `internal/storage/duckdb/poison.go` returns the error unchanged (transient) for an invalidated database, a cancelled context, an errno for a full or failing disk, or a transient marker (IO, disk full, file too large, I/O error, quota, read-only file system, could not write or read file, interrupt, fatal, transaction conflict, cancel, deadline). It returns a `PoisonError` that is retained (memory, internal) or known (conversion, out_of_range, invalid_input, invalid_utf8, type_mismatch, constraint), and otherwise an unknown `PoisonError`. Known reasons are matched on the message with balanced quoted spans removed, and when the quotes do not pair up (a value holding a stray apostrophe) only on the text before the first quote, so a value quoted in the message cannot fake a reason. Transient and retained markers are matched on the whole message, so an apostrophe in the data dir path cannot hide `No space left on device`. go-duckdb's own `internal error: please file a bug report` is retained, like DuckDB's `INTERNAL` errors. Anything not recognised is unknown, never known, so it gets the slow, evidence-based path. The default for an error outside the appender stages is transient, as the brief asked.

## Bisection

When a store fails with a `PoisonError`, the flusher stores halves of the batch, down to single rows. A single row with a known reason is set aside at once. A single row with an unknown or retained error is a suspect. Unknown and retained failures with nothing stored between them end the bisection after 2⌈log2 n⌉+1 failed flushes, so a store that is down for a reason not recognised costs that per retry and the batch is held, with nothing quarantined. A transient error at any point holds what is left. A bisection that runs past 5s pauses: what it has left is held without a failure log and the next retry goes on at once from where it stopped (the remaining parts are kept, not bisected again from the top), with the same failed-flush count and budget, so a store that is down and slow still ends in a held result with the usual backoff and log. A stop goes on past the pause to its own deadline.

A replayed chunk can have gaps where earlier attempts stored events, and the journal writes one INTENT attempt per run of consecutive sequence numbers. A part with more than 64 runs is split by runs first, so no store writes more than 64 INTENT records. Every attempt gets a STORED record, empty when nothing in it stored, so a kill leaves only the attempt in flight in doubt. Events set aside from a journal chunk are recorded by one STORED record under a new attempt number with no INTENT, where the plan had a one-event INTENT and STORED; the ledger reader takes a STORED without an INTENT as stored, an older Logpond too. The code is in `internal/ingest/isolate.go` rather than the planned `quarantine.go`.

## Suspects and the quarantine

The user chose evidence-based classification. A suspect waits in a quarantine of at most 16 events and a quarter of the ring buffer (one larger event fits into an empty quarantine, charged a quarter), charged against the ring buffer. It is retried alone with backoff 1s doubling to 30s (5 minutes for retained). The segment manager counts successful stores per segment and puts the segment id and count into the `PoisonError`. A retry counts as a failure only when it fails in the same segment and other rows stored there since the previous try; a failure in a new segment starts a new baseline. The first retry alone only sets the baseline, since failures inside the bisection that found the suspect are not a test of the row alone. An unknown suspect is set aside with reason `unknown` after 5 counted failures and at least a minute in quarantine. A retained suspect is never set aside. When the quarantine is full, a batch with a new suspect is held and retried as before.

A suspect that stores later is stored after newer events. That relaxes #165's rule that held events store before anything newer, for suspects only; documented in the troubleshooting page.

A single row failing for an unknown reason with nothing else stored gives no evidence either way. Not in the approved plan, found while implementing: such a batch would be held for ever, since no row in it ever stores. When the held events are exactly that lone row, nothing stored in its bisection and the quarantine has room, the next retry takes newer events with it once (a buffer drain, or the journal's next chunk while replaying), so other rows store and the row is quarantined. If they fail too, the store is down and the held set (the row and those events) is retried as usual; it never takes more. When the journal has no further chunk, the lone row is quarantined anyway, so a poison row at the end of a journal does not stall the start; this applies to a lone row only, so a store that is down at the end of a replay quarantines nothing from a larger chunk. A lone row that failed for lack of memory or with an internal error is quarantined at its next retry with nothing added (a retained suspect is never set aside). A candidate the full quarantine refused is held in its place before newer events, as #165 has it.

While the journalled lone row is held, the journal reads on for the evidence, so the row is lent like a suspect during that read: a segment set aside meanwhile does not count it lost. A journalled suspect or held event whose segment was set aside after a read failure is written to the journal again at a stop (and taken off pending first), so no path loses it; the journal is never removed while a suspect is lent.

At a stop, suspects are journalled after what is held, never set aside under the 10s budget. A suspect from a replayed chunk is lent out of the journal: its segment file stays until it resolves, `logpond_ingest_journal_pending_events` stays above 0, and the journal goes on reading from where it was (a read position that never moves back), so later segments replay this run and fully stored segments after a pinned one are removed. A segment set aside after read failures does not count events lent out of it as lost.

## Dead-letter folder

`<data_dir>/ingest-deadletter/`, NDJSON files named by time (`20060102T150405.000000000Z.ndjson`), rolled at 8MiB, at most 64MiB in all (D1: fixed, no config key). Each record has `time`, `reason`, `error`, `source`, `timestamp`, `raw`, and `raw_base64` when the raw line is not valid UTF-8, so the bytes can be recovered exactly. The folder's size is read from disk on each write, and the current file's size from the open file, so deleting files frees room without a restart and a deleted current file is never padded. A write that would pass the cap writes the prefix that fits; a record larger than the cap goes only into an empty folder. A failed or short write, or a failed fsync, is cut back so no partial record stays; a failed close after the fsync is logged, and the records count as written. Logpond never deletes from the folder. When it is full or a write fails, the rows are dropped, logged at error level and counted in `logpond_ingest_events_dropped_total` (D2: reuse the dropped counter), as the user decided; a bug that made every row refused would lose the rows past 64MiB, documented. The reason for invalid UTF-8 is `invalid_utf8` (D5). The folder is not in the disk reserve.

Modelled on Kafka Connect's `errors.tolerance` with a dead-letter queue, Logstash's dead letter queue (a size cap, then drop and count) and Elasticsearch's per-item bulk results, where a refused document does not fail its batch.

## Cost

The first flush of a batch, and of a journal chunk, is unchanged. Only a failed store pays. Measured with a real segment (in-memory DuckDB defaults, 20,000 small rows, one batch):

- One refused row among 20,000: stored in 0.12s with 29 flushes.
- All 20,000 refused: 53s with 39,999 flushes (2n-1, about 1.3ms a failed flush), paused every 5s. Newer events wait behind it meanwhile, and ingest answers `429 buffer_full` once the ring buffer fills.

The 64-run cap adds up to n/128 pieces on the failure path (about 156 for 20,000). The store counter per segment takes the manager's mutex separately from `widenFor`, on success only.

## Known limits

A sender that keeps sending the same unrecognised bad row drains at about 16 rows a minute (16 suspects, a minute each). Setting such a row aside at once when its message matches one already set aside (review R2-S4) was not done, by the user's decision; the lead files a follow-up. #330 later did it, for the same message in the same segment (see `330-repeat-unknown-rows.md`). A SIGKILL or out-of-memory kill loses suspects not yet journalled, with the ring buffer.

## Tests changed

`TestRestart_InvalidUTF8JournalRecovers` (#323) and `TestRestart_UnstorableTimestampJournalRecovers` (#324) made their first run fail and hold a batch with a real segment. With this fix that batch no longer holds, so they now write the old batch straight to the journal, as a stop before the fix would have, and check the replay as before.
