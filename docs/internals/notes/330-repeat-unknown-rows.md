# #330 Set aside repeated unknown bad rows at once

## Before

#326 sets aside a row that fails alone for a reason not recognised only after 5 counted failures over at least a minute, with at most 16 suspects waiting. A sender repeating the same such row drained at about 16 rows a minute; at 10 a second the quarantine filled, batches held and sources got `429 buffer_full`.

## Decision

The user's decision, from the question: "Same message, same segment": once a row is set aside with reason `unknown`, a later row in the same segment that fails alone with the identical error message is set aside at once. Ingest keeps flowing; a test sends many such rows.

## What identical means

The message is `pe.Err.Error()` of the row's `PoisonError`, compared byte for byte, with nothing stripped. A one-row write's message is `appending row 0: ...` or `flushing appender: ...`; the segment manager's `writing 1 events to segment <id>` wrapping is outside `pe.Err`, and the segment is matched on its own, by the failure's `pe.Segment`. The row index is always 0 for a row written alone and go-duckdb's own causes quote types, not values, so the only row-specific text left is a value DuckDB quotes. Stripping quoted spans would let two different bad values match, looser than "identical"; an exact match only errs the safe way, sending such rows through #326's evidence rule as before (16 a minute, documented as a limit). The bisection's one-row write and the suspect's retry alone both go through the same one-row `InsertBatch`, so their messages agree, and `internal/storage/duckdb/poison.go` is unchanged.

No real unknown error is known to test against: #326's probes against go-duckdb v2.4.3 and DuckDB 1.4.1 provoked only known refusals (conversion, invalid UTF-8) and retained ones (allocation), and every events column is VARCHAR or TIMESTAMP. So whether a real unknown failure's text repeats byte for byte cannot be checked in practice; the tests use the test store's synthetic message.

Only an unknown refusal (`!Known && !Retain`) is remembered or matched. A retained refusal (memory, internal) with the same text is still never set aside.

## The table

`repeatMessages` (`internal/ingest/repeat.go`) is a field of the Flusher, never shared, used only on the flusher's goroutine (`Run`, `shutdown`, `retrySuspects`, `isolate`), so it has no lock. Per segment id it keeps SHA-256 digests of messages, so a long message costs no more memory. At most 16 distinct messages per segment (the oldest forgotten first) and 4 segments (the least recently used forgotten first, with its messages): 64 digests, about 2KiB. Remembering a message already there only marks its segment recently used, so copies never fill the slots.

A message is remembered only when #326's evidence rule sets a suspect aside as `unknown` in `retrySuspects`, under the segment of that last failure, with a warn log line `rows failing alone with this error in this segment will be set aside at once`. A match marks the segment recently used. It lives in memory only: a restart forgets it and needs the evidence again. A seal or rotation needs no hook: a sealed segment takes no writes, so no failure names it, and it ages out; the first such row in a new segment needs the evidence again.

## Where it applies

"Fails alone" is `len(unstored) == 1` after a write: a one-row part, or with the real manager the single row of the last segment group of a part, a one-row write either way.

In `isolate`, such a row whose unknown message is remembered for its segment is set aside at once with reason `unknown`, before its failure counts against the bisection's failed-flush budget, and it resets that count to 0 as a stored write does. The decision needs the reset: a 64-row batch of matching rows has a budget of 2·6+1 = 13 and would otherwise be held after about 4 leaves, then drip at the held backoff, the outage the decision removes; only not counting the matched leaves is not enough, since the n-1 failed larger parts alone pass the budget. With it, the failures between two matched rows are at most ⌈log2 n⌉. It does not set `storedAny`, so a candidate with another message in the same bisection still needs a stored write to be quarantined. A pause carries the count in `bisectProgress` as before.

In `retrySuspects`, a suspect whose retry alone fails with a remembered message in the same segment is set aside at once, checked before the evidence rule's counting, so it needs no counted failures and no minimum age. Suspects keep their own retry schedule; nothing pulls them forward when a message is remembered.

At a stop, `shutdown` stores through `isolate`, so a matching row can be set aside then, as known refusals are; `retrySuspects` does not run at a stop, so suspects are still journalled and never set aside there. Journalled rows set aside this way go through `setAside` and `markDead`, so a replay resolves.

## Metrics

The reason stays `unknown` (same label and dead-letter record). A new counter, `logpond_ingest_events_deadlettered_repeats_total`, counts rows set aside this way; they are in `logpond_ingest_events_deadlettered_total{reason="unknown"}` too. The setAside error log (once per batch) is unchanged, so 10 such rows a second as lone batches log up to 10 lines a second, as known refusals do; no rate limiting.

## Dead-letter cap

Unchanged at 64MiB. A repeating sender now fills it at its own rate (10 rows a second of 1KiB lines in under 2 hours) instead of 16 rows a minute; past it rows are dropped and counted as before.

## Accepted risk

A store failing for every row with exactly the message of a row already set aside in the same segment would set every row aside (up to the folder's cap, then dropped and counted) instead of holding it. The store-wide errors known are transient or retained and never match; before anything is remembered such an outage still holds. `TestRepeat_StoreWideUnknownAfterRemembered` pins it, and the repeats counter is the signal.

## Tests

`internal/ingest/repeat_test.go`. `TestRepeat_SameMessageTenPerSecond` sets one row aside by evidence by hand before `Run`, then sets a 1-minute minimum age and sends a bad and a good row every 100ms for 3s into a 16KiB ring: the quarantine stays at 0, nothing is held, and the repeats counter equals the 30 bad rows. On the code before this change it times out waiting for the bad rows (checked). The test store gained `V` rows, which fail as unknown with a message of their own, and a `text` field that sets every failure's message.

## Divergences from the plan

None.
