# #323 Keep invalid UTF-8 from failing an append batch

## What happened before the fix

PRD §7.2 describes `raw` as "the original NDJSON line as received", and `Extract` kept it byte for byte. Go's JSON decoder does not fail on invalid UTF-8 inside a string: it replaces each invalid byte with U+FFFD. So message, service, host, level, attribute keys and attribute values were already valid, and only `raw` held the invalid bytes. DuckDB refuses invalid UTF-8 in a VARCHAR. A probe of `InsertBatch` with one such row among valid ones, on both an in-memory and a file-backed connection, failed the whole batch whether the bad byte was in raw only (outside any string), in the message, in an attribute value or in an attribute key, all with `flushing appender: ... Invalid unicode (byte sequence mismatch) detected in segment statistics update`. No row was stored, and the connection still took the next valid batch.

The only ingest path is `POST /ingest/{source}` (NDJSON, a JSON object, gzip or not), which goes through `Extract`. Logpond has no plain-text, syslog or OTLP path. The other ways events reach a segment are the journal replay and generators (`cmd/soakseg`, `cmd/demodata`); imports and rehydrates copy Parquet that DuckDB has already validated.

The consequence through the real flusher and segment manager (probe in `cmd/logpond`, now `TestIngest_InvalidUTF8StoredWithItsBatch` and `TestRestart_InvalidUTF8JournalRecovers`, which fail before the fix):

- No event was lost, but ingest wedged. `Manager.Flush` returned the whole batch as unstored, and the flusher held it and retried it forever with its backoff (250ms doubling to 30s). While events are held nothing else is drained, so everything accepted afterwards waited in the ring buffer until it filled and every source got `429 buffer_full`.
- Live tail showed nothing from the batch, since it only gets stored events.
- At a stop the held batch went to the ingest journal byte for byte (`encodeEvent` keeps strings as they are). At the next start the journal is replayed before anything new, its chunk failed the same way and was held forever, so the wedge survived restarts until the journal was removed by hand.

## What was done

This diverges from PRD §7.2, which described `raw` as the line "as received"; the PRD row now says invalid bytes are replaced.

`Extract` makes the raw line valid UTF-8, replacing each invalid byte with U+FFFD. `utf8.Valid` is the fast path: a valid line costs that scan and the `string(line)` copy it already made. The replacement is per byte, like `encoding/json`'s decoder, rather than per run like `strings.ToValidUTF8`, so the raw line and the strings decoded from it hold the same number of replacement characters (`TestReplaceInvalidUTF8_MatchesJSONDecoder` checks it against the decoder for lone continuation bytes, bytes that never occur in UTF-8, cut-off and overlong sequences, UTF-16 surrogates and code points past U+10FFFF). The decoded strings are not touched again, since the decoder has already made them valid. Live tail, the journal and the stored row now hold the same text.

`decodeEvent` makes the journal's string fields valid the same way (attributes are decoded JSON, so they already are), so a journal written before the fix replays and a data dir stuck by it recovers on upgrade with no manual step. The journal's recorded event size is left as written; the buffer's hold is charged from the decoded event, so the few extra bytes per replaced byte are counted.

A body that is mostly invalid bytes grows when it is repaired: each replaced byte becomes three, in `raw` here and in the message already through the decoder. So such a request's events can take more than the roughly three times its in-flight reservation that [136-ingest-inflight.md](136-ingest-inflight.md) describes. That is the same accepted gap as its body of very short lines, and it is left as it is.

Measured on an M1 Pro (1KB line, `BenchmarkExtract`, 8 runs of 20,000): a valid line took a median of about 5.3µs before and 5.2µs after, within noise, and `BenchmarkRawCopy` puts `validUTF8` and the old `string(line)` within noise of each other (about 170ns). A line with one invalid byte went from about 7.4µs to 7.9µs, with one more allocation.

## Precedent

The shippers and stores that accept invalid UTF-8 replace it with U+FFFD rather than refuse it. Vector's JSON, native JSON, syslog and GELF decoders have a `lossy` option (`decoding.<codec>.lossy`, added in 0.31 per its release notes) that replaces invalid characters with U+FFFD before decoding. rsyslog's `mmutf8fix` replaces each invalid byte with a configured sequence. Go's `encoding/json` does the same when it decodes and encodes. Elasticsearch refuses a bulk item that is not valid UTF-8 (Jackson's `Invalid UTF-8 start byte`), and Loki refuses label values that are not valid UTF-8 with a non-retryable 400. Both leave the fix to the shipper. Logpond takes the lossy route so one bad line never refuses or blocks a batch.

## Other ways a batch can be refused for good

Probed through `Extract` and `InsertBatch` (each line beside a valid one):

- **Timestamps outside DuckDB's range fail the batch, with the same wedge.** Extract reads a number of 1e12 or more as milliseconds, so a Unix timestamp in nanoseconds (`1715524321000000000`) becomes year 54,364,771. DuckDB's TIMESTAMP stops at year 294246, so the appender refuses it with `conversion error: cannot convert 54364771`. The same happens for `9223372036854775807`, `-9223372036854775808` and `1e300`. Microseconds (`1715524321000000`) store as year 56332, wrong but accepted. Not fixed here; tracked in #324.
- Stored without trouble: escaped NUL bytes (`\u0000`) in a message and in an attribute key and value, control characters, escaped lone surrogates (`\ud800`, which the decoder turns into U+FFFD), a NUL after the JSON object, 5,000 levels of nesting (Go's decoder stops at 10,000 and the line is skipped), a `1e400` number (kept as text by `UseNumber`), a 30MB line (the body cap is 32MB, far below DuckDB's VARCHAR limit), and years 0000 and 9999.
- Every column but `timestamp` is VARCHAR, so DuckDB never parses the attributes JSON. Attributes that do not encode (a NaN) are already replaced by `logpond_attributes_error`.
