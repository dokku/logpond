# #406 Store strings with a NUL byte whole

## Cause

go-duckdb v2.4.3 appends a Go `string` with `VectorAssignStringElement` (`setBytes` in `vector_setters.go`), which copies it with `C.CString` and calls `duckdb_vector_assign_string_element`. That call takes no length, so the string ends at its first NUL byte. DuckDB itself holds a NUL in a `VARCHAR` like any other character, in the table and in Parquet.

Parameters have the same fault: `bindValue` in `statement.go` binds a string with `BindVarchar`, again through `C.CString`, and an element of a bound `VARCHAR[]` goes through `CreateVarchar`. Reading is not affected, since the driver reads strings with their length.

## What was affected

- `message`, `service` and `host` were cut at the first NUL. One that starts with a NUL was stored as an empty string.
- `raw` was cut only when the line holds bare NUL bytes after its JSON object, which the extractor accepts. A NUL inside a string is the escape `\u0000` there. The live tail's id for such an event hashes the whole line, so it never found the stored row.
- `attributes` was stored whole, because its JSON escapes a NUL. DuckDB decodes the escape, so an attribute filter or facet compared the whole value with a cut parameter.
- `level` and `source` go through the same call, but cannot hold a NUL today: the extractor stores a level it doesn't know as `info`, and a source's name is checked by the config.
- Every filter operator, long free-text terms, the cursor of a page sorted by a core column, facet candidates and the level counts behind the histogram bound cut values. Short free-text terms and wildcards already wrote a NUL as `\x{0}` in their pattern. Field names holding a NUL are refused by `fieldpath`.

## What was done

`appendRow` in `internal/storage/duckdb` passes a string that holds a NUL to the driver as `[]byte`, which it appends with its length, and DuckDB takes for a `VARCHAR` column. It looks at every value of the row rather than at named columns, so a column added later is covered. A string without a NUL takes the same path as before, after one `strings.IndexByte` over it.

A `[]byte` parameter does not work for queries: it binds as a `BLOB`, and comparing a `VARCHAR` with it casts the column. `textArg` in `internal/query/text_param.go` binds a value that holds a NUL as hex and writes `decode(unhex(?))` for it. Every other value keeps the plain `?`, so its statement is unchanged.

The search export, `logpond read --format csv` and the audit export share one guard against cells a spreadsheet would run as a formula, `csvcell.Safe`, which looks past leading NULs. A message such as `\u0000=HYPERLINK(...)` used to be stored empty and is now exported whole, and a spreadsheet that drops the NUL would see a formula. The audit export had the gap already: the username of a failed sign-in is recorded as typed, and anyone can type one.

The text format of `logpond read` writes control characters (C0 except tab, DEL and C1) as escapes, in the style it already used for a newline: `\r`, `\x1b`, `\u009b`. A NUL made GNU grep treat the output as binary, and an escape sequence reached the reader's terminal. A backslash is not doubled, as before, so the text format can't be decoded back; JSON and CSV hold the text whole.

Nothing is escaped or replaced, so no stored form had to be chosen: the stored strings equal the event the live tail publishes. #394 compares a line with its message as stored, which is now the message as extracted.

## Filters on timestamp

A `timestamp` value with a NUL answered 200 before the fix, because the driver cut it, and 500 with the SQL in the error after it. The same 500 came back already for any value DuckDB does not read as a time, and for every operator that compares text (`contains`, `starts_with`, and `eq` and `in` without `case_sensitive`), since `LOWER` and `contains` take no timestamp.

`CheckTimestampFilter` refuses these before the query runs. DuckDB reads more than RFC 3339: a date alone, a space for the `T`, no zone, a zone name, `epoch`, `infinity`, a year BC. A Go parser would refuse some that work today, so DuckDB is asked with `TRY_CAST(v AS TIMESTAMPTZ)`, on a small in-memory instance (8MB, one thread) that takes nothing from the sealed-read pool. A NUL and a value that is not a string are refused without asking.

That instance serves one caller at a time, so a check must not hold it long: a million values with zone names took 13 seconds, and everyone else's check waited.

- A filter may compare `timestamp` with 1,000 values of at most 100 bytes each. The longest zone name makes a time of about 60 bytes.
- A plain RFC 3339 time, what nearly every filter holds, is accepted in Go without asking (`plainTime`). `TestPlainTime_DuckDBAgrees` runs over 400,000 of them through DuckDB, over years 0 to 9999, every offset taken and 1 to 9 fraction digits, and gets the same microsecond for each.
- Waiting for the instance ends when the request does, for the level counts too, and the check gives up after 2 seconds.
- The check has an instance of its own, opened at the first value that needs it. It first shared the one that evaluates level filters for the histogram (#130), and a histogram with 10,000 `level` values then failed other people's timestamp filters for 10 seconds, one with 100,000 for minutes, because DuckDB does not stop planning a long `IN` list when the request ends. An open instance added about 3MB to the process, and 12MB more after 50 checks of 1,000 values with zone names (resident memory, one run on macOS). Filters with plain RFC 3339 times never open it.
- A filter with more than 1,000 level values no longer goes to the level instance; the histogram scans the segments, as it does without stored counts. That scan stops between segments when the request ends, and within a segment only once DuckDB has planned the list, as a search with the same filter does. A limit on `in` lists is #416.
- A check that fails returns `ErrTimestampCheck`, which holds no SQL; the cause goes to the log. The API answers `503 timestamp_check_busy` with `Retry-After: 1`, and the Search view shows a retry message. The instance is then opened again for the next caller, since an interrupted connection may be unusable.

The check is not in `Validate`, which has no database. Saved queries and alerts still load; running one gives the error, and the alert records it as its last check. The live tail matches in Go and is unchanged: a range whose value it can't read as a time matches nothing.

## Limits

- Events stored before the fix keep the cut text. `raw` still has the line, except one with a bare NUL after its JSON object, whose `raw` was cut there too and whose rest is lost.
- HTML cannot hold a NUL. `html/template` writes U+FFFD for it, in search rows, live tail rows and the event detail alike, so the UI's filter buttons and facet checkboxes carry U+FFFD and match nothing for such a value. Attribute values already behaved this way.
- `sqlite` holds saved queries and stored counts and binds text with its length.
