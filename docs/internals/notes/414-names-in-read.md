# 414 and 426: names in archive verify and `logpond read`

## Archive verify

`POST /api/admin/archive/verify` gave its `segment_ids` to the script as they came. The handler now checks them before the backend sees any.

- **Each id passes `segments.CheckPathID`**, not the stricter import rule, so a segment an older version imported as `my segment` can still be verified. An id with a path is refused with `400` even when it is in the catalog.
- **Each id is in the catalog, in any state.** The script is what knows whether a copy exists, and a segment that is sealed, rehydrated or lost can have one. Unknown ids answer `404` with all of them in `details.segment_ids`.
- **One bad id refuses the whole request.** Leaving it out of a `200` would look like it had been verified.
- **At most 200 ids.** The Admin page sends none, and the docs show the request without any; both run the script once, with `--all`, so years of segments never need a list. A list is for looking at some segments, and the script runs once for each while it holds the lock that archiving and rehydrating wait for. 200 is a week of hourly segments (168) with room for late ones, about 7 minutes if a run takes 2 seconds. The list's length counts, repeats included; a repeated id then runs once.

The other routes were looked at. Archive and rehydrate, in the API and on the Admin page, start from catalog rows, and both backends check the id again (#410). The Admin page's Verify and Test send no id.

## `parquet_filename`

`checkPlainName` refuses `/`, `\`, a NUL, a leading drive letter (`C:x`), `.`, `..`, more than 255 bytes, and what `filepath.IsLocal` refuses on the OS it runs on. The first ones apply on every OS. A colon elsewhere is allowed, since a name such as `segment-2026-05-12T10:00.parquet` is fine on Linux. The check is in the reader and not in `Manifest.Validate`, which archive retrieval also uses: imports and retrieval never use the field as a path.

## Text in errors

`runRead` escapes the whole text of every error it returns, with the function that already writes event text. Escaping each name where it is used would miss the ones DuckDB puts in its own messages. Besides file names, this covers what else reached the terminal from a file: DuckDB's messages, which can quote column names and values, the type of a wrong `timestamp` column (an `ENUM`'s type holds its values), and the text of a bad manifest. Bytes that are not UTF-8 are escaped too, since some terminals take `0x9b` for the start of a control sequence.

DuckDB's errors are cut where the SQL (`LINE 1:`) or the advice on settings (`Possible solutions:`) starts. A user of `read` cannot set those, and they would show as one line full of `\n`. They are not cut at the first newline, which can be one in a file's name, before the reason.

The flag package printed a bad flag itself, before returning it. A glob can turn a file name that starts with `-` into a flag, so its output is off but for the help. A bad flag's error now comes once, after the help.

## Columns DuckDB adds

- **`filename`**: the option takes a name for its column, so it is `lp_file`, with `_` added until no column of the files has that name, in any case.
- **`file_row_number`**: the option has no name to choose, and DuckDB refuses a file that has the column. It only orders events with the same microsecond within a file. For such files the column's own value does that when it is an integer, as in a file made with that option, and then a hash of the row, so that both passes of a CSV and a `--limit` take the same events. The server skips such a file (#411).
- **Hive partitioning**: DuckDB turns it on by itself for a path with a folder like `host=web-1`, and the folder's value replaces the file's column. It is off now. Nothing had reported it: the events came out with the wrong host.
- **Union by name**: not used. Files are read together only when their columns have the same names, types and order.

A path is a pattern to DuckDB, so `a[1].parquet` read `a1.parquet`. Putting the pattern characters in brackets names the one file, but not always: DuckDB also splits a pattern at a backslash, on every OS, so on Linux the one name `..\a[1].parquet` became `../a[1].parquet`, and it cannot match in a folder it may not list. The path as it is works in most of those cases, since DuckDB falls back to the literal name when a pattern matches nothing. So `duckPath` asks DuckDB's `glob()` about each form and uses the first that finds this file and no other. `read_parquet`, `parquet_metadata` and `parquet_file_metadata` were checked to find the same files as `glob()` for every such path. `glob()` includes the fallback, so an empty answer means the file cannot be opened. When neither form works, the file is refused, and that fails the run as a file that is not Parquet does: a warning is easy to miss, and the output would lack its events.

Only paths with a pattern character are asked about. DuckDB lists the folder for each, about 30ms with 3,000 files in it, as it does again for every later statement that names the file, before this change too.

`internal/query` names files the same way as `read` did, without turning hive partitioning off or escaping patterns, so a data directory under a folder like `host=web-1` is affected on the server. That is left for a ticket of its own.
