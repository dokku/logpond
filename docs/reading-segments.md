# Reading segments without the service

`logpond read` searches sealed and archived Parquet segments straight from disk. It needs no running service, no catalog and no config file, so it works on a data dir copied off a host, on a folder of segments downloaded from your archive, or on a single file someone sent you.

It uses the same search syntax and the same query code as the search bar, so a query copied from the UI matches the same events.

## Quick start

From the container image, mount the folder and pass it to `read`:

```bash
docker run --rm -v /var/lib/dokku/data/storage/logpond:/data:ro \
  dokku/logpond:latest read /data 'service:api level:error'
```

With the `logpond` binary on your machine:

```bash
logpond read ./segments 'service:api level:error'
```

Both print the 100 newest matching events, newest first, one per line:

```
2026-05-12T14:59:58.120412Z ERROR api web-1 payment declined
2026-05-12T14:59:51.004019Z ERROR api web-2 upstream timed out
```

## What it reads

Pass any mix of:

- **Parquet files**, such as `segment-202605121400.parquet`.
- **Folders**, searched recursively for `*.parquet` files. A Logpond data dir (a folder with a `catalog.db`) is read from its `segments/sealed/` and `rehydrated/` folders only, because the `import/` folder keeps a second copy of every imported file.
- **Manifests**, such as `segment-202605121400.manifest.json`, which name the Parquet file next to them. A manifest whose `parquet_filename` is not a plain file name, such as `../other.parquet`, is refused.
- **Glob patterns** in quotes, such as `'archive/segments/2026/05/12/*/*.parquet'`, when your shell does not expand them. A file whose own path holds `*`, `?` or `[` reads as itself. When the path holds a backslash too, it can match other files instead; `read` then stops with an error, and you can rename the file or read it through a link with a plain name.

The active segment (the DuckDB file still taking writes) is not read; only sealed segments are. A segment seals about a minute after its window closes. Do not open an active segment's files with the DuckDB CLI while Logpond runs (see [troubleshooting](troubleshooting.md)).

Manifests are optional. When a manifest sits next to a Parquet file (`segment-<id>.manifest.json`, as in the data dir and the S3 archive, or `manifest.json`, as in an import folder), `read` uses its time range to skip files outside `--from`/`--to` without opening them. Without one, it reads the time range from the Parquet file's own statistics.

Segments sealed by any Logpond version work, including the older ones with a plain timestamp and a plain string `attributes` column, and segments with [promoted attribute columns](configuration.md#promoting-attributes). Files of different kinds can be read together.

`read` stops with an error when it comes upon a file whose data cannot be read, and names the file; events it printed before that are good. Leave that file out to read the others.

### Schema versions

A segment file has a row schema version, which `read` tells from the file's columns:

- **Version 1** stores each event's original line in a `raw` column. Segments sealed before Logpond stored each message once are version 1.
- **Version 2** stores the line once, and is what Logpond seals now. It has no `raw` column: `rest` holds the line with the message's value cut out, and `message_at` the byte offset where the message goes back, written as a JSON string. A row whose `message_at` is NULL holds the whole line in `rest`. `line_bytes` is the line's length for a row with a `message_at`. The columns `body_offset`, `body_length` and `body_cuts` are NULL in every row. The file's key-value metadata has `logpond.schema_version` set to `2`.

`read` reads both, together, and prints the same events for both: the `raw` field of the `json` and `csv` output is the rebuilt line. Free text matches in the message or in `rest` on a version 2 file. A manifest names its file's version in `schema_version`; `read` accepts manifest versions `1` and `2`.

## The query

Give the query with `--query` (or `-q`), or as the last argument:

```bash
logpond read --query '@http.status_code:>=500' ./segments
logpond read ./segments '@http.status_code:>=500'
```

The last argument is taken as the query when there are at least two arguments, `--query` is not set, and the last one is not an existing file or folder, a glob that matches something, or a name ending in `.parquet` or `.json`. Quote the query so the shell passes it as one argument. With no query, every event matches.

The syntax is the [search syntax](search-syntax.md) of the search bar, free text included: each word matches on its own in the message or the raw line, a quoted phrase matches exactly, and `*` and `?` in a bare word are wildcards (see [Free text](search-syntax.md#free-text)). Promoted fields compare by their type, as in the UI. `read` has no config file, so it treats a field as promoted when a file has a column for it, with the type of that column (`VARCHAR` is string, `DOUBLE` number, `BOOLEAN` bool); files without the column read the same typed value from the JSON. If a field is promoted in your config but no file you read was sealed with its column, `read` compares it as an unpromoted attribute.

## Time range

`--from` and `--to` bound the event time, both inclusive, like the time picker. Each takes:

- an RFC 3339 time: `2026-05-12T14:00:00Z`, `2026-05-12T16:00:00+02:00`
- a time without a zone, read as UTC: `2026-05-12T14:00:00`, `2026-05-12 14:00:00`
- a date, meaning midnight UTC: `2026-05-12`
- a duration before now: `30m`, `2h`, `7d`

Leave either out to read from the oldest event or up to the newest one.

```bash
logpond read --from 2026-05-12T14:00:00Z --to 2026-05-12T14:15:00Z ./segments 'level:error'
logpond read --from 2h /data
```

## Output

`--format` picks the output:

- `text` (the default): one line per event with the time, level, service, host and message, like a row of the result list. An event without a message shows its raw line. Control characters in the event's text, other than tabs, are written as escapes, so each event stays on one line and log text can't send commands to your terminal: a newline as `\n`, a carriage return as `\r`, and the rest by their code, such as `\x00` for a NUL and `\x1b` for an escape. Color codes in a message therefore show as text, such as `\x1b[31m`. A backslash in the text is written as it is, so use `json` when you need the exact text. Levels are colored when the output is a terminal and `NO_COLOR` is not set; `--color always` or `--color never` overrides that.
- `json`: NDJSON, one JSON object per line, the same shape as the search view's NDJSON export: `timestamp`, `service`, `level`, `message`, `host`, `source`, `attributes` (as a JSON object) and `raw`.
- `csv`: the same columns as the search view's CSV export: `timestamp`, `level`, `service`, `host`, `source`, `message`, then one `attributes.<path>` column per attribute found in the matching events. As there, when one of the matching events holds a key that contains dots and the same path nested, the output has a column for each, `attributes."a.b"` and `attributes.a.b`, and every event's values go in the column of their own path. Text cells that start with `=`, `+`, `-` or `@`, or with NUL bytes and then one of them, get a leading `'`. To find the attribute columns `read` goes over the matching events twice, once for the header and once for the rows.

`--sort desc` (the default) prints the newest events first, as the search view does; `--sort asc` prints them oldest first. The order is by timestamp across all the files read, not file by file. Events of one file with the same timestamp keep the file's order, except in a file with a column of its own called `file_row_number`: there they follow that column if it holds integers, and otherwise, or where its values are equal, come in an order that is the same each time but not the file's.

`--limit` caps how many events are printed (default 100, the search view's page size). `--limit 0` prints every match.

Only the text format is safe to print to a terminal. JSON and CSV keep the original characters of the log text, so send them to a file or another program.

Output is written as it is read, so piping into other tools works on large reads:

```bash
# Every error from one day, as NDJSON, filtered further with jq
logpond read --limit 0 --format json --from 2026-05-12 --to 2026-05-12T23:59:59.999999Z \
  ./archive 'level:error' | jq -r '.attributes.request_id'

# The same query as a spreadsheet
logpond read --limit 0 --format csv ./segments 'service:api' > api.csv

# Oldest events first, paged
logpond read --sort asc --limit 0 /data 'service:worker' | less -R
```

## Memory

`read` uses the same embedded DuckDB as the service, with a memory limit of 64MB by default, or more when a file needs it: before reading, it looks at each file's footer and raises the limit to two threads' worth of what one thread needs to read the largest file's message, raw and attributes columns and its footer (for example about 1.4GB for a segment of 32KB events). Set it with `--memory-limit`, for example `--memory-limit 256MB`; a limit too small for one thread fails before reading, naming the file and the limit it needs. For a segment with `schema_version` 2, one thread's need also counts one line of the file's longest and about 2MB for filters on `raw`, whatever the query, so a `--memory-limit` that was just enough for such events before can be too small.

It reads the files a slice of time at a time, sized from the files' own statistics, and writes each slice before reading the next, so memory stays about the same however many events match. Reading all 4 million events of two 2-million-event segments as NDJSON peaked at about 110MB of resident memory (the DuckDB engine included), at a 32MB, 64MB or 256MB limit alike.

## Exit codes

| Code | Meaning |
| ---- | ------- |
| 0 | Success, including a query that matches nothing. |
| 1 | Reading failed: a DuckDB error, running out of memory, or an error writing the output. |
| 2 | A usage error: an unknown flag, a bad `--from`/`--to`, `--format`, `--sort` or `--memory-limit` value, or a query that does not parse. |
| 3 | An input error: a path that does not exist, a glob or folder with no Parquet files, a file that is not Parquet, or a Parquet file without the segment columns. |

Errors go to stderr and name the file or the column of the query at fault. Control characters in them, such as those in a file's name, are written as escapes, like event text in the `text` format:

```
logpond: read: segments/notes.parquet: not a Parquet file
logpond: read: invalid query at column 8: expected value in list
```

When the program reading the output stops early, as `head` does, `read` stops too.

## Flags

| Flag | Default | Meaning |
| ---- | ------- | ------- |
| `--query`, `-q` | (none) | Search query in the search bar's syntax. |
| `--from` | (open) | Earliest event time, inclusive. |
| `--to` | (open) | Latest event time, inclusive. |
| `--limit` | `100` | Most events to print; `0` prints every match. |
| `--sort` | `desc` | `desc` (newest first) or `asc`. |
| `--format` | `text` | `text`, `json` (NDJSON) or `csv`. |
| `--memory-limit` | `64MB`, or more when a file needs it | DuckDB memory limit. |
| `--color` | `auto` | Level colors in text output: `auto`, `always` or `never`. |

Flags can come before or after the paths. Everything after `--` is a path, or the query if it comes last.

## Reading archives in object storage

`read` reads local files. To search an S3 archive, download the part you need first; the object keys are laid out by date (see [Archival](archival.md#object-key-layout)), so a day or an hour is one prefix:

```bash
aws s3 cp --recursive s3://my-bucket/logpond/segments/2026/05/12/ ./archive/2026-05-12/
logpond read --limit 0 --format json ./archive/2026-05-12 'service:api'
```

To search archived segments in the UI instead, [rehydrate](rehydration-and-import.md) them.
