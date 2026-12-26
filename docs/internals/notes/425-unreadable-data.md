# #425 Skip a segment with unreadable data

#411 made searches skip a segment whose columns or footer they cannot read. That is known before a statement runs. Damage in the data itself only shows when a statement reads it, and until now it failed every request that did.

## Where it is decided

Every read of a sealed segment goes through `runSealed`, one statement on one file, so the segment at fault is known without a search for it. `judgeRead` looks at a failed statement there and turns the error into #411's `*WrongColumnsError`, which every reader already skips and reports. `skipsDamaged` is the one condition on which segments this holds for: imported, rehydrated and sealed ones, damaged footers included. Leaving out what Logpond sealed itself is a change to that function alone.

## Which errors count

DuckDB 1.4 gives a type and a text, and the type is not enough: `Invalid Input` is a damaged page and a wrong regular expression, `Invalid` is a damaged page header and `std::bad_alloc`. So `dataFaults` lists pairs of type and the start of the text. The start, because a text can quote the event. Found by reading real files damaged by hand and at random:

| Damage | Type | Text starts with | |
| --- | --- | --- | --- |
| zstd, snappy, lz4, brotli page | Invalid Input | `Failed to read file "...": ZSTD Decompression failure` | skip |
| gzip page | Invalid | `Failed to decompress GZIP block`, `Input is invalid/unsupported GZIP stream` | skip |
| Page header | Invalid | `TProtocolException: `, `don't know what type`, `invalid TType`, `Payload value bigger than allowed` | skip |
| Values in a page | Invalid | `Out of buffer`, `Decode bit width too large`, `RLE encoding is only supported for boolean data` and others | skip |
| Footer with more rows than the file | Invalid | as a page header | skip |
| Data past the end of the file | IO, Invalid | `Could not read enough bytes from file`, `Prefetch registered for bytes outside file` | skip |
| Text that is not UTF-8 | Invalid Input | `Invalid string encoding found in Parquet file` | skip |
| Not JSON, `JSON` column | Invalid Input | `Invalid JSON found in Parquet file` | skip |
| Not JSON, string column | Invalid Input | `Malformed JSON at byte` | read again with a cast |
| Memory, a full spill | Out of Memory | | error |
| File gone, no permission, too many open files | IO | `No files found that match the pattern`, `Cannot open file` | error |
| The disk | IO | `Could not read from file` | error |
| Cancelled, a deadline | Interrupt, or the context's own | | error |

`TestUnreadable425_DuckDBTexts` damages files at random and fails on an error that is not in the list, so a DuckDB upgrade that changes a text shows there.

The decompressors give the same text when `malloc` fails. So a listed error is not believed at once: the statement runs again in a new DuckDB instance, and when it fails again a 2MB allocation must work before the segment is judged. The context must still be live and the file's path, hash, size and modification time those the statement started with. Anything else is the request's error, and nothing is kept.

A damaged footer gets the same care. #411 took every DuckDB error but a short list as the file's fault, on the first one, and kept the finding until the file changed. Now a second read on an instance of its own must agree, and the finding ends after an hour. Which errors count depends on where the file came from (`footerAtFault`). A rehydrated or imported segment keeps #411's rule: its file can hold anything, and an error with a text not seen before must not fail every search over its range. A file that Logpond sealed was good once, so for that one `footerFaults` lists the texts, found by damaging about 48,000 footers and in DuckDB's own strings; one that is not listed stays an error. The check on import keeps #411's rule too: refusing a file costs its sender a retry, while an error that says "try again" would leave a watched import in place forever.

An export that streams holds rows back until each statement has ended, so its statements may run again after the export has sent rows (`sealedStmt.buffered`). An export on another sort than `timestamp`, which only Go callers can ask for, hands rows on while its statement runs. That one is not run again; the file is read once more without handing anything on, so that the next export knows.

## What is kept

The finding goes into the footer cache, under the file's path, hash, size and modification time, and on Linux and macOS its inode and change time, since `cp -p`, `rsync -a` and `tar` keep the modification time. Logpond itself changes neither for a stored segment: it renames a Parquet into place before the segment is searched, and away only when it removes it. A backup tool that makes hard links changes the change time, which costs one more try. The state is only compared for files that have a finding, so no healthy file's footer is dropped. No reader opens the file again for an hour, and a file put in place of it is read at once. It is in memory only: a restart finds out again. The whole segment is left out, also for reads that would not touch the damage, so that a page, its count and its histogram agree.

## What it costs

A read that works costs nothing more than one `stat` of the file. A damaged file costs the statement twice, up to the damage, and the allocation; after that, a lookup in the cache for an hour. A string `attributes` that is not JSON costs one failed statement, and then the check of each value in that segment.

## Attributes that are not JSON

One bad value would cost a whole segment, so `attributes` is read through #411's cast, which gives none for such a value. All reads take the same cast, so a filter, its negation, a count, a page and a facet agree. The event is shown without its attributes. This cannot work in a column of the Parquet `JSON` type, which DuckDB checks as it reads it, before any cast; that segment is skipped.

#411's cast was `CASE WHEN json_valid(x) THEN x END`. DuckDB runs a JSON function on every entry of a column's dictionary, those that the `CASE` passed over too, so an extract of several paths still failed. It is now `TRY_CAST(x AS JSON)`, which gives the same text.

## Reads under way

- A facet statement adds its counts only once all the segment's facet statements worked (`commitFacets`), since it may run again or be skipped.
- A histogram from stored counts asks the cache about each sealed segment. For partial minutes at its ends it reads those first and adds the stored counts only if that worked.
- A next page goes on with the other segments. Events of the damaged one on earlier pages stay there, and the warning says that it is left out from then on.
- An export that finds the damage before its headers starts over, up to 20 times, so that its header names the segment and its row cap is filled from the others. After the headers it ends the connection, as for any error, and the next one starts without the segment.
- An event that may be in such a segment gets `503 segment_unavailable` with the reason. #411 answered `404 event_not_found`, which says that retention removed it; that is changed for its cases too.
- `logpond read` still fails, since the user named the file. It reads the files one by one after such an error to say which it was.

## The import check

`CheckParquetPages` reads the header of each page of the needed columns and adds up their values. Reading a row of each row group with DuckDB instead would decompress the whole file, as DuckDB writes one page per column and row group. On a laptop: 2,000 row groups, 16,000 pages, took 22 to 29ms; a file of 33 row groups about 1ms. It stops at 10 seconds, at 2^20 pages, about 1.5 seconds at that rate, or at 64MiB of headers, since many chunks can name one large header, and accepts the rest: the read path covers what it misses. It runs after the turn at the footer check is given back, in a turn of its own that it waits for only within its 10 seconds, so a long look keeps no other import from being checked, and only one footer at a time is held in memory for it.

## Not covered

- Damage that still decodes gives other values and no error. About half of the files damaged at random read without one.
- Some damaged pages crash DuckDB, and Logpond with it: one changed byte in a page's definition levels is enough (#447). Nothing in this change makes that better or worse. The test of the texts runs each codec in a process of its own for that reason.
