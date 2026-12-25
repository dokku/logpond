# 411: imports that lose files or break search

## What was wrong

**Parallel imports of one id.** Each route looked the id up, renamed its files to `rehydrated/segment-<id>.parquet` and inserted the row, with nothing between them. Two imports of a new id could both pass the lookup, and the loser's rename put its file under the winner's row. With three uploads, three form posts and a watched triplet at once, the stored file's hash was not the row's, and losers got the catalog's `UNIQUE constraint` text. Ids that differ only in case did the same on a disk that ignores case, one after the other.

**Column types.** `CheckManifestSchema` looked at the column names only to tell the schema version. A file without `host`, or with `timestamp` as text, was imported, and then every search over its time range failed. One with `host` as a number failed only the searches that filtered on `host`. A file whose footer nobody could read was imported too, and failed every search.

**Smaller ones.** A catalog that was stuck for the insert's whole 30 seconds left no time to read the row back, so the files stayed with nothing to remove them. A second refusal in `failed/<stem>/` wrote over the first one's files and reason. A triplet whose segment was being rehydrated made the sweep, and every triplet after it, wait for the download.

## One step places every import

`segments.PlaceImport` does what the three routes each did. A route still uploads or copies, hashes and checks on its own, without a lock. `PlaceImport` then syncs the staged files, takes two locks from `segmentlock`, checks, renames and inserts.

The locks are keyed: `"import\x00" + lower(id)`, which only imports take, and the id itself, which eviction, retention and rehydrates hold. What waits is another import of the same id, case aside, and work on that one segment. The holder does two stats, two renames, a directory sync and a few statements on the catalog; only for a leftover file does it read a Parquet, to hash it. The locks are in the process, which is enough because one process owns the data directory.

The HTTP route and the Admin form wait for the locks. The watcher takes them only when they are free, and otherwise leaves the triplet for the next sweep, since its triplets are handled one after another. It also probes the segment's lock before it reads the dropped Parquet of an id that has a row, which it would otherwise read on every sweep of a long rehydrate.

## Telling a file that belongs to something from a leftover

With the locks held, a file at the final name is one of these:

| What is there | What happens |
| --- | --- |
| A row has the id, in any state | Refused as already existing |
| Another row names the file, by the same inode | Refused, naming that segment |
| The disk ignores case and a row's id differs only in case | Refused, also when that row has no file now, since a rehydrate would bring it back |
| No row, and the Parquet has the import's own hash | A leftover. It is replaced by a rename |
| No row, and any other Parquet, a link or a folder | Refused, naming the file. Nothing is deleted |
| No row, and a manifest alone | Replaced when it describes this id, else refused |

The hash is what makes a leftover safe to replace: what replaces it is the same bytes. A leftover with other content can come from a different file imported under the same id, and can also be a file someone put there, so Logpond does not choose. The HTTP and Admin files were not synced before the rename, which could leave a leftover with half its data after a power loss; now they are.

Whether the disk ignores case is found by looking up the staged file by its upper-case name, for each import. On a disk that does not, `Prod-1` and `prod-1` stay two segments.

## Which columns are accepted

`query.CheckImport` reads the footer with `readFooter`, the function searches use, on a DuckDB instance of its own with 16MB (more for a longer footer), one import at a time. It takes about 20ms, 170ms at most over the files below. The names and types are those of DuckDB's `DESCRIBE`, so an import and a search cannot disagree about a file. A first version had the types from a footer parser in Go and matched them with a table; DuckDB and the parser disagreed about footers with two schemas or a wrong child count, and about names, where Go's `EqualFold` takes `hoſt` for `host` and DuckDB does not.

The accepted types were found by trying. About 145 files from DuckDB, pyarrow, pandas, fastparquet and polars were put in place of a sealed hour, and every kind of search ran on them. Accepted is what gave the right events:

- `timestamp` as any timestamp (seconds to nanoseconds, with or without a zone, INT96) or a date
- strings as plain, large, view, dictionary and `ENUM` strings, and a column that is null throughout and has no type
- `attributes` as a string or the `JSON` type
- any order, any case of the names, extra columns, any compression and page version

An import refuses what failed a search or gave wrong values: binary, numbers, booleans, decimals, UUIDs, lists and structs as strings, JSON as a string (values are quoted, objects cannot be read), text and numbers as `timestamp`, and a missing column. `attributes` as a struct or a map did not fail, but came back as `{}`.

A type counts as DuckDB sees it: a string with only the `STRING` logical type and no converted type is binary to DuckDB. A null column without a type shows as `INTEGER` in `DESCRIBE`; beside a `BOOLEAN` it takes that type and an integer does not, which one statement asks for all such columns, since each statement parses the footer.

Version 2 needs `rest`, `message_at` and `line_bytes`. The list comes from what the forms of a page and `timeSumSQL` select; the reserved `body_*` columns are not read.

A column named `file_row_number` is refused because DuckDB adds one of that name to a file it reads for a search, and then finds two. That is the only option the server reads with. `filename` is one of `logpond read` only, so it is accepted. Two statements grouped by the name of an output column (`b`, `lp_k`), which a column of the file would have replaced; they group by position now. `TestWrongColumns_AcceptedVariations` has a file with a column for each name our statements use.

## The footer before DuckDB reads it

DuckDB 1.4 walks a schema by recursion. One nested about 10,000 deep overflows the stack and ends the process, for any imported file that a search opens; 1,000 levels are fine, and the other parts of a footer have a limit in DuckDB. DuckDB also builds the whole footer in memory that `memory_limit` does not count, and makes room for a list by the length the footer gives before it reads an element. A 200KB footer with 200,000 column chunks of one byte took 150MB, and 100,000 real row groups 800MB.

So `segments.GuardParquetFooter` walks the footer in Go first, for an import and for a segment in `rehydrated/`, whether imported or back from an archive. It refuses over 100 levels, over 10,000 columns (60,000 took DuckDB 21 seconds), two schemas, a row group with more or fewer chunks than the schema has leaves (an internal error in DuckDB, which spoils the instance), Thrift it cannot follow, and a footer over a memory budget. It says nothing about types.

The budget is an estimate made of what each element was measured to take, as the peak resident memory of `readFooter` in a container:

| Element | Measured | Charged |
| --- | --- | --- |
| Column chunk, with one encoding and a path | 950 bytes | 850 + 20 + 40, and its bytes |
| Schema element | 2,100 bytes | 2,200 |
| A byte of a column's name | 17 | 17, and the byte |
| Row group | 105 bytes | 110 |
| Key-value pair, of a chunk and of the file | 118 and 85 bytes | 130 and 90 |
| Encoding stats, path part, column order, sorting column, encoding, histogram entry | 31, 38, 27, 22, 16, 9 bytes | 40, 40, 32, 24, 20, 10 |
| Statistics | 2 for each byte | the byte twice |

Files DuckDB wrote with 7,143 to 14,286 row groups and 8 to 29 columns took 56 to 215MB, and were estimated up to 14% above that.

An import may take 120MiB. For each element the largest footer that fits was measured, on the whole check: 92 to 136MB. Logpond's own largest measured hour, 8KB events sealed on several threads (7,143 row groups), takes about 60MB. How many promoted columns fit beside its 8 depends on their texts, since a footer holds the least and greatest value of each row group: 5 with short ones, but not 3 with texts of 300 to 400 bytes, and a version 2 hour with texts of that size did not fit with none. The refusal gives the estimate and the limit.

A stored segment may take 256MiB. It can be Logpond's own, back from an archive, with more promoted columns or row groups than an import may have, and it is searched today. The largest that worked, 14,286 row groups of 12 columns, is estimated at 183MiB. Beyond that a limit from before this change stops them: 7,143 row groups of 29 columns run out of the footer reader's `memory_limit`, sealed or not.

### Numbers in a footer

The sizes, row counts and offsets are the file's word too, and Logpond works out from them how much memory a statement needs. A chunk that claimed 2^62 + 1 bytes made `pow2` shift its power to 0 and compare for ever, in every term search and count over the segment's range, with no regard to the deadline. Sums of such sizes came out negative, so that a file could also look small.

- The guard refuses a negative number, a compressed size, an offset or a bloom filter's length over the file's size, and an uncompressed size, a row count or a value count over 2^40. The file's size does not bound the last three: a constant 600MB chunk took 62KB with Brotli (9,700 to 1) and 116KB with Zstandard, and 100 million equal rows 60 bytes. 164 files from pyarrow, pandas, fastparquet, polars and DuckDB, with every codec, pass.
- Sealed segments are not guarded, so `need`, `peak` and the sums behind them stop at 2^62 instead of overflowing, and a column's bytes a row at 2^40, since a request adds up the widths of its facets.
- `logpond read` has no guard and sizes its limit by the same `need`. It refuses a file that would need over 64TiB, which would have lifted the limit or overflowed it.
- A manifest's `size_bytes` was free before #410, and a rehydrate adds them up and asks for the disk space. The sum stops at the largest number, and the disk check compares rather than subtracts.

The other uses were looked at and left: the positions kept for the match cache are checked against 32 bits as they are read, the bitmap is not used over a billion rows, buckets are bounded by the request's range, and `logpond read` narrows its windows to a microsecond at least and widens them fourfold after an empty one, whatever the statistics say.

A damaged footer is told from an error that can pass the other way round from #409: Go has just opened the file and read the footer, so any error of DuckDB's is the file's fault, but for a cancelled statement, memory, permissions and the messages DuckDB's file system starts with (`Cannot open file`, `Could not read from file` and so on). Naming the damage instead missed three messages. Only the start of a message counts, since the rest can hold a column's name. For an import an error that can pass is a 500 without the server's path, or a wait in `import/`, a minute at first and at most an hour; a search fails with it, and nothing is cached. Running out of memory refuses an import and fails a search.

What is wrong with a file, what is cast and what is filled in is cached with the file's size and time, so a file put right in place is read again.

**A check that ends the process.** The watcher writes a note, `rehydrated/.check-<hash of the name>`, before a check and removes it after, however it ends. A note found at the next start means the process ended during the check. The first time the check runs again, since that can be a restart or another program's memory; the second time the triplet goes to `failed/`. The note holds the size and time of the three files, so a changed triplet starts over.

## Files that are already imported

The executor reads a sealed file's footer once and keeps it, with what is wrong with the file.

A column of the wrong type did not fail everything before. With `host`, `level`, `service` or `source` as a number, a boolean, a UUID or binary only a filter on that column failed; with `message` or `raw`, an export still worked, and with `raw` the Search view; `attributes` of any type came back in some form. Such a column is now cast in the one place that names the file in a statement, `footer.source`: `(SELECT * REPLACE (host::VARCHAR AS host) FROM read_parquet(...))`. The other way was to skip the segment only for statements that need the column. That would have to follow filters, sorts, facets, term searches and the forms of a page, and would still lose events; the cast is in one place and returns more than before. DuckDB pushes the time filter and the choice of columns through it. Only the filter on the cast column itself reads every row group, and the column's statistics, which are of the stored type, are not used.

- Binary is decoded as UTF-8, and shown with escapes when it is not.
- A number shows as DuckDB writes it, `nan` for NaN.
- A list, a struct or a map is turned into JSON.
- A value of `attributes` that is not JSON counts as no attributes.

A missing text column is added as `NULL::VARCHAR` in the same place. Without `raw` or `attributes` main's Search view, count and histogram worked, and without any other text column the count and the histogram. A test compares every kind of filter, `NOT`, `exists`, terms, facets and pages with the same file holding `NULL`: they are the same. Such a segment gets no warning. Its events are all there, a `NULL` column gets none either, and a warning would make alerts fail.

There is no cast for `timestamp`, or for `message_at` and `line_bytes` of version 2. A file with a column named `file_row_number` is skipped as well, although counts and histograms worked on it: they do not ask DuckDB for positions, but they share the footer check and the match cache with the page, which does. For those, and for a damaged footer, `footerOf` returns a `WrongColumnsError`, and each reader skips the segment the way it skips an unavailable open one: search, facets, count and histogram list it in `Unavailable`, with the reason in `WrongColumns`; an export names it in its header; an event in it is not found; an alert check fails and keeps its state. A sealed segment, which Logpond wrote itself, is not skipped for a damaged footer.

The warning keeps the code `segment_unavailable` but has its own text, since the old one says the disk is full. The search page shows it in its own banner of the same kind.

A histogram from stored counts does not read files. An older version could store counts for a file whose `timestamp` and `level` were fine, so the plan looks at the footer of `rehydrated` segments, which are the only ones an import makes. Sealed segments are not looked at.

## The insert and its check

The insert gets 20 of the 30 seconds. When the row still cannot be read after it, the import answers that the result is unknown and keeps the files, and `settleImport` goes on asking in the background, every 5 seconds at first and every minute later. It takes the import's locks for each try and removes the files only when the catalog says there is no row and they are still the same files. A stop before that leaves them, where the next import of the same Parquet replaces them. The watcher keeps the triplet in `import/`.

## Names in `failed/`

The first refusal goes to `failed/<stem>/`, as before. When that name is taken by anything, the folder is `failed/<stem>-<UTC time>/`, with `-2` and so on within a second. It is always made new, `error.txt` is written before the files are moved, and a long stem is cut so that the name stays within 255 bytes. Because an existing folder is never used, the check that it can take files was dropped. No script in the repository reads `failed/`.

## Left as it is

- A crash during an upload leaves its staging folder, `rehydrated/.import-*`. The watcher clears only its own.
- Repeated refusals add folders to `failed/`, which nothing deletes.
