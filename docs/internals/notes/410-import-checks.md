# 410: checks on segment ids and files on import

## What was wrong

An import trusted two things. Both are in v0.1.4 and earlier.

**The segment id was used as a file name without a check.** `Manifest.Validate` refused only an empty `segment_id`. The HTTP route, the Admin form and the watched directory then built the file names from it, so an id holding a path could put the Parquet and the manifest outside `rehydrated/`, replace another segment's file, and later make an eviction delete the file at that path.

**The watched directory trusted the file it was given.** It followed symbolic links, opened the path again for each check, and registered the dropped file by renaming it, so whoever dropped the file could change the registered segment after the checks. A named pipe with the right name blocked the watcher for good.

Both took someone allowed to import: an admin when sign-in is on, anyone who can reach the port when it is off, or a local account that can write to `import/`.

## Two rules for ids

`segments.CheckImportID` is the rule for a new id: `[A-Za-z0-9][A-Za-z0-9._-]{0,127}`. It is an allowed set, so shell, glob and terminal characters are out without being listed (a sealed file's path is used in DuckDB's `read_parquet`, where `*` and `[` are patterns). A leading `-` is out because the id is an argument of the archive script. The three routes read their manifest with `segments.ReadImportManifest`, which applies it.

Ids that had to pass: window ids at every `segment_window` (all are 12 digits; the width only changes which ones exist), late seals and reserved late files (`<window>-late-<n>`), and recovery and rehydration, which reuse an existing id. No doc or script tells users how to pick an id for a manifest written by hand; the examples all use window ids.

`segments.CheckPathID` is the guard for an id already in the catalog: it refuses only an empty id or one with a path separator or a NUL. With the import rule in its place, a segment that v0.1.4 imported as `my segment` could no longer be evicted, and one archived under that id could no longer be rehydrated, though its files are in the right folder. For the same reason the import rule is not in `Manifest.Validate`, which archive retrieval and `logpond read` also use.

`ParquetFilename` and `ManifestFilename` return a name built from a hash for an id `CheckPathID` refuses. A caller that forgets the check finds no file instead of another folder's.

## What each caller does with a row whose id names a path

| Caller | What it does |
| --- | --- |
| TTL evictor, manual evict (API and Admin) | Updates the row, deletes nothing, logs the path (`segments.RemovableLocal`) |
| Retention, delete | The same, then goes on to the next segment |
| Retention, archive then delete | Records an error for that segment, archives and deletes nothing, goes on |
| Settle (rehydrate) | Refuses before the download and before any cleanup |
| Rehydrate of a time range | Skips the row and logs it, so it cannot fail the job for the others |
| S3 and script archive and retrieve | Refuse before any request, script run or file |
| Recovery at startup | Not affected: it takes ids from file names and accepts only window and late ids |

The row is updated rather than kept because a kept row would stay searchable past its limit, be logged on every pass and count against `max_size` for ever, which would delete other segments early.

## Why the watcher copies

A rename into a private folder is not enough. The inode stays the same, so a process with an open descriptor or a second hard link can still write to it, and the file still belongs to the account that dropped it. The watcher opens each file once through an `os.Root` on `import/`, compares the open file with its `Lstat`, copies it into `rehydrated/.watch-*` (mode 0700) while hashing it, and registers the copy with a rename inside `rehydrated/`.

The cost, against the rename before: the Parquet's size in extra disk until the original is deleted, one write of the file and an fsync. It is still read once, since the hash is taken during the copy. The manifest is read and the id looked up first, so a refused or duplicate import copies no Parquet. The copy is admitted by the disk monitor, and one that does not fit, or that a shutdown stops, leaves the triplet in `import/` for a later sweep. A reflink would make the copy nearly free on XFS and Btrfs, but then the hash needs a second pass over the file; that was not done.

`import/` on another filesystem did not work before, since a rename cannot cross filesystems. It does now.

The originals are deleted only after the row is in the catalog, and only if the name still leads to the file that was copied. Staging folders left by a killed process are removed when the watcher starts.

## Sizes come from the file

`max_size` adds up `size_bytes`, so a manifest that gave a false one could have other segments deleted. The three routes, and rehydrate, now record the file's length in both size columns (`Manifest.WithFileSize`). A mismatch is logged rather than refused. Every manifest Logpond writes has the file's length in both fields, but the PRD and the docs describe `size_bytes` as the uncompressed size, so a manifest written by hand may well hold that. Negative counts are refused on import only: `Manifest.Validate` also covers archive retrieval, where an older import's counts may come back.

Rows from an older version keep the size they were imported with, and an older watcher could register a link, so retention looks at each rehydrated file when it lists the segments (`segments.DiskSize`): 0 when it is missing or not a regular file by `Lstat`, otherwise the smaller of its length and its allocated blocks, so a sparse file counts for what it holds.

`st_blocks` is in 512-byte units on Linux and macOS whatever the filesystem's block size. ext4, XFS and Btrfs include blocks reserved for data not yet written out, and XFS's preallocation is cut off by the length. With compression on ZFS the count is the compressed size, which for zstd Parquet is about the length; Btrfs counts the uncompressed extents. ZFS reports a new file's blocks only some seconds after the write, so a run in between counts it low, and the next one is right. Some FUSE and network filesystems report 0, which looks like a wholly sparse file, so it counts as 0 and `max_size` does not see rehydrated segments there; they still leave through their time limit. A size that is too low deletes nothing, where one that is too high deletes other segments. Elsewhere than Linux and macOS the length is used.

The sizes in the catalog are not corrected. Doing that at startup would need to write to every imported row, and a size read on ZFS just after a write, or on a filesystem that reports no blocks, would be stored wrong for good. The Admin view, `GET /api/segments` and the metrics go on showing the old size of such a row, which the docs say.

## The 1 MiB manifest limit

A manifest Logpond writes is about 700 bytes plus, per source in the segment, its name (at most 64 characters) and 8 bytes. 1 MiB holds more than 14,000 sources with the longest names in one segment. `ReadManifestFile` applies the limit, so archive retrieval and `logpond read` have it too. The watcher checks the size of the open file before it copies it.

## The folders the watcher moves to

`os.Root` refuses an `imported/` or `failed/` that leads out of `import/`. Without a check, a refused triplet stayed and its Parquet was copied again on every sweep, and an imported one lost its marker with nothing to show for it. Each sweep that has a marker first moves an empty file with a random name into both folders and deletes it, which also finds a mount, a file in the way and missing permissions, and imports nothing until that works. The folder of the one triplet is checked the same way when it exists. A triplet that still cannot be moved is remembered by the size, time and mode of its files and skipped until they change.

## Registering the row

A cancelled `INSERT` can commit and still return an error, and the cleanup then deleted the file the row names. `segments.RegisterImport` ignores the cancel once the insert has started, reads the row back after an error, both within 30 seconds, and removes the files only when no row names them. If the catalog cannot be read either, the files stay.

A stop between the insert and the move of the marker left the triplet in `import/`, and the next start failed it as a duplicate. It is now finished when the row is rehydrated with the same `parquet_sha256`, and both its file (a regular one, by `Lstat`) and the Parquet in `import/` have that hash. This reads both files in full, only for a triplet whose id and hash are already registered. The dropped file is read first, without a lock. Then the segment's lock is taken, the row read again, the stored file read, and the lock kept until `finish` returns, so an evict cannot come in between. For the time of that one read, a manual evict answers 409, retention and the TTL evictor leave the segment for their next pass, and a rehydrate job that reaches it waits. Searches and other segments are not held up. A shutdown ends the read and leaves the triplet. `finish` deletes the dropped copy, which is the good one if the stored file was changed, so neither the manifest nor the file's presence is enough.

Nothing in `import/` is ever deleted with its contents: whoever can write there can give any folder the name Logpond is about to clear.

## Ids in URLs

chi routes on the escaped path when Go keeps one, so a handler got `x%2Fy` for `x/y`. `pathparam.Get` decodes it once. The templates put ids into `hx-*` attributes, which `html/template` does not treat as URLs, so they are escaped there with `pathEscape` and `queryEscape`. The segment ids and facet names are the only free-form values in such URLs: the others are ids Logpond makes, source names, or fixed field names. An id of `.` or `..` gets no button, since a browser resolves those however they are escaped; the API can still evict it.

`hx-target` and `HX-Retarget` use `closest tr` in place of `#segment-<id>`, which is not a valid selector for every id.

## Hard links and `error.txt`

With `fs.protected_hardlinks=0`, someone who can write to `import/` can link a file there that they cannot read. The file's hash is therefore only logged, not written to `error.txt`, and the copy is no more readable than the original (its mode less anything beyond 0644).

## Left alone

Two imports of the same new id at once can still overwrite each other's files, and so can two ids that differ only in case on a file system that ignores it (#411). That change can go in the three places that move staged files into `rehydrated/`. A file left there by a stop before the insert must not block the retry.
