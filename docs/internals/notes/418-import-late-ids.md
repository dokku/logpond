# #418 Imports with the id of one of this server's segments

**What proves that a row is our own seal.** `sealed_at`. Every seal, and every registration of a Parquet found in `segments/sealed/`, has set it since the first version. An import never does, and nothing sets it later: archiving, evicting and rehydrating leave it alone. An imported row has `rehydrated_at` without `sealed_at`, which a segment opened here and never sealed cannot have. So no catalog column is needed, and rows from earlier versions are told apart too. `state`, `row_count` and the hash all come from the import and prove nothing.

`sealed_at` alone says that the server sealed this id, not this file. A Parquet put in `segments/sealed/` by hand is registered at the next start with `sealed_at` set. Before a reserved late file is removed because of its row, its events are therefore counted and must match `row_count`. That happens only after a crash between the seal and the removal; a seal that has just committed removes its file as before.

**Where a matching id was taken for our own.**
- `sealReserved` deleted the reserved file for any row that was not active. It now asks `sealedFile`, and otherwise reserves a new late id and seals under that.
- `sealLate` could lose its insert to an import that arrived during the seal. It left its Parquet in `segments/sealed/` under the import's id, and the retry deleted the file. It now takes the Parquet back and the file gets a new id at once.
- `ensureCatalogRow` accepted any row. It now returns `errIDTaken` unless the row is active, also when the import wins between its read and its insert. `openLate` tries the next number, and a window's own id falls back to a late segment. Files the open created are removed; files that were there are queued for a late seal.
- Recovery compared files next to an archived or rehydrated row with its `row_count`, and reopened files next to a lost row of an open window. Files next to an import's row now always go to a late seal. `copyCheck` checks the row again when it runs.
- `renameStrayLate` took a row for proof that a reserved file was sealed.
- `parquetInTheWay` could finish a seal under an import's row when the Parquet at its path was identical.
- The deferred writes for a full disk (`runDeferred`) now log an import that took the id. A Parquet that cannot be registered for that reason stays in `segments/sealed/` and is logged as below.

**A Parquet left under an import's id.** An earlier version's `sealLate` could leave its Parquet in `segments/sealed/` under the import's id and then delete the source file, so that Parquet can be the only copy. The deferred registration above can leave one too. Recovery cannot register it under a taken id, and it does not rename it by itself, since it cannot tell whether another segment already holds the events. `logImportedParquet` logs an error at each start with the path and how to recover it. While any job for the window is queued it does not advise to rename: its files can be the Parquet's source, also under a new late id, and are sealed late, so renaming would store the events twice.

**A reserved file that cannot be counted.** When its id is sealed here and the count's error shows damage (not a DuckDB database, cut short, a wrong checksum, no `events` table), a retry can never succeed and would keep every `logpond seal` failing. The file and its WAL move to `orphans/`, with an error in the log. Any other error, such as a permission, a lock, too many open files, memory or disk, is retried, since the file can be fine.

**Reopening a lost row's files on a full disk.** The row's return to `active` can be deferred, so the reopen skips `ensureCatalogRow`, as it does for a deferred insert. With the stricter check, startup would otherwise fail.

**Not changed.** Imports are not refused for having a late id: moving late segments between servers is a normal use, and the server now gives way. Events whose only copy an earlier version deleted before it was sealed cannot be recovered. Those it had written to a Parquet first can: see "A Parquet left under an import's id".
