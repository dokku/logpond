# Internals

Design spec and dev-process notes. These docs are written for contributors to Logpond, not operators running it. For user-facing documentation see [`../README.md`](../README.md).

- [PRD.md](PRD.md) - product requirements (v1.8).
- [IMPLEMENTATION-NOTES.md](IMPLEMENTATION-NOTES.md) - per-phase divergences from the plan, with reasons, through Phase 17.
- [notes/](notes/README.md) - divergences for work after Phase 17, one file per ticket.
- [IMPLEMENTATION-STATUS.md](IMPLEMENTATION-STATUS.md) - the phase checklist.
- [perf-history.md](perf-history.md) - how long each read action took as changes merged, with the commit, setup, time and peak memory.
- [ui-layout.md](ui-layout.md) - where UI code lives and how a feature adds JS, CSS, template slot fragments, routes and icons.
- `IMPLEMENTATION-PLAN.md` - the 16-phase build plan. Not checked into git (see `.gitignore`); keep your local copy alongside the others.

## Parquet reader check

PRD §19 #5 says a sealed segment opens in `duckdb` and `pyarrow` without Logpond running. The `parquet-readers` job in the `ci` workflow checks this on every push and pull request: `scripts/check-parquet-readers.sh` seals a fresh segment through the real segment manager (`TestParquetReadersFixture` in `internal/segments`, which only runs when `LOGPOND_PARQUET_FIXTURE_DIR` is set), writes its manifest the way the archive backends do, then `scripts/check_parquet_readers.py` opens the Parquet file with the duckdb CLI and pyarrow and compares the row count, column names and column types against the manifest and the schema_version 1 columns. It fails unless `timestamp` is `TIMESTAMP_MICROS` with `isAdjustedToUTC=true` and `attributes` has the `JSON` logical type (PRD §7.2); `--legacy-types` accepts the types segments sealed before #86 have, as warnings. The duckdb CLI version is pinned in the job (`DUCKDB_VERSION`) and pyarrow in `scripts/parquet-readers-requirements.txt`.

To run it locally you need Go, a duckdb CLI (`DUCKDB=/path/to/duckdb` if it is not on `PATH`) and a Python with the pinned pyarrow (`PYTHON=...`). Passing a `segment-<id>.manifest.json` instead of an output directory checks that segment without sealing a new one, so the Python half can run in a container against a segment sealed on the host.
