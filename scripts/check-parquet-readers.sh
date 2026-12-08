#!/usr/bin/env bash
#
# check-parquet-readers.sh - prove sealed segments open outside Logpond.
#
# Seals a fresh segment through the real segment manager (via the
# TestParquetReadersFixture Go test), writes its manifest next to the
# Parquet file, then opens the file with the duckdb CLI and pyarrow and
# compares row count, column names and types against the manifest
# (PRD §19 #5). CI runs this on every pull request.
#
# Usage:
#   scripts/check-parquet-readers.sh [OUT_DIR | MANIFEST]
#
# OUT_DIR defaults to tmp/claude/parquet-readers. Passing an existing
# segment-<id>.manifest.json skips sealing and checks that segment instead.
#
# Needs: go, a duckdb CLI ($DUCKDB, default duckdb) and a Python with the
# pinned pyarrow from scripts/parquet-readers-requirements.txt ($PYTHON,
# default python3).

set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
target="${1:-$root/tmp/claude/parquet-readers}"
duckdb="${DUCKDB:-duckdb}"
python="${PYTHON:-python3}"

if [[ "$target" == *.manifest.json ]]; then
  manifest="$target"
else
  mkdir -p "$target"
  out="$(cd "$target" && pwd)"
  (cd "$root" && LOGPOND_PARQUET_FIXTURE_DIR="$out" \
    go test -count=1 -run '^TestParquetReadersFixture$' ./internal/segments)
  manifest="$(find "$out/data/segments/sealed" -name 'segment-*.manifest.json' | head -n 1)"
  if [[ -z "$manifest" ]]; then
    echo "error: no manifest written under $out" >&2
    exit 1
  fi
fi

exec "$python" -I "$root/scripts/check_parquet_readers.py" --duckdb "$duckdb" "$manifest"
