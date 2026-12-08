#!/usr/bin/env bash
# Test-only script archive backend for the rehydrate banner e2e (#39).
# Stores each segment's Parquet and manifest in $ARCHIVE_DIR/<id>/ and
# copies them back on retrieve. With RETRIEVE=0 the retrieve mode
# reports itself unsupported (exit 64), like a write-only backend.
# RETRIEVE_DELAY sleeps before each retrieve so the e2e can see the
# banner's progress bar move.
set -euo pipefail

mode="${1:-}"
shift || true
seg="" parquet="" manifest="" out_parquet="" out_manifest="" probe=0
while [ $# -gt 0 ]; do
  case "$1" in
    --segment-id) seg="$2"; shift 2 ;;
    --parquet-path) parquet="$2"; shift 2 ;;
    --manifest-path) manifest="$2"; shift 2 ;;
    --output-parquet) out_parquet="$2"; shift 2 ;;
    --output-manifest) out_manifest="$2"; shift 2 ;;
    --probe) probe=1; shift ;;
    *) shift ;;
  esac
done

if [ "$mode" = retrieve ] && [ "${RETRIEVE:-1}" = 0 ]; then
  exit 64
fi
if [ "$probe" = 1 ]; then
  exit 0
fi

dir="${ARCHIVE_DIR:?}/$seg"
case "$mode" in
  archive)
    mkdir -p "$dir"
    cp "$parquet" "$dir/segment.parquet"
    cp "$manifest" "$dir/manifest.json"
    echo "LOGPOND_ARCHIVE_REF=$dir"
    ;;
  retrieve)
    sleep "${RETRIEVE_DELAY:-0}"
    cp "$dir/segment.parquet" "$out_parquet"
    cp "$dir/manifest.json" "$out_manifest"
    ;;
  verify)
    [ -f "$dir/segment.parquet" ]
    ;;
  *) exit 64 ;;
esac
