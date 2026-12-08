"""Check that a sealed Logpond segment opens in the duckdb CLI and pyarrow.

Usage: python3 -I scripts/check_parquet_readers.py [--duckdb PATH] MANIFEST

MANIFEST is a segment-<id>.manifest.json (PRD §10.3) sitting next to its
Parquet file. Both readers must open the file without Logpond running
(PRD §19 #5), see the row count the manifest records, and see the
schema_version 1 columns (PRD §7.2) in order with the expected types.
Exits non-zero on any mismatch. scripts/check-parquet-readers.sh builds a
fresh sealed segment and runs this against it.
"""

import argparse
import datetime
import hashlib
import json
import os
import subprocess
import sys

import pyarrow.parquet as pq

COLUMNS = ["timestamp", "service", "level", "message", "host", "source", "attributes", "raw"]

# Accepted types per column, as each reader reports them. The first entry
# is what the sealer writes today; the others are the PRD §7.2 form
# (UTC-adjusted timestamp, JSON logical type for attributes), so fixing
# the writer does not break this check.
ARROW_TYPES = {c: {"string"} for c in COLUMNS}
ARROW_TYPES["timestamp"] = {"timestamp[us]", "timestamp[us, tz=UTC]", "timestamp[us, tz=+00:00]"}
ARROW_TYPES["attributes"] = {"string", "extension<arrow.json>"}
DUCKDB_TYPES = {c: {"VARCHAR"} for c in COLUMNS}
DUCKDB_TYPES["timestamp"] = {"TIMESTAMP", "TIMESTAMP WITH TIME ZONE"}
DUCKDB_TYPES["attributes"] = {"VARCHAR", "JSON"}

failures = []


def fail(reader, msg):
    failures.append(f"{reader}: {msg}")
    print(f"FAIL {reader}: {msg}")


def ok(reader, msg):
    print(f"ok   {reader}: {msg}")


def parse_time(s):
    return datetime.datetime.fromisoformat(s.replace("Z", "+00:00"))


def check_manifest(manifest, parquet_path):
    if manifest.get("manifest_version") != 1:
        fail("manifest", f"manifest_version {manifest.get('manifest_version')!r}, want 1")
    if manifest.get("schema_version") != 1:
        fail("manifest", f"schema_version {manifest.get('schema_version')!r}, want 1")
    with open(parquet_path, "rb") as f:
        digest = hashlib.sha256(f.read()).hexdigest()
    if digest != manifest.get("parquet_sha256"):
        fail("manifest", f"parquet_sha256 {manifest.get('parquet_sha256')} does not match file ({digest})")
    else:
        ok("manifest", f"sha256 matches {os.path.basename(parquet_path)}")


def check_pyarrow(manifest, parquet_path):
    pf = pq.ParquetFile(parquet_path)
    table = pf.read()
    names = table.schema.names
    if names != COLUMNS:
        fail("pyarrow", f"columns {names}, want {COLUMNS}")
    for field in table.schema:
        want = ARROW_TYPES.get(field.name)
        if want is not None and str(field.type) not in want:
            fail("pyarrow", f"column {field.name} type {field.type}, want one of {sorted(want)}")
    if table.num_rows != manifest["row_count"]:
        fail("pyarrow", f"{table.num_rows} rows, manifest row_count {manifest['row_count']}")
    if "source" in names and table.column("source").null_count:
        fail("pyarrow", "source has NULL values")
    if "attributes" in names:
        for i, v in enumerate(table.column("attributes").to_pylist()):
            if v is not None and not isinstance(json.loads(v), dict):
                fail("pyarrow", f"row {i} attributes is not a JSON object")
                break
    if "timestamp" in names and table.num_rows:
        ts = [t.replace(tzinfo=datetime.timezone.utc) if t.tzinfo is None else t
              for t in table.column("timestamp").to_pylist()]
        lo, hi = min(ts), max(ts)
        start, end = parse_time(manifest["time_start"]), parse_time(manifest["time_end"])
        if lo < start or hi > end:
            fail("pyarrow", f"timestamps {lo}..{hi} outside manifest {start}..{end}")

    # PRD §7.2 asks for these Parquet logical types. The sealer does not
    # write them yet (#86), so report the divergence without failing:
    # readers open the file either way. #86 turns these into failures.
    schema = pf.schema
    for i, name in enumerate(schema.names):
        lt = str(schema.column(i).logical_type)
        if name == "timestamp" and "isAdjustedToUTC=true" not in lt:
            print(f"warn pyarrow: timestamp logical type {lt}, PRD §7.2 wants isAdjustedToUTC=true (#86)")
        if name == "attributes" and lt != "JSON":
            print(f"warn pyarrow: attributes logical type {lt}, PRD §7.2 wants JSON (#86)")
    if not any(f.startswith("pyarrow") for f in failures):
        ok("pyarrow", f"{table.num_rows} rows, {len(names)} columns")


def duckdb_json(duckdb, sql):
    proc = subprocess.run([duckdb, "-json", "-c", sql], capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip() or f"duckdb exited {proc.returncode}")
    out = proc.stdout.strip()
    return json.loads(out) if out else []


def check_duckdb(duckdb, manifest, parquet_path):
    src = "read_parquet('" + parquet_path.replace("'", "''") + "')"
    try:
        desc = duckdb_json(duckdb, f"DESCRIBE SELECT * FROM {src}")
        stats = duckdb_json(duckdb,
                            "SELECT count(*) AS n, count(*) FILTER (WHERE source IS NULL) AS null_source, "
                            "count(*) FILTER (WHERE attributes IS NOT NULL AND NOT json_valid(attributes)) "
                            "AS bad_json, strftime(min(timestamp), '%Y-%m-%dT%H:%M:%S.%fZ') AS lo, "
                            f"strftime(max(timestamp), '%Y-%m-%dT%H:%M:%S.%fZ') AS hi FROM {src}")[0]
    except (RuntimeError, OSError) as e:
        fail("duckdb", f"could not read {parquet_path}: {e}")
        return
    names = [r["column_name"] for r in desc]
    if names != COLUMNS:
        fail("duckdb", f"columns {names}, want {COLUMNS}")
    for r in desc:
        want = DUCKDB_TYPES.get(r["column_name"])
        if want is not None and r["column_type"] not in want:
            fail("duckdb", f"column {r['column_name']} type {r['column_type']}, want one of {sorted(want)}")
    if int(stats["n"]) != manifest["row_count"]:
        fail("duckdb", f"{stats['n']} rows, manifest row_count {manifest['row_count']}")
    if int(stats["null_source"]):
        fail("duckdb", "source has NULL values")
    if int(stats["bad_json"]):
        fail("duckdb", f"{stats['bad_json']} rows with invalid attributes JSON")
    if stats["lo"] is not None:
        lo, hi = parse_time(stats["lo"]), parse_time(stats["hi"])
        start, end = parse_time(manifest["time_start"]), parse_time(manifest["time_end"])
        if lo < start or hi > end:
            fail("duckdb", f"timestamps {lo}..{hi} outside manifest {start}..{end}")
    if not any(f.startswith("duckdb") for f in failures):
        version = subprocess.run([duckdb, "--version"], capture_output=True, text=True).stdout.strip()
        ok("duckdb", f"{stats['n']} rows, {len(names)} columns ({version})")


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--duckdb", default="duckdb", help="duckdb CLI to run (default: duckdb on PATH)")
    ap.add_argument("manifest")
    args = ap.parse_args()

    with open(args.manifest) as f:
        manifest = json.load(f)
    parquet_path = os.path.join(os.path.dirname(os.path.abspath(args.manifest)), manifest["parquet_filename"])
    print(f"segment {manifest.get('segment_id')}: {parquet_path}")

    check_manifest(manifest, parquet_path)
    check_pyarrow(manifest, parquet_path)
    check_duckdb(args.duckdb, manifest, parquet_path)

    if failures:
        print(f"{len(failures)} check(s) failed")
        return 1
    print("all readers agree with the manifest")
    return 0


if __name__ == "__main__":
    sys.exit(main())
