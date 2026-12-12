#!/usr/bin/env bash
# Runs the sealed-read measurement harness (internal/query/measure173_test.go,
# build tag measure173) on a test host, one source tree after another, back
# to back, each in its own container. Run it on the host, not your machine.
#
# Usage:
#   measure173.sh <1kb|32kb> <cpus> <memory> <data-dir> <out-dir> <label>=<src-dir>[:unbounded] ...
#
# Each <src-dir> is a checkout to measure; copy internal/query/measure173_test.go
# into a checkout that predates it. ":unbounded" runs that tree without a
# sealed-read pool (LP173_UNBOUNDED=1), for a tree from before #173 or as a
# baseline. The fixtures are written once into <data-dir> with the first tree.
# Results go to <out-dir>/<label>-<part>.txt (stderr beside it in .err), progress to <out-dir>/status.txt.
# Containers are named lp173-<label>-<part>; set PREFIX to change "lp173".
set -u
if [ $# -lt 6 ]; then
  sed -n '2,15p' "$0"
  exit 2
fi
PART=$1 CPUS=$2 MEM=$3 DATA=$4 OUT=$5
shift 5
PREFIX=${PREFIX:-lp173}
mkdir -p "$OUT" "$DATA"

run() {
  local src=$1 name=$2 extra=$3
  docker run --rm --name "$PREFIX-$name" --cpus "$CPUS" --memory "$MEM" \
    -e DUCKDB_JE_MALLOC_CONF=dirty_decay_ms:0,muzzy_decay_ms:0 \
    -e LP173_MEASURE="$PART" -e LP173_DIR=/data $extra \
    -v "$src":/src -v "$DATA":/data -v "$PREFIX-gocache":/root/.cache -v "$PREFIX-gomod":/go/pkg/mod \
    -w /src golang:1.27-bookworm \
    go test -tags measure173 ./internal/query -run '^TestMeasure173$' -v -timeout 6h -count=1
}

echo "start $(date -u)" >> "$OUT/status.txt"
first=${1#*=}
first=${first%:unbounded}
run "$first" "fixtures-$PART" "-e LP173_BUILD_ONLY=1" > "$OUT/fixtures-$PART.txt" 2> "$OUT/fixtures-$PART.err"
echo "fixtures $PART exit $? $(date -u)" >> "$OUT/status.txt"
for spec in "$@"; do
  label=${spec%%=*}
  src=${spec#*=}
  extra=""
  case "$src" in
    *:unbounded) src=${src%:unbounded}; extra="-e LP173_UNBOUNDED=1" ;;
  esac
  run "$src" "$label-$PART" "$extra" > "$OUT/$label-$PART.txt" 2> "$OUT/$label-$PART.err"
  echo "$label $PART exit $? $(date -u)" >> "$OUT/status.txt"
done
echo "done" >> "$OUT/status.txt"
