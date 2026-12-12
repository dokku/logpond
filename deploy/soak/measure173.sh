#!/usr/bin/env bash
# Runs the sealed-read measurement harness (internal/query/measure173_test.go,
# build tag measure173) on a test host, one source tree after another, back
# to back, each in its own container. Run it on the host, not your machine.
#
# Usage:
#   measure173.sh <1kb|32kb> <cpus> <memory> <out-dir> <label>=<src-dir>[:unbounded] ...
#
# Each <src-dir> is a checkout to measure; copy internal/query/measure173_test.go
# into a checkout that predates it. ":unbounded" runs that tree without a
# sealed-read pool (LP173_UNBOUNDED=1), for a tree from before #173 or as a
# baseline. Results go to <out-dir>/<label>-<part>.txt (stderr beside it in
# .err), progress to <out-dir>/status.txt.
#
# Kept between runs: the fixtures in $DATA (default /var/lib/lp173), written
# by the first tree and written again only when its generator or their shape
# changes, and the Go caches in the lp173-gocache and lp173-gomod volumes.
# REGENERATE=1 writes the fixtures again. $DATA and each <src-dir> must be
# absolute; one run at a time holds a lock on $DATA. Containers are named
# lp173-<label>-<part>; set PREFIX to change "lp173". DOCKER replaces the
# docker command.
set -u
if [ $# -lt 5 ]; then
  sed -n '2,21p' "$0"
  exit 2
fi
PART=$1 CPUS=$2 MEM=$3 OUT=$4
shift 4
DATA=${DATA:-/var/lib/lp173}
PREFIX=${PREFIX:-lp173}
DOCKER=${DOCKER:-docker}
case "$PART" in
  1kb | 32kb) ;;
  *) echo "part must be 1kb or 32kb, not $PART" >&2; exit 2 ;;
esac
# A path docker mounts must be absolute (a relative one becomes a named
# volume) and free of ":" (the -v separator).
mountable() {
  case "$1" in
    /*:*) return 1 ;;
    /*) return 0 ;;
    *) return 1 ;;
  esac
}
if ! mountable "$DATA"; then
  echo "DATA must be an absolute path without ':', not $DATA" >&2
  exit 2
fi
for spec in "$@"; do
  label=${spec%%=*}
  src=${spec#*=}
  src=${src%:unbounded}
  if [ "$spec" = "${spec#*=}" ] || [ ! -d "$src" ]; then
    echo "$spec is not <label>=<src-dir>[:unbounded] with an existing src-dir" >&2
    exit 2
  fi
  if ! mountable "$src"; then
    echo "$spec: the src-dir must be an absolute path without ':'" >&2
    exit 2
  fi
  case "$label" in
    "" | *[!A-Za-z0-9_.-]*)
      echo "$spec: the label must be letters, digits, '.', '_' or '-'" >&2
      exit 2 ;;
  esac
done
mkdir -p "$OUT" "$DATA" || exit 2
# One run at a time on a data folder: another run could rewrite a fixture
# this one is measuring.
if command -v flock > /dev/null; then
  exec 9> "$DATA/.lock"
  if ! flock -n 9; then
    echo "another measurement is using $DATA" >&2
    exit 2
  fi
fi

run() {
  local src=$1 name=$2
  shift 2
  "$DOCKER" run --rm --name "$PREFIX-$name" --cpus "$CPUS" --memory "$MEM" \
    -e DUCKDB_JE_MALLOC_CONF=dirty_decay_ms:0,muzzy_decay_ms:0 \
    -e LP173_MEASURE="$PART" -e LP173_DIR=/data "$@" \
    -v "$src":/src -v "$DATA":/data -v lp173-gocache:/root/.cache -v lp173-gomod:/go/pkg/mod \
    -w /src golang:1.27-bookworm \
    go test -tags measure173 ./internal/query -run '^TestMeasure173$' -v -timeout 6h -count=1
}

echo "start $(date -u)" >> "$OUT/status.txt"
first=${1#*=}
first=${first%:unbounded}
regen=()
if [ -n "${REGENERATE:-}" ]; then
  regen=(-e LP173_REGENERATE=1)
fi
run "$first" "fixtures-$PART" -e LP173_BUILD_ONLY=1 ${regen[@]+"${regen[@]}"} > "$OUT/fixtures-$PART.txt" 2> "$OUT/fixtures-$PART.err"
code=$?
echo "fixtures $PART exit $code $(date -u)" >> "$OUT/status.txt"
if [ "$code" != 0 ]; then
  echo "failed" >> "$OUT/status.txt"
  exit 1
fi
for spec in "$@"; do
  label=${spec%%=*}
  src=${spec#*=}
  extra=(-e LP173_REUSE=1)
  case "$src" in
    *:unbounded) src=${src%:unbounded}; extra+=(-e LP173_UNBOUNDED=1) ;;
  esac
  run "$src" "$label-$PART" "${extra[@]}" > "$OUT/$label-$PART.txt" 2> "$OUT/$label-$PART.err"
  echo "$label $PART exit $? $(date -u)" >> "$OUT/status.txt"
done
echo "done" >> "$OUT/status.txt"
