#!/usr/bin/env bash
# Runs the sealed-read measurement harness (internal/query/measure173_test.go,
# build tag measure173) on a test host, one source tree after another, back
# to back, each in its own container. Run it on the host, not your machine.
#
# Usage:
#   measure173.sh [-f] [-n] <quick|full> <1kb|32kb> <cpus> <memory> <out-dir> <label>=<src-dir>[:unbounded] ...
#   measure173.sh identity
#
# The tier picks the cases: quick leaves out the page loads over the full
# 1KB hour and two pages at once and loads one page over a sample of the
# hour instead; full runs every case. Each <src-dir> is a checkout to
# measure; copy internal/query/measure173_test.go into a checkout that
# predates it. ":unbounded" runs that tree without a sealed-read pool
# (LP173_UNBOUNDED=1). Results go to <out-dir>/<label>-<part>.txt (stderr
# beside it in .err), progress to <out-dir>/status.txt, and each later
# tree's report against the first to <out-dir>/report-<label>-<part>.md.
#
# The first tree is the baseline (main). Its results are stored in
# $DATA/baselines, keyed by its commit, the fixtures' fingerprint, the host
# (size, CPU model, kernel), the Docker image and the container CPUs and
# memory; a later run with the same key, within MAX_AGE_DAYS (14), copies
# them rather than measuring that tree again. -f measures it again. A later
# tree's case is stopped once it runs 1.2 times the baseline's time, unless
# the baseline took under 5s; -n turns the stop off.
# BASELINE_FILE=<abs path> instead measures every tree against that file
# while another host's run of main is still writing it (two-droplet mode;
# see measure173-pair.sh); nothing is stored. FIXTURES_SRC=<abs src-dir>
# writes the fixtures with that tree rather than the first.
# "identity" prints this host's size, CPU model, kernel and image ID.
#
# Kept between runs: the fixtures in $DATA (default /var/lib/lp173), written
# by the first tree and written again only when its generator or their shape
# changes, and the Go caches in the lp173-gocache and lp173-gomod volumes.
# REGENERATE=1 writes the fixtures again. $DATA and each <src-dir> must be
# absolute; one run at a time holds a lock on $DATA. Containers are named
# lp173-<label>-<part>; set PREFIX to change "lp173". DOCKER replaces the
# docker command; HOST_SIZE, HOST_CPU and HOST_NAME replace the host's size,
# CPU model and name.
set -u
# KEYV is the baseline key's format: raise it when the docker flags, the
# harness's environment or the key's parts change, so old baselines are
# not reused.
KEYV=1
IMAGE=golang:1.27-bookworm
DATA=${DATA:-/var/lib/lp173}
PREFIX=${PREFIX:-lp173}
DOCKER=${DOCKER:-docker}
BASELINE_FILE=${BASELINE_FILE:-}
FIXTURES_SRC=${FIXTURES_SRC:-}
MAX_AGE_DAYS=${MAX_AGE_DAYS:-14}

usage() {
  sed -n '2,39p' "$0"
  exit 2
}

sha() {
  if command -v sha256sum > /dev/null; then
    sha256sum | cut -c1-12
  else
    shasum -a 256 | cut -c1-12
  fi
}

safe() {
  tr -c 'A-Za-z0-9_.\n-' '_'
}

host_size() {
  if [ -n "${HOST_SIZE:-}" ]; then
    echo "$HOST_SIZE"
    return
  fi
  computed_size
}

computed_size() {
  local gib
  gib=$(awk '/^MemTotal:/ { printf "%d", $2 / 1048576 + 0.5 }' /proc/meminfo 2> /dev/null)
  echo "$(nproc 2> /dev/null || echo 0)cpu-${gib:-0}g"
}

cpu_model() {
  if [ -n "${HOST_CPU:-}" ]; then
    echo "$HOST_CPU"
    return
  fi
  awk -F': *' '/^model name/ { print $2; exit }' /proc/cpuinfo 2> /dev/null
}

kernel() {
  uname -r | safe
}

image_id() {
  local id
  if ! id=$("$DOCKER" image inspect -f '{{.Id}}' "$IMAGE" 2> /dev/null); then
    "$DOCKER" pull -q "$IMAGE" > /dev/null || return 1
    id=$("$DOCKER" image inspect -f '{{.Id}}' "$IMAGE") || return 1
  fi
  id=${id#sha256:}
  echo "${id:0:12}"
}

if [ "${1:-}" = identity ]; then
  echo "size=$(host_size)"
  echo "cpu=$(cpu_model)"
  echo "cpu_hash=$(cpu_model | sha | cut -c1-8)"
  echo "kernel=$(kernel)"
  echo "image=$(image_id || echo unknown)"
  echo "hostname=$(echo "${HOST_NAME:-$(hostname)}" | safe)"
  exit 0
fi

FRESH='' NOSTOP=''
while getopts fn opt; do
  case "$opt" in
    f) FRESH=1 ;;
    n) NOSTOP=1 ;;
    *) usage ;;
  esac
done
shift $((OPTIND - 1))
if [ $# -lt 6 ]; then
  usage
fi
TIER=$1 PART=$2 CPUS=$3 MEM=$4 OUT=$5
shift 5
case "$TIER" in
  quick | full) ;;
  *) echo "tier must be quick or full, not $TIER" >&2; exit 2 ;;
esac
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
if [ -n "$BASELINE_FILE" ]; then
  if ! mountable "$BASELINE_FILE"; then
    echo "BASELINE_FILE must be an absolute path without ':', not $BASELINE_FILE" >&2
    exit 2
  fi
  if [ -n "$FRESH" ]; then
    echo "-f has no meaning with BASELINE_FILE: nothing is stored" >&2
    exit 2
  fi
fi
if [ -n "$FIXTURES_SRC" ] && { [ ! -d "$FIXTURES_SRC" ] || ! mountable "$FIXTURES_SRC"; }; then
  echo "FIXTURES_SRC must be an existing absolute path without ':', not $FIXTURES_SRC" >&2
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
OUT=$(cd "$OUT" && pwd) || exit 2
if ! mountable "$OUT"; then
  echo "the out-dir must not contain ':', not $OUT" >&2
  exit 2
fi
# One run at a time on a data folder: another run could rewrite a fixture
# this one is measuring, or a baseline it is reading.
if command -v flock > /dev/null; then
  exec 9> "$DATA/.lock"
  if ! flock -n 9; then
    echo "another measurement is using $DATA" >&2
    exit 2
  fi
fi

status() {
  echo "$* $(date -u)" >> "$OUT/status.txt"
}

# The commit of a tree, with a hash of its changes when it has any (for
# example the harness copied into an older checkout). Fails when the tree
# is not a git checkout.
tree_commit() {
  local src=$1 commit changes
  commit=$(cd "$src" && git -c safe.directory="$src" rev-parse --short=12 HEAD 2> /dev/null) || return 1
  changes=$(cd "$src" && git -c safe.directory="$src" status --porcelain --untracked-files=all) || return 1
  if [ -n "$changes" ]; then
    commit="$commit-d$(cd "$src" && {
      git -c safe.directory="$src" diff HEAD --binary
      git -c safe.directory="$src" ls-files -z --others --exclude-standard | sort -z | while IFS= read -r -d '' f; do
        printf '%s\n' "$f"
        cat -- "$f"
      done
    } | sha)"
  fi
  echo "$commit"
}

run() {
  local src=$1 name=$2
  shift 2
  "$DOCKER" run --rm --name "$PREFIX-$name" --cpus "$CPUS" --memory "$MEM" \
    -e DUCKDB_JE_MALLOC_CONF=dirty_decay_ms:0,muzzy_decay_ms:0 \
    -e LP173_MEASURE="$PART" -e LP173_TIER="$TIER" -e LP173_DIR=/data "$@" \
    -v "$src":/src -v "$DATA":/data -v lp173-gocache:/root/.cache -v lp173-gomod:/go/pkg/mod \
    -w /src "$IMAGE" \
    go test -tags measure173 ./internal/query -run '^TestMeasure173$' -v -timeout 6h -count=1
}

# measure runs one tree; the rest of its arguments go to docker run.
measure() {
  local label=$1 src=$2
  shift 2
  local extra=(-e LP173_REUSE=1)
  case "$src" in
    *:unbounded) src=${src%:unbounded}; extra+=(-e LP173_UNBOUNDED=1) ;;
  esac
  run "$src" "$label-$PART" "${extra[@]}" "$@" > "$OUT/$label-$PART.txt" 2> "$OUT/$label-$PART.err"
  local code=$?
  status "$label $PART exit $code"
  return "$code"
}

report() {
  local label=$1
  sed -n -E 's/.*M173REPORT ?//p' "$OUT/$label-$PART.txt" > "$OUT/report-$label-$PART.md"
  if [ ! -s "$OUT/report-$label-$PART.md" ]; then
    rm -f "$OUT/report-$label-$PART.md"
    status "$label $PART wrote no report"
  fi
}

status "start tier $TIER part $PART"
if [ -n "${HOST_SIZE:-}" ]; then
  status "host size $HOST_SIZE given (computed $(computed_size))"
fi
first=${1#*=}
first=${first%:unbounded}
fixtures_src=${FIXTURES_SRC:-$first}
regen=()
if [ -n "${REGENERATE:-}" ]; then
  regen=(-e LP173_REGENERATE=1)
fi
run "$fixtures_src" "fixtures-$PART" -e LP173_BUILD_ONLY=1 ${regen[@]+"${regen[@]}"} > "$OUT/fixtures-$PART.txt" 2> "$OUT/fixtures-$PART.err"
code=$?
status "fixtures $PART exit $code"
if [ "$code" != 0 ]; then
  echo "failed" >> "$OUT/status.txt"
  exit 1
fi
prints=$(sed -n -E 's/.*M173 tier=[^ ]+ part=[^ ]+ fixtures=([0-9a-f]+).*/\1/p' "$OUT/fixtures-$PART.txt")
nostop=()
if [ -n "$NOSTOP" ]; then
  nostop=(-e LP173_NO_EARLY_STOP=1)
fi

if [ -n "$BASELINE_FILE" ]; then
  # Two-droplet mode: every tree against the file another host fills.
  mkdir -p "$(dirname "$BASELINE_FILE")" || exit 2
  touch "$BASELINE_FILE" || exit 2
  for spec in "$@"; do
    label=${spec%%=*}
    measure "$label" "${spec#*=}" -v "$(dirname "$BASELINE_FILE")":/baseline:ro \
      -e LP173_BASELINE="/baseline/$(basename "$BASELINE_FILE")" -e LP173_BASELINE_LIVE=1 ${nostop[@]+"${nostop[@]}"}
    report "$label"
  done
  echo "done" >> "$OUT/status.txt"
  exit 0
fi

base_label=${1%%=*}
base_spec=${1#*=}
key='' image='' origin=''
if [ -z "$prints" ]; then
  status "no fixture fingerprint in fixtures-$PART.txt (a harness from before #278): baseline not stored"
elif ! commit=$(tree_commit "$first"); then
  status "$first is not a git checkout (or git refused it): baseline not stored"
elif ! image=$(image_id); then
  status "no ID for image $IMAGE: baseline not stored"
else
  cpu_hash=$(cpu_model | sha | cut -c1-8)
  key="v$KEYV-$commit-${prints:0:12}-$(host_size | safe)-$cpu_hash-$(kernel)-$image-${CPUS}cpu-$MEM"
  case "$base_spec" in
    *:unbounded) key="$key-unbounded" ;;
  esac
  case "$key" in
    *[!A-Za-z0-9_.-]*) status "baseline key $key has unsafe characters: not stored"; key= ;;
  esac
  origin="M173 baseline key=$key measured=$(date -u +%Y-%m-%dT%H:%M:%SZ) epoch=$(date -u +%s) cpu=$(cpu_model | safe) kernel=$(kernel) image=$image"
fi
stored=
if [ -n "$key" ]; then
  stored="$DATA/baselines/$key/$PART-$TIER.txt"
fi
reuse=
if [ -n "$stored" ] && [ -z "$FRESH" ] && [ -f "$stored" ]; then
  epoch=$(sed -n -E 's/.*M173 baseline key=.* epoch=([0-9]+).*/\1/p' "$stored" | head -n 1)
  if [ -n "$epoch" ] && [ $(($(date -u +%s) - epoch)) -le $((MAX_AGE_DAYS * 86400)) ]; then
    reuse=1
  else
    status "baseline $key older than $MAX_AGE_DAYS days: measured again"
  fi
fi
if [ -n "$reuse" ]; then
  cp "$stored" "$OUT/$base_label-$PART.txt"
  status "$base_label $PART from baseline $key"
else
  if measure "$base_label" "$base_spec" && [ -n "$stored" ] \
    && grep -q 'M173 done' "$OUT/$base_label-$PART.txt"; then
    mkdir -p "$(dirname "$stored")" \
      && { echo "$origin"; cat "$OUT/$base_label-$PART.txt"; } > "$stored.tmp" \
      && mv "$stored.tmp" "$stored" \
      && status "$base_label $PART stored as baseline $key"
  fi
fi
shift
for spec in "$@"; do
  label=${spec%%=*}
  measure "$label" "${spec#*=}" -v "$OUT":/baseline:ro -e LP173_BASELINE="/baseline/$base_label-$PART.txt" ${nostop[@]+"${nostop[@]}"}
  report "$label"
done
echo "done" >> "$OUT/status.txt"
