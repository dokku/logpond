#!/usr/bin/env bash
# Runs a sealed-read measurement on two identical droplets at once: main on
# <ssh-a> and the branch on <ssh-b>, with b's cases stopped and gated
# against a's results as they arrive. Run it on your machine; it reaches
# the droplets with your ssh and needs no credentials of its own.
#
# Usage:
#   measure173-pair.sh [-k] [-n] [-A] <quick|full> <1kb|32kb> <cpus> <memory> <ssh-a> <ssh-b> <main-src> <branch-src> <local-out>
#   measure173-pair.sh stop <ssh-a> <ssh-b> [<run-id>]
#
# <main-src> must be a checkout on both droplets (b writes its fixtures
# with it, so both measure the same fixtures) and <branch-src> one on b.
# Before the pair it compares the droplets' size, CPU model, kernel and
# Docker image (-k goes on when they differ, noted in the report). Then,
# once per pair, it measures main afresh on both droplets at once (an A/A
# run, in the tier being compared, with the early stop off) and refuses to
# compare while any case of 5s or more differs by over 5% between them, or
# one droplet finished a case the other did not. The A/A result is kept on
# b in $REMOTE_DATA/aa, keyed by the tier, part, container CPUs and memory
# and both droplets' name, CPU model, kernel and image, for 14 days; -A
# runs it again. a's results are copied to b through this machine every
# $POLL seconds (15). -n turns the early stop off for the branch. Each of
# the A/A and the branch pair is given up after $LIMIT seconds (7 hours).
#
# Results land in <local-out>/<run-id>/; the combined report is
# <local-out>/<run-id>/report.md. On the droplets the run uses $REMOTE
# (/root/lp173-pair) and $REMOTE_DATA (/var/lib/lp173); containers are
# named $PREFIX-<run-id>-<label>-<part> (PREFIX lp173). "stop" stops a
# pair on both droplets (the run ID the driver printed, or the last one
# started): its measure173.sh processes that have not ended, by PID, then
# that run's containers. SSH and SCP replace the ssh and scp commands;
# SSH_OPTS and SCP_OPTS replace their options (by default a 10s connect
# timeout, keepalives and BatchMode, so a key must be in your agent).
# REMOTE_ENV is put before each remote measure173.sh (for example
# "HOST_SIZE=s-2vcpu-4gb").
set -u
SSH=${SSH:-ssh}
SCP=${SCP:-scp}
SSH_OPTS=${SSH_OPTS:--o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=4 -o BatchMode=yes}
SCP_OPTS=${SCP_OPTS:-$SSH_OPTS}
REMOTE=${REMOTE:-/root/lp173-pair}
REMOTE_DATA=${REMOTE_DATA:-/var/lib/lp173}
REMOTE_ENV=${REMOTE_ENV:-}
PREFIX=${PREFIX:-lp173}
POLL=${POLL:-15}
LIMIT=${LIMIT:-25200}
AA_MAX_AGE_DAYS=14
AA_MAX_DIFF=5
HERE=$(cd "$(dirname "$0")" && pwd)

usage() {
  sed -n '2,35p' "$0"
  exit 2
}

# Values put into remote shell commands: plain words only.
plain() {
  case "$2" in
    "" | *[!A-Za-z0-9_./-]*) echo "$1 must be letters, digits, '_', '.', '/' or '-', not '$2'" >&2; exit 2 ;;
  esac
}
absolute() {
  plain "$1" "$2"
  case "$2" in /*) ;; *) echo "$1 must be an absolute path, not $2" >&2; exit 2 ;; esac
}

remote() {
  local host=$1
  shift
  # shellcheck disable=SC2086 # SSH_OPTS is a list of options
  "$SSH" $SSH_OPTS "$host" "$*"
}

copy() {
  # shellcheck disable=SC2086 # SCP_OPTS is a list of options
  "$SCP" $SCP_OPTS -q "$@"
}

absolute REMOTE "$REMOTE"
absolute REMOTE_DATA "$REMOTE_DATA"
case "$PREFIX" in
  "" | *[!A-Za-z0-9_.-]*) echo "PREFIX must be letters, digits, '_', '.' or '-', not '$PREFIX'" >&2; exit 2 ;;
esac

if [ "${1:-}" = stop ]; then
  [ $# = 3 ] || [ $# = 4 ] || usage
  getrun="cat $REMOTE/current 2> /dev/null"
  if [ $# = 4 ]; then
    plain run-id "$4"
    getrun="echo $4"
  fi
  for h in "$2" "$3"; do
    remote "$h" "run=\$($getrun) || exit 0
      for p in $REMOTE/\$run/*/*.pid; do
        [ -f \"\$p\" ] || continue
        [ -f \"\${p%.pid}.exit\" ] && continue
        kill \"\$(cat \"\$p\")\" 2> /dev/null
      done
      ids=\$(docker ps -q --filter name=^/$PREFIX-\$run-)
      [ -z \"\$ids\" ] || docker rm -f \$ids > /dev/null
      echo \"stopped \$run on \$(hostname)\""
  done
  exit 0
fi

KEEP='' NOSTOP='' AGAIN=''
while getopts knA opt; do
  case "$opt" in
    k) KEEP=1 ;;
    n) NOSTOP=1 ;;
    A) AGAIN=1 ;;
    *) usage ;;
  esac
done
shift $((OPTIND - 1))
[ $# = 9 ] || usage
TIER=$1 PART=$2 CPUS=$3 MEM=$4 A=$5 B=$6 MAIN=$7 BRANCH=$8 LOCAL=$9
case "$TIER" in quick | full) ;; *) usage ;; esac
case "$PART" in 1kb | 32kb) ;; *) usage ;; esac
plain cpus "$CPUS"
plain memory "$MEM"
absolute main-src "$MAIN"
absolute branch-src "$BRANCH"
RUN=$(date -u +%Y%m%dT%H%M%SZ)
OUTDIR="$LOCAL/$RUN"
mkdir -p "$OUTDIR" || exit 2
TMP=$(mktemp -d)
interrupted() {
  echo "interrupted: the runs go on on the droplets; stop them with: $0 stop $A $B $RUN" >&2
  rm -rf "$TMP"
  exit 130
}
trap interrupted INT TERM
trap 'rm -rf "$TMP"' EXIT

# run.sh starts measure173.sh in the background on a droplet, under
# nohup with the wrapper that writes its PID and exit code.
cat > "$TMP/run.sh" <<'EOF'
#!/usr/bin/env bash
# run.sh <dir> <side> <measure173.sh arguments>
dir=$1 side=$2
shift 2
bash "$(dirname "$0")/measure173.sh" "$@" > "$dir/$side.log" 2> "$dir/$side.err" < /dev/null &
echo $! > "$dir/$side.pid"
wait $!
echo $? > "$dir/$side.exit"
EOF
for h in "$A" "$B"; do
  remote "$h" "mkdir -p $REMOTE/$RUN" || exit 1
  copy "$HERE/measure173.sh" "$TMP/run.sh" "$h:$REMOTE/" || exit 1
done

# Are the droplets the same? Differences between them go straight into the gate.
ida=$(remote "$A" "$REMOTE_ENV bash $REMOTE/measure173.sh identity") || exit 1
idb=$(remote "$B" "$REMOTE_ENV bash $REMOTE/measure173.sh identity") || exit 1
echo "$ida" > "$OUTDIR/identity-a.txt"
echo "$idb" > "$OUTDIR/identity-b.txt"
field() { sed -n "s/^$1=//p" <<< "$2"; }
mismatch=''
for f in size cpu kernel image; do
  if [ "$(field $f "$ida")" != "$(field $f "$idb")" ]; then
    mismatch="$mismatch $f ($(field $f "$ida") against $(field $f "$idb"))"
  fi
done
if [ -n "$mismatch" ]; then
  if [ -z "$KEEP" ]; then
    echo "the droplets differ:$mismatch; -k to measure anyway" >&2
    exit 1
  fi
  echo "the droplets differ:$mismatch; going on (-k)" >&2
fi

# start <host> <dir> <side> <env> <measure173.sh arguments>: only the
# nohup goes to the background, inside the braces. "cd / && nohup ... &"
# would put the whole list in a background subshell still holding ssh's
# output, so ssh would wait for the run to end: b then started after a
# had finished, and waited for a live file the driver could not copy
# while it was blocked in b's start (#269).
start() {
  local host=$1 dir=$2 side=$3 env=$4
  shift 4
  remote "$host" "cd / && { DATA=$REMOTE_DATA PREFIX=$PREFIX-$RUN $env $REMOTE_ENV nohup bash $REMOTE/run.sh $dir $side $* > /dev/null 2> /dev/null < /dev/null & }"
}

# pair_run <tag> <a options> <b-label> <b-src> [b options]: main on a,
# <b-src> on b against a's results as they arrive. Waits for both, copies
# both back to $OUTDIR/<tag>-a and -b.
pair_run() {
  local tag=$1 aopts=$2 blabel=$3 bsrc=$4
  shift 4
  local dir="$REMOTE/$RUN/$tag" live="$REMOTE/$RUN/$tag/live/main.txt"
  remote "$A" "mkdir -p $dir" || return 1
  remote "$B" "mkdir -p $dir/live" || return 1
  # shellcheck disable=SC2086 # aopts is a list of options
  start "$A" "$dir" a "" $aopts "$TIER" "$PART" "$CPUS" "$MEM" "$dir/out-a" "main=$MAIN" || return 1
  start "$B" "$dir" b "BASELINE_FILE=$live FIXTURES_SRC=$MAIN" "$@" "$TIER" "$PART" "$CPUS" "$MEM" "$dir/out-b" "$blabel=$bsrc" || return 1
  # The last pair started, for stop without a run ID. A second pair
  # started meanwhile (and refused by the first one's lock) overwrites
  # it, so stop takes the run ID printed here.
  remote "$A" "echo $RUN > $REMOTE/current" && remote "$B" "echo $RUN > $REMOTE/current" || return 1
  echo "$tag: started $RUN on both droplets"
  # Copy a's whole result file to b through this machine (no a-to-b
  # connection), to a temp file then mv, so a dropped copy only delays it.
  local copied='' adone='' rc began=$SECONDS
  while :; do
    if [ $((SECONDS - began)) -gt "$LIMIT" ]; then
      echo "$tag: not ended after ${LIMIT}s; stop the runs with: $0 stop $A $B $RUN" >&2
      return 1
    fi
    if [ -z "$adone" ] && remote "$A" "test -f $dir/a.exit"; then
      adone=1
    fi
    if [ -z "$copied" ]; then
      remote "$A" "test -f $dir/out-a/main-$PART.txt"
      rc=$?
      if [ "$rc" = 0 ]; then
        if remote "$A" "cat $dir/out-a/main-$PART.txt" > "$TMP/main.txt"; then
          if [ -n "$adone" ]; then
            echo "M173 baseline end" >> "$TMP/main.txt"
          fi
          if copy "$TMP/main.txt" "$B:$live.tmp" && remote "$B" "mv $live.tmp $live" && [ -n "$adone" ]; then
            copied=1
          fi
        fi
      elif [ "$rc" = 1 ] && [ -n "$adone" ]; then
        # a ended with no result file (its fixtures failed): end b's wait.
        echo "M173 baseline end" > "$TMP/main.txt"
        copy "$TMP/main.txt" "$B:$live.tmp" && remote "$B" "mv $live.tmp $live" && copied=1
      fi
      # Any other code is ssh failing: try again next time.
    fi
    if [ -n "$copied" ] && remote "$B" "test -f $dir/b.exit"; then
      break
    fi
    sleep "$POLL"
  done
  copy -r "$A:$dir" "$OUTDIR/$tag-a" || return 1
  copy -r "$B:$dir" "$OUTDIR/$tag-b" || return 1
  echo "$tag: a exit $(cat "$OUTDIR/$tag-a/a.exit"), b exit $(cat "$OUTDIR/$tag-b/b.exit")"
}

# The A/A record: keyed by the run's shape and both droplets.
hostkey() { echo "$(field hostname "$1")-$(field cpu_hash "$1")-$(field kernel "$1")-$(field image "$1")"; }
aakey="v1-$TIER-$PART-${CPUS}cpu-$MEM-$(hostkey "$ida")-$(hostkey "$idb")"
case "$aakey" in
  *[!A-Za-z0-9_.-]*) echo "A/A key $aakey has unsafe characters" >&2; exit 1 ;;
esac
aafile="$REMOTE_DATA/aa/$aakey.md"
aa=$(remote "$B" "cat $aafile 2> /dev/null") || aa=''
aaepoch=$(sed -n 's/^epoch=//p' <<< "$aa")
if [ -n "$AGAIN" ] || [ -z "$aa" ] || [ -z "$aaepoch" ] \
  || [ $(($(date -u +%s) - aaepoch)) -gt $((AA_MAX_AGE_DAYS * 86400)) ]; then
  echo "A/A: measuring main on both droplets ($TIER tier)"
  # -f on a: both droplets measure main now, not one from a's store.
  pair_run aa -f main-b "$MAIN" -n || exit 1
  rep="$OUTDIR/aa-b/out-b/report-main-b-$PART.md"
  if [ ! -f "$rep" ]; then
    echo "A/A: b wrote no report ($rep); see $OUTDIR/aa-b" >&2
    exit 1
  fi
  diff=$(sed -n -E 's/.*Largest difference on cases of [0-9]+s or more: ([0-9.]+)%.*/\1/p' "$rep" | head -n 1)
  one=$(sed -n -E 's/.*Ok on one side only: ([0-9]+)\..*/\1/p' "$rep" | head -n 1)
  verdict=pass
  if [ "${one:-1}" != 0 ] || { [ -n "$diff" ] && awk -v d="$diff" -v m="$AA_MAX_DIFF" 'BEGIN { exit !(d > m) }'; }; then
    verdict=fail
  fi
  {
    echo "verdict=$verdict"
    echo "measured=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "epoch=$(date -u +%s)"
    echo "largest=${diff:-none}"
    echo "one_sided=${one:-unknown}"
    echo
    cat "$rep"
  } > "$TMP/aa.md"
  remote "$B" "mkdir -p $REMOTE_DATA/aa" && copy "$TMP/aa.md" "$B:$aafile.tmp" && remote "$B" "mv $aafile.tmp $aafile" || exit 1
  aa=$(cat "$TMP/aa.md")
fi
aaline="A/A $aafile, measured $(sed -n 's/^measured=//p' <<< "$aa"): $(sed -n 's/^verdict=//p' <<< "$aa"), largest difference $(sed -n 's/^largest=//p' <<< "$aa")%, ok on one side only $(sed -n 's/^one_sided=//p' <<< "$aa")."
echo "$aaline"
if [ "$(sed -n 's/^verdict=//p' <<< "$aa")" != pass ]; then
  echo "A/A failed: the droplets differ by more than ${AA_MAX_DIFF}% (or finished different cases); not comparing. Run with -A once they are fixed or replaced." >&2
  exit 1
fi

nflag=()
if [ -n "$NOSTOP" ]; then
  nflag=(-n)
fi
pair_run pair "" branch "$BRANCH" ${nflag[@]+"${nflag[@]}"} || exit 1
rep="$OUTDIR/pair-b/out-b/report-branch-$PART.md"
{
  echo "Pair run $RUN, $A (main) against $B (branch), measured $(date -u +%Y-%m-%dT%H:%M:%SZ)."
  if [ -n "$mismatch" ]; then
    echo "The droplets differ:$mismatch (-k)."
  fi
  echo "$aaline"
  echo
  cat "$rep" 2> /dev/null || echo "b wrote no report; see $OUTDIR/pair-b"
} > "$OUTDIR/report.md"
echo "report: $OUTDIR/report.md"
