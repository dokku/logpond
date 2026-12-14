#!/usr/bin/env bash
# Checks deploy/soak/measure173-pair.sh with stub ssh, scp and docker: two
# "droplets" are folders under a temp dir, and /rmt in remote paths is
# each one's own. Covers a finished pair, the A/A record, -A, stop, the
# A/A's refusal, a failed main and a host mismatch. Needs no droplet,
# Docker or Go.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
PAIR="$HERE/../measure173-pair.sh"
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
failed=0

fail() {
  echo "FAIL: $*" >&2
  failed=1
}

# ssh [-o opt]... <host> <cmd>: runs cmd here with /rmt as the host's
# folder and the host's CPU model and name.
cat > "$WORK/ssh" <<EOF
#!/usr/bin/env bash
while [ "\$1" = -o ]; do shift 2; done
host=\$1
shift
cmd="\$*"
cmd=\${cmd//\/rmt/$WORK/\$host/rmt}
export HOST_CPU="\$(cat $WORK/\$host/cpu)" HOST_NAME=\$host
# Through a pipe, as ssh's channel: like ssh, it returns only once every
# process holding its output has closed it, so a background job left
# attached to it holds the driver as on a droplet (#269).
bash -c "\$cmd" | cat
exit "\${PIPESTATUS[0]}"
EOF
# scp [-o opt]... [-q] [-r] <src>... <dst>, any may be <host>:<path>.
cat > "$WORK/scp" <<EOF
#!/usr/bin/env bash
args=() skip=
for a in "\$@"; do
  if [ -n "\$skip" ]; then skip=; continue; fi
  case "\$a" in
    -o) skip=1 ;;
    -q | -r) ;;
    *:*) h=\${a%%:*}; p=\${a#*:}; args+=("$WORK/\$h\$p") ;;
    *) args+=("\$a") ;;
  esac
done
exec cp -R "\${args[@]}"
EOF
# docker: prints the harness's lines. In live mode (b) it waits for the
# end marker and prints an A/A-shaped report with STUB_DIFF. A container
# whose name ends in -STUB_FAIL fails, on STUB_FAIL_HOST only when set.
cat > "$WORK/docker" <<'EOF'
#!/usr/bin/env bash
calls="$(dirname "$0")/calls"
case "$1" in
  image) echo "sha256:abcdef0123456789"; exit 0 ;;
  pull) exit 0 ;;
  ps) echo "ps ${*:2}" >> "$calls"; echo c1; exit 0 ;;
  rm) echo "rm ${*:2}" >> "$calls"; exit 0 ;;
esac
name='' envs=() mounts=()
while [ $# -gt 0 ]; do
  case "$1" in
    --name) name=$2; shift ;;
    -e) envs+=("$2"); shift ;;
    -v) mounts+=("$2"); shift ;;
  esac
  shift
done
echo "$name ${envs[*]}" >> "$calls"
if [ -n "${STUB_FAIL:-}" ] && [ "${name%-"$STUB_FAIL"}" != "$name" ] \
  && { [ -z "${STUB_FAIL_HOST:-}" ] || [ "$STUB_FAIL_HOST" = "${HOST_NAME:-}" ]; }; then
  exit 1
fi
echo "    x:1: M173 tier=quick part=1kb fixtures=0123456789abcdef"
case " ${envs[*]} " in *" LP173_BUILD_ONLY=1 "*) exit 0 ;; esac
echo "    x:2: M173 shape=1kb-hour path=count pages=0 peak_rss=10MiB ok n=1 t=10.00s"
case " ${envs[*]} " in
  *" LP173_BASELINE_LIVE=1 "*)
    dir=
    for m in "${mounts[@]}"; do
      case "$m" in *:/baseline:ro) dir=${m%:/baseline:ro} ;; esac
    done
    for _ in $(seq 1 100); do
      grep -q "M173 baseline end" "$dir/main.txt" 2> /dev/null && break
      sleep 0.1
    done
    grep -q "M173 baseline end" "$dir/main.txt" || { echo "    x:3: M173REPORT no end marker"; exit 1; }
    one=0
    grep -q "path=count" "$dir/main.txt" || one=1
    echo "    x:3: M173REPORT Tier quick, part 1kb."
    echo "    x:3: M173REPORT "
    echo "    x:3: M173REPORT Largest difference on cases of 5s or more: ${STUB_DIFF:-1.0}% (1kb-hour count). Ok on one side only: $one."
    ;;
esac
echo "    x:4: M173 done"
EOF
chmod +x "$WORK/ssh" "$WORK/scp" "$WORK/docker"

setup() {
  rm -rf "$WORK/ha" "$WORK/hb" "$WORK/out"
  : > "$WORK/calls"
  for h in ha hb; do
    mkdir -p "$WORK/$h/rmt"
    echo "Test CPU" > "$WORK/$h/cpu"
    for t in main branch; do
      git init -q "$WORK/$h/rmt/$t"
      (cd "$WORK/$h/rmt/$t" && echo "$t" > f && git add f && git -c user.name=t -c user.email=t@t commit -qm "$t")
    done
  done
}

export SSH="$WORK/ssh" SCP="$WORK/scp" REMOTE=/rmt/pair REMOTE_DATA=/rmt/data POLL=0.2 PREFIX=lp278
base_env="DOCKER=$WORK/docker HOST_SIZE=2cpu-4g"
pair() { "$PAIR" quick 1kb 2 3g ha hb /rmt/main /rmt/branch "$WORK/out"; }
ran() { grep -q "^lp278-[0-9TZ]*-$1 " "$WORK/calls"; }

# A finished pair: the A/A runs first and passes, then the branch is
# compared, and the report names the A/A.
setup
REMOTE_ENV="$base_env" pair > "$WORK/log1" || fail "pair failed: $(cat "$WORK/log1")"
rep=("$WORK"/out/*/report.md)
[ -f "${rep[0]}" ] || fail "no combined report"
grep -q "^A/A /rmt/data/aa/v1-quick-1kb-2cpu-3g-ha-.*: pass, largest difference 1.0%" "${rep[0]}" || fail "report does not name the A/A: $(cat "${rep[0]}")"
grep -q "Largest difference" "${rep[0]}" || fail "report lacks b's report"
aa=("$WORK"/hb/rmt/data/aa/*.md)
[ -f "${aa[0]}" ] || fail "A/A not stored on b"
grep -q "LP173_NO_EARLY_STOP=1" "$WORK/calls" || fail "A/A ran with the early stop on"
ran main-b-1kb || fail "A/A did not run main on b"
ran main-1kb || fail "A/A did not run main on a"
grep -q "^lp278-[0-9TZ]*-branch-1kb .*LP173_BASELINE_LIVE=1" "$WORK/calls" || fail "branch not run against the live file"
: > "$WORK/calls"

# A second pair reuses the A/A, and a its stored main: only the branch runs.
sleep 1
REMOTE_ENV="$base_env" pair > "$WORK/log2" || fail "second pair failed: $(cat "$WORK/log2")"
ran main-b-1kb && fail "A/A ran again within 14 days"
ran main-1kb && fail "a measured main despite its stored baseline"
ran branch-1kb || fail "second pair did not run the branch"
: > "$WORK/calls"

# -A runs the A/A again, and a measures main afresh despite its store.
sleep 1
REMOTE_ENV="$base_env" "$PAIR" -A quick 1kb 2 3g ha hb /rmt/main /rmt/branch "$WORK/out" > "$WORK/log2b" || fail "-A pair failed"
ran main-1kb || fail "the A/A took a's stored baseline"
ran main-b-1kb || fail "-A did not run the A/A"
: > "$WORK/calls"

# stop kills a process of the last run that has not ended, by PID, leaves
# ended ones, and removes only that run's containers.
run=$(cat "$WORK/ha/rmt/pair/current")
sleep 30 &
alive=$!
echo "$alive" > "$WORK/ha/rmt/pair/$run/pair/x.pid"
sleep 30 &
ended=$!
echo "$ended" > "$WORK/ha/rmt/pair/$run/pair/y.pid"
echo 0 > "$WORK/ha/rmt/pair/$run/pair/y.exit"
PATH="$WORK:$PATH" "$PAIR" stop ha hb > "$WORK/log-stop" || fail "stop failed"
sleep 0.2
if kill -0 "$alive" 2> /dev/null; then
  fail "stop left a running PID"
  kill "$alive"
fi
if kill -0 "$ended" 2> /dev/null; then
  kill "$ended"
else
  fail "stop killed the PID of a process that had ended"
fi
grep -q "^ps -q --filter name=^/lp278-$run-$" "$WORK/calls" || fail "stop did not keep to the run's containers: $(cat "$WORK/calls")"
grep -q "^rm -f c1" "$WORK/calls" || fail "stop did not remove the run's containers"
: > "$WORK/calls"
# With a run ID it stops that run, not the last one.
PATH="$WORK:$PATH" "$PAIR" stop ha hb 20260101T000000Z > "$WORK/log-stop2" || fail "stop with a run ID failed"
grep -q "^ps -q --filter name=^/lp278-20260101T000000Z-$" "$WORK/calls" || fail "stop ignored the run ID: $(cat "$WORK/calls")"

# An A/A over 5% refuses, and is remembered.
setup
if REMOTE_ENV="$base_env STUB_DIFF=7.5" pair > "$WORK/log3.out" 2> "$WORK/log3"; then
  fail "a 7.5% A/A was accepted"
fi
ran branch-1kb && fail "branch measured after a failed A/A"
grep -q "^verdict=fail" "$WORK"/hb/rmt/data/aa/*.md || fail "failed A/A not stored"

# Main fails at its fixtures on a only: b still gets the end marker and
# ends cleanly, and the A/A refuses (no case ok on both).
setup
if REMOTE_ENV="$base_env STUB_FAIL=fixtures-1kb STUB_FAIL_HOST=ha" pair > "$WORK/log4.out" 2> "$WORK/log4"; then
  fail "a pair whose main failed was accepted"
fi
run=$(cat "$WORK/hb/rmt/pair/current")
[ "$(cat "$WORK/hb/rmt/pair/$run/aa/live/main.txt")" = "M173 baseline end" ] || fail "b's live file is not the bare end marker"
[ "$(cat "$WORK/hb/rmt/pair/$run/aa/b.exit")" = 0 ] || fail "b did not end cleanly"
grep -q "^one_sided=1" "$WORK"/hb/rmt/data/aa/*.md || fail "failed main not refused: $(cat "$WORK/log4")"

# Different CPU models stop the pair before anything runs.
setup
echo "Other CPU" > "$WORK/hb/cpu"
if REMOTE_ENV="$base_env" pair > "$WORK/log5.out" 2> "$WORK/log5"; then
  fail "a pair of different droplets was accepted"
fi
grep -q "the droplets differ: cpu" "$WORK/log5" || fail "no mismatch message: $(cat "$WORK/log5")"
[ -s "$WORK/calls" ] && fail "something ran on mismatched droplets"

if [ "$failed" = 0 ]; then
  echo "measure173-pair.sh dry run passed"
fi
exit "$failed"
