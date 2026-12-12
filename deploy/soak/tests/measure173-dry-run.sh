#!/usr/bin/env bash
# Checks deploy/soak/measure173.sh against a stub docker that prints the
# harness's M173 lines: the tier argument, the baseline store (written,
# reused, expired, -f, a changed tree, a failed run), the early-stop
# switch, FIXTURES_SRC and the two-droplet BASELINE_FILE mode. Needs no
# droplet, Docker or Go.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
SCRIPT="$HERE/../measure173.sh"
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
failed=0

fail() {
  echo "FAIL: $*" >&2
  failed=1
}

# The stub logs each container's name, source and LP173_ settings to
# $CALLS and prints what the harness would. STUB_PRINT sets the fixture
# print (empty: none, as a harness from before #278), STUB_FAIL names a
# container that exits 1, STUB_IMAGE the image ID.
cat > "$WORK/docker" <<'EOF'
#!/usr/bin/env bash
case "$1" in
  image) echo "sha256:${STUB_IMAGE:-abcdef0123456789}"; exit 0 ;;
  pull) exit 0 ;;
esac
name= src= envs=()
while [ $# -gt 0 ]; do
  case "$1" in
    --name) name=$2; shift ;;
    -e) envs+=("$2"); shift ;;
    -v) case "$2" in *:/src) src=${2%:/src} ;; esac; shift ;;
  esac
  shift
done
echo "$name src=$src ${envs[*]}" >> "$CALLS"
tier=$(printf '%s\n' "${envs[@]}" | sed -n 's/^LP173_TIER=//p')
part=$(printf '%s\n' "${envs[@]}" | sed -n 's/^LP173_MEASURE=//p')
if [ -n "${STUB_PRINT-0123456789abcdef}" ]; then
  echo "    measure173_test.go:1: M173 tier=$tier part=$part fixtures=${STUB_PRINT-0123456789abcdef}"
fi
case " ${envs[*]} " in *" LP173_BUILD_ONLY=1 "*) exit 0 ;; esac
echo "    measure173_test.go:2: M173 shape=1kb-hour path=count pages=0 peak_rss=10MiB ok n=1 t=1.00s"
case " ${envs[*]} " in
  *" LP173_BASELINE="*) echo "    measure173_test.go:3: M173REPORT | 1kb-hour | count | 1.00 / 10 | 1.00 / 10 | pass |" ;;
esac
if [ "$name" = "${STUB_FAIL:-}" ]; then
  exit 1
fi
echo "    measure173_test.go:4: M173 done"
EOF
chmod +x "$WORK/docker"

export DOCKER="$WORK/docker" DATA="$WORK/data" HOST_SIZE=2cpu-4g HOST_CPU="Test CPU" CALLS="$WORK/calls" PREFIX=lp278
# Two checkouts: main and branch.
for t in main branch; do
  git init -q "$WORK/$t"
  (cd "$WORK/$t" && echo "$t" > f && git add f && git -c user.name=t -c user.email=t@t commit -qm "$t")
done
main_commit=$(cd "$WORK/main" && git rev-parse --short=12 HEAD)

calls() { cat "$CALLS"; : > "$CALLS"; }
count() { find "$DATA/baselines" -mindepth 1 -maxdepth 1 2> /dev/null | wc -l | tr -d ' '; }
: > "$CALLS"

# A tier is required.
if "$SCRIPT" medium 1kb 2 3g "$WORK/out0" main="$WORK/main" > /dev/null 2> /dev/null; then
  fail "an unknown tier was accepted"
fi

# identity names the host's parts of the key.
id=$("$SCRIPT" identity)
grep -q "^size=2cpu-4g$" <<< "$id" || fail "identity size: $id"
grep -q "^cpu=Test CPU$" <<< "$id" || fail "identity cpu: $id"
grep -q "^image=abcdef012345$" <<< "$id" || fail "identity image: $id"

# First run: main is measured and stored, the branch is compared with it.
"$SCRIPT" quick 1kb 2 3g "$WORK/out1" main="$WORK/main" branch="$WORK/branch"
c=$(calls)
grep -q "^lp278-main-1kb .*LP173_TIER=quick" <<< "$c" || fail "main not measured on the first run: $c"
grep -q "^lp278-branch-1kb .*LP173_BASELINE=/baseline/main-1kb.txt" <<< "$c" || fail "branch not given main's results: $c"
grep -q "LP173_NO_EARLY_STOP" <<< "$c" && fail "early stop off without -n"
stored=("$DATA/baselines/v1-$main_commit-0123456789ab-2cpu-4g-"*"-abcdef012345-2cpu-3g")
[ -f "${stored[0]}/1kb-quick.txt" ] || fail "baseline not stored: ${stored[*]}"
grep -q "^M173 baseline key=v1-.* epoch=[0-9]* cpu=Test_CPU " < <(head -n 1 "${stored[0]}/1kb-quick.txt") || fail "stored baseline has no header"
grep -q "stored as baseline v1-$main_commit" "$WORK/out1/status.txt" || fail "status does not name the stored baseline"
grep -q "host size 2cpu-4g given (computed " "$WORK/out1/status.txt" || fail "status does not show the given host size"
grep -q "| pass |" "$WORK/out1/report-branch-1kb.md" || fail "no report for the branch"

# Second run: main comes from the store, only the branch runs; -n turns the stop off.
"$SCRIPT" -n quick 1kb 2 3g "$WORK/out2" main="$WORK/main" branch="$WORK/branch"
c=$(calls)
grep -q "^lp278-main-1kb" <<< "$c" && fail "main measured again with a stored baseline"
grep -q "^lp278-branch-1kb .*LP173_NO_EARLY_STOP=1" <<< "$c" || fail "-n did not turn the early stop off: $c"
grep -q "main 1kb from baseline v1-$main_commit" "$WORK/out2/status.txt" || fail "status does not say the baseline was reused"
cmp -s "$WORK/out2/main-1kb.txt" "${stored[0]}/1kb-quick.txt" || fail "stored baseline not copied to the out-dir"

# Older than MAX_AGE_DAYS: measured again.
MAX_AGE_DAYS=0 "$SCRIPT" quick 1kb 2 3g "$WORK/out2b" main="$WORK/main" > /dev/null
sleep 1
MAX_AGE_DAYS=0 "$SCRIPT" quick 1kb 2 3g "$WORK/out2c" main="$WORK/main" > /dev/null
grep -q "older than 0 days" "$WORK/out2c/status.txt" || fail "an old baseline was reused"
calls > /dev/null

# The full tier, other container sizes, an unbounded main, another image
# and other fixtures each have their own baselines.
"$SCRIPT" full 1kb 2 3g "$WORK/out3" main="$WORK/main" > /dev/null
grep -q "^lp278-main-1kb .*LP173_TIER=full" <<< "$(calls)" || fail "full tier reused the quick baseline"
"$SCRIPT" quick 1kb 1 2g "$WORK/out3b" main="$WORK/main" > /dev/null
grep -q "^lp278-main-1kb" <<< "$(calls)" || fail "another container size reused the baseline"
"$SCRIPT" quick 1kb 2 3g "$WORK/out3c" main="$WORK/main:unbounded" > /dev/null
grep -q "^lp278-main-1kb .*LP173_UNBOUNDED=1" <<< "$(calls)" || fail "an unbounded main reused the bounded baseline"
STUB_IMAGE=1111111111111111 "$SCRIPT" quick 1kb 2 3g "$WORK/out3d" main="$WORK/main" > /dev/null
grep -q "^lp278-main-1kb" <<< "$(calls)" || fail "another image reused the baseline"
HOST_CPU="Other CPU" "$SCRIPT" quick 1kb 2 3g "$WORK/out3e" main="$WORK/main" > /dev/null
grep -q "^lp278-main-1kb" <<< "$(calls)" || fail "another CPU model reused the baseline"
STUB_PRINT=fedcba9876543210 "$SCRIPT" quick 1kb 2 3g "$WORK/out4" main="$WORK/main" > /dev/null
grep -q "^lp278-main-1kb" <<< "$(calls)" || fail "changed fixtures reused the baseline"

# -f measures main again.
"$SCRIPT" -f quick 1kb 2 3g "$WORK/out5" main="$WORK/main" > /dev/null
grep -q "^lp278-main-1kb" <<< "$(calls)" || fail "-f did not measure main again"

# A change in main's tree (untracked file) is a new key.
echo x > "$WORK/main/new.go"
"$SCRIPT" quick 1kb 2 3g "$WORK/out6" main="$WORK/main" > /dev/null
grep -q "^lp278-main-1kb" <<< "$(calls)" || fail "a changed tree reused the clean tree's baseline"
dirty=("$DATA/baselines/v1-$main_commit"-d????????????-*)
[ -d "${dirty[0]}" ] || fail "no baseline for the changed tree"
rm "$WORK/main/new.go"

# Nothing stored when main fails, has no "M173 done", has no fixture
# print or is not a git checkout.
before=$(count)
STUB_FAIL=lp278-main-32kb "$SCRIPT" quick 32kb 2 3g "$WORK/out7" main="$WORK/main" > /dev/null
[ "$(count)" = "$before" ] || fail "a failed main was stored"
STUB_PRINT='' "$SCRIPT" quick 32kb 2 3g "$WORK/out7b" main="$WORK/main" > /dev/null
grep -q "no fixture fingerprint" "$WORK/out7b/status.txt" || fail "a missing fixture print was not reported"
mkdir -p "$WORK/plain"
"$SCRIPT" quick 32kb 2 3g "$WORK/out7c" main="$WORK/plain" > /dev/null
grep -q "not a git checkout" "$WORK/out7c/status.txt" || fail "a plain folder was not reported as unstored"
[ "$(count)" = "$before" ] || fail "an unkeyed run was stored"
calls > /dev/null

# FIXTURES_SRC writes the fixtures with another tree.
FIXTURES_SRC="$WORK/main" "$SCRIPT" quick 1kb 2 3g "$WORK/out8" branch="$WORK/branch" > /dev/null
grep -q "^lp278-fixtures-1kb src=$WORK/main " <<< "$(calls)" || fail "FIXTURES_SRC not used for the fixtures"

# Two-droplet mode: every tree against the live file, nothing stored.
before=$(count)
BASELINE_FILE="$WORK/live/main.txt" "$SCRIPT" quick 1kb 2 3g "$WORK/out9" branch="$WORK/branch"
c=$(calls)
grep -q "^lp278-branch-1kb .*LP173_BASELINE=/baseline/main.txt LP173_BASELINE_LIVE=1" <<< "$c" || fail "live baseline not passed: $c"
[ "$(count)" = "$before" ] || fail "two-droplet mode stored a baseline"
[ -f "$WORK/out9/report-branch-1kb.md" ] || fail "no report in two-droplet mode"
if BASELINE_FILE="$WORK/live/main.txt" "$SCRIPT" -f quick 1kb 2 3g "$WORK/out10" branch="$WORK/branch" > /dev/null 2> /dev/null; then
  fail "-f accepted with BASELINE_FILE"
fi

if [ "$failed" = 0 ]; then
  echo "measure173.sh dry run passed"
fi
exit "$failed"
