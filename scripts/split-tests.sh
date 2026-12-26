#!/usr/bin/env bash
# Runs the tests of internal/query several at a time, each in a process
# of its own, for `go test -exec`. The other packages run as usual.
#
#   go test -exec "'$PWD/scripts/split-tests.sh'" ./...
#
# The tests set switches that belong to the whole process and measure its
# memory, so they can't share one with t.Parallel. What they test comes
# from the test binary, so a new test needs nothing here. Those that watch
# the clock are found in the source, and run one after another once the
# rest are done: a busy machine could fail them or hide a failure.
#
# TEST_LIMIT (10m) is the time each process may take. A test that hangs is
# stopped and named after it, before go test's own -timeout stops this
# script and all it runs.
set -euo pipefail

# --one <test> <dir> <test binary> [args] runs one test. Its output is
# printed whole once it ends, as those of several would mix.
if [ "${1:-}" = --one ]; then
  name="$2" dir="$3" out="$3/$2.out" status=0
  shift 3
  "$@" -test.run="^$name\$" -test.timeout="${TEST_LIMIT:-10m}" >"$out" 2>&1 || status=$?
  if grep -q 'no tests to run' "$out"; then
    status="0, but ran no test"
  fi
  if [ "$status" != 0 ]; then
    # A process that was killed or that exits says nothing itself.
    echo "split-tests.sh: $name ended with status $status" >>"$out"
  fi
  # Without -v, a test that passed prints only PASS.
  if [ "$(cat "$out")" != PASS ]; then
    # With noclobber, only one process can create the file. The mkdir of
    # uutils coreutils (Ubuntu 26.04) can report success to two at once.
    until (set -o noclobber && : >"$dir/printing") 2>/dev/null; do sleep 0.1; done
    cat "$out"
    rm -f "$dir/printing"
  fi
  [ "$status" = 0 ]
  exit
fi

case "$PWD" in
*/internal/query) ;;
*) exec "$@" ;;
esac
for arg in "$@"; do
  case "$arg" in
  # A choice of tests runs as it is.
  -test.run=* | -test.skip=* | -test.list=* | -test.bench=* | -test.fuzz=*) exec "$@" ;;
  esac
done

dir="$(mktemp -d)"
trap 'rm -rf "$dir"' EXIT

if ! "$1" -test.list=. >"$dir/listed"; then
  cat "$dir/listed"
  echo "split-tests.sh: could not list the tests"
  exit 1
fi
# The list has benchmarks too.
awk '/^(Test|Fuzz|Example)/' "$dir/listed" | LC_ALL=C sort >"$dir/all"
# The tests that use a timer, themselves or through a function of the
# test files that does.
awk '
  /^func / {
    fn = $0
    sub(/^func (\([^)]*\) )?/, "", fn)
    sub(/[^A-Za-z0-9_].*/, "", fn)
  }
  /^}/ { fn = "" }
  fn != "" { body[fn] = body[fn] "\n" $0 }
  fn != "" && /time\.(Since|After|AfterFunc|Sleep|NewTimer|NewTicker)\(|With(Timeout|Deadline)\(/ { timed[fn] }
  END {
    for (t in body) {
      if (t in timed) { print t; continue }
      for (h in timed) if (h !~ /^Test/ && index(body[t], h "(")) { print t; break }
    }
  }
' ./*_test.go | LC_ALL=C sort >"$dir/scanned"
LC_ALL=C comm -12 "$dir/all" "$dir/scanned" >"$dir/timed"
LC_ALL=C comm -23 "$dir/all" "$dir/scanned" >"$dir/rest"
if [ ! -s "$dir/timed" ] || [ ! -s "$dir/rest" ]; then
  echo "split-tests.sh: found no tests to split"
  exit 1
fi

each() {
  xargs -P "$1" -I '{}' "$0" --one '{}' "$dir" "${@:2}"
}
status=0
each "$(getconf _NPROCESSORS_ONLN)" "$@" <"$dir/rest" || status=1
each 1 "$@" <"$dir/timed" || status=1
exit "$status"
