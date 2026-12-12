#!/usr/bin/env bash
# Checks scripts/vendor.sh without the network:
#   - a warm cache vendors the same bytes and never calls curl;
#   - a corrupted cached tarball is evicted, and with the registry down the
#     run fails without touching the assets;
#   - an empty cache fails cleanly;
#   - a downloaded tarball that does not match the lockfile is rejected,
#     with nothing cached and no asset written.
#
# It runs vendor.sh from a temporary copy of the vendoring inputs, so the
# checkout's assets and cache are left alone. The first, online, run fills
# that copy's cache (seeded from .vendor-cache/ when present, so a warm
# checkout needs no network). Every later run puts a curl shim first on
# PATH: it fails like an unreachable host, or serves a given file, and logs
# each call, so any network attempt is visible whatever the proxy settings.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

fail() {
  echo "FAIL: $*" >&2
  if [[ -f "$WORK/out.log" ]]; then
    sed 's/^/  | /' "$WORK/out.log" >&2
  fi
  exit 1
}

# A copy of just what vendor.sh reads.
make_repo() {
  local repo="$1"
  mkdir -p "$repo/scripts" "$repo/internal/ui/static/vendor"
  cp "$ROOT/scripts/vendor.sh" "$repo/scripts/"
  cp "$ROOT/internal/ui/package.json" "$ROOT/internal/ui/package-lock.json" "$repo/internal/ui/"
}

mkdir -p "$WORK/bin"
cat >"$WORK/bin/curl" <<'SHIM'
#!/usr/bin/env bash
echo "curl $*" >>"$SHIM_LOG"
if [[ -z "${SHIM_SERVE:-}" ]]; then
  echo "curl: (7) Failed to connect: blocked by test-vendor.sh" >&2
  exit 7
fi
out=""
while [[ $# -gt 0 ]]; do
  if [[ "$1" == "--output" ]]; then
    out="$2"
    shift
  fi
  shift
done
cp "$SHIM_SERVE" "$out"
SHIM
chmod +x "$WORK/bin/curl"
export SHIM_LOG="$WORK/curl.log"

# Runs a repo copy's vendor.sh against a cache with the curl shim, output in
# $WORK/out.log.
shimmed() {
  local repo="$1" cache="$2"
  : >"$SHIM_LOG"
  PATH="$WORK/bin:$PATH" LOGPOND_VENDOR_CACHE="$cache" LOGPOND_VENDOR_RETRIES=0 \
    bash "$repo/scripts/vendor.sh" >"$WORK/out.log" 2>&1
}

assets() {
  find "$1/internal/ui/static/vendor" -type f | sort
}

no_partial_files() {
  local leftover
  leftover="$(find "$@" -name '*.download')"
  [[ -z "$leftover" ]] || fail "partial files left behind: $leftover"
}

same_as_reference() {
  local f
  for f in "$WORK/want"/*; do
    cmp -s "$f" "$1/internal/ui/static/vendor/$(basename "$f")" || fail "$(basename "$f") differs from the online run"
  done
}

REPO="$WORK/repo"
DEST="$REPO/internal/ui/static/vendor"
make_repo "$REPO"

# Online fill, seeded from the checkout's cache when it has one.
mkdir -p "$WORK/warm"
if compgen -G "$ROOT/.vendor-cache/*.tgz" >/dev/null; then
  cp "$ROOT"/.vendor-cache/*.tgz "$WORK/warm/"
fi
LOGPOND_VENDOR_CACHE="$WORK/warm" bash "$REPO/scripts/vendor.sh" >"$WORK/out.log" 2>&1 || fail "online run failed"
mkdir -p "$WORK/want"
cp "$DEST"/* "$WORK/want/"

echo "offline with a warm cache succeeds without calling curl"
cp -R "$WORK/warm" "$WORK/cache-a"
rm -f "${DEST:?}"/*
shimmed "$REPO" "$WORK/cache-a" || fail "offline run with a warm cache failed"
[[ ! -s "$SHIM_LOG" ]] || fail "a warm cache still called curl: $(cat "$SHIM_LOG")"
same_as_reference "$REPO"
no_partial_files "$DEST" "$WORK/cache-a"

echo "offline with a corrupted cached tarball evicts it and fails"
cp -R "$WORK/warm" "$WORK/cache-b"
bad="$(find "$WORK/cache-b" -name 'alpinejs@*.tgz')"
[[ -n "$bad" ]] || fail "no cached alpinejs tarball to corrupt"
printf 'not a tarball' >"$bad"
if shimmed "$REPO" "$WORK/cache-b"; then
  fail "offline run with a corrupted tarball succeeded"
fi
grep -q 'does not match the lockfile integrity; downloading it again' "$WORK/out.log" || fail "the corrupted tarball was not rejected"
grep -q 'could not download .*alpinejs' "$WORK/out.log" || fail "no download failure reported"
grep -q 'alpinejs' "$SHIM_LOG" || fail "the evicted tarball was not fetched again"
[[ ! -e "$bad" ]] || fail "the corrupted tarball was kept in the cache"
same_as_reference "$REPO"
no_partial_files "$DEST" "$WORK/cache-b"

echo "offline with an empty cache fails"
mkdir -p "$WORK/cache-c"
if shimmed "$REPO" "$WORK/cache-c"; then
  fail "offline run with an empty cache succeeded"
fi
grep -q 'could not download' "$WORK/out.log" || fail "no download failure reported"
[[ -z "$(find "$WORK/cache-c" -type f)" ]] || fail "something was cached: $(find "$WORK/cache-c" -type f)"
no_partial_files "$DEST" "$WORK/cache-c"

echo "a downloaded tarball that does not match the lockfile is rejected"
REPO2="$WORK/repo2"
make_repo "$REPO2"
lock="$REPO2/internal/ui/package-lock.json"
jq '.packages["node_modules/htmx.org"].integrity = "sha512-AAAA"' "$lock" >"$lock.new"
mv "$lock.new" "$lock"
mkdir -p "$WORK/cache-d"
if SHIM_SERVE="$(find "$WORK/warm" -name 'htmx.org@*.tgz')" shimmed "$REPO2" "$WORK/cache-d"; then
  fail "a tarball that does not match the lockfile was accepted"
fi
grep -q 'does not match the lockfile integrity (want sha512-AAAA' "$WORK/out.log" || fail "no integrity failure reported"
[[ -z "$(find "$WORK/cache-d" -type f)" ]] || fail "the rejected tarball was cached: $(find "$WORK/cache-d" -type f)"
[[ "$(assets "$REPO2")" == "" ]] || fail "assets were written: $(assets "$REPO2")"

echo "ok"
