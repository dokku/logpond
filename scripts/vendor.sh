#!/usr/bin/env bash
# Fetches the pinned frontend dependencies into internal/ui/static/vendor/.
# Run this once before `go build`. The Dockerfile invokes the same script
# during the image build so production containers always have current files.
#
# Versions are NOT pinned here. They come from internal/ui/package.json
# (exact pins) cross-checked against internal/ui/package-lock.json, so
# Dependabot can bump them like any other npm dependency. Nothing is ever
# installed from npm: the script downloads each package's tarball from the
# lockfile's `resolved` URL, checks it against the lockfile's `integrity`
# hash, and extracts only the files the UI serves.
#
# Verified tarballs are kept in a cache (default: .vendor-cache/ at the repo
# root, override with LOGPOND_VENDOR_CACHE). A cached tarball that still
# matches the lockfile is used without any network request, so a build with
# a warm cache works while the registry is down. The cache is inside the
# Docker build context, which is how CI image builds vendor offline.
#
# Downloads retry with curl's exponential backoff, LOGPOND_VENDOR_RETRIES
# times (default 5).
#
# Requires: bash, curl, jq, openssl, tar.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
UI="$ROOT/internal/ui"
DEST="$UI/static/vendor"
PKG="$UI/package.json"
LOCK="$UI/package-lock.json"
CACHE="${LOGPOND_VENDOR_CACHE:-$ROOT/.vendor-cache}"
RETRIES="${LOGPOND_VENDOR_RETRIES:-5}"

for bin in curl jq openssl tar; do
  if ! command -v "$bin" >/dev/null 2>&1; then
    echo "$0: $bin is required (macOS: brew install $bin; Debian: apt-get install -y $bin)" >&2
    exit 2
  fi
done

for f in "$PKG" "$LOCK"; do
  if [[ ! -f "$f" ]]; then
    echo "$0: missing $f (run: npm install --package-lock-only --prefix internal/ui)" >&2
    exit 2
  fi
done

if [[ ! "$RETRIES" =~ ^[0-9]+$ ]]; then
  echo "$0: LOGPOND_VENDOR_RETRIES must be a whole number, got \"$RETRIES\"" >&2
  exit 2
fi

# Prints "<name> <version> <resolved> <integrity>" per vendored dependency,
# in fetch order, after cross-checking three sources: the exact pin in
# package.json, the range the lockfile records for the root package, and the
# version the lockfile actually resolved. Any disagreement - a hand-edited
# package.json, a stale lockfile, a range where an exact pin belongs - is a
# hard error, as is a tarball URL outside https://registry.npmjs.org/ or an
# integrity hash that is not sha512.
resolve_versions() {
  jq -r -n \
    --slurpfile pkg "$PKG" \
    --slurpfile lock "$LOCK" \
    --argjson names '["htmx.org","htmx-ext-ws","alpinejs","@fontsource/ibm-plex-mono"]' \
    '
      def fail($m): ($m + "\n") | halt_error(1);
      $pkg[0]  as $p
    | $lock[0] as $l
    | ( if (($l.lockfileVersion // 0) | tonumber) < 2
        then fail("package-lock.json has lockfileVersion \($l.lockfileVersion // "none"); regenerate it with npm 7 or newer")
        else empty end ),
      ( $names[] as $n
      | ($p.dependencies[$n])                         as $pin
      | ($l.packages[""].dependencies[$n])            as $rootpin
      | ($l.packages["node_modules/" + $n])           as $entry
      | ($entry.version)                              as $ver
      | if $pin == null
          then fail("\($n) is not listed in internal/ui/package.json dependencies")
        elif ($pin | test("^[0-9]+\\.[0-9]+\\.[0-9]+([-+][0-9A-Za-z.+-]+)?$") | not)
          then fail("\($n): package.json must carry an exact version pin, got \"\($pin)\"")
        elif $ver == null
          then fail("\($n) is missing from package-lock.json; run: npm install --package-lock-only --prefix internal/ui")
        elif $rootpin != $pin
          then fail("\($n): package.json pins \($pin) but the lockfile root records \($rootpin); run: npm install --package-lock-only --prefix internal/ui")
        elif $ver != $pin
          then fail("\($n): package.json pins \($pin) but the lockfile resolved \($ver); run: npm install --package-lock-only --prefix internal/ui")
        elif (($entry.resolved // "") | test("^https://registry\\.npmjs\\.org/[^[:space:]]+\\.tgz$") | not)
          then fail("\($n): the lockfile tarball URL is not on https://registry.npmjs.org/ (resolved: \($entry.resolved // "none"))")
        elif (($entry.integrity // "") | test("^sha512-[A-Za-z0-9+/]+=*$") | not)
          then fail("\($n): the lockfile has no sha512 integrity hash (integrity: \($entry.integrity // "none"))")
        else "\($n) \($ver) \($entry.resolved) \($entry.integrity)"
        end )
    '
}

# Prints the npm-style sha512 integrity string of a file.
integrity_of() {
  printf 'sha512-%s' "$(openssl dgst -sha512 -binary "$1" | openssl base64 -A)"
}

# Puts the verified tarball for one package at $CACHE/<file> and prints its
# path. A cached copy that matches the lockfile is used as is; one that
# doesn't is discarded and downloaded again.
tarball() {
  local name="$1" version="$2" url="$3" integrity="$4"
  # `+` cannot appear in an npm package name, so scoped names stay
  # unambiguous: @fontsource/ibm-plex-mono -> @fontsource+ibm-plex-mono@5.3.2.tgz
  local tgz="$CACHE/${name//\//+}@${version}.tgz"

  if [[ -f "$tgz" ]]; then
    if [[ "$(integrity_of "$tgz")" == "$integrity" ]]; then
      echo "cached $name@$version" >&2
      printf '%s\n' "$tgz"
      return
    fi
    echo "$0: cached $tgz does not match the lockfile integrity; downloading it again" >&2
    rm -f "$tgz"
  fi

  echo "downloading $url" >&2
  # Never write through anything a restored cache left at this name.
  rm -f "$tgz.download"
  # --retry-all-errors also retries failures to resolve or connect, which
  # is how registry and CDN outages usually show up. Without --retry-delay
  # curl backs off exponentially, starting at one second.
  # --proto/--proto-redir keep every hop on https; --max-time stops one
  # stalled attempt from hanging the build.
  if ! curl --fail --silent --show-error --location \
      --proto '=https' --proto-redir '=https' \
      --connect-timeout 10 --max-time 60 \
      --retry "$RETRIES" --retry-all-errors --retry-max-time 180 \
      --output "$tgz.download" "$url"; then
    echo "$0: could not download $url and no cached copy of $name@$version is present in $CACHE" >&2
    exit 1
  fi
  local got
  got="$(integrity_of "$tgz.download")"
  if [[ "$got" != "$integrity" ]]; then
    echo "$0: $url does not match the lockfile integrity (want $integrity, got $got)" >&2
    exit 1
  fi
  mv "$tgz.download" "$tgz"
  printf '%s\n' "$tgz"
}

# Extracts package/<path> from a tarball to $DEST/<out>.
extract() {
  local tgz="$1" path="$2" out="$3"
  echo "extracting $path -> $out"
  # Stage the file so a failed or truncated extraction can never leave a
  # partial asset behind for //go:embed to pick up on the next build.
  tar -xzOf "$tgz" "package/$path" >"$DEST/$out.download"
  if [[ ! -s "$DEST/$out.download" ]]; then
    echo "$0: package/$path is empty in $tgz" >&2
    exit 1
  fi
  mv "$DEST/$out.download" "$DEST/$out"
}

# Plain assignment, deliberately not `local`/`declare`/`export`: the exit
# status of a command consisting only of assignments is the status of its
# last command substitution, so a jq failure aborts under `set -e`. With
# `local versions="$(...)"` the builtin's own zero status would mask the
# failure and we would download a URL containing an empty or "null" version.
resolved="$(resolve_versions)"

mkdir -p "$DEST" "$CACHE"
trap 'rm -f "$DEST"/*.download "$CACHE"/*.download' EXIT

versions=""
used=()
# A here-string, not a pipe: the loop body runs in this shell, so `exit` and
# `set -e` inside the helpers abort the script rather than a subshell.
while read -r name version url integrity; do
  tgz="$(tarball "$name" "$version" "$url" "$integrity")"
  case "$name" in
    htmx.org)
      extract "$tgz" dist/htmx.min.js htmx.min.js
      ;;
    htmx-ext-ws)
      # The minified upstream build. It keeps the served name htmx-ws.js,
      # which the head template links.
      extract "$tgz" dist/ws.min.js htmx-ws.js
      ;;
    alpinejs)
      extract "$tgz" dist/cdn.min.js alpine.min.js
      ;;
    @fontsource/ibm-plex-mono)
      # IBM Plex Mono for log rows, timestamps, the query and code (PRD
      # §12.2): the Latin subset in the three weights the stylesheet
      # declares, plus the SIL OFL licence, which has to travel with the
      # fonts. 00-base.css holds the @font-face rules.
      for weight in 400 500 600; do
        extract "$tgz" "files/ibm-plex-mono-latin-${weight}-normal.woff2" \
          "ibm-plex-mono-latin-${weight}-normal.woff2"
      done
      extract "$tgz" LICENSE ibm-plex-mono-OFL.txt
      ;;
    *)
      echo "$0: no file mapping for $name" >&2
      exit 1
      ;;
  esac
  versions+="$name $version"$'\n'
  used+=("$tgz")
done <<<"$resolved"

# Drop tarballs for pins the lockfile no longer names, so the cache does
# not grow with every bump.
for cached in "$CACHE"/*.tgz; do
  [[ -e "$cached" ]] || continue
  keep=0
  for u in "${used[@]}"; do
    [[ "$cached" == "$u" ]] && keep=1
  done
  if [[ "$keep" == 0 ]]; then
    echo "removing stale $cached"
    rm -f "$cached"
  fi
done

printf '%s' "$versions" >"$DEST/VERSIONS"
echo "wrote $DEST/VERSIONS"
