#!/usr/bin/env bash
# Fills .go-mod-cache/ with the Go module downloads the Logpond image
# builds need, so `go mod download` in Dockerfile and
# tests/ui/Dockerfile.logpond makes no request when it is warm. Both read
# it as their `gomodcache` build context. Run by `make go-mod-cache`;
# optional locally, where a cold cache just means the build downloads as
# before.
#
# It holds only module zips, .mod and .info files from Go's download cache,
# never the .ziphash files: without one, Go hashes each zip and checks it
# against go.sum on every use, so a tampered cache fails the build instead
# of being trusted.
#
# It runs in the builder's own Go image, as the invoking user, with Go's
# defaults for the proxy and checksum database. A scratch module cache
# inside the container is seeded from .go-mod-cache/, `go mod download`
# fetches only what is missing, and .go-mod-cache/ is replaced with the
# result only after that succeeds, which also drops modules go.sum no
# longer names.
#
# Requires: bash, docker.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DOCKERFILE="$ROOT/Dockerfile"
CACHE="$ROOT/.go-mod-cache"

go_image="$(sed -n -E 's/^FROM[[:space:]]+(golang:[^[:space:]]+)[[:space:]]+AS[[:space:]]+builder[[:space:]]*$/\1/p' "$DOCKERFILE")"
if [[ -z "$go_image" ]]; then
  echo "$0: could not read the builder's Go image from $DOCKERFILE" >&2
  exit 2
fi

mkdir -p "$CACHE"

# Shared by the seed and the write-back: only the files Go verifies
# against go.sum when it reads them.
seed='find . -type f \( -name "*.zip" -o -name "*.mod" -o -name "*.info" \) -not -path "./sumdb/*"'

docker run --rm \
  --user "$(id -u):$(id -g)" \
  -e HOME=/tmp \
  -e GOCACHE=/tmp/gocache \
  -e GOMODCACHE=/tmp/mod \
  -e GOFLAGS=-mod=readonly \
  -e SEED="$seed" \
  -v "$ROOT/go.mod:/src/go.mod:ro" \
  -v "$ROOT/go.sum:/src/go.sum:ro" \
  -v "$CACHE:/cache" \
  -w /src \
  "$go_image" \
  sh -ec '
    mkdir -p /tmp/mod/cache/download
    (cd /cache && eval "$SEED" | while read -r f; do
      mkdir -p "/tmp/mod/cache/download/$(dirname "$f")"
      cp -p "$f" "/tmp/mod/cache/download/$f"
    done)
    go mod download
    find /cache -mindepth 1 -delete
    (cd /tmp/mod/cache/download && eval "$SEED" | while read -r f; do
      mkdir -p "/cache/$(dirname "$f")"
      cp -p "$f" "/cache/$f"
    done)
  '

echo "warmed $CACHE"
