#!/usr/bin/env bash
# Fills .ui-test-cache/ with what the UI test harness image downloads: an
# npm cache for tests/ui/package-lock.json and the Playwright browsers.
# tests/ui/Dockerfile.playwright reads the two halves as its `uinpm` and
# `uibrowsers` build contexts, so with it warm the image build needs
# neither the npm registry nor Playwright's browser CDN. Run by
# `make ui-test-cache`; optional locally, where a cold cache just means
# the build downloads as before.
#
# It runs in the same Node image as the Dockerfile (so the browser build
# matches the image's platform), as the invoking user, and installs into a
# scratch folder inside the container, never the checkout's
# tests/ui/node_modules. With the cache warm it makes no request.
#
# Requires: bash, docker.

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DOCKERFILE="$ROOT/tests/ui/Dockerfile.playwright"
CACHE="$ROOT/.ui-test-cache"

# The Node image and the browser list both come from the Dockerfile, so
# there is one pin for each.
node_image="$(sed -n -E 's/^FROM[[:space:]]+(node:[^[:space:]]+)[[:space:]]+AS[[:space:]]+base[[:space:]]*$/\1/p' "$DOCKERFILE")"
browsers="$(sed -n -E 's/^ARG[[:space:]]+PLAYWRIGHT_BROWSERS="([^"]*)"[[:space:]]*$/\1/p' "$DOCKERFILE")"
if [[ -z "$node_image" || -z "$browsers" ]]; then
  echo "$0: could not read the node image or PLAYWRIGHT_BROWSERS from $DOCKERFILE" >&2
  exit 2
fi

mkdir -p "$CACHE/npm" "$CACHE/ms-playwright"

# npm's logs go outside the cache: the cache is part of the image build's
# cache key, so anything that changes on every run would force npm ci and
# the browser install to run again on the next local build.
docker run --rm \
  --user "$(id -u):$(id -g)" \
  -e HOME=/tmp \
  -e npm_config_update_notifier=false \
  -e PLAYWRIGHT_BROWSERS_PATH=/cache/ms-playwright \
  -e BROWSERS="$browsers" \
  -v "$ROOT/tests/ui/package.json:/in/package.json:ro" \
  -v "$ROOT/tests/ui/package-lock.json:/in/package-lock.json:ro" \
  -v "$CACHE:/cache" \
  "$node_image" \
  sh -ec '
    mkdir -p /tmp/work
    cd /tmp/work
    cp /in/package.json /in/package-lock.json .
    npm ci --ignore-scripts --no-audit --no-fund --prefer-offline \
      --cache /cache/npm --logs-dir /tmp/npm-logs
    npx playwright install $BROWSERS
  '

echo "warmed $CACHE"
