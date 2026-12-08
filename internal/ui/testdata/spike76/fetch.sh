#!/usr/bin/env bash
# Spike #76: fetches the candidate libraries the size comparison needs
# into internal/ui/testdata/spike76/dl/ (gitignored) and builds the
# stubbed htmx. Run scripts/vendor.sh first for the current pins, then:
#
#   bash internal/ui/testdata/spike76/fetch.sh
#   go test -tags spike76 -run TestPayloadSpike -v ./internal/ui
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
DL="$HERE/dl"
mkdir -p "$DL"

get() {
  echo "fetching $1"
  curl --fail --silent --show-error --location --output "$DL/$2" "$1"
}

get https://cdn.jsdelivr.net/npm/htmx.org@2.0.11/dist/htmx.js htmx2.js
get https://cdn.jsdelivr.net/npm/htmx.org@4.0.2/dist/htmx.min.js htmx4.min.js
get https://cdn.jsdelivr.net/npm/htmx.org@4.0.2/dist/ext/hx-ws.min.js htmx4-ws.min.js
get https://cdn.jsdelivr.net/npm/petite-vue@0.4.1/dist/petite-vue.iife.js petite-vue.iife.js
get https://cdn.jsdelivr.net/npm/preact@11.3.0/dist/preact.mjs preact.mjs
get https://cdn.jsdelivr.net/npm/htm@3.1.1/dist/htm.mjs htm.mjs
get https://cdn.jsdelivr.net/npm/@preact/signals-core@1.14.5/dist/signals-core.min.js signals-core.min.js

python3 -I "$HERE/strip-htmx.py" "$DL/htmx2.js" >"$DL/htmx-custom.js"
echo "wrote $DL/htmx-custom.js"
