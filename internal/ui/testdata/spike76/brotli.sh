#!/usr/bin/env bash
# Spike #76: brotli (quality 11) totals per scenario. Needs the brotli CLI.
#
#   SPIKE76_OUT=/tmp/spike76 go test -tags spike76 -run TestPayloadSpike ./internal/ui
#   bash internal/ui/testdata/spike76/brotli.sh /tmp/spike76
#
# Scenarios that subtract the custom-htmx cut are written with the full
# htmx, so their brotli total does not include that cut.
set -euo pipefail
out="$1"
for dir in "$out"/*/; do
  total=0
  for f in "$dir"*; do
    n=$(brotli -q 11 -c "$f" | wc -c)
    total=$((total + n))
  done
  printf '%-48s %6d br\n' "$(basename "$dir")" "$total"
done
