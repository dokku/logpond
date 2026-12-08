#!/usr/bin/env bash
# Seeds 24h of history, starts Logpond, then feeds live events until the
# container is stopped.
set -euo pipefail

demodata seed -config "$LOGPOND_CONFIG" -span "${SEED_SPAN:-24h}" -seed "${SEED:-42}"

logpond &
logpond_pid=$!
trap 'kill "$logpond_pid" 2>/dev/null || true' EXIT TERM INT

for _ in $(seq 1 60); do
  if curl -fs -o /dev/null http://127.0.0.1:8080/healthz; then
    break
  fi
  if ! kill -0 "$logpond_pid" 2>/dev/null; then
    echo "logpond exited during startup" >&2
    exit 1
  fi
  sleep 1
done

demodata feed -url http://127.0.0.1:8080 -source default -rate "${FEED_RATE:-4}" &
feed_pid=$!
trap 'kill "$feed_pid" "$logpond_pid" 2>/dev/null || true' EXIT TERM INT

wait "$logpond_pid"
