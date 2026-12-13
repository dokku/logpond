#!/usr/bin/env bash
# Test-only stack for the import refusal e2e (#287). Logpond starts with
# a disk reserve far above any disk, so it sits at flood and refuses
# every import. No history is seeded; the spec only needs the Admin
# view's import form. Before marking itself ready it checks that
# /healthz reports the full disk, so a reserve that was ignored fails
# here rather than as a confusing import error in the spec.
# /tmp/ready marks the end of setup for the compose healthcheck.
set -euo pipefail

export LOGPOND_CONFIG=/opt/diskfull287/config.yaml

logpond &
pid=$!
trap 'kill "$pid" 2>/dev/null || true' EXIT TERM INT

code=""
for _ in $(seq 1 60); do
  code=$(curl -s -o /tmp/healthz.txt -w '%{http_code}' http://127.0.0.1:8080/healthz || true)
  if [ -n "$code" ] && [ "$code" != "000" ]; then
    break
  fi
  if ! kill -0 "$pid" 2>/dev/null; then
    echo "logpond exited during startup" >&2
    exit 1
  fi
  sleep 1
done

if [ "$code" != "503" ] || ! grep -q "disk full" /tmp/healthz.txt; then
  echo "expected /healthz to answer 503 for a full disk, got ${code:-nothing}: $(cat /tmp/healthz.txt 2>/dev/null)" >&2
  exit 1
fi

touch /tmp/ready
wait "$pid"
