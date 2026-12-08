#!/usr/bin/env bash
# Test-only stack for the rehydrate banner e2e (#39): two Logponds with a
# script archive backend (archive.sh), one that can retrieve (port 8080)
# and one that can't (port 8081). Each seeds history older than its
# retention max_age, then archive-old.sh archives those segments and
# deletes their local files. That leaves archived segments with no local
# copy, which is what the banner looks for. /tmp/ready
# marks the end of setup for the compose healthcheck.
set -euo pipefail

pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true' EXIT TERM INT

for name in retrieve:8080:96h:3d noretrieve:8081:30h:1d; do
  IFS=: read -r v port span age <<<"$name"
  cfg=/opt/archive39/config-$v.yaml
  demodata seed -config "$cfg" -span "$span" -per-minute 10 -seed "${SEED:-42}"
  LOGPOND_CONFIG=$cfg logpond &
  pids+=($!)
  for _ in $(seq 1 60); do
    curl -fs -o /dev/null "http://127.0.0.1:$port/healthz" && break
    sleep 1
  done
  /opt/archive39/archive-old.sh "http://127.0.0.1:$port" "$age"
done

touch /tmp/ready
wait -n "${pids[@]}"
