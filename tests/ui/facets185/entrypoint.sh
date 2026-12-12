#!/usr/bin/env bash
# Test-only stack for the facet conflict e2e (#185). A config facet that
# hides a UI facet of the same name needs the UI facet stored first, and
# the UI refuses a name config already uses. So: start Logpond with no
# custom facets, add a UI facet "rid" through the API, stop it, and start
# it again on the same data dir with a config facet "rid" on another
# field. No history is seeded; the spec only needs the Facets tab.
# /tmp/ready marks the end of setup for the compose healthcheck.
set -euo pipefail

export LOGPOND_CONFIG=/opt/facets185/config.yaml

wait_healthy() {
  local pid=$1
  for _ in $(seq 1 60); do
    curl -fs -o /dev/null http://127.0.0.1:8080/healthz && return 0
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "logpond exited during startup" >&2
      exit 1
    fi
    sleep 1
  done
  echo "logpond did not become healthy" >&2
  exit 1
}

logpond &
pid=$!
wait_healthy "$pid"
curl -fsS -X POST http://127.0.0.1:8080/api/facets \
  -H 'Content-Type: application/json' \
  -d '{"name":"rid","field":"attributes.request_id","display_label":"Request ID","cardinality_cap":25}' >/dev/null
# Let the first Logpond close its catalog and segment files before the
# second one opens the same data dir.
kill "$pid"
wait "$pid" || true

export LOGPOND_FACETS_JSON='[{"name":"rid","field":"attributes.rid","display_label":"RID","cardinality_cap":40}]'
logpond &
pid=$!
trap 'kill "$pid" 2>/dev/null || true' EXIT TERM INT
wait_healthy "$pid"

touch /tmp/ready
wait "$pid"
