#!/usr/bin/env bats

load 'test_helper'

@test "logpond /healthz returns 200" {
  run logpond_curl_status /healthz
  [ "$status" -eq 0 ]
  [ "$output" = "200" ]
}

@test "logpond /metrics exposes prometheus metrics" {
  run logpond_curl /metrics
  [ "$status" -eq 0 ]
  echo "$output" | grep -q '^logpond_'
}

@test "logpond accepts a single NDJSON ingest event" {
  local ts
  ts=$(date -u +%Y-%m-%dT%H:%M:%S.000Z)
  printf '{"timestamp":"%s","level":"info","service":"deploy-smoke","message":"hello logpond"}\n' "$ts" \
    | logpond_post_event default
}

@test "ingested events surface in /api/query" {
  local marker="deploy-smoke-$(date +%s)-${RANDOM}"
  local ts
  ts=$(date -u +%Y-%m-%dT%H:%M:%S.000Z)
  printf '{"timestamp":"%s","level":"info","service":"deploy-smoke","message":"%s"}\n' \
    "$ts" "$marker" | logpond_post_event default

  wait_for_event "\"$marker\"" 1 30

  local count
  count=$(logpond_query_count "\"$marker\"")
  [ "$count" -ge 1 ]
}

@test "ingest into an unknown source returns 404" {
  local body='{"timestamp":"2026-05-12T00:00:00Z","message":"nope"}'
  local code
  code=$(printf '%s\n' "$body" | curl -s -o /dev/null -w '%{http_code}' \
    -H "Host: ${LOGPOND_DOMAIN}" \
    -H 'Content-Type: application/x-ndjson' \
    -X POST --data-binary @- \
    "${LOGPOND_BASE}/ingest/no-such-source")
  [ "$code" = "404" ]
}

# #157: sign-in on gates the UI and API but not ingest or /healthz. This
# test is the file's last; teardown_file turns sign-in off again so the
# archive and vector suites, which share the app, see it off.
wait_for_healthz() {
  local i
  for i in $(seq 1 60); do
    if [ "$(logpond_curl_status /healthz)" = "200" ]; then
      return 0
    fi
    sleep 1
  done
  return 1
}

teardown_file() {
  $DOKKU config:unset "$LOGPOND_APP" LOGPOND_AUTH_ENABLED LOGPOND_AUTH_BOOTSTRAP_ADMIN >/dev/null 2>&1 || true
  wait_for_healthz || true
}

@test "sign-in gates the API but not ingest or /healthz" {
  $DOKKU config:set "$LOGPOND_APP" LOGPOND_AUTH_ENABLED=true \
    'LOGPOND_AUTH_BOOTSTRAP_ADMIN=admin:bats bootstrap password' >/dev/null
  wait_for_healthz

  [ "$(logpond_curl_status /metrics)" = "401" ]
  [ "$(logpond_curl_status /api/query -X POST -H 'Content-Type: application/json' -d '{}')" = "401" ]

  local ts
  ts=$(date -u +%Y-%m-%dT%H:%M:%S.000Z)
  printf '{"timestamp":"%s","level":"info","service":"deploy-smoke","message":"auth on"}\n' "$ts" \
    | logpond_post_event default
}
