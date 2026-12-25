#!/usr/bin/env bash
# Test-only stack for the Sources tab e2e and capture (#160). The first
# start creates UI tokens through the API (sign-in is off) and sends
# events with them so they have a last use. The second start drops the
# staging source, so its token is "not in config", and puts the secret
# of one of default's UI tokens into public's config, so it shows "also
# in config on public". /tmp/ready marks the end of setup for the
# compose healthcheck.
#
# For the extraction rules spec and capture (#159) the first start also
# sends events with a few shapes to default and apps, and saves two
# versions of UI rules on default (the config sets its timestamp and
# message; the UI sets service and level). It saves a host rule on
# public too, and the second start's config sets public's host, so that
# rule is stored and ignored: a conflict.
set -euo pipefail

export LOGPOND_CONFIG=/opt/sources160/config.yaml
export LOGPOND_INGEST_TOKEN__default=lpk_live_envdefaulttoken000000000000000
API=http://127.0.0.1:8080

wait_healthy() {
  local pid=$1
  for _ in $(seq 1 60); do
    curl -fs -o /dev/null "$API/healthz" && return 0
    if ! kill -0 "$pid" 2>/dev/null; then
      echo "logpond exited during startup" >&2
      exit 1
    fi
    sleep 1
  done
  echo "logpond did not become healthy" >&2
  exit 1
}

# create SOURCE LABEL prints the new token's secret.
create() {
  curl -fsS -X POST "$API/api/admin/sources/$1/ingest-tokens" \
    -H 'Content-Type: application/json' -d "{\"label\":\"$2\"}" \
    | sed -n 's/.*"token":"\([^"]*\)".*/\1/p'
}

send() {
  curl -fsS -o /dev/null -X POST "$API/ingest/$1" -H "Authorization: Bearer $2" \
    -H 'Content-Type: application/x-ndjson' \
    -d "{\"timestamp\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\",\"message\":\"sources160\"}"
}

# send_line SOURCE TOKEN JSON sends one event; TOKEN may be empty.
send_line() {
  curl -fsS -o /dev/null -X POST "$API/ingest/$1" ${2:+-H "Authorization: Bearer $2"} \
    -H 'Content-Type: application/x-ndjson' -d "$3"
}

# put_rules SOURCE JSON saves UI extraction rules.
put_rules() {
  curl -fsS -o /dev/null -X PUT "$API/api/admin/sources/$1/extract" \
    -H 'Content-Type: application/json' -d "$2"
}

logpond &
pid=$!
wait_healthy "$pid"
now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
for i in 1 2 3 4; do
  send_line default lpk_live_configdefaulttoken0000000000000 \
    "{\"timestamp\":\"$now\",\"message\":\"request $i done\",\"level\":\"info\",\"app\":\"api\",\"kubernetes\":{\"host\":\"node-$i\"}}"
  send_line apps "" \
    "{\"timestamp\":\"$now\",\"message\":\"GET /orders/$i\",\"level\":\"info\",\"app\":\"shop\",\"kubernetes\":{\"labels\":{\"app.kubernetes.io/name\":\"shop\"}}}"
done
send_line default lpk_live_configdefaulttoken0000000000000 \
  "{\"timestamp\":\"$now\",\"message\":\"disk at 91%\",\"severity\":\"warn\",\"service\":\"backup\"}"
send_line apps "" "{\"timestamp\":\"$now\",\"message\":\"worker started\",\"severity\":\"warn\",\"svc\":\"worker\"}"
put_rules default '{"revision":0,"fields":{"service":["app"]}}'
put_rules default '{"revision":1,"fields":{"service":["app","service"],"level":["level"]}}'
put_rules public '{"revision":0,"fields":{"host":["node"]}}'
fluent=$(create default fluent-bit)
shared=$(create default vector-edge)
create default old-collector >/dev/null
create public edge-proxy >/dev/null
staging=$(create staging ci-runner)
send default "$fluent"
send default lpk_live_configdefaulttoken0000000000000
send staging "$staging"
id=$(curl -fsS "$API/api/admin/sources/default" \
  | sed -n 's/.*"id":"\([^"]*\)","label":"old-collector".*/\1/p')
curl -fsS -o /dev/null -X POST "$API/api/admin/sources/default/ingest-tokens/$id/revoke"
# Stopping flushes the last-used times; then the second Logpond opens
# the same data dir.
kill "$pid"
wait "$pid" || true

sed -e '/- name: staging/,$d' "$LOGPOND_CONFIG" > /tmp/sources160.yaml
sed -i "s|  - name: public|  - name: public\n    ingest_tokens: [$shared]|" /tmp/sources160.yaml
sed -i '/- name: public/,/message:/ s|^      message: \[message\]$|      message: [message]\n      host: [hostname]|' /tmp/sources160.yaml
export LOGPOND_CONFIG=/tmp/sources160.yaml
logpond &
pid=$!
trap 'kill "$pid" 2>/dev/null || true' EXIT TERM INT
wait_healthy "$pid"

touch /tmp/ready
wait "$pid"
