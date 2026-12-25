#!/usr/bin/env bash
# Test-only stack for the retention policy e2e (#158), with sign-in off
# and a script archive backend (tests/ui/archive/archive.sh).
#
# It seeds 96h of history with sealed_at two hours back, so retention's
# protected hour does not cover the seeded segments and a review can
# count them. The first start stores a max_size from the API and
# archives the segments older than three days, which keep their local
# copy. The second start sets LOGPOND_RETENTION_MAX_SIZE, far above the
# seeded size so the policy plans nothing by itself: the stored max_size
# is then ignored, and max_age and archive_before_delete are left for
# the spec to set. No retention pass runs here. /tmp/ready marks the end
# of setup for the compose healthcheck.
set -euo pipefail

export LOGPOND_CONFIG=/opt/retention158/config.yaml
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

demodata seed -config "$LOGPOND_CONFIG" -span 96h -per-minute 10 -seed "${SEED:-42}" -sealed-ago 2h

logpond &
pid=$!
wait_healthy "$pid"
curl -fsS -o /dev/null -X PUT "$API/api/admin/retention/policy" \
  -H 'Content-Type: application/json' -d '{"max_size":"35GB"}'
state=""
job=$(curl -fsS -X POST -H 'Content-Type: application/json' -d '{"older_than":"3d"}' "$API/api/archive" | sed -n 's/.*"job_id":"\([^"]*\)".*/\1/p')
for _ in $(seq 1 120); do
  state=$(curl -fsS "$API/api/jobs/$job" | sed -n 's/.*"state":"\([a-z]*\)".*/\1/p')
  case "$state" in
    completed) break ;;
    failed) echo "archive job $job failed" >&2; exit 1 ;;
  esac
  sleep 1
done
if [ "$state" != completed ]; then
  echo "archive job $job did not complete (state: ${state:-unknown})" >&2
  exit 1
fi
# Let the first Logpond close its catalog and segment files before the
# second one opens the same data dir.
kill "$pid"
wait "$pid" || true

export LOGPOND_RETENTION_MAX_SIZE=20GB
logpond &
pid=$!
trap 'kill "$pid" 2>/dev/null || true' EXIT TERM INT
wait_healthy "$pid"

touch /tmp/ready
wait "$pid"
