#!/usr/bin/env bash
# Usage: archive-old.sh <base-url> <older-than>
# Archives the sealed segments older than <older-than> through
# POST /api/archive, waits for the job, then runs retention, which
# deletes the archived segments' local files. Retention alone would skip
# them: freshly seeded segments were sealed just now, and retention never
# deletes a segment sealed within the last hour.
set -euo pipefail
url=$1
older=$2

job=$(curl -fs -X POST -H 'Content-Type: application/json' -d "{\"older_than\":\"$older\"}" "$url/api/archive" | sed -n 's/.*"job_id":"\([^"]*\)".*/\1/p')
for _ in $(seq 1 120); do
  state=$(curl -fs "$url/api/jobs/$job" | sed -n 's/.*"state":"\([a-z]*\)".*/\1/p')
  case "$state" in
    completed) break ;;
    failed) echo "archive job $job failed" >&2; exit 1 ;;
  esac
  sleep 1
done
curl -fs -o /dev/null -X POST -H 'Content-Type: application/json' -d '{}' "$url/api/admin/retention/run"
