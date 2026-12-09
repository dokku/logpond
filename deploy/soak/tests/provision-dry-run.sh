#!/usr/bin/env bash
# Checks what scripts/soak-provision.sh would do for each kind of droplet,
# from its --dry-run output against droplets.json (the shape of
# `terraform output -json droplets`). Needs no droplets or token.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../../.." && pwd)

out=$("$ROOT/scripts/soak-provision.sh" --dry-run --hosts-json "$HERE/droplets.json")
failed=0

expect() {
  if ! grep -qF -- "[$1] $2" <<<"$out"; then
    echo "missing on $1: $2" >&2
    failed=1
  fi
}

reject() {
  if grep -qF -- "[$1] $2" <<<"$out"; then
    echo "unexpected on $1: $2" >&2
    failed=1
  fi
}

# A Logpond droplet with a volume: mounted, Logpond and soakseg built.
expect logpond-4kb-b "would format logpond-4kb-b-data as ext4 if empty and mount it at /mnt/logpond-4kb-b-data"
expect logpond-4kb-b "would build logpond:"
expect logpond-4kb-b "would build soakseg into /usr/local/bin"

# A Logpond droplet without one: Logpond only.
expect logpond-1kb-a "would build logpond:"
reject logpond-1kb-a "would format"
reject logpond-1kb-a "would build soakseg"

# A load generator: the tools only.
expect logpond-loadgen-a "would build loadgen and querybench into /usr/local/bin"
reject logpond-loadgen-a "would build logpond:"
reject logpond-loadgen-a "would format"

if (( failed )); then
  echo "$out" >&2
  exit 1
fi
echo "soak-provision.sh dry run: ok"
