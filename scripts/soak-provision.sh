#!/usr/bin/env bash
# Set up the Logpond soak droplets over SSH. Safe to rerun.
#
# Usage:
#   scripts/soak-provision.sh [options] [droplet ...]
#
# Reads the droplets from `terraform output -json droplets` in deploy/soak
# (create them first, see docs/soak-test.md) and sets up each droplet named
# on the command line, or all of them, at the same time:
#   1. Installs Docker from Ubuntu's packages (docker.io and docker-buildx).
#   2. On droplets with a data volume, formats the volume as ext4 if it holds
#      nothing yet, mounts it at /mnt/<volume> through /etc/fstab, and grows
#      the filesystem to fill the volume after a resize.
#   3. Uploads the source of --ref (with `git archive`, so only committed
#      changes) to /opt/logpond/src/<commit> and builds it there: the
#      Logpond image, tagged logpond:<commit> and logpond:soak, on the
#      Logpond droplets, and loadgen and querybench into /usr/local/bin on
#      every droplet, plus soakseg on the droplets with a data volume.
#
# Options:
#   -r, --ref <ref>          Git commit, branch or tag to deploy (default HEAD).
#   -t, --tags <tags>        Go build tags for Logpond (default soaksample, the
#                            soak sampler; pass "" for a normal build).
#       --skip-build         Only install Docker and mount the volume.
#       --tf-dir <dir>       Terraform directory (default deploy/soak).
#       --hosts-json <file>  Read the droplets from a file in the format of
#                            `terraform output -json droplets` instead.
#       --user <user>        SSH user (default root; others need sudo).
#   -o, --ssh-option <opt>   Extra `ssh -o` option, repeatable, for example
#                            IdentityFile=~/.ssh/soak.
#   -n, --dry-run            Print what would run on each droplet.
#   -h, --help               Show this help.
#
# SSH uses your own agent and keys, and accepts a new droplet's host key the
# first time it connects.

set -euo pipefail
# Make failures inside $(...) stop the script too.
shopt -s inherit_errexit 2>/dev/null || true

ROOT=$(cd "$(dirname "$0")/.." && pwd)
REF=HEAD
GO_TAGS=soaksample
BUILD=1
TF_DIR="$ROOT/deploy/soak"
HOSTS_JSON=""
SSH_USER=root
SSH_OPTS=()
DRY_RUN=0
ONLY=()

usage() {
  sed -n '2,/^$/p' "$0" | sed -e 's/^# \{0,1\}//' -e '/^$/d'
  exit "${1:-0}"
}

die() { echo "error: $*" >&2; exit 1; }

need_value() { [[ $# -ge 2 ]] || die "$1 needs a value"; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    -r|--ref) need_value "$@"; REF=$2; shift 2 ;;
    -t|--tags) need_value "$@"; GO_TAGS=$2; shift 2 ;;
    --skip-build) BUILD=0; shift ;;
    --tf-dir) need_value "$@"; TF_DIR=$2; shift 2 ;;
    --hosts-json) need_value "$@"; HOSTS_JSON=$2; shift 2 ;;
    --user) need_value "$@"; SSH_USER=$2; shift 2 ;;
    -o|--ssh-option) need_value "$@"; SSH_OPTS+=(-o "$2"); shift 2 ;;
    -n|--dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage 0 ;;
    --) shift; ONLY+=("$@"); break ;;
    -*) echo "error: unknown option $1" >&2; usage 1 ;;
    *) ONLY+=("$1"); shift ;;
  esac
done

[[ -n "$REF" ]] || die "--ref needs a value"
[[ -n "$SSH_USER" ]] || die "--user needs a value"
[[ "$GO_TAGS" =~ ^[A-Za-z0-9_.,]*$ ]] || die "invalid build tags '$GO_TAGS'"
command -v jq >/dev/null || die "jq is required"

# Load the droplets as "name role public_ipv4 volume mount" lines.
if [[ -n "$HOSTS_JSON" ]]; then
  [[ -f "$HOSTS_JSON" ]] || die "no such file: $HOSTS_JSON"
  hosts_json=$(cat "$HOSTS_JSON")
else
  command -v terraform >/dev/null || die "terraform is required (or pass --hosts-json)"
  [[ -d "$TF_DIR" ]] || die "no such directory: $TF_DIR"
  hosts_json=$(terraform -chdir="$TF_DIR" output -json droplets) ||
    die "could not read the droplets output; run terraform apply in $TF_DIR first"
fi
hosts=$(jq -r '
  to_entries[] | .value as $d |
  [.key, $d.role, $d.public_ipv4, ($d.volume // ""), ($d.mount // "")] |
  map(if . == "" then "-" else . end) | @tsv' <<<"$hosts_json") ||
  die "the droplets output is not in the expected format"
[[ -n "$hosts" ]] || die "no droplets found"

selected=()
while IFS=$'\t' read -r name role ip volume mount; do
  if [[ ${#ONLY[@]} -gt 0 ]]; then
    keep=0
    for want in "${ONLY[@]}"; do [[ "$want" == "$name" ]] && keep=1; done
    (( keep )) || continue
  fi
  [[ "$name" =~ ^[a-z0-9-]+$ ]] || die "unexpected droplet name '$name'"
  [[ "$role" == logpond || "$role" == loadgen ]] || die "droplet $name has unknown role '$role'"
  [[ "$ip" != - && "$ip" =~ ^[0-9a-fA-F.:]+$ ]] || die "droplet $name has no public address"
  if [[ "$volume" != - ]]; then
    [[ "$volume" =~ ^[a-z0-9-]+$ ]] || die "droplet $name has an unexpected volume name '$volume'"
    [[ "$mount" =~ ^/mnt/[a-z0-9-]+$ ]] || die "droplet $name has an unexpected mount '$mount'"
  fi
  selected+=("$name $role $ip $volume $mount")
done <<<"$hosts"
names=$(cut -f1 <<<"$hosts")
for want in ${ONLY[@]+"${ONLY[@]}"}; do
  grep -qxF -- "$want" <<<"$names" || die "no droplet named '$want' (have: $(tr '\n' ' ' <<<"$names"))"
done
[[ ${#selected[@]} -gt 0 ]] || die "no droplets selected"

COMMIT=""
SHORT=""
VERSION=""
if (( BUILD )); then
  COMMIT=$(git -C "$ROOT" rev-parse --verify --quiet "$REF^{commit}") || die "unknown git ref '$REF'"
  SHORT=${COMMIT:0:12}
  VERSION=$(git -C "$ROOT" describe --tags --always "$COMMIT")
fi

SUDO=""
[[ "$SSH_USER" == root ]] || SUDO="sudo"

# Runs as root on each droplet: Docker, then the volume. Args: volume mount.
read -r -d '' SETUP_SCRIPT <<'EOF' || true
set -euo pipefail
volume=$1 mount=$2
export DEBIAN_FRONTEND=noninteractive

if command -v cloud-init >/dev/null 2>&1; then
  cloud-init status --wait >/dev/null 2>&1 || true
fi

if ! command -v docker >/dev/null 2>&1 || ! docker buildx version >/dev/null 2>&1; then
  echo "installing Docker"
  # Waits for the dpkg lock that unattended upgrades hold on a new droplet.
  if ! out=$(apt-get -o DPkg::Lock::Timeout=600 -q update 2>&1 &&
    apt-get -o DPkg::Lock::Timeout=600 -q -y install docker.io docker-buildx 2>&1); then
    echo "$out" >&2
    exit 1
  fi
fi
if ! docker info >/dev/null 2>&1; then
  systemctl enable --now docker
fi
for _ in $(seq 1 30); do docker info >/dev/null 2>&1 && break; sleep 2; done
docker info >/dev/null
echo "docker $(docker version --format '{{.Server.Version}}') is running"

[[ -n "$volume" ]] || exit 0

dev=/dev/disk/by-id/scsi-0DO_Volume_$volume
for _ in $(seq 1 60); do [[ -e "$dev" ]] && break; sleep 2; done
[[ -e "$dev" ]] || { echo "volume $volume is not attached: $dev is missing" >&2; exit 1; }

# blkid -p exits 2 when the device holds no filesystem or partition table.
rc=0
blkid -p "$dev" >/dev/null 2>&1 || rc=$?
if (( rc == 2 )); then
  echo "formatting $volume as ext4"
  mkfs.ext4 -q "$dev"
elif (( rc != 0 )); then
  echo "could not inspect $dev (blkid exit $rc)" >&2
  exit 1
fi
fstype=$(blkid -p -o value -s TYPE "$dev" || true)
if [[ "$fstype" != ext4 ]]; then
  echo "$dev holds ${fstype:-a partition table}, not ext4; leaving it alone" >&2
  exit 1
fi

mkdir -p "$mount"
if ! awk -v m="$mount" '$1 !~ /^#/ && $2 == m { found = 1 } END { exit !found }' /etc/fstab; then
  echo "$dev $mount ext4 defaults,nofail,discard,noatime 0 2" >>/etc/fstab
  echo "added $mount to /etc/fstab"
  if command -v systemctl >/dev/null 2>&1; then systemctl daemon-reload || true; fi
fi
if ! mountpoint -q "$mount"; then
  mount "$mount"
  echo "mounted $volume at $mount"
fi
# Grow the filesystem after the volume was resized; a no-op otherwise.
if ! out=$(resize2fs "$dev" 2>&1); then
  echo "$out" >&2
  exit 1
fi
df -h "$mount" | tail -n 1
EOF

# Runs as root on each droplet after the source is uploaded.
# Args: commit short version tags role volume.
read -r -d '' BUILD_SCRIPT <<'EOF' || true
set -euo pipefail
commit=$1 short=$2 version=$3 tags=$4 role=$5 volume=${6:-}
src=/opt/logpond/src/$commit
cd "$src"

if [[ "$role" == logpond ]]; then
  echo "building logpond:$short (tags: ${tags:-none})"
  docker build --quiet \
    --build-arg VERSION="$version" --build-arg GO_TAGS="$tags" \
    -t "logpond:$short" -t logpond:soak "$src"
fi

# loadgen and querybench only use the standard library: build them static
# with the Go image the Dockerfile builds Logpond with.
goimage=$(sed -n 's/^FROM \(golang:[^ ]*\).*/\1/p' Dockerfile | head -n 1)
[[ -n "$goimage" ]] || { echo "no golang image in the Dockerfile" >&2; exit 1; }
bin=/opt/logpond/bin/$short
mkdir -p "$bin"
echo "building loadgen and querybench with $goimage"
docker run --rm -e CGO_ENABLED=0 \
  -v "$src:/src:ro" -v "$bin:/out" \
  -v logpond-go-build:/root/.cache/go-build -v logpond-go-mod:/go/pkg/mod \
  -w /src "$goimage" \
  go build -trimpath -o /out/ ./cmd/loadgen ./cmd/querybench
# Swap the symlinks so a running loadgen keeps its binary.
ln -sfn "$bin/loadgen" /usr/local/bin/loadgen
ln -sfn "$bin/querybench" /usr/local/bin/querybench

# soakseg writes prebuilt segments for seal experiments on every droplet
# with a data volume. It links DuckDB, so it needs cgo; the binary runs on the host.
if [[ -n "$volume" && -d cmd/soakseg ]]; then
  echo "building soakseg with $goimage"
  docker run --rm -e CGO_ENABLED=1 \
    -v "$src:/src:ro" -v "$bin:/out" \
    -v logpond-go-build:/root/.cache/go-build -v logpond-go-mod:/go/pkg/mod \
    -w /src "$goimage" \
    go build -trimpath -o /out/ ./cmd/soakseg
  ln -sfn "$bin/soakseg" /usr/local/bin/soakseg
fi

printf 'commit=%s\nversion=%s\ntags=%s\ndeployed=%s\n' \
  "$commit" "$version" "$tags" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" >/opt/logpond/deployed
echo "deployed $version ($short)"
EOF

ssh_base() {
  ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 \
    ${SSH_OPTS[@]+"${SSH_OPTS[@]}"} "$SSH_USER@$1" "${@:2}"
}

# remote IP SCRIPT ARGS... runs SCRIPT with bash as root on the droplet.
remote() {
  local ip=$1 script=$2
  shift 2
  ssh_base "$ip" "$SUDO bash -s -- $(printf '%q ' "$@")" <<<"$script"
}

wait_for_ssh() {
  local ip=$1
  for _ in $(seq 1 30); do
    if ssh_base "$ip" true </dev/null >/dev/null 2>&1; then return 0; fi
    sleep 10
  done
  ssh_base "$ip" true </dev/null
}

upload_source() {
  local ip=$1 dir=/opt/logpond/src/$COMMIT
  git -C "$ROOT" archive --format=tar "$COMMIT" |
    ssh_base "$ip" "$SUDO bash -c $(printf '%q' "set -e; rm -rf $dir.tmp; mkdir -p $dir.tmp; tar -x -C $dir.tmp; rm -rf $dir; mv $dir.tmp $dir")"
}

# provision NAME ROLE IP VOLUME MOUNT
provision() {
  local name=$1 role=$2 ip=$3 volume=$4 mount=$5
  [[ "$volume" == - ]] && volume=""
  [[ "$mount" == - ]] && mount=""
  if (( DRY_RUN )); then
    echo "would connect to $SSH_USER@$ip"
    echo "would install Docker if missing"
    if [[ -n "$volume" ]]; then echo "would format $volume as ext4 if empty and mount it at $mount"; fi
    if (( BUILD )); then
      echo "would upload $REF ($SHORT) to /opt/logpond/src/$COMMIT"
      if [[ "$role" == logpond ]]; then echo "would build logpond:$SHORT and logpond:soak (tags: ${GO_TAGS:-none})"; fi
      echo "would build loadgen and querybench into /usr/local/bin"
      if [[ -n "$volume" ]]; then echo "would build soakseg into /usr/local/bin"; fi
    fi
    return 0
  fi
  wait_for_ssh "$ip"
  remote "$ip" "$SETUP_SCRIPT" "$volume" "$mount"
  if (( BUILD )); then
    echo "uploading $REF ($SHORT)"
    upload_source "$ip"
    remote "$ip" "$BUILD_SCRIPT" "$COMMIT" "$SHORT" "$VERSION" "$GO_TAGS" "$role" "$volume"
  fi
}

if (( BUILD )); then
  echo "deploying $REF ($VERSION, $SHORT) to ${#selected[@]} droplet(s)" >&2
fi

STATUS_DIR=$(mktemp -d)
trap 'rm -rf "$STATUS_DIR"' EXIT

pids=()
for entry in "${selected[@]}"; do
  read -r name role ip volume mount <<<"$entry"
  # Not inside an if, so errexit stops the droplet's run at its first failure.
  (
    provision "$name" "$role" "$ip" "$volume" "$mount" </dev/null
    touch "$STATUS_DIR/$name"
  ) 2>&1 | while IFS= read -r line; do printf '[%s] %s\n' "$name" "$line"; done &
  pids+=("$!")
done
for pid in "${pids[@]}"; do wait "$pid" || true; done

failed=()
for entry in "${selected[@]}"; do
  read -r name _ <<<"$entry"
  [[ -e "$STATUS_DIR/$name" ]] || failed+=("$name")
done
if [[ ${#failed[@]} -gt 0 ]]; then
  die "provisioning failed on: ${failed[*]}"
fi
echo "provisioned: $(for entry in "${selected[@]}"; do printf '%s ' "${entry%% *}"; done)" >&2
