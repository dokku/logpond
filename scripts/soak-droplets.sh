#!/usr/bin/env bash
# Create the six Logpond soak-test droplets on DigitalOcean.
#
# Usage:
#   DIGITALOCEAN_TOKEN=... scripts/soak-droplets.sh --key <ssh-key> [options]
#
# Options:
#   -k, --key <key>          SSH key to install: its name in your DigitalOcean
#                            account, its MD5 fingerprint (aa:bb:...), or a path
#                            to a local .pub file. Required.
#   -r, --region <slug>      Region (default nyc3).
#   -p, --prefix <name>      Name prefix and tag for every droplet and volume
#                            (default logpond).
#   -i, --image <slug>       Droplet image (default ubuntu-26-04-x64).
#   -s, --volume-size <GiB>  Volume size for each 32KB node (default 500).
#       --size-1kb <slug>    Droplet size for the 1KB nodes (default s-2vcpu-4gb).
#       --size-32kb <slug>   Droplet size for the 32KB nodes (default s-4vcpu-8gb).
#       --size-loadgen <slug>
#                            Droplet size for the load generators
#                            (default s-2vcpu-4gb).
#       --ssh-from <cidr>    Address range allowed to SSH in. Repeatable
#                            (default 0.0.0.0/0 and ::/0; key-only login).
#       --allow-from <cidr>  Address range allowed to reach Logpond's port
#                            directly, for example your IP to open the UI.
#                            Repeatable (default none).
#       --port <port>        Logpond's port for --allow-from (default 8080).
#   -n, --dry-run            Resolve the key and print what would be created.
#   -h, --help               Show this help.
#
# Creates, skipping anything that already exists by name:
#   <prefix>-1kb-a, <prefix>-1kb-b          standard 1KB tests, main vs branch
#   <prefix>-32kb-a, <prefix>-32kb-b        32KB tests, each with a
#                                           <prefix>-32kb-<a|b>-data volume
#                                           (ext4, mounted at /mnt/<volume>)
#   <prefix>-loadgen-a, <prefix>-loadgen-b  load generators for the 32KB nodes
#   <prefix>-soak firewall on the <prefix> tag: SSH from --ssh-from, all
#                 traffic between <prefix> droplets, Logpond's port from
#                 --allow-from, and all outbound traffic. Rerunning the script
#                 updates its rules to match the options.
# Everything is tagged <prefix>. The script never deletes or resizes anything;
# an existing droplet whose size differs from the requested one is reported.
# It prints each droplet's public and private (VPC) address; send load
# between droplets over the private addresses.
#
# Token scopes: droplet:create, droplet:read, droplet:update,
# block_storage:create, block_storage:read, block_storage_action:create,
# firewall:create, firewall:read, firewall:update, ssh_key:read, tag:create.
# Attaching a volume while creating a droplet needs droplet:update and
# block_storage_action:create.

set -euo pipefail
# Make failures inside $(...) stop the script too.
shopt -s inherit_errexit 2>/dev/null || true

API=https://api.digitalocean.com/v2
KEY_ARG=""
REGION=nyc3
PREFIX=logpond
IMAGE=ubuntu-26-04-x64
VOLUME_GIB=500
SIZE_1KB=s-2vcpu-4gb
SIZE_32KB=s-4vcpu-8gb
SIZE_LOADGEN=s-2vcpu-4gb
SSH_FROM=()
ALLOW_FROM=()
PORT=8080
DRY_RUN=0

usage() {
  sed -n '2,/^$/p' "$0" | sed -e 's/^# \{0,1\}//' -e '/^$/d'
  exit "${1:-0}"
}

die() { echo "error: $*" >&2; exit 1; }

need_value() { [[ $# -ge 2 && -n "$2" ]] || die "$1 needs a value"; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    -k|--key) need_value "$@"; KEY_ARG=$2; shift 2 ;;
    -r|--region) need_value "$@"; REGION=$2; shift 2 ;;
    -p|--prefix) need_value "$@"; PREFIX=$2; shift 2 ;;
    -i|--image) need_value "$@"; IMAGE=$2; shift 2 ;;
    -s|--volume-size) need_value "$@"; VOLUME_GIB=$2; shift 2 ;;
    --size-1kb) need_value "$@"; SIZE_1KB=$2; shift 2 ;;
    --size-32kb) need_value "$@"; SIZE_32KB=$2; shift 2 ;;
    --size-loadgen) need_value "$@"; SIZE_LOADGEN=$2; shift 2 ;;
    --ssh-from) need_value "$@"; SSH_FROM+=("$2"); shift 2 ;;
    --allow-from) need_value "$@"; ALLOW_FROM+=("$2"); shift 2 ;;
    --port) need_value "$@"; PORT=$2; shift 2 ;;
    -n|--dry-run) DRY_RUN=1; shift ;;
    -h|--help) usage 0 ;;
    *) echo "error: unknown option $1" >&2; usage 1 ;;
  esac
done

[[ -n "$KEY_ARG" ]] || die "--key is required (name, fingerprint or .pub path)"
[[ -n "${DIGITALOCEAN_TOKEN:-}" ]] || die "set DIGITALOCEAN_TOKEN"
[[ "$PREFIX" =~ ^[a-z][a-z0-9-]*$ ]] || die "prefix must be lowercase letters, digits and hyphens"
[[ "$VOLUME_GIB" =~ ^[0-9]+$ ]] || die "volume size must be a whole number of GiB"
for size in "$SIZE_1KB" "$SIZE_32KB" "$SIZE_LOADGEN"; do
  [[ "$size" =~ ^[a-z0-9-]+$ ]] || die "invalid droplet size '$size'"
done
[[ "$PORT" =~ ^[0-9]+$ ]] || die "port must be a number"
if [[ ${#SSH_FROM[@]} -eq 0 ]]; then SSH_FROM=(0.0.0.0/0 ::/0); fi
for cidr in "${SSH_FROM[@]}" ${ALLOW_FROM[@]+"${ALLOW_FROM[@]}"}; do
  [[ "$cidr" =~ ^[0-9a-fA-F.:]+(/[0-9]+)?$ ]] || die "invalid address range '$cidr'"
done
command -v jq >/dev/null || die "jq is required"

# api METHOD PATH [JSON_BODY] prints the response body; fails on HTTP >= 400.
api() {
  local method=$1 path=$2 body=${3:-}
  local out status
  out=$(mktemp)
  if [[ -n "$body" ]]; then
    status=$(curl -sS -o "$out" -w '%{http_code}' -X "$method" \
      -H "Authorization: Bearer $DIGITALOCEAN_TOKEN" -H 'Content-Type: application/json' \
      --data "$body" "$API$path")
  else
    status=$(curl -sS -o "$out" -w '%{http_code}' -X "$method" \
      -H "Authorization: Bearer $DIGITALOCEAN_TOKEN" "$API$path")
  fi
  if (( status >= 400 )); then
    echo "error: $method $path returned HTTP $status:" >&2
    cat "$out" >&2
    echo >&2
    rm -f "$out"
    return 1
  fi
  cat "$out"
  rm -f "$out"
}

# resolve_key prints the fingerprint of the SSH key named by --key.
resolve_key() {
  local arg=$1 fp=""
  if [[ -f "$arg" ]]; then
    fp=$(ssh-keygen -E md5 -lf "$arg" | awk '{print $2}' | sed 's/^MD5://')
  elif [[ "$arg" =~ ^([0-9a-f]{2}:){15}[0-9a-f]{2}$ ]]; then
    fp=$arg
  else
    local matches
    matches=$(api GET "/account/keys?per_page=200" | jq -r --arg n "$arg" '.ssh_keys[] | select(.name == $n) | .fingerprint')
    [[ -n "$matches" ]] || die "no SSH key named '$arg' in this account"
    (( $(wc -l <<<"$matches") == 1 )) || die "more than one SSH key is named '$arg'; pass its fingerprint"
    fp=$matches
  fi
  api GET "/account/keys/$fp" >/dev/null || die "SSH key $fp is not in this DigitalOcean account"
  echo "$fp"
}

existing_droplet() {
  api GET "/droplets?tag_name=$PREFIX&per_page=200" |
    jq -r --arg n "$1" '.droplets[] | select(.name == $n) | "\(.id) \(.size_slug)"' | head -1
}

volume_id_by_name() {
  api GET "/volumes?name=$1&region=$REGION" | jq -r '.volumes[0].id // empty'
}

ensure_volume() {
  local name=$1 id
  id=$(volume_id_by_name "$name")
  if [[ -n "$id" ]]; then
    echo "volume $name exists ($id)" >&2
  elif (( DRY_RUN )); then
    echo "would create volume $name (${VOLUME_GIB}GiB, ext4, $REGION)" >&2
  else
    id=$(api POST /volumes "$(jq -n --arg n "$name" --arg r "$REGION" --argjson s "$VOLUME_GIB" --arg t "$PREFIX" \
      '{name:$n, region:$r, size_gigabytes:$s, filesystem_type:"ext4", tags:[$t], description:"Logpond soak test data"}')" |
      jq -r '.volume.id')
    [[ -n "$id" && "$id" != null ]] || die "creating volume $name failed"
    echo "created volume $name ($id)" >&2
  fi
  echo "$id"
}

mount_user_data() {
  local vol=$1
  cat <<EOF
#cloud-config
runcmd:
  - mkdir -p /mnt/$vol
  - echo '/dev/disk/by-id/scsi-0DO_Volume_$vol /mnt/$vol ext4 defaults,nofail,discard,noatime 0 2' >> /etc/fstab
  - mount -a
EOF
}

# ensure_droplet NAME SIZE [VOLUME] prints the droplet's id, creating it if needed.
ensure_droplet() {
  local name=$1 size=$2 volume=${3:-}
  local found id current
  found=$(existing_droplet "$name")
  if [[ -n "$found" ]]; then
    read -r id current <<<"$found"
    if [[ "$current" != "$size" ]]; then
      echo "droplet $name exists ($id) as $current, not $size; resize it yourself if needed" >&2
    else
      echo "droplet $name exists ($id)" >&2
    fi
    echo "$id"
    return
  fi
  local vol_id="" user_data=""
  if [[ -n "$volume" ]]; then
    vol_id=$(ensure_volume "$volume")
    user_data=$(mount_user_data "$volume")
  fi
  if (( DRY_RUN )); then
    echo "would create droplet $name ($size, $IMAGE, $REGION${volume:+, volume $volume})" >&2
    return
  fi
  local body
  body=$(jq -n --arg n "$name" --arg r "$REGION" --arg s "$size" --arg i "$IMAGE" \
    --arg k "$KEY_FP" --arg t "$PREFIX" --arg v "$vol_id" --arg u "$user_data" \
    '{name:$n, region:$r, size:$s, image:$i, ssh_keys:[$k], tags:[$t], monitoring:true}
     + (if $v != "" then {volumes:[$v]} else {} end)
     + (if $u != "" then {user_data:$u} else {} end)')
  id=$(api POST /droplets "$body" | jq -r '.droplet.id')
  [[ -n "$id" && "$id" != null ]] || die "creating droplet $name failed"
  echo "created droplet $name ($id)" >&2
  echo "$id"
}

# json_array prints its arguments as a JSON array of strings.
json_array() {
  if [[ $# -eq 0 ]]; then echo '[]'; return; fi
  printf '%s\n' "$@" | jq -R . | jq -s .
}

# ensure_firewall creates the <prefix>-soak firewall on the <prefix> tag, or
# updates an existing one's rules to match the options.
ensure_firewall() {
  local name="$PREFIX-soak" body id
  body=$(jq -n --arg n "$name" --arg t "$PREFIX" --arg port "$PORT" \
    --argjson ssh "$(json_array "${SSH_FROM[@]}")" \
    --argjson allow "$(json_array ${ALLOW_FROM[@]+"${ALLOW_FROM[@]}"})" '
    {
      name: $n,
      tags: [$t],
      inbound_rules: (
        [{protocol: "tcp", ports: "22", sources: {addresses: $ssh}},
         {protocol: "tcp", ports: "all", sources: {tags: [$t]}},
         {protocol: "udp", ports: "all", sources: {tags: [$t]}},
         {protocol: "icmp", sources: {tags: [$t]}}]
        + (if ($allow | length) > 0
           then [{protocol: "tcp", ports: $port, sources: {addresses: $allow}}]
           else [] end)),
      outbound_rules: [
        {protocol: "tcp", ports: "all", destinations: {addresses: ["0.0.0.0/0", "::/0"]}},
        {protocol: "udp", ports: "all", destinations: {addresses: ["0.0.0.0/0", "::/0"]}},
        {protocol: "icmp", destinations: {addresses: ["0.0.0.0/0", "::/0"]}}]
    }')
  id=$(api GET "/firewalls?per_page=200" | jq -r --arg n "$name" '.firewalls[] | select(.name == $n) | .id' | head -1)
  if (( DRY_RUN )); then
    local verb=create; if [[ -n "$id" ]]; then verb=update; fi
    echo "would $verb firewall $name: SSH from ${SSH_FROM[*]}, port $PORT from ${ALLOW_FROM[*]:-nowhere}, all traffic between $PREFIX droplets" >&2
    return
  fi
  if [[ -n "$id" ]]; then
    api PUT "/firewalls/$id" "$body" >/dev/null
    echo "updated firewall $name ($id)" >&2
  else
    id=$(api POST /firewalls "$body" | jq -r '.firewall.id')
    [[ -n "$id" && "$id" != null ]] || die "creating firewall $name failed"
    echo "created firewall $name ($id)" >&2
  fi
}

KEY_FP=$(resolve_key "$KEY_ARG")
echo "using SSH key $KEY_FP in $REGION with prefix $PREFIX" >&2

NODES="
$PREFIX-1kb-a $SIZE_1KB
$PREFIX-1kb-b $SIZE_1KB
$PREFIX-32kb-a $SIZE_32KB $PREFIX-32kb-a-data
$PREFIX-32kb-b $SIZE_32KB $PREFIX-32kb-b-data
$PREFIX-loadgen-a $SIZE_LOADGEN
$PREFIX-loadgen-b $SIZE_LOADGEN
"

IDS=()
while read -r name size volume; do
  [[ -n "$name" ]] || continue
  id=$(ensure_droplet "$name" "$size" "${volume:-}")
  if [[ -n "$id" ]]; then IDS+=("$id"); fi
done <<<"$NODES"

ensure_firewall

if (( DRY_RUN )); then exit 0; fi

echo "waiting for droplets to become active..." >&2
printf 'name\tpublic\tprivate\tsize\n'
for id in "${IDS[@]}"; do
  active=0
  for _ in $(seq 1 60); do
    d=$(api GET "/droplets/$id")
    if [[ $(jq -r '.droplet.status' <<<"$d") == active ]]; then
      jq -r '.droplet | [.name,
        ([.networks.v4[] | select(.type == "public") | .ip_address][0] // ""),
        ([.networks.v4[] | select(.type == "private") | .ip_address][0] // ""),
        .size_slug] | @tsv' <<<"$d"
      active=1
      break
    fi
    sleep 5
  done
  if (( ! active )); then echo "droplet $id is not active after 5 minutes; check the control panel" >&2; fi
done
