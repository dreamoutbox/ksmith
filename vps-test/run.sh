#!/usr/bin/env bash
set -euo pipefail

# End-to-end VPS test runner:
# 1. Parses <public_ip> <private_ip> <ssh_key> rows from vps-test/target.txt (or $1)
# 2. Installs Docker via remote-install-docker.sh on all nodes
# 3. Initializes Docker Swarm across all nodes via remote-swarm-init.sh / remote-swarm-join.sh
# 4. Runs all README instructions on node 1 via remote-test-readme.sh

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET_FILE="${1:-vps-test/target.txt}"
SSH_USER="${VPS_SSH_USER:-root}"
ADMIN_PASSWORD="${KSMITH_SASL_PASSWORD:-vps-test-admin-pass-123}"
CLUSTER_NAME="my-cluster"
SSH_OPTS=(-o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10)

if [[ ! -f "$TARGET_FILE" ]]; then
  echo "Target file not found: $TARGET_FILE" >&2
  echo "Usage: $0 [target-file]" >&2
  exit 1
fi

PUBLIC_IPS=()
PRIVATE_IPS=()
SSH_KEYS=()

while IFS= read -r raw_line || [[ -n "$raw_line" ]]; do
  line="${raw_line%%#*}"
  line="$(echo "$line" | xargs)"
  [[ -z "$line" ]] && continue

  read -r pub priv key extra <<<"$line" || true
  if [[ -z "${pub:-}" || -z "${priv:-}" || -z "${key:-}" || -n "${extra:-}" ]]; then
    echo "Invalid line in $TARGET_FILE: $raw_line" >&2
    echo "Expected: <public_ip> <private_ip> <ssh_key_path>" >&2
    exit 1
  fi
  if [[ ! -f "$key" ]]; then
    echo "SSH key not found for $pub: $key" >&2
    exit 1
  fi

  PUBLIC_IPS+=("$pub")
  PRIVATE_IPS+=("$priv")
  SSH_KEYS+=("$key")
done < "$TARGET_FILE"

NODE_COUNT="${#PUBLIC_IPS[@]}"
if (( NODE_COUNT < 3 )); then
  echo "At least 3 nodes are required in $TARGET_FILE (found $NODE_COUNT)." >&2
  exit 1
fi

run_ssh() {
  local pub="$1"
  local key="$2"
  shift 2
  ssh "${SSH_OPTS[@]}" -i "$key" "${SSH_USER}@${pub}" "$@"
}

echo "==> Loaded $NODE_COUNT node(s) from $TARGET_FILE"

for i in "${!PUBLIC_IPS[@]}"; do
  pub="${PUBLIC_IPS[$i]}"
  key="${SSH_KEYS[$i]}"
  echo "==> [Node $((i + 1)): $pub] Installing Docker if missing..."
  run_ssh "$pub" "$key" 'bash -s' < "$SCRIPT_DIR/remote-install-docker.sh"
done

MANAGER_PUB="${PUBLIC_IPS[0]}"
MANAGER_PRIV="${PRIVATE_IPS[0]}"
MANAGER_KEY="${SSH_KEYS[0]}"

echo "==> [Manager: $MANAGER_PUB ($MANAGER_PRIV)] Initializing Docker Swarm if needed..."
run_ssh "$MANAGER_PUB" "$MANAGER_KEY" "bash -s -- '$MANAGER_PRIV'" < "$SCRIPT_DIR/remote-swarm-init.sh"

JOIN_TOKEN="$(run_ssh "$MANAGER_PUB" "$MANAGER_KEY" "docker swarm join-token -q worker")"

for ((i = 1; i < NODE_COUNT; i++)); do
  pub="${PUBLIC_IPS[$i]}"
  priv="${PRIVATE_IPS[$i]}"
  key="${SSH_KEYS[$i]}"
  echo "==> [Node $((i + 1)): $pub ($priv)] Joining Docker Swarm if needed..."
  run_ssh "$pub" "$key" "bash -s -- '$priv' '$JOIN_TOKEN' '$MANAGER_PRIV'" < "$SCRIPT_DIR/remote-swarm-join.sh"
done

echo "==> Verifying Docker Swarm nodes..."
run_ssh "$MANAGER_PUB" "$MANAGER_KEY" "docker node ls"

echo "==> Cleaning previous '$CLUSTER_NAME' stack and volumes across nodes..."
run_ssh "$MANAGER_PUB" "$MANAGER_KEY" \
  "bash -s -- '$CLUSTER_NAME'" < "$SCRIPT_DIR/remote-cleanup-stack.sh"
for i in "${!PUBLIC_IPS[@]}"; do
  pub="${PUBLIC_IPS[$i]}"
  key="${SSH_KEYS[$i]}"
  run_ssh "$pub" "$key" \
    "bash -s -- '$CLUSTER_NAME'" < "$SCRIPT_DIR/remote-cleanup-volumes.sh"
done

NODES_ARG="${PRIVATE_IPS[0]},${PRIVATE_IPS[1]},${PRIVATE_IPS[2]}"
EXTRA_NODE_PRIV="${PRIVATE_IPS[3]:-}"

echo "==> Running README instructions on manager ($MANAGER_PUB)..."
run_ssh "$MANAGER_PUB" "$MANAGER_KEY" \
  "bash -s -- '$NODES_ARG' '$MANAGER_PRIV' '$CLUSTER_NAME' '$ADMIN_PASSWORD' '$EXTRA_NODE_PRIV'" \
  < "$SCRIPT_DIR/remote-test-readme.sh"
