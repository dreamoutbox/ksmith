#!/usr/bin/env bash
set -euo pipefail

# Run all ksmith README instructions on the Swarm manager node.
NODES_ARG="$1"
MANAGER_PRIV="$2"
CLUSTER_NAME="$3"
export KSMITH_SASL_PASSWORD="$4"
EXTRA_NODE_PRIV="${5:-}"

echo "--- Install ksmith from GitHub Releases ---"
mkdir -p "$HOME/.local/bin"
curl -fsSL https://github.com/dreamoutbox/ksmith/releases/latest/download/ksmith-x86_64-unknown-linux-gnu.tar.gz \
  | tar -xz -C "$HOME/.local/bin"
export PATH="$HOME/.local/bin:$PATH"
ksmith --version

echo "--- Test shell autocomplete ---"
ksmith autocomplete bash >/dev/null

echo "--- Clean any previous test stack and workspace ---"
if docker stack ls --format '{{.Name}}' | grep -qx "$CLUSTER_NAME"; then
  docker stack rm "$CLUSTER_NAME"
  for _ in $(seq 1 30); do
    if ! docker service ls --format '{{.Name}}' | grep -q "^${CLUSTER_NAME}_"; then
      break
    fi
    sleep 2
  done
fi
rm -rf "$HOME/ksmith-vps-test"
mkdir -p "$HOME/ksmith-vps-test"
cd "$HOME/ksmith-vps-test"

echo "--- 1. Initialize and deploy cluster ---"
ksmith init \
  --cluster-name "$CLUSTER_NAME" \
  --nodes "$NODES_ARG" \
  --advertise-addr "$MANAGER_PRIV" \
  --enable-auth \
  --admin-password "$KSMITH_SASL_PASSWORD"

echo "--- 2. Manage topics, partitions, and messages ---"
ksmith topic create my-topic --partitions 3 --replication-factor 3
ksmith topic list
ksmith topic get my-topic
ksmith partitions get my-topic

ksmith producer my-topic --message "hello from ksmith"
ksmith consumer my-topic --from-beginning --limit 10
ksmith messages my-topic --limit 20

echo "--- 3. Manage cluster nodes & SCRAM users ---"
if [[ -n "$EXTRA_NODE_PRIV" ]]; then
  ksmith node add "$EXTRA_NODE_PRIV" --role broker
  ksmith node remove "$EXTRA_NODE_PRIV"
else
  echo "Skipping node add/remove (requires >= 4 nodes in target file)."
fi

ksmith auth add-user app-service
ksmith auth list-users
ksmith auth rotate-user app-service

echo "--- 4. Backup and restore ---"
ksmith backup create --non-interactive --scope full vps-test-backup
ksmith backup list

ksmith topic delete my-topic
for _ in $(seq 1 15); do
  if ! ksmith topic list | grep -qx "my-topic"; then
    break
  fi
  sleep 1
done

ksmith backup restore vps-test-backup
ksmith consumer my-topic --from-beginning --limit 10

echo "=== VPS README test completed successfully ==="
