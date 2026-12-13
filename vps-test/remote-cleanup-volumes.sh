#!/usr/bin/env bash
set -euo pipefail

# Remove any leftover containers and Docker volumes belonging to the test stack on a node.
CLUSTER_NAME="$1"

for _ in $(seq 1 30); do
  LEFT_CONTAINERS="$(docker ps -a -q --filter "name=^${CLUSTER_NAME}_" || true)"
  if [[ -z "$LEFT_CONTAINERS" ]]; then
    break
  fi
  echo "$LEFT_CONTAINERS" | xargs -r docker rm -f >/dev/null 2>&1 || true
  sleep 1
done

STALE_VOLUMES="$(docker volume ls --format '{{.Name}}' | grep "^${CLUSTER_NAME}_" || true)"
if [[ -n "$STALE_VOLUMES" ]]; then
  echo "$STALE_VOLUMES" | xargs -r docker volume rm -f
fi
