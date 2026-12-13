#!/usr/bin/env bash
set -euo pipefail

# Remove any previous test stack, overlay network, secrets, and configs on the Swarm manager.
CLUSTER_NAME="$1"

if docker stack ls --format '{{.Name}}' | grep -qx "$CLUSTER_NAME"; then
  docker stack rm "$CLUSTER_NAME"
fi

for _ in $(seq 1 45); do
  HAS_SERVICES="$(docker service ls --format '{{.Name}}' | grep -c "^${CLUSTER_NAME}_" || true)"
  HAS_NETWORK="$(docker network ls --format '{{.Name}}' | grep -cx "${CLUSTER_NAME}_ksmith-net" || true)"
  if [[ "$HAS_SERVICES" == "0" && "$HAS_NETWORK" == "0" ]]; then
    break
  fi
  sleep 2
done

STALE_SECRETS="$(docker secret ls --format '{{.Name}}' | grep "^${CLUSTER_NAME}_" || true)"
if [[ -n "$STALE_SECRETS" ]]; then
  echo "$STALE_SECRETS" | xargs -r docker secret rm
fi

STALE_CONFIGS="$(docker config ls --format '{{.Name}}' | grep "^${CLUSTER_NAME}_" || true)"
if [[ -n "$STALE_CONFIGS" ]]; then
  echo "$STALE_CONFIGS" | xargs -r docker config rm
fi
