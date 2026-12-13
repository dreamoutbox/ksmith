#!/usr/bin/env bash
set -euo pipefail

# Initialize Docker Swarm on the manager node if not already active.
MANAGER_PRIV="$1"
STATE="$(docker info --format '{{.Swarm.LocalNodeState}}')"
if [[ "$STATE" == "active" ]]; then
  exit 0
fi

if [[ "$STATE" != "inactive" ]]; then
  docker swarm leave --force
fi
docker swarm init --advertise-addr "$MANAGER_PRIV"
