#!/usr/bin/env bash
set -euo pipefail

# Join a worker node to the target Docker Swarm, leaving any stale or mismatched swarm first.
NODE_PRIV="$1"
TOKEN="$2"
MANAGER_PRIV="$3"
MANAGER_ADDR="${MANAGER_PRIV}:2377"

STATE="$(docker info --format '{{.Swarm.LocalNodeState}}')"
if [[ "$STATE" == "active" ]]; then
  REMOTES="$(docker info --format '{{range .Swarm.RemoteManagers}}{{.Addr}} {{end}}')"
  if grep -qw "$MANAGER_ADDR" <<<"$REMOTES"; then
    exit 0
  fi
fi

if [[ "$STATE" != "inactive" ]]; then
  docker swarm leave --force
fi
docker swarm join --advertise-addr "$NODE_PRIV" --token "$TOKEN" "$MANAGER_ADDR"
