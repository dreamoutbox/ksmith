#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

COMPOSE_FILE="dev/docker-compose.dind.yml"
MANAGER_SERVICE="swarm-manager"
WORKER_SERVICES=("swarm-worker-1" "swarm-worker-2")
MAX_WAIT_SECS=60

wait_for_daemon() {
  local service="$1"
  local elapsed=0

  until docker compose -f "$COMPOSE_FILE" exec -T "$service" docker info >/dev/null 2>&1; do
    if [ "$elapsed" -ge "$MAX_WAIT_SECS" ]; then
      echo "Timed out waiting for Docker daemon in $service" >&2
      return 1
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
}

ensure_manager_swarm() {
  local state
  state="$(docker compose -f "$COMPOSE_FILE" exec -T "$MANAGER_SERVICE" docker info --format '{{.Swarm.LocalNodeState}}')"
  if [ "$state" != "active" ]; then
    echo "Initializing Docker Swarm on $MANAGER_SERVICE..."
    docker compose -f "$COMPOSE_FILE" exec -T "$MANAGER_SERVICE" \
      docker swarm init --advertise-addr eth0 --default-addr-pool 10.20.0.0/16 >/dev/null
  else
    echo "Docker Swarm already active on $MANAGER_SERVICE."
  fi
}

join_worker_if_needed() {
  local service="$1"
  local join_token="$2"
  local manager_addr="$3"
  local state

  state="$(docker compose -f "$COMPOSE_FILE" exec -T "$service" docker info --format '{{.Swarm.LocalNodeState}}')"
  if [ "$state" != "active" ]; then
    echo "Joining $service to ${manager_addr}:2377..."
    docker compose -f "$COMPOSE_FILE" exec -T "$service" docker swarm join --token "$join_token" "${manager_addr}:2377" >/dev/null
  else
    echo "$service already joined to swarm."
  fi
}

wait_for_daemon "$MANAGER_SERVICE"
ensure_manager_swarm

manager_addr="$(docker compose -f "$COMPOSE_FILE" exec -T "$MANAGER_SERVICE" docker info --format '{{.Swarm.NodeAddr}}')"
manager_addr="${manager_addr//$'\r'/}"

worker_token="$(docker compose -f "$COMPOSE_FILE" exec -T "$MANAGER_SERVICE" docker swarm join-token -q worker)"
worker_token="${worker_token//$'\r'/}"

for worker_service in "${WORKER_SERVICES[@]}"; do
  wait_for_daemon "$worker_service"
  join_worker_if_needed "$worker_service" "$worker_token" "$manager_addr"
done

docker compose -f "$COMPOSE_FILE" exec -T "$MANAGER_SERVICE" docker node ls
