#!/bin/sh
set -eu

MANAGER_HOST="tcp://swarm-manager:2375"
WORKER_HOSTS="tcp://swarm-worker-1:2375 tcp://swarm-worker-2:2375"
MAX_WAIT_SECS=60

wait_for_daemon() {
  target_host="$1"
  elapsed=0
  until DOCKER_HOST="$target_host" docker info >/dev/null 2>&1; do
    if [ "$elapsed" -ge "$MAX_WAIT_SECS" ]; then
      echo "Timed out waiting for Docker daemon at $target_host" >&2
      return 1
    fi
    sleep 1
    elapsed=$((elapsed + 1))
  done
}

ensure_manager_swarm() {
  state="$(DOCKER_HOST="$MANAGER_HOST" docker info --format '{{.Swarm.LocalNodeState}}')"
  if [ "$state" != "active" ]; then
    echo "Initializing Docker Swarm on swarm-manager..."
    DOCKER_HOST="$MANAGER_HOST" docker swarm init --advertise-addr swarm-manager >/dev/null
  else
    echo "Docker Swarm already active on swarm-manager."
  fi
}

join_worker_if_needed() {
  worker_host="$1"
  join_token="$2"
  state="$(DOCKER_HOST="$worker_host" docker info --format '{{.Swarm.LocalNodeState}}')"
  if [ "$state" != "active" ]; then
    echo "Joining $worker_host to swarm-manager:2377..."
    DOCKER_HOST="$worker_host" docker swarm join --token "$join_token" swarm-manager:2377 >/dev/null
  else
    echo "$worker_host already joined to swarm."
  fi
}

wait_for_daemon "$MANAGER_HOST"
ensure_manager_swarm
worker_token="$(DOCKER_HOST="$MANAGER_HOST" docker swarm join-token -q worker)"

for worker_host in $WORKER_HOSTS; do
  wait_for_daemon "$worker_host"
  join_worker_if_needed "$worker_host" "$worker_token"
done

DOCKER_HOST="$MANAGER_HOST" docker node ls
