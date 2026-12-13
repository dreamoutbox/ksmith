#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

docker compose -f dev/docker-compose.dind.yml up -d "$@"
docker compose -f dev/docker-compose.rustfs.yml up -d "$@"

./scripts/swarm-init.sh
