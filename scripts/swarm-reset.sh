#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

echo "Stopping DIND swarm and clearing Docker volumes..."
docker compose -f dev/docker-compose.dind.yml down --volumes --remove-orphans

if [ -d "dev/workspace" ]; then
  echo "Clearing generated files in dev/workspace..."
  find dev/workspace -mindepth 1 ! -name '.gitignore' -exec rm -rf {} +
fi

echo "Starting fresh DIND swarm..."
docker compose -f dev/docker-compose.dind.yml up -d
./scripts/swarm-init.sh
