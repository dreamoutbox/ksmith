#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
docker compose -f dev/docker-compose.dind.yml down --volumes --remove-orphans "$@"
