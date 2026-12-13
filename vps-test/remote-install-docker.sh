#!/usr/bin/env bash
set -euo pipefail

# Install Docker on a VPS node if not already present.
if ! command -v docker >/dev/null 2>&1; then
  curl -fsSL https://get.docker.com | sh
fi
if command -v systemctl >/dev/null 2>&1; then
  systemctl enable --now docker >/dev/null 2>&1 || true
fi

docker --version

docker pull apache/kafka:4.4.0
