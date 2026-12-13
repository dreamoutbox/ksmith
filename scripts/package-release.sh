#!/usr/bin/env bash
set -euo pipefail

TARGET="${1:?usage: package-release.sh <rust-target-triple>}"

cd "$(dirname "${BASH_SOURCE[0]}")/.."

BIN_PATH="target/${TARGET}/release/ksmith"
if [[ ! -f "${BIN_PATH}" ]]; then
  echo "Expected binary not found at ${BIN_PATH}" >&2
  exit 1
fi

mkdir -p dist
ARCHIVE="ksmith-${TARGET}.tar.gz"
tar -C "target/${TARGET}/release" -czf "dist/${ARCHIVE}" ksmith

if command -v sha256sum >/dev/null 2>&1; then
  (cd dist && sha256sum "${ARCHIVE}" > "${ARCHIVE}.sha256")
else
  (cd dist && shasum -a 256 "${ARCHIVE}" > "${ARCHIVE}.sha256")
fi
