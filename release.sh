#!/usr/bin/env bash
set -euo pipefail

LEVEL=""
PUSH=false

for arg in "$@"; do
    case "$arg" in
        patch|minor|major)
            LEVEL="$arg"
            ;;
        --push)
            PUSH=true
            ;;
        *)
            echo "Usage: $0 <patch|minor|major> [--push]"
            exit 1
            ;;
    esac
done

if [[ -z "$LEVEL" ]]; then
    echo "Usage: $0 <patch|minor|major> [--push]"
    exit 1
fi

cd "$(dirname "$0")"

PUSH_FLAG=(--no-push)
if [[ "$PUSH" == "true" ]]; then
    PUSH_FLAG=()
fi

# Bump version in all workspace crates and create a git tag.
# --no-publish   : do not publish to crates.io
# --no-push      : skip pushing unless --push is passed
# --execute      : actually apply (cargo-release defaults to dry-run)
cargo release "$LEVEL" \
    --tag-prefix "" \
    --tag-name 'v{{version}}' \
    --no-publish \
    "${PUSH_FLAG[@]}" \
    --execute
