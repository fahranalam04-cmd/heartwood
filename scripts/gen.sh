#!/usr/bin/env bash
# Regenerate every generated file. With --check, fail if that changes the tree
# (CI uses this to prove the committed code is what the generator produces).
set -euo pipefail
cd "$(dirname "$0")/.."
(cd protocol/definitions && sha256sum --check --quiet SHA256SUMS)
go run ./cmd/kgen -in protocol/definitions -own protocol/internal -out kmsg -pkg kmsg -table protocol/MESSAGES.md
if [ "${1:-}" = "--check" ]; then
  if [ -n "$(git status --porcelain -- kmsg protocol)" ]; then
    git status --short -- kmsg protocol
    echo "generated code is out of date: run scripts/gen.sh and commit" >&2
    exit 1
  fi
  echo "generated code is up to date"
fi
