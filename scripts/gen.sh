#!/usr/bin/env bash
# Regenerate every generated file. With --check, fail if regenerating changes
# anything (CI uses this to prove the committed code is what the generator
# produces from the committed definitions).
set -euo pipefail
cd "$(dirname "$0")/.."
(cd protocol/definitions && sha256sum --check --quiet SHA256SUMS)
(cd protocol/definitions-coordinator && sha256sum --check --quiet SHA256SUMS)
fingerprint() { cat kmsg/*.gen.go kmsg/fill_gen_test.go protocol/MESSAGES.md | sha256sum; ls kmsg | sha256sum; }
before="$(fingerprint)"
go run ./cmd/kgen -in protocol/definitions -extra protocol/definitions-coordinator -own protocol/internal -out kmsg -pkg kmsg -table protocol/MESSAGES.md
if [ "${1:-}" = "--check" ]; then
  if [ "$before" != "$(fingerprint)" ]; then
    git status --short -- kmsg protocol
    echo "generated code was out of date: scripts/gen.sh has now regenerated it; review and commit" >&2
    exit 1
  fi
  echo "generated code is up to date"
fi
