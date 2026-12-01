#!/usr/bin/env bash
# Regenerate the test-derived reports under reports/: protocol.json (gate G2),
# storage-recovery.json (gate G3, storage part) and core.json (determinism and
# crash durability of the single-node core). The matrix report is written by
# scripts/matrix.sh. Every number in the README must come from one of these files.
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"
mkdir -p reports
export HEARTWOOD_REPORT_DIR="$REPO_ROOT/reports"
export HEARTWOOD_GIT_COMMIT="$(git rev-parse HEAD)"
export HEARTWOOD_GIT_DIRTY="$([ -n "$(git status --porcelain -- . ':!reports' ':!conformance/skips.json')" ] && echo true || echo false)"
export HEARTWOOD_RECOVERY_SCALE="${HEARTWOOD_RECOVERY_SCALE:-10}"
export HEARTWOOD_COMMAND="scripts/reports.sh (HEARTWOOD_RECOVERY_SCALE=$HEARTWOOD_RECOVERY_SCALE)"
if [ -n "${HEARTWOOD_TEST_TMP:-}" ]; then
  mkdir -p "$HEARTWOOD_TEST_TMP"
  export TMP="$HEARTWOOD_TEST_TMP" TEMP="$HEARTWOOD_TEST_TMP" TMPDIR="$HEARTWOOD_TEST_TMP"
fi
rm -f reports/protocol.json reports/storage-recovery.json reports/core.json
go test -count=1 ./kmsg ./internal/record ./internal/core
go test -count=1 -timeout 60m -run 'Recovery' ./internal/storage
ls -la reports
