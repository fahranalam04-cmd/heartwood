#!/usr/bin/env bash
# The fast suite: everything that needs neither Kafka nor a client installation.
# This is what CI's first job runs and what "the tests pass" means day to day.
#   scripts/test.sh          full fast suite
#   scripts/test.sh -short   the same with fewer randomised trials
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"
# Real-file tests fsync; keep their temp files on the data disk when one is
# configured (on the development laptop the system disk syncs about 50x slower).
if [ -n "${HEARTWOOD_TEST_TMP:-}" ]; then
  mkdir -p "$HEARTWOOD_TEST_TMP"
  export TMP="$HEARTWOOD_TEST_TMP" TEMP="$HEARTWOOD_TEST_TMP" TMPDIR="$HEARTWOOD_TEST_TMP"
fi

echo "== formatting"
unformatted="$(gofmt -l cmd internal kmsg matrix | grep -v '\.gen\.go$' || true)"
if [ -n "$unformatted" ]; then echo "gofmt needed on:"; echo "$unformatted"; exit 1; fi

echo "== generated code is current"
scripts/gen.sh --check
go run ./cmd/heartwood api-versions --markdown | diff -q - protocol/SUPPORTED.md >/dev/null ||
  { echo "protocol/SUPPORTED.md is stale: go run ./cmd/heartwood api-versions --markdown > protocol/SUPPORTED.md"; exit 1; }

echo "== README numbers match the reports"
PY="$(command -v python3 || command -v python)"
"$PY" scripts/render-readme.py --check

echo "== resume bullets cite report keys that exist, with the values the reports hold"
"$PY" scripts/check-doc-numbers.py --self-test
"$PY" scripts/check-doc-numbers.py

echo "== no machine-local paths in the tree"
# Nothing committed may say where on somebody's machine the repository lived: no home
# directory of any user (GitHub's own runner account aside). The harnesses scrub what
# they write (matrix/runner/paths.go); this catches whatever gets past them.
"$PY" scripts/normalise-reports.py --check
if git grep -a -I -n -i -E '[a-z]:[\\/]+Users[\\/]+[a-z0-9]|/[a-z]/Users/[a-z0-9]|/home/[a-z0-9_.-]+/' -- . |
     grep -v -E '/home/runner/' | cut -c1-200 | grep .; then
  echo "a home directory path is committed (see above)"; exit 1
fi

echo "== vet"
go vet ./...
(cd matrix && go vet ./...)

echo "== broker has no third-party dependencies"
if grep -q '^require' go.mod; then echo "go.mod has acquired a dependency"; exit 1; fi

echo "== tests"
go test "$@" ./...
(cd matrix && go build ./... && go test ./runner)

echo "== the browser build of the simulator replays the native one (needs Node)"
scripts/wasm.sh
echo "fast suite passed"
