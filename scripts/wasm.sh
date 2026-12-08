#!/usr/bin/env bash
# The simulator in the browser (gate G6): build it for GOOS=js GOARCH=wasm into
# web/dist, then prove the build runs the same simulation as the native one. The
# scenarios of web/test/scenarios.json are played natively (cmd/simreplay), every
# input with the result it got; Node replays the same inputs through the
# WebAssembly build's JavaScript API and must get the same result for every call
# and the same verdict (web/test/determinism.mjs).
#
#   scripts/wasm.sh                  build and check (part of scripts/test.sh)
#   scripts/wasm.sh -report file     also write a report: sizes, runs, result sizes
#
# Node is required. The check is not skipped when it is missing: it fails.
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"
REPORT=""
if [ "${1:-}" = "-report" ]; then REPORT="$2"; fi
if ! command -v node >/dev/null; then
  echo "wasm: Node.js is needed to check the browser build (https://nodejs.org); it is not installed" >&2
  exit 1
fi
DIST=web/dist
WORK="$HEARTWOOD_DATA/runs/wasm"
mkdir -p "$DIST" "$WORK"

GOOS=js GOARCH=wasm go vet ./cmd/simwasm ./internal/simapi ./internal/sim
GOOS=js GOARCH=wasm go build -trimpath -ldflags "-s -w" -o "$DIST/sim.wasm" ./cmd/simwasm
GOROOT="$(go env GOROOT)"
for f in "$GOROOT/lib/wasm/wasm_exec.js" "$GOROOT/misc/wasm/wasm_exec.js"; do
  if [ -f "$f" ]; then cp "$f" "$DIST/wasm_exec.js"; break; fi
done
[ -f "$DIST/wasm_exec.js" ] || { echo "wasm: wasm_exec.js not found under $(go env GOROOT)" >&2; exit 1; }
PY="$(command -v python3 || command -v python)"
read -r raw gz < <("$PY" -c 'import gzip,sys; d=open(sys.argv[1],"rb").read(); print(len(d), len(gzip.compress(d, 9)))' "$DIST/sim.wasm")
echo "wasm: $DIST/sim.wasm is $raw bytes ($gz gzipped)"

go run ./cmd/simreplay web/test/scenarios.json > "$WORK/played.json"
node web/test/determinism.mjs "$DIST" "$WORK/played.json" "$WORK/node.json"

if [ -n "$REPORT" ]; then
  "$PY" scripts/report.py "$REPORT" "scripts/wasm.sh -report $REPORT" \
    wasm_bytes:="$raw" wasm_gzip_bytes:="$gz" \
    build:='"GOOS=js GOARCH=wasm go build -trimpath -ldflags \"-s -w\" ./cmd/simwasm"' \
    native_vs_wasm="$WORK/node.json" \
    "meta.node=$(node --version)"
fi
