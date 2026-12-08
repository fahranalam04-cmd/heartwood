#!/usr/bin/env bash
# The demo page (web/index.html) end to end in a real browser: build the simulator
# for WebAssembly, assemble the site as GitHub Pages serves it, play every guided
# scenario and one script of manual clicks through the page, and require that the
# native build (cmd/simreplay) replaying the page's exported input log gets the same
# hash and verdict, and that the page's shared link reproduces the run in a fresh
# page (web/test/e2e.mjs).
#
#   scripts/web-e2e.sh                   run it
#   scripts/web-e2e.sh -report file      also write a report (reports/web-e2e.json)
#
# Needs Node and Playwright with its Chromium, installed outside the repository:
#   mkdir -p "$HEARTWOOD_DATA/node/playwright" && cd "$HEARTWOOD_DATA/node/playwright"
#   npm init -y && npm install playwright@1.57.0
#   PLAYWRIGHT_BROWSERS_PATH="$HEARTWOOD_DATA/ms-playwright" npx playwright install --only-shell chromium
# (HEARTWOOD_PLAYWRIGHT and PLAYWRIGHT_BROWSERS_PATH override those places.)
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"
REPORT=""
if [ "${1:-}" = "-report" ]; then REPORT="$2"; fi
PWDIR="${HEARTWOOD_PLAYWRIGHT:-$HEARTWOOD_DATA/node/playwright}"
export PLAYWRIGHT_BROWSERS_PATH="${PLAYWRIGHT_BROWSERS_PATH:-$HEARTWOOD_DATA/ms-playwright}"
if [ ! -d "$PWDIR/node_modules/playwright" ]; then
  echo "web-e2e: Playwright is not installed at $PWDIR (see the top of this script)" >&2
  exit 1
fi
WORK="$HEARTWOOD_DATA/runs/web-e2e"
rm -rf "$WORK"
mkdir -p "$WORK"

scripts/wasm.sh
node web/tools/facts.mjs --check
web/tools/assemble.sh "$WORK/site"
go build -o "$WORK/simreplay$(go env GOEXE)" ./cmd/simreplay
status=0
node web/test/e2e.mjs --site "$WORK/site" --playwright "$PWDIR" --simreplay "$WORK/simreplay$(go env GOEXE)" \
  --work "$WORK" --out "$WORK/e2e.json" || status=$?

# The report is written whether the test passed or not.
if [ -n "$REPORT" ] && [ -f "$WORK/e2e.json" ]; then
  PY="$(command -v python3 || command -v python)"
  "$PY" scripts/report.py "$REPORT" "scripts/web-e2e.sh -report $REPORT" \
    e2e="$WORK/e2e.json" \
    "meta.node=$(node --version)" \
    "meta.playwright=$(node -e 'console.log(require(require("path").resolve(process.argv[1], "node_modules/playwright/package.json")).version)' "$PWDIR")"
fi
exit "$status"
