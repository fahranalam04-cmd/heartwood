#!/usr/bin/env bash
# Assemble the static site that GitHub Pages serves (and the e2e test loads) from
# web/ and the WebAssembly build in web/dist (scripts/wasm.sh makes it).
#
#   web/tools/assemble.sh [out-dir]       default: _site
#
# Every path inside the site is relative, so it works under any prefix
# (https://<user>.github.io/heartwood/ in production, /heartwood/ in the test).
set -euo pipefail
cd "$(dirname "$0")/../.."
OUT="${1:-_site}"
case "$OUT" in ""|/|.|..|web|web/*) echo "assemble: refusing to write into '$OUT'" >&2; exit 2;; esac
for f in web/dist/sim.wasm web/dist/wasm_exec.js; do
  [ -f "$f" ] || { echo "assemble: $f is missing; run scripts/wasm.sh first" >&2; exit 1; }
done
rm -rf "$OUT"
mkdir -p "$OUT/app" "$OUT/dist"
cp web/index.html web/lab.html web/sim.js "$OUT/"
cp web/app/*.js web/app/*.css web/app/*.svg "$OUT/app/"
cp web/dist/sim.wasm web/dist/wasm_exec.js "$OUT/dist/"
# The facts the page shows, read from reports/*.json now, not copied by hand.
node web/tools/facts.mjs --out "$OUT/facts.json"
# The loader's progress bar needs the size of the build: under gzip the response's
# Content-Length is the compressed size.
bytes=$(wc -c < web/dist/sim.wasm | tr -d ' ')
printf '{"wasm_bytes": %s}\n' "$bytes" > "$OUT/dist/manifest.json"
touch "$OUT/.nojekyll"
echo "assemble: $OUT ($(find "$OUT" -type f | wc -l | tr -d ' ') files, sim.wasm $bytes bytes)"
