#!/usr/bin/env bash
# Build or install every client the matrix drives, at the versions pinned in
# conformance/PINS.md, into $HEARTWOOD_DATA. Safe to re-run.
set -euo pipefail
. "$(dirname "$0")/env.sh"
EXE=""; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) EXE=".exe";; esac

# Keep package caches off a small system disk when the roomy locations exist.
[ -d /d/tools/uv-cache ] && export UV_CACHE_DIR="${UV_CACHE_DIR:-D:/tools/uv-cache}"
[ -d /d/tools/uv-python ] && export UV_PYTHON_INSTALL_DIR="${UV_PYTHON_INSTALL_DIR:-D:/tools/uv-python}"
[ -d /d/tools/npm-cache ] && export npm_config_cache="${npm_config_cache:-D:/tools/npm-cache}"

echo "== Go drivers and runner"
mkdir -p "$HEARTWOOD_DATA/bin"
(cd "$REPO_ROOT/matrix" &&
  go build -o "$HEARTWOOD_DATA/bin/franz-driver$EXE" ./clients/franz &&
  go build -o "$HEARTWOOD_DATA/bin/sarama-driver$EXE" ./clients/sarama &&
  go build -o "$HEARTWOOD_DATA/bin/hw-matrix$EXE" ./runner)

echo "== Python clients"
for c in confluent kafkapython; do
  venv="$HEARTWOOD_DATA/venvs/$c"
  [ -d "$venv" ] || uv venv --quiet "$venv"
  uv pip install --quiet --python "$venv" -r "$REPO_ROOT/matrix/clients/$c/requirements.txt"
done

echo "== KafkaJS"
node_dir="$HEARTWOOD_DATA/node/kafkajs"
mkdir -p "$node_dir"
cp "$REPO_ROOT/matrix/clients/kafkajs/package.json" "$REPO_ROOT/matrix/clients/kafkajs/package-lock.json" "$node_dir/"
(cd "$node_dir" && npm ci --silent --no-audit --no-fund)

echo "clients ready under $HEARTWOOD_DATA"
