#!/usr/bin/env bash
# CI: build both images, then run the broker image alone and check it from the host:
# it reports its version, becomes healthy by its own HEALTHCHECK, answers /readyz and
# /metrics, and runs as the unprivileged user. Needs Docker; used by the `image` job.
#
#   scripts/ci-image.sh [-report file]
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"
REPORT=""
if [ "${1:-}" = "-report" ]; then REPORT="$2"; fi
NAME=hw-ci-single
on_exit() {
  status=$?
  if [ "$status" != 0 ]; then
    echo "--- failed (exit $status): container state and logs"
    docker ps -a || true
    docker inspect "$NAME" --format '{{json .State}}' 2>/dev/null || true
    docker logs "$NAME" 2>&1 | tail -200 || true
  fi
  docker rm -f "$NAME" >/dev/null 2>&1 || true
}
trap on_exit EXIT

echo "--- versions"
docker version
docker buildx version || true

echo "--- build"
VERSION="${GITHUB_SHA:-dev}"
docker build --build-arg VERSION="$VERSION" -t heartwood:dev .
docker build -t hw-smoke:dev --target smoke .
size=$(docker image inspect heartwood:dev --format '{{.Size}}')
smoke_size=$(docker image inspect hw-smoke:dev --format '{{.Size}}')
user=$(docker image inspect heartwood:dev --format '{{.Config.User}}')
echo "heartwood:dev is $size bytes, user $user; hw-smoke:dev is $smoke_size bytes"
docker history heartwood:dev
[ "$user" = "65532:65532" ] || { echo "image does not run as 65532:65532"; exit 1; }
reported=$(docker run --rm heartwood:dev version)
echo "$reported"
[ "$reported" = "heartwood $VERSION" ] || { echo "version is not $VERSION"; exit 1; }

echo "--- one node from the image"
docker run -d --name "$NAME" -p 127.0.0.1:19092:9092 -p 127.0.0.1:19644:9644 heartwood:dev
health=""
for _ in $(seq 1 60); do
  health=$(docker inspect "$NAME" --format '{{.State.Health.Status}}')
  [ "$health" = healthy ] && break
  sleep 2
done
echo "health: $health"
[ "$health" = healthy ]
curl -fsS http://127.0.0.1:19644/readyz; echo
curl -fsS http://127.0.0.1:19644/healthz; echo
curl -fsS http://127.0.0.1:19644/metrics > "$HEARTWOOD_DATA/image-metrics.txt"
grep -E '^heartwood_(ready|build_info)' "$HEARTWOOD_DATA/image-metrics.txt"
grep -qx 'heartwood_ready 1' "$HEARTWOOD_DATA/image-metrics.txt"
curl -fsS http://127.0.0.1:19644/ | grep -q '<title>'
docker logs "$NAME" 2>&1 | head -5

if [ -n "$REPORT" ]; then
  PY="$(command -v python3 || command -v python)"
  "$PY" scripts/report.py "$REPORT" "scripts/ci-image.sh" \
    image_bytes:="$size" hw_smoke_image_bytes:="$smoke_size" image_user:="\"$user\"" \
    passed:=true checks:='["version","healthcheck healthy","/readyz","/healthz","/metrics heartwood_ready 1","console page","user 65532"]' \
    "meta.docker=$(docker version --format '{{.Server.Version}}')"
fi
echo "image: passed"
