#!/usr/bin/env bash
# CI: the three-node compose cluster (deploy/compose.yaml) with the franz-go smoke
# client running inside its network: create a replicated topic, produce with
# acks=all, consume everything in a group, check each record arrived once and the
# group's commits add up. Then the consoles and metrics published on the host.
# Needs Docker with Compose; used by the `compose` job.
#
#   scripts/ci-compose-smoke.sh [-report file]
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"
REPORT=""
if [ "${1:-}" = "-report" ]; then REPORT="$2"; fi
DC=(docker compose -f deploy/compose.yaml -p heartwood-ci)
OUT="$HEARTWOOD_DATA/compose"
mkdir -p "$OUT"
echo null > "$OUT/smoke.json"
groups=null; leaders=null; reached="start"
on_exit() {
  status=$?
  if [ "$status" != 0 ]; then
    echo "--- failed (exit $status) at: $reached; containers and broker logs"
    "${DC[@]}" ps -a || true
    "${DC[@]}" logs --no-color --tail 300 || true
  fi
  if [ -n "$REPORT" ]; then
    passed=false; [ "$status" = 0 ] && passed=true
    [ -s "$OUT/smoke.json" ] || echo null > "$OUT/smoke.json"
    python3 scripts/report.py "$REPORT" "scripts/ci-compose-smoke.sh" \
      passed:="$passed" last_step:="\"$reached\"" smoke="$OUT/smoke.json" raft_groups:="$groups" raft_leaders:="$leaders" \
      "meta.docker=$(docker version --format '{{.Server.Version}}' 2>/dev/null)" \
      "meta.compose=$("${DC[@]}" version --short 2>/dev/null)" || true
  fi
  "${DC[@]}" --profile test down -v --remove-orphans || true
}
trap on_exit EXIT

echo "--- versions"
docker version
"${DC[@]}" version

echo "--- build and start three brokers"
reached="build and start"
"${DC[@]}" --profile test build
"${DC[@]}" up -d --wait --wait-timeout 180
"${DC[@]}" ps

echo "--- smoke client inside the network"
reached="smoke client"
status=0
"${DC[@]}" --profile test run --rm --no-deps smoke smoke \
  -bootstrap heartwood-1:9092,heartwood-2:9092,heartwood-3:9092 -records 1000 | tee "$OUT/smoke.out" || status=$?
grep '^REPORT ' "$OUT/smoke.out" | tail -1 | cut -c8- > "$OUT/smoke.json" || true
[ "$status" = 0 ] || { echo "smoke client failed"; exit "$status"; }

echo "--- what the brokers publish on the host"
reached="metrics and console"
for port in 9644 9645 9646; do
  curl -fsS "http://127.0.0.1:$port/readyz"; echo
  curl -fsS "http://127.0.0.1:$port/metrics" > "$OUT/metrics-$port.txt"
  grep -E '^heartwood_(ready|cluster_nodes|node_id) ' "$OUT/metrics-$port.txt"
done
# Exactly one leader for each partition of every Raft group, by the metrics of all three.
leaders=$(cat "$OUT"/metrics-*.txt | grep '^heartwood_raft_is_leader{' | awk '$2 == 1' | wc -l)
groups=$(grep -c '^heartwood_raft_is_leader{' "$OUT/metrics-9644.txt")
echo "raft groups: $groups, leaders across the three nodes: $leaders"
[ "$leaders" = "$groups" ]
curl -fsS http://127.0.0.1:9644/api/overview > "$OUT/overview.json"
python3 - "$OUT/overview.json" <<'EOF'
import json, sys
o = json.load(open(sys.argv[1]))
print("console of node", o["node_id"], "ready:", o["ready"], "brokers:", [b["id"] for b in o["brokers"]])
for t in o["topics"] or []:
    print(" topic", t["name"], "high watermarks", [p["high_watermark"] for p in t["partitions"]],
          "leaders", [p["leader"] for p in t["partitions"]])
for g in o["groups"] or []:
    print(" group", g["id"], g["state"], "lag", g["total_lag"])
assert o["ready"] and len(o["brokers"]) == 3, "console: not ready or not three brokers"
assert any(sum(p["high_watermark"] for p in t["partitions"] or []) >= 1000 for t in o["topics"] or []), \
    "console: no topic holds the smoke client's 1000 records"
EOF
reached="every check"
echo "compose: passed"
