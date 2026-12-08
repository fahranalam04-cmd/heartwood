#!/usr/bin/env bash
# CI: a rolling restart of the three-pod StatefulSet (deploy/k8s/heartwood.yaml) on
# kind, under a producer with acks=all. The client (deploy/k8s/rolling-test-job.yaml,
# hw-smoke rolling) runs inside the cluster; it produces and consumes in a group
# while `kubectl rollout restart` replaces the pods one at a time, each waiting for
# the previous one to be ready (/readyz), and it decides the verdict: with an
# independent read at the end, every acknowledged record is in the log exactly once.
# Needs Docker, kind and kubectl; used by the `kubernetes` job.
#
#   scripts/ci-k8s-rolling.sh [-report file]
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"
REPORT=""
if [ "${1:-}" = "-report" ]; then REPORT="$2"; fi
CLUSTER=hw-ci
OUT="$HEARTWOOD_DATA/k8s"
mkdir -p "$OUT"
echo null > "$OUT/rolling.json"
result=""; reached="start"
on_exit() {
  status=$?
  if [ "$status" != 0 ]; then
    echo "--- failed (exit $status) at: $reached; pods, events and logs"
    kubectl get all,pvc -o wide || true
    kubectl describe statefulset heartwood || true
    kubectl describe pods || true
    kubectl get events --sort-by=.lastTimestamp || true
    for p in heartwood-0 heartwood-1 heartwood-2; do
      echo "--- logs of $p"; kubectl logs "$p" --tail 300 || true
      echo "--- previous logs of $p"; kubectl logs "$p" --previous --tail 100 2>/dev/null || true
    done
    echo "--- logs of the test job"; kubectl logs job/hw-rolling --tail 300 || true
  fi
  if [ -n "$REPORT" ]; then
    passed=false; [ "$status" = 0 ] && [ "$result" = succeeded ] && passed=true
    [ -s "$OUT/rolling.json" ] || echo null > "$OUT/rolling.json"
    python3 scripts/report.py "$REPORT" "scripts/ci-k8s-rolling.sh" \
      passed:="$passed" last_step:="\"$reached\"" job:="\"${result:-did not finish}\"" rolling="$OUT/rolling.json" \
      "meta.kind=$(kind version 2>/dev/null)" \
      "meta.kubernetes=$(kubectl version -o json 2>/dev/null | python3 -c 'import json,sys; print(json.load(sys.stdin)["serverVersion"]["gitVersion"])' 2>/dev/null)" || true
  fi
  kind delete cluster --name "$CLUSTER" || true
}
trap on_exit EXIT

echo "--- versions"
kind version
kubectl version --client
docker version --format 'docker {{.Server.Version}}'

echo "--- cluster and images"
reached="cluster and images"
kind create cluster --name "$CLUSTER" --wait 180s
kubectl version
docker build --build-arg VERSION="${GITHUB_SHA:-dev}" -t heartwood:dev .
docker build -t hw-smoke:dev --target smoke .
kind load docker-image heartwood:dev hw-smoke:dev --name "$CLUSTER"

echo "--- three brokers"
reached="three brokers"
kubectl apply -f deploy/k8s/heartwood.yaml
kubectl rollout status statefulset/heartwood --timeout=300s
kubectl get pods -o wide
before=$(kubectl get pods -l app.kubernetes.io/name=heartwood -o jsonpath='{range .items[*]}{.metadata.name}={.metadata.uid} {end}')
echo "pods before: $before"

echo "--- the client, then the rolling restart under it"
reached="rolling restart under the client"
kubectl apply -f deploy/k8s/rolling-test-job.yaml
for _ in $(seq 1 120); do
  kubectl logs job/hw-rolling 2>/dev/null | grep -q 'waiting for every broker to restart' && break
  sleep 2
done
kubectl logs job/hw-rolling | grep -q 'waiting for every broker to restart'
sleep 20 # some traffic before the first restart
kubectl rollout restart statefulset/heartwood
kubectl rollout status statefulset/heartwood --timeout=900s
after=$(kubectl get pods -l app.kubernetes.io/name=heartwood -o jsonpath='{range .items[*]}{.metadata.name}={.metadata.uid} {end}')
echo "pods after: $after"
[ "$before" != "$after" ]

echo "--- the client's verdict"
reached="the client's verdict"
for _ in $(seq 1 450); do
  succeeded=$(kubectl get job hw-rolling -o jsonpath='{.status.succeeded}')
  failed=$(kubectl get job hw-rolling -o jsonpath='{.status.failed}')
  if [ "${succeeded:-0}" -ge 1 ]; then result=succeeded; break; fi
  if [ "${failed:-0}" -ge 1 ]; then result=failed; break; fi
  sleep 2
done
kubectl logs job/hw-rolling > "$OUT/rolling.out" || true
grep -v '^REPORT ' "$OUT/rolling.out" | tail -40 || true
grep '^REPORT ' "$OUT/rolling.out" | tail -1 | cut -c8- > "$OUT/rolling.json" || true
cat "$OUT/rolling.json"; echo
echo "job: ${result:-did not finish}"
[ "$result" = succeeded ]
echo "kubernetes rolling restart: passed"
