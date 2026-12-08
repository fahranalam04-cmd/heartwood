#!/usr/bin/env bash
# CI: a rolling restart of the three-pod StatefulSet (deploy/k8s/heartwood.yaml) on
# kind, under a producer with acks=all. The client (deploy/k8s/rolling-test-job.yaml,
# hw-smoke rolling) runs inside the cluster; it produces and consumes in a group
# while `kubectl rollout restart` replaces the pods one at a time, each waiting for
# the previous one to be ready (/readyz), and it decides the verdict: with an
# independent read at the end, every acknowledged record is in the log exactly once,
# and acknowledgements never stopped for longer than the Job's -max-gap
# (docs/DESIGN.md 10.2 says where that bound comes from).
# Needs Docker, kind and kubectl; used by the `kubernetes` job, and with -reps by
# the k8s-stall workflow.
#
#   scripts/ci-k8s-rolling.sh [-report file] [-reps N] [-evidence dir]
#
# With -reps N the images are built and the kind cluster created once, then the
# test runs N times, each on a fresh StatefulSet with fresh volumes. Every
# repetition keeps its evidence, passed or not, under the evidence directory
# (default $HEARTWOOD_DATA/k8s/evidence): every pod's log including the replaced
# ones (streamed while they run, since a replaced pod's log goes with it), the
# client's log with its once-a-second TIMELINE (each broker's /readyz reason and
# what the cluster DNS answers for its name), pods and EndpointSlices over time,
# the rollout's own progress lines, events, and the peer-port sockets of every
# broker once a second (scripts/k8s-socket-sampler.sh).
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"
REPORT=""; REPS=1; EVIDENCE=""
while [ $# -gt 0 ]; do
  case "$1" in
    -report) REPORT="$2"; shift 2;;
    -reps) REPS="$2"; shift 2;;
    -evidence) EVIDENCE="$2"; shift 2;;
    *) echo "unknown argument: $1" >&2; exit 2;;
  esac
done
CLUSTER=hw-ci
NODE="$CLUSTER-control-plane"
OUT="$HEARTWOOD_DATA/k8s"
EVIDENCE="${EVIDENCE:-$OUT/evidence}"
mkdir -p "$OUT" "$EVIDENCE"
echo null > "$OUT/rolling.json"
echo "[]" > "$OUT/repetitions.json"
result=""; reached="start"; rep=0
CAP_PIDS=""

stamp() { while IFS= read -r line; do printf '%s %s\n' "$(date -u +%H:%M:%S.%3N)" "$line"; done; }

# Background captures for one repetition; stop_captures ends them.
start_captures() {
  local dir="$1"
  rm -f "$dir/.stop"
  for p in heartwood-0 heartwood-1 heartwood-2; do
    (
      while [ ! -e "$dir/.stop" ]; do
        cid=$(kubectl get pod "$p" -o jsonpath='{.status.containerStatuses[0].containerID}' 2>/dev/null || true)
        cid=${cid##*/}; cid=${cid:0:12}
        if [ -n "$cid" ]; then
          kubectl logs -f --timestamps "$p" > "$dir/.tmp-$p" 2>/dev/null || true
          f="$dir/pod-$p-$cid.log"
          if [ -s "$dir/.tmp-$p" ] && { [ ! -e "$f" ] || [ "$(wc -c < "$dir/.tmp-$p")" -ge "$(wc -c < "$f")" ]; }; then
            mv "$dir/.tmp-$p" "$f"
          fi
        fi
        sleep 0.5
      done
    ) &
    CAP_PIDS="$CAP_PIDS $!"
  done
  (kubectl get pods -o wide -w --output-watch-events 2>&1 | stamp > "$dir/pods-watch.txt") &
  CAP_PIDS="$CAP_PIDS $!"
  (
    while [ ! -e "$dir/.stop" ]; do
      echo "$(date -u +%H:%M:%S.%3N) $(kubectl get endpointslices -l kubernetes.io/service-name=heartwood \
        -o jsonpath='{range .items[*].endpoints[*]}{.targetRef.name}={.addresses[0]} ready={.conditions.ready} serving={.conditions.serving} terminating={.conditions.terminating}; {end}' 2>&1)"
      sleep 2
    done > "$dir/endpointslices.txt"
  ) &
  CAP_PIDS="$CAP_PIDS $!"
  docker exec "$NODE" rm -f /tmp/hw-sock-stop
  (docker exec "$NODE" sh /hw-sock.sh > "$dir/sockets.txt" 2>&1 || true) &
  CAP_PIDS="$CAP_PIDS $!"
}

stop_captures() {
  local dir="$1"
  touch "$dir/.stop"
  docker exec "$NODE" touch /tmp/hw-sock-stop 2>/dev/null || true
  for p in $CAP_PIDS; do pkill -P "$p" 2>/dev/null || true; done
  sleep 2
  for p in $CAP_PIDS; do kill "$p" 2>/dev/null || true; done
  for p in $CAP_PIDS; do wait "$p" 2>/dev/null || true; done
  CAP_PIDS=""
  rm -f "$dir"/.tmp-* "$dir/.stop"
}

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
    echo "--- logs of the test job"; kubectl logs job/hw-rolling --tail 300 | grep -v '^TIMELINE ' || true
  fi
  if [ -n "$CAP_PIDS" ]; then stop_captures "$EVIDENCE/rep-$rep" || true; fi
  if [ -n "$REPORT" ]; then
    passed=false; [ "$status" = 0 ] && [ "$result" = succeeded ] && passed=true
    [ -s "$OUT/rolling.json" ] || echo null > "$OUT/rolling.json"
    extra=()
    if [ "$REPS" -gt 1 ]; then extra=(reps:="$REPS" repetitions="$OUT/repetitions.json"); fi
    python3 scripts/report.py "$REPORT" "scripts/ci-k8s-rolling.sh -reps $REPS" \
      passed:="$passed" last_step:="\"$reached\"" job:="\"${result:-did not finish}\"" rolling="$OUT/rolling.json" \
      "${extra[@]}" \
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
docker cp scripts/k8s-socket-sampler.sh "$NODE:/hw-sock.sh"
kubectl -n kube-system get configmap coredns -o jsonpath='{.data.Corefile}' > "$EVIDENCE/coredns-Corefile.txt" || true

all_passed=true
for rep in $(seq 1 "$REPS"); do
  dir="$EVIDENCE/rep-$rep"; mkdir -p "$dir"
  echo "=== repetition $rep of $REPS"
  if [ "$rep" -gt 1 ]; then
    reached="repetition $rep: a fresh StatefulSet"
    kubectl delete job hw-rolling --ignore-not-found --wait=true
    kubectl delete statefulset heartwood --wait=true
    kubectl wait --for=delete pod -l app.kubernetes.io/name=heartwood --timeout=120s || true
    kubectl delete pvc data-heartwood-0 data-heartwood-1 data-heartwood-2 --ignore-not-found --wait=true
  fi

  echo "--- three brokers"
  reached="repetition $rep: three brokers"
  kubectl apply -f deploy/k8s/heartwood.yaml
  kubectl rollout status statefulset/heartwood --timeout=300s
  kubectl get pods -o wide | tee "$dir/pods-before.txt"
  before=$(kubectl get pods -l app.kubernetes.io/name=heartwood -o jsonpath='{range .items[*]}{.metadata.name}={.metadata.uid} {end}')
  start_captures "$dir"

  echo "--- the client, then the rolling restart under it"
  reached="repetition $rep: rolling restart under the client"
  kubectl apply -f deploy/k8s/rolling-test-job.yaml
  for _ in $(seq 1 120); do
    # grep without -q reads to the end, so kubectl is never cut off by SIGPIPE (pipefail).
    kubectl logs job/hw-rolling 2>/dev/null | grep 'waiting for every broker to restart' >/dev/null && break
    sleep 2
  done
  kubectl logs job/hw-rolling | grep 'waiting for every broker to restart' >/dev/null
  sleep 20 # some traffic before the first restart
  echo "$(date -u +%H:%M:%S.%3N) rollout restart" | tee "$dir/rollout.txt"
  kubectl rollout restart statefulset/heartwood
  kubectl rollout status statefulset/heartwood --timeout=900s 2>&1 | stamp | tee -a "$dir/rollout.txt"
  after=$(kubectl get pods -l app.kubernetes.io/name=heartwood -o jsonpath='{range .items[*]}{.metadata.name}={.metadata.uid} {end}')
  kubectl get pods -o wide | tee "$dir/pods-after.txt"
  [ "$before" != "$after" ]

  echo "--- the client's verdict"
  reached="repetition $rep: the client's verdict"
  result=""
  for _ in $(seq 1 450); do
    succeeded=$(kubectl get job hw-rolling -o jsonpath='{.status.succeeded}')
    failed=$(kubectl get job hw-rolling -o jsonpath='{.status.failed}')
    if [ "${succeeded:-0}" -ge 1 ]; then result=succeeded; break; fi
    if [ "${failed:-0}" -ge 1 ]; then result=failed; break; fi
    sleep 2
  done
  kubectl logs job/hw-rolling > "$dir/client.log" || true
  for p in heartwood-0 heartwood-1 heartwood-2; do
    kubectl logs --timestamps "$p" > "$dir/final-$p.log" 2>/dev/null || true
  done
  kubectl get events --sort-by=.lastTimestamp -o wide > "$dir/events.txt" || true
  stop_captures "$dir"
  grep -v -e '^REPORT ' -e '^TIMELINE ' "$dir/client.log" | tail -40 || true
  grep '^REPORT ' "$dir/client.log" | tail -1 | cut -c8- > "$OUT/rolling.json" || true
  [ -s "$OUT/rolling.json" ] || echo null > "$OUT/rolling.json"
  cp "$OUT/rolling.json" "$dir/rolling.json"
  cat "$OUT/rolling.json"; echo
  echo "repetition $rep, job: ${result:-did not finish}"
  python3 - "$OUT/repetitions.json" "$rep" "${result:-did not finish}" "$OUT/rolling.json" <<'EOF'
import json, sys
path, rep, job, rolling = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
reps = json.load(open(path))
reps.append({"rep": rep, "job": job, "passed": job == "succeeded", "rolling": json.load(open(rolling))})
json.dump(reps, open(path, "w"), indent=1)
EOF
  [ "$result" = succeeded ] || all_passed=false
done
reached="done"
if $all_passed; then result=succeeded; else result=failed; fi
[ "$result" = succeeded ]
echo "kubernetes rolling restart: passed ($REPS of $REPS)"
