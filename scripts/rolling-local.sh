#!/usr/bin/env bash
# Rehearse on one machine what the Kubernetes job of gate G5 does in CI: three
# Heartwood processes, the hw-smoke tool producing with acks=all and consuming in a
# group, and every broker restarted in turn while it runs; then the same tool's
# smoke mode, which the compose job runs. hw-smoke decides the verdict in both.
#
#   scripts/rolling-local.sh [-report file]
#
# Ports: clients 19092-19094, peers 19192-19194, admin 19644-19646 (away from
# Kafka's defaults). A broker is stopped with a plain kill: SIGTERM on Linux; on
# Windows that ends the process without a clean shutdown, a harsher test than a
# Kubernetes rolling restart, which sends SIGTERM and waits.
set -euo pipefail
. "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"
REPORT=""
if [ "${1:-}" = "-report" ]; then REPORT="$2"; fi
EXE=""; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) EXE=".exe";; esac
RUN="$HEARTWOOD_DATA/runs/rolling-local"
rm -rf "$RUN"; mkdir -p "$RUN/bin"
go build -o "$RUN/bin/heartwood$EXE" ./cmd/heartwood
(cd matrix && go build -o "$RUN/bin/hw-smoke$EXE" ./smoke)

C="1=127.0.0.1:19092/127.0.0.1:19192,2=127.0.0.1:19093/127.0.0.1:19193,3=127.0.0.1:19094/127.0.0.1:19194"
declare -A PID
start() {
  local i=$1
  "$RUN/bin/heartwood$EXE" start --node-id "$i" --listen "127.0.0.1:1909$((i+1))" --cluster "$C" \
    --admin "127.0.0.1:1964$((i+3))" --data "$RUN/data-$i" --offsets-partitions 4 >>"$RUN/broker-$i.log" 2>&1 &
  PID[$i]=$!
}
stop_all() { for i in 1 2 3; do [ -n "${PID[$i]:-}" ] && kill "${PID[$i]}" 2>/dev/null || true; done; wait 2>/dev/null || true; }
trap stop_all EXIT
for i in 1 2 3; do start "$i"; done

ADMIN="http://127.0.0.1:19644,http://127.0.0.1:19645,http://127.0.0.1:19646"
BOOT="127.0.0.1:19092,127.0.0.1:19093,127.0.0.1:19094"
"$RUN/bin/hw-smoke$EXE" rolling -bootstrap "$BOOT" -admin "$ADMIN" -rate 100 -settle 10s -report "$RUN/rolling.json" \
  >"$RUN/rolling.out" 2>"$RUN/rolling.err" &
SMOKE=$!
sleep 15
for i in 1 2 3; do
  echo "restarting broker $i"
  kill "${PID[$i]}"; wait "${PID[$i]}" 2>/dev/null || true
  sleep 2
  start "$i"
  # Wait for it to be ready again before the next, as a StatefulSet rollout does.
  for _ in $(seq 1 120); do
    "$RUN/bin/heartwood$EXE" probe "http://127.0.0.1:1964$((i+3))/readyz" 2>/dev/null && break
    sleep 1
  done
done
status=0
wait "$SMOKE" || status=$?
cat "$RUN/rolling.out"
tail -5 "$RUN/rolling.err"
echo "rolling: exit $status"
"$RUN/bin/hw-smoke$EXE" smoke -bootstrap "$BOOT" -report "$RUN/smoke.json" || status=1
if [ -n "$REPORT" ]; then
  passed=false; [ "$status" = 0 ] && passed=true
  PY="$(command -v python3 || command -v python)"
  "$PY" scripts/report.py "$REPORT" "scripts/rolling-local.sh -report reports/rolling-local.json" \
    rolling="$RUN/rolling.json" smoke="$RUN/smoke.json" passed:="$passed" \
    "meta.setup=three heartwood processes on one machine; each in turn killed (on Windows: terminated without a clean shutdown), restarted and waited for until ready"
fi
exit "$status"
