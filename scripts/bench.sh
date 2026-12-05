#!/usr/bin/env bash
# Gate G4: the head-to-head against Apache Kafka on this machine. One node each,
# driven by Kafka's own kafka-producer-perf-test, kafka-consumer-perf-test and
# kafka-e2e-latency with identical arguments; contenders interleaved run by run;
# CPU load sampled before every session. Writes reports/bench.json.
#
#   scripts/bench.sh                         5 runs, 1,000,000 records per test
#   scripts/bench.sh -bench-runs 3 ...       extra arguments go to hw-matrix -bench
#
# Timing-sensitive: nothing else heavy should run. Where with-bench-lock.sh exists
# (the development laptop, which several jobs share) the benchmark is taken in
# slices, each under the lock for at most HEARTWOOD_BENCH_SLICE_MINUTES (25), with
# HEARTWOOD_BENCH_REST_MINUTES (10) between slices, and all waiting for a quiet
# machine happens outside the lock. (The first version waited while holding the lock
# and kept another job out for two hours; the committed reports/bench.json was made
# by that version, in one piece.) The load rule is the same as the harness's own:
# start at or below 15% CPU load; after ten minutes of waiting accept up to 30%
# (for the slice that follows); give up after forty. Every session's load is in the
# report.
# HEARTWOOD_KAFKA_TGZ names the Kafka archive if scripts/fetch-kafka.sh did not
# leave it next to the unpacked distribution (it is only used for its size).
set -uo pipefail
. "$(dirname "$0")/env.sh"
EXE=""; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) EXE=".exe";; esac
RUN="$HEARTWOOD_DATA/bin/hw-matrix$EXE"
cd "$REPO_ROOT/matrix"
go build -o "$RUN" ./runner || exit 2
LOCK="$(command -v with-bench-lock.sh || true)"
RECORDS="-bench-records 1000000"
case " $* " in *" -bench-records "*) RECORDS="";; esac
if [ -z "$LOCK" ]; then
  exec "$RUN" -bench $RECORDS "$@"
fi
SLICE="${HEARTWOOD_BENCH_SLICE_MINUTES:-25}"
REST="${HEARTWOOD_BENCH_REST_MINUTES:-10}"
QUIET="${HEARTWOOD_BENCH_QUIET_LOAD:-15}"
resume=""
waited=0
while :; do
  accept="$QUIET"
  [ "$waited" -ge 600 ] && accept=$((QUIET * 2))
  load="$("$RUN" -cpu-load 30)"
  if [ "$load" -gt "$accept" ]; then
    if [ "$waited" -ge 2400 ]; then
      echo "bench: CPU load has been too high for 40 minutes (now $load%); stopping. Run it again when the machine is quieter."
      exit 3
    fi
    echo "bench: CPU load $load% is above $accept%; waiting outside the lock"
    sleep 60
    waited=$((waited + 90))
    continue
  fi
  before="$(date +%s)"
  $LOCK "$RUN" -bench $RECORDS -bench-quiet-load "$QUIET" -bench-accept-load "$accept" -bench-budget-minutes "$SLICE" $resume "$@"
  code=$?
  [ "$code" -ne 4 ] && exit "$code"
  resume="-bench-resume"
  # A slice that measured something earns a rest for whoever else wants the lock;
  # one that found the machine busy goes back to waiting.
  if [ $(( $(date +%s) - before )) -ge 120 ]; then
    echo "bench: slice done; leaving the lock free for $REST minutes"
    sleep $((REST * 60))
    waited=0
  else
    sleep 60
    waited=$((waited + 120))
  fi
done
