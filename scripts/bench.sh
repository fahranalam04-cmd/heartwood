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
# (the development laptop, which several jobs share) the run is wrapped in it.
# HEARTWOOD_KAFKA_TGZ names the Kafka archive if scripts/fetch-kafka.sh did not
# leave it next to the unpacked distribution (it is only used for its size).
set -uo pipefail
. "$(dirname "$0")/env.sh"
EXE=""; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) EXE=".exe";; esac
RUN="$HEARTWOOD_DATA/bin/hw-matrix$EXE"
cd "$REPO_ROOT/matrix"
go build -o "$RUN" ./runner || exit 2
LOCK="$(command -v with-bench-lock.sh || true)"
exec $LOCK "$RUN" -bench -bench-records 1000000 "$@"
