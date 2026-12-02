#!/usr/bin/env bash
# What needs three brokers: the failover cells of the G1 matrix, and the
# real-process chaos test of gate G3. Extra arguments go to every step (for
# example: -report reports/matrix-ci.json, -clients franz-go).
#
#   Heartwood: three processes on this machine, always.
#   Kafka:     three small JVMs. On Linux (CI) always. Elsewhere only when
#              HEARTWOOD_KAFKA_CLUSTER=1, because three JVMs are a lot for a shared
#              laptop: run it alone, under with-bench-lock.sh, with memory to spare.
#   Chaos:     HEARTWOOD_CHAOS_KILLS hard kills (default 20); 0 skips it.
set -uo pipefail
. "$(dirname "$0")/env.sh"
EXE=""; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) EXE=".exe";; esac
RUN="$HEARTWOOD_DATA/bin/hw-matrix$EXE"
cd "$REPO_ROOT/matrix"
go build -o "$RUN" ./runner || exit 2
go build -o "$HEARTWOOD_DATA/bin/franz-driver$EXE" ./clients/franz || exit 2
go build -o "$HEARTWOOD_DATA/bin/sarama-driver$EXE" ./clients/sarama || exit 2
status=0
if [ "$(uname -s)" = "Linux" ] || [ "${HEARTWOOD_KAFKA_CLUSTER:-0}" = "1" ]; then
  "$RUN" -target kafka -cluster "$@" || status=1
fi
"$RUN" -target heartwood -cluster "$@" || status=1
if [ "${HEARTWOOD_CHAOS_KILLS:-20}" != "0" ]; then
  "$RUN" -target heartwood -chaos "${HEARTWOOD_CHAOS_KILLS:-20}" "$@" || status=1
fi
"$RUN" -summary "$@" || status=1
exit $status
