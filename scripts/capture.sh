#!/usr/bin/env bash
# Record real client traffic against real Apache Kafka into protocol/captures/.
# These frames are the fixtures of the codec's decode tests (gate G2) and the
# evidence for the version ranges the broker advertises.
#
# The small workload keeps the committed frames small. On Windows the topic-delete
# operation shuts Kafka down (see matrix/matrix.json), so each client's delete is
# captured in its own short-lived Kafka run; elsewhere one run does everything.
set -uo pipefail
. "$(dirname "$0")/env.sh"
EXE=""; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) EXE=".exe";; esac
RUN="$HEARTWOOD_DATA/bin/hw-matrix$EXE"
OUT="${CAPTURE_OUT:-$REPO_ROOT/protocol/captures}"
cd "$REPO_ROOT/matrix"
mkdir -p "$OUT"
rm -f "$OUT"/*.jsonl
"$RUN" -target kafka -small -milestone 2 -capture "$OUT" -report none || echo "capture run reported failures" >&2
if [ -n "$EXE" ]; then
  for c in java-tools franz-go sarama confluent-kafka-python kafka-python kafkajs; do
    "$RUN" -target kafka -small -capture "$OUT" -report none -clients "$c" -ops topic-delete -unsafe-kafka-ops || true
  done
else
  "$RUN" -target kafka -small -capture "$OUT" -report none -ops topic-delete || true
fi
ls -la "$OUT"
