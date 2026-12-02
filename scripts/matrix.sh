#!/usr/bin/env bash
# Run the G1 client matrix: every cell against real Apache Kafka, then against
# Heartwood, then the summary over all 108 cells. Needs scripts/fetch-kafka.sh and
# scripts/setup-clients.sh to have run. Extra arguments go to both legs
# (for example: -clients franz-go,sarama).
set -uo pipefail
. "$(dirname "$0")/env.sh"
EXE=""; case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) EXE=".exe";; esac
RUN="$HEARTWOOD_DATA/bin/hw-matrix$EXE"
cd "$REPO_ROOT/matrix"
go build -o "$RUN" ./runner || exit 2
# The Go drivers are part of the harness; a stale one would test yesterday's code.
go build -o "$HEARTWOOD_DATA/bin/franz-driver$EXE" ./clients/franz || exit 2
go build -o "$HEARTWOOD_DATA/bin/sarama-driver$EXE" ./clients/sarama || exit 2
status=0
"$RUN" -target kafka "$@" || status=1
"$RUN" -target heartwood -dump-log "$@" || status=1
"$RUN" -summary "$@" || status=1
exit $status
