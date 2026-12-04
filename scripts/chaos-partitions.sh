#!/usr/bin/env bash
# The Linux variant of the real-process chaos test (gate G3): three Heartwood
# processes on separate loopback addresses, hard kills AND network partitions made
# with iptables, under a franz-go producer (acks=all, idempotent) and consumer
# group. Needs Linux and passwordless sudo, as on a CI runner; it installs its
# rules in a chain of its own (HEARTWOOD_CHAOS) and removes it afterwards.
#
#   HEARTWOOD_CHAOS_KILLS       hard kills (default 10)
#   HEARTWOOD_CHAOS_PARTITIONS  partitions (default 10)
# Extra arguments go to the runner (for example: -report reports/chaos-partitions.json).
set -uo pipefail
. "$(dirname "$0")/env.sh"
if [ "$(uname -s)" != "Linux" ]; then
  echo "scripts/chaos-partitions.sh needs Linux and iptables (this is $(uname -s))" >&2
  exit 2
fi
sudo -n iptables -w 5 -L INPUT -n >/dev/null || { echo "passwordless sudo iptables is not available" >&2; exit 2; }
RUN="$HEARTWOOD_DATA/bin/hw-matrix"
cd "$REPO_ROOT/matrix"
go build -o "$RUN" ./runner || exit 2
status=0
"$RUN" -target heartwood -chaos "${HEARTWOOD_CHAOS_KILLS:-10}" -chaos-partitions "${HEARTWOOD_CHAOS_PARTITIONS:-10}" "$@" || status=1
# Whatever happened, leave no rule behind.
sudo -n iptables -w 5 -D INPUT -j HEARTWOOD_CHAOS 2>/dev/null
sudo -n iptables -w 5 -F HEARTWOOD_CHAOS 2>/dev/null
sudo -n iptables -w 5 -X HEARTWOOD_CHAOS 2>/dev/null
exit $status
