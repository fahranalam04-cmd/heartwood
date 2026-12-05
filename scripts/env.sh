# Source this from the other scripts. It settles the one variable everything large
# hangs off: HEARTWOOD_DATA (downloaded Kafka, client environments, run scratch).
# Default is <repo>/.data, which is git-ignored. Put it on a roomy disk if you like:
#   export HEARTWOOD_DATA=/path/on/a/roomy/disk/heartwood-data
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export HEARTWOOD_DATA="${HEARTWOOD_DATA:-$REPO_ROOT/.data}"
mkdir -p "$HEARTWOOD_DATA"
KAFKA_VERSION=4.4.0
KAFKA_DIST="kafka_2.13-$KAFKA_VERSION"
export KAFKA_HOME="$HEARTWOOD_DATA/$KAFKA_DIST"

# A description of the machine for the meta block of every report: CPU model and
# logical CPU count, nothing that identifies a person or host.
if [ -z "${HEARTWOOD_MACHINE:-}" ]; then
  cpu="$(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2 | sed 's/^ *//' || true)"
  mem="$(awk '/MemTotal/ {printf "%.0f GB RAM", $2/1048576}' /proc/meminfo 2>/dev/null || true)"
  export HEARTWOOD_MACHINE="${cpu:-unknown CPU}, $(nproc 2>/dev/null || echo '?') logical CPUs, ${mem:-unknown RAM}, $(uname -s | cut -d- -f1)"
fi
