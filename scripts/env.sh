# Source this from the other scripts. It settles the one variable everything large
# hangs off: HEARTWOOD_DATA (downloaded Kafka, client environments, run scratch).
# Default is <repo>/.data, which is git-ignored. Put it on a roomy disk if you like:
#   export HEARTWOOD_DATA=/d/tools/heartwood-data
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export HEARTWOOD_DATA="${HEARTWOOD_DATA:-$REPO_ROOT/.data}"
mkdir -p "$HEARTWOOD_DATA"
KAFKA_VERSION=4.4.0
KAFKA_DIST="kafka_2.13-$KAFKA_VERSION"
export KAFKA_HOME="$HEARTWOOD_DATA/$KAFKA_DIST"
