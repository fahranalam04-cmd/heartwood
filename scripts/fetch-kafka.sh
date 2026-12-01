#!/usr/bin/env bash
# Fetch the pinned Apache Kafka distribution (see conformance/PINS.md) into
# $HEARTWOOD_DATA and verify its SHA-512. It is the oracle for the client matrix,
# the source of the java-tools client, and the benchmark baseline.
set -euo pipefail
. "$(dirname "$0")/env.sh"
SHA512=f5ceba8a265ab6bb2d68362b1f6859a95e15d60ef92ba83b43fdf065b557dc18e98d6383c15b9977320e25b3a2c8b6f11decb17b0fa6c0f163423793a0eb95cb
if [ -f "$KAFKA_HOME/libs/kafka_2.13-$KAFKA_VERSION.jar" ]; then
  echo "Kafka $KAFKA_VERSION already present at $KAFKA_HOME"
  exit 0
fi
TGZ="$HEARTWOOD_DATA/$KAFKA_DIST.tgz"
if [ ! -f "$TGZ" ]; then
  # downloads.apache.org carries current releases; archive.apache.org keeps old ones.
  curl -fL --retry 3 -o "$TGZ" "https://downloads.apache.org/kafka/$KAFKA_VERSION/$KAFKA_DIST.tgz" ||
    curl -fL --retry 3 -o "$TGZ" "https://archive.apache.org/dist/kafka/$KAFKA_VERSION/$KAFKA_DIST.tgz"
fi
echo "$SHA512  $TGZ" | sha512sum --check --quiet
tar -xzf "$TGZ" -C "$HEARTWOOD_DATA"
rm -f "$TGZ"
echo "Kafka $KAFKA_VERSION installed at $KAFKA_HOME"
