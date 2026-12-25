#!/usr/bin/env bash
# ------------------------------------------------------------
# Download Kafka 3.7.0, format KRaft storage and start the broker.
# Needs Java 17 or 21. Leave this terminal open: the broker runs
# in the foreground (Ctrl+C stops it).
# Usage:  ./scripts/setup_kafka.sh
# ------------------------------------------------------------
set -euo pipefail

KAFKA_VERSION="3.7.0"
SCALA_VERSION="2.12"
KAFKA_DIR="kafka_${SCALA_VERSION}-${KAFKA_VERSION}"
ARCHIVE="${KAFKA_DIR}.tgz"
URL="https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/${ARCHIVE}"
DOWNLOAD_DIR="kafka_download"

# Always work from the repository root, wherever the script is called from
cd "$(dirname "${BASH_SOURCE[0]}")/.."

for tool in java wget tar; do
    if ! command -v "$tool" > /dev/null; then
        echo "Error: '$tool' is not installed. On Ubuntu or WSL:" >&2
        echo "  sudo apt install openjdk-17-jre-headless wget tar" >&2
        exit 1
    fi
done

if [ ! -d "$KAFKA_DIR" ]; then
    echo "Downloading Kafka ${KAFKA_VERSION} (over 100 MB, this can take a few minutes)..."
    # Work in a temporary folder and move it into place only when complete,
    # so an interrupted download never looks like a finished one
    rm -rf "$DOWNLOAD_DIR"
    mkdir "$DOWNLOAD_DIR"
    if ! wget -nv -O "$DOWNLOAD_DIR/$ARCHIVE" "$URL"; then
        echo "Error: could not download $URL" >&2
        exit 1
    fi
    tar -xzf "$DOWNLOAD_DIR/$ARCHIVE" -C "$DOWNLOAD_DIR"
    mv "$DOWNLOAD_DIR/$KAFKA_DIR" "$KAFKA_DIR"
    rm -rf "$DOWNLOAD_DIR"
fi

cd "$KAFKA_DIR"

# KRaft mode: no ZooKeeper. The cluster ID identifies this cluster.
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"

# --ignore-formatted makes the script safe to run twice: storage that is
# already formatted keeps its data and its original cluster ID
bin/kafka-storage.sh format -t "$KAFKA_CLUSTER_ID" \
    -c config/kraft/server.properties --ignore-formatted

echo "Starting Kafka broker on localhost:9092 ..."
exec bin/kafka-server-start.sh config/kraft/server.properties
