#!/bin/bash
# Kafka KRaft initialization script
# Auto-generates CLUSTER_ID on first run and persists it

set -e

KAFKA_DATA_DIR="${KAFKA_LOG_DIRS:-/var/lib/kafka/data}"
CLUSTER_ID_FILE="$KAFKA_DATA_DIR/.cluster_id"

# Ensure data directory exists and is writable
mkdir -p "$KAFKA_DATA_DIR"

# Check if we already have a cluster ID stored
if [ -f "$CLUSTER_ID_FILE" ] && [ -s "$CLUSTER_ID_FILE" ]; then
    export CLUSTER_ID=$(cat "$CLUSTER_ID_FILE")
    echo "==> Using existing cluster ID: $CLUSTER_ID"
else
    # Generate a new cluster ID using Kafka's built-in tool
    export CLUSTER_ID=$(kafka-storage random-uuid)
    echo "$CLUSTER_ID" > "$CLUSTER_ID_FILE"
    echo "==> Generated new cluster ID: $CLUSTER_ID"
fi

# Execute the original Confluent entrypoint
exec /etc/confluent/docker/run
