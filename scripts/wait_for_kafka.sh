#!/bin/bash
# Script to wait for Kafka to be ready before starting producers/consumers
# Usage: ./scripts/wait_for_kafka.sh

set -e

MAX_RETRIES=30
RETRY_INTERVAL=2
BOOTSTRAP_SERVER=${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}

echo "⏳ Waiting for Kafka to be ready at ${BOOTSTRAP_SERVER}..."
echo "   Max retries: ${MAX_RETRIES}, Interval: ${RETRY_INTERVAL}s"

for i in $(seq 1 $MAX_RETRIES); do
    if docker-compose exec -T kafka kafka-broker-api-versions --bootstrap-server localhost:9092 > /dev/null 2>&1; then
        echo "✅ Kafka is ready!"
        exit 0
    fi
    
    echo "   Attempt $i/${MAX_RETRIES}: Kafka not ready yet..."
    sleep $RETRY_INTERVAL
done

echo "❌ ERROR: Kafka did not become ready within $((MAX_RETRIES * RETRY_INTERVAL)) seconds"
echo ""
echo "Troubleshooting steps:"
echo "1. Check Kafka logs: docker-compose logs kafka"
echo "2. Check controller logs: docker-compose logs kafka-controller"
echo "3. Verify services are running: docker-compose ps"
echo "4. Try restarting: docker-compose restart kafka-controller kafka"
exit 1

