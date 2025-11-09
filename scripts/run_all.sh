#!/bin/bash

# Script to start all components of the Lambda Trading Data Platform
# Usage: ./scripts/run_all.sh

set -e

echo "🚀 Starting Lambda Trading Data Platform"
echo "========================================"

# Colors for output
GREEN='\033[0;32m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Function to run command in background and track PID
run_component() {
    local name=$1
    local command=$2
    
    echo -e "${BLUE}Starting $name...${NC}"
    eval "$command" &
    local pid=$!
    echo "$pid" >> /tmp/lambda-fin-pids.txt
    echo -e "${GREEN}✓ $name started (PID: $pid)${NC}"
    sleep 2
}

# Clean up old PIDs file
rm -f /tmp/lambda-fin-pids.txt

# Start producers
echo ""
echo "📤 Starting Producers..."
run_component "Price Producer (Simulated)" \
    "docker-compose exec -T fastapi python -m ingestion.streaming.producers.price_producer --simulated > logs/price_producer.log 2>&1"

# Start consumers
echo ""
echo "📥 Starting Consumers..."
run_component "Price Consumer" \
    "docker-compose exec -T fastapi python -m processing.speed_layer.consumers.price_consumer > logs/price_consumer.log 2>&1"

run_component "Analytics Consumer" \
    "docker-compose exec -T fastapi python -m processing.speed_layer.consumers.analytics_consumer > logs/analytics_consumer.log 2>&1"

# Collect historical data (run once)
echo ""
echo "📊 Collecting Historical Data..."
docker-compose exec -T fastapi python -m ingestion.batch.collectors.historical_data_collector

# Calculate indicators (run once)
echo ""
echo "📈 Calculating Technical Indicators..."
docker-compose exec -T fastapi python -m processing.batch_layer.jobs.technical_indicators_job

echo ""
echo "========================================"
echo -e "${GREEN}✨ All components started successfully!${NC}"
echo ""
echo "Access points:"
echo "  - API:     http://localhost:8000/docs"
echo "  - Grafana: http://localhost:3000 (admin/admin)"
echo "  - MinIO:   http://localhost:9001 (minioadmin/minioadmin)"
echo ""
echo "Logs are available in ./logs/ directory"
echo ""
echo "To stop all components, run: ./scripts/stop_all.sh"

