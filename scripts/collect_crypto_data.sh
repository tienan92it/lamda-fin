#!/bin/bash

# Script to collect crypto data from Binance Vision
# Usage: ./scripts/collect_crypto_data.sh [symbol] [interval] [days]

set -e

SYMBOL=${1:-BTCUSDT}
INTERVAL=${2:-1d}
DAYS=${3:-30}

echo "🪙 Collecting Binance Crypto Data"
echo "================================="
echo "Symbol: $SYMBOL"
echo "Interval: $INTERVAL"
echo "Days: $DAYS"
echo ""

# Run the collector
docker-compose exec fastapi python -m ingestion.batch.collectors.binance_collector "$SYMBOL" "$INTERVAL" "$DAYS"

echo ""
echo "✅ Collection complete!"
echo ""
echo "To verify data:"
echo "  docker-compose exec timescaledb psql -U postgres -d trading -c \"SELECT COUNT(*) FROM daily_candles WHERE ticker = '$SYMBOL';\""
echo ""
echo "To view in API:"
echo "  curl http://localhost:8000/api/v1/prices/$SYMBOL/daily?limit=10"

