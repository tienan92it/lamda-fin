#!/bin/bash

# Migration script to rename stocks table to tickers
# Run this on existing databases

set -e

echo "🔄 Migrating database schema: stocks → tickers"
echo "=============================================="

# Run migration SQL
docker-compose exec timescaledb psql -U postgres -d trading -f /docker-entrypoint-initdb.d/../migrations/001_rename_stocks_to_tickers.sql

echo ""
echo "✅ Migration completed successfully!"
echo ""
echo "Verifying migration..."
docker-compose exec timescaledb psql -U postgres -d trading -c "
SELECT 
    COUNT(*) as ticker_count,
    COUNT(DISTINCT asset_type) as asset_types,
    STRING_AGG(DISTINCT asset_type, ', ') as types
FROM tickers;
"

echo ""
echo "Schema update complete!"

