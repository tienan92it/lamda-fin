-- Migration: Add buy/sell volume columns to existing tables
-- This enhances order flow analysis capabilities

-- Add to daily_candles (warehouse)
ALTER TABLE daily_candles 
    ADD COLUMN IF NOT EXISTS buy_volume BIGINT DEFAULT 0,
    ADD COLUMN IF NOT EXISTS sell_volume BIGINT DEFAULT 0,
    ADD COLUMN IF NOT EXISTS volume_delta BIGINT DEFAULT 0,
    ADD COLUMN IF NOT EXISTS trade_count INTEGER DEFAULT 0;

-- Add to realtime_aggregations (speed layer)
ALTER TABLE realtime_aggregations
    ADD COLUMN IF NOT EXISTS buy_volume BIGINT DEFAULT 0,
    ADD COLUMN IF NOT EXISTS sell_volume BIGINT DEFAULT 0,
    ADD COLUMN IF NOT EXISTS volume_delta BIGINT DEFAULT 0;

-- Add to price_ticks for granular tracking
ALTER TABLE price_ticks
    ADD COLUMN IF NOT EXISTS buy_volume BIGINT DEFAULT 0,
    ADD COLUMN IF NOT EXISTS sell_volume BIGINT DEFAULT 0;

-- Create index for volume delta queries
CREATE INDEX IF NOT EXISTS idx_daily_candles_volume_delta 
    ON daily_candles (ticker, date DESC, volume_delta DESC);

SELECT 'Order flow columns added successfully!' as status;

