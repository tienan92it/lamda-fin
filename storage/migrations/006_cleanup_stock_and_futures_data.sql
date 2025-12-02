-- Migration: Clean up stock market and Binance Futures data
-- Keeps only Binance Spot Crypto data
-- Run: docker-compose exec timescaledb psql -U postgres -d trading -f /app/storage/migrations/006_cleanup_stock_and_futures_data.sql

BEGIN;

-- ============================================
-- 1. SHOW CURRENT DATA BEFORE CLEANUP
-- ============================================

DO $$
BEGIN
    RAISE NOTICE '=== DATA CLEANUP FOR SPOT CRYPTO ONLY ===';
    RAISE NOTICE 'Starting cleanup at %', NOW();
END $$;

-- Show what will be deleted
SELECT 'BEFORE CLEANUP - Tickers by type:' as info;
SELECT asset_type, industry, COUNT(*) as count 
FROM tickers 
GROUP BY asset_type, industry 
ORDER BY asset_type, industry;

SELECT 'BEFORE CLEANUP - Daily candles by type:' as info;
SELECT 
    CASE 
        WHEN ticker LIKE '%USDT' OR ticker LIKE '%USD' THEN 'crypto'
        WHEN ticker LIKE '%-PERP' THEN 'futures'
        ELSE 'stock' 
    END as type,
    COUNT(*) as count
FROM daily_candles
GROUP BY 1;

-- ============================================
-- 2. DELETE STOCK DATA
-- ============================================

-- Delete stock daily candles (cascade will handle FK)
DELETE FROM daily_candles 
WHERE ticker IN (SELECT ticker FROM tickers WHERE asset_type = 'stock');

-- Delete stock technical indicators
DELETE FROM technical_indicators_warehouse 
WHERE ticker IN (SELECT ticker FROM tickers WHERE asset_type = 'stock');

-- Delete stock fundamentals
DELETE FROM fundamentals 
WHERE ticker IN (SELECT ticker FROM tickers WHERE asset_type = 'stock');

-- Delete stock ML features
DELETE FROM ml_features 
WHERE ticker IN (SELECT ticker FROM tickers WHERE asset_type = 'stock');

-- Delete stock backtest results
DELETE FROM backtest_results 
WHERE ticker IN (SELECT ticker FROM tickers WHERE asset_type = 'stock');

-- Delete stock portfolio holdings
DELETE FROM portfolio_holdings 
WHERE ticker IN (SELECT ticker FROM tickers WHERE asset_type = 'stock');

-- Delete stock tickers
DELETE FROM tickers WHERE asset_type = 'stock';

DO $$
BEGIN
    RAISE NOTICE 'Stock data deleted';
END $$;

-- ============================================
-- 3. DELETE BINANCE FUTURES DATA (if any)
-- ============================================

-- Delete futures daily candles
DELETE FROM daily_candles 
WHERE ticker IN (SELECT ticker FROM tickers WHERE industry = 'Crypto Futures');

-- Delete futures technical indicators
DELETE FROM technical_indicators_warehouse 
WHERE ticker IN (SELECT ticker FROM tickers WHERE industry = 'Crypto Futures');

-- Delete futures ML features
DELETE FROM ml_features 
WHERE ticker IN (SELECT ticker FROM tickers WHERE industry = 'Crypto Futures');

-- Delete futures tickers
DELETE FROM tickers WHERE industry = 'Crypto Futures';

DO $$
BEGIN
    RAISE NOTICE 'Futures data deleted';
END $$;

-- ============================================
-- 4. CLEAN UP TIMESERIES DATA (Speed Layer)
-- ============================================

-- Delete all non-spot data from price_ticks
DELETE FROM price_ticks 
WHERE ticker NOT IN (SELECT ticker FROM tickers WHERE industry = 'Crypto Spot');

-- Delete all non-spot data from technical_indicators
DELETE FROM technical_indicators 
WHERE ticker NOT IN (SELECT ticker FROM tickers WHERE industry = 'Crypto Spot');

-- Delete all non-spot data from order_flow
DELETE FROM order_flow 
WHERE ticker NOT IN (SELECT ticker FROM tickers WHERE industry = 'Crypto Spot');

-- Delete all non-spot data from trades
DELETE FROM trades 
WHERE ticker NOT IN (SELECT ticker FROM tickers WHERE industry = 'Crypto Spot');

-- Delete all non-spot data from orderbook_snapshots
DELETE FROM orderbook_snapshots 
WHERE ticker NOT IN (SELECT ticker FROM tickers WHERE industry = 'Crypto Spot');

-- Delete all non-spot data from trade_aggregations
DELETE FROM trade_aggregations 
WHERE ticker NOT IN (SELECT ticker FROM tickers WHERE industry = 'Crypto Spot');

-- Delete all non-spot data from realtime_aggregations
DELETE FROM realtime_aggregations 
WHERE ticker NOT IN (SELECT ticker FROM tickers WHERE industry = 'Crypto Spot');

DO $$
BEGIN
    RAISE NOTICE 'Timeseries data cleaned';
END $$;

-- ============================================
-- 5. DROP FUNDAMENTALS TABLE (not needed for crypto)
-- ============================================

-- Drop fundamentals table (stock-specific)
DROP TABLE IF EXISTS fundamentals CASCADE;

DO $$
BEGIN
    RAISE NOTICE 'Fundamentals table dropped (not needed for crypto)';
END $$;

-- ============================================
-- 6. UPDATE VIEWS FOR CRYPTO
-- ============================================

-- Drop stock-specific views
DROP VIEW IF EXISTS latest_indicators_with_prices CASCADE;
DROP VIEW IF EXISTS stock_performance_summary CASCADE;

-- Create crypto-focused views
CREATE OR REPLACE VIEW latest_crypto_indicators AS
SELECT 
    dc.date,
    dc.ticker,
    dc.close as current_price,
    dc.volume,
    dc.buy_volume,
    dc.sell_volume,
    dc.volume_delta,
    dc.trade_count,
    ti.sma_20,
    ti.sma_50,
    ti.rsi_14,
    ti.macd,
    ti.macd_signal,
    ti.bollinger_upper,
    ti.bollinger_lower,
    t.name,
    t.sector,
    t.industry
FROM daily_candles dc
LEFT JOIN technical_indicators_warehouse ti ON dc.date = ti.date AND dc.ticker = ti.ticker
JOIN tickers t ON dc.ticker = t.ticker
WHERE dc.date = (SELECT MAX(date) FROM daily_candles WHERE ticker = dc.ticker)
  AND t.industry = 'Crypto Spot';

CREATE OR REPLACE VIEW crypto_performance_summary AS
SELECT 
    ticker,
    MAX(date) as latest_date,
    (SELECT close FROM daily_candles WHERE ticker = dc.ticker ORDER BY date DESC LIMIT 1) as current_price,
    (SELECT close FROM daily_candles WHERE ticker = dc.ticker ORDER BY date DESC LIMIT 1 OFFSET 1) as prev_close,
    ROUND(((SELECT close FROM daily_candles WHERE ticker = dc.ticker ORDER BY date DESC LIMIT 1) / 
           NULLIF((SELECT close FROM daily_candles WHERE ticker = dc.ticker ORDER BY date DESC LIMIT 1 OFFSET 1), 0) - 1) * 100, 2) as daily_change_pct,
    AVG(volume) as avg_volume_30d,
    AVG(buy_volume) as avg_buy_volume_30d,
    AVG(sell_volume) as avg_sell_volume_30d
FROM daily_candles dc
WHERE date >= CURRENT_DATE - INTERVAL '30 days'
  AND ticker IN (SELECT ticker FROM tickers WHERE industry = 'Crypto Spot')
GROUP BY ticker;

DO $$
BEGIN
    RAISE NOTICE 'Views updated for crypto';
END $$;

-- ============================================
-- 7. SHOW FINAL STATE
-- ============================================

SELECT 'AFTER CLEANUP - Remaining tickers:' as info;
SELECT ticker, name, asset_type, industry FROM tickers ORDER BY ticker;

SELECT 'AFTER CLEANUP - Data counts:' as info;
SELECT 
    'tickers' as table_name, COUNT(*) as count FROM tickers
UNION ALL
SELECT 'daily_candles', COUNT(*) FROM daily_candles
UNION ALL
SELECT 'price_ticks', COUNT(*) FROM price_ticks
UNION ALL
SELECT 'trades', COUNT(*) FROM trades
UNION ALL
SELECT 'orderbook_snapshots', COUNT(*) FROM orderbook_snapshots
UNION ALL
SELECT 'technical_indicators_warehouse', COUNT(*) FROM technical_indicators_warehouse;

DO $$
BEGIN
    RAISE NOTICE '=== CLEANUP COMPLETE ===';
    RAISE NOTICE 'Finished at %', NOW();
END $$;

COMMIT;

