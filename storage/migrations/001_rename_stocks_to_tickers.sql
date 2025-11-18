-- Migration: Rename stocks table to tickers
-- This migration renames the stocks table to tickers and adds asset_type column
-- Run this on existing databases to upgrade schema

-- Step 1: Rename table
ALTER TABLE IF EXISTS stocks RENAME TO tickers;

-- Step 2: Rename column company_name to name
ALTER TABLE IF EXISTS tickers RENAME COLUMN company_name TO name;

-- Step 3: Add asset_type column if it doesn't exist
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_name = 'tickers'
        AND column_name = 'asset_type'
    ) THEN
        ALTER TABLE tickers ADD COLUMN asset_type VARCHAR(50) DEFAULT 'stock';
    END IF;
END$$;

-- Step 4: Update asset_type for crypto instruments
UPDATE tickers
SET asset_type = 'crypto'
WHERE ticker LIKE '%USDT'
   OR ticker LIKE '%USD'
   OR exchange = 'Binance';

-- Step 5: Increase ticker column size if needed
ALTER TABLE tickers ALTER COLUMN ticker TYPE VARCHAR(20);

-- Step 6: Create new indexes
CREATE INDEX IF NOT EXISTS idx_tickers_asset_type ON tickers (asset_type);
CREATE INDEX IF NOT EXISTS idx_tickers_exchange ON tickers (exchange);

-- Step 7: Rename old indexes
ALTER INDEX IF EXISTS idx_stocks_sector RENAME TO idx_tickers_sector;
ALTER INDEX IF EXISTS idx_stocks_industry RENAME TO idx_tickers_industry;

-- Migration complete
-- Note: Foreign key constraints will automatically update with table rename

