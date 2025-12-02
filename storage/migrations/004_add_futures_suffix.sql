-- Migration: Add -PERP suffix to futures tickers
-- This distinguishes futures from spot tickers (e.g., BTCUSDT -> BTCUSDT-PERP)

-- Step 1: Update existing futures tickers to add -PERP suffix
UPDATE tickers
SET ticker = ticker || '-PERP',
    name = REPLACE(name, 'Futures', 'Perpetual Futures'),
    industry = 'Crypto Futures'
WHERE asset_type = 'crypto'
  AND industry = 'Crypto Futures'
  AND ticker NOT LIKE '%-PERP';

-- Step 2: Update daily_candles to match new ticker names
UPDATE daily_candles dc
SET ticker = dc.ticker || '-PERP'
FROM tickers t
WHERE dc.ticker = REPLACE(t.ticker, '-PERP', '')
  AND t.industry = 'Crypto Futures'
  AND dc.ticker NOT LIKE '%-PERP';

-- Step 3: Update price_ticks for futures
UPDATE price_ticks pt
SET ticker = pt.ticker || '-PERP'
WHERE EXISTS (
    SELECT 1 FROM tickers t 
    WHERE t.ticker = pt.ticker || '-PERP' 
    AND t.industry = 'Crypto Futures'
)
AND pt.ticker NOT LIKE '%-PERP';

-- Step 4: Update trades table for futures
UPDATE trades tr
SET ticker = tr.ticker || '-PERP'
WHERE EXISTS (
    SELECT 1 FROM tickers t 
    WHERE t.ticker = tr.ticker || '-PERP' 
    AND t.industry = 'Crypto Futures'
)
AND tr.ticker NOT LIKE '%-PERP';

-- Step 5: Update orderbook_snapshots for futures
UPDATE orderbook_snapshots os
SET ticker = os.ticker || '-PERP'
WHERE EXISTS (
    SELECT 1 FROM tickers t 
    WHERE t.ticker = os.ticker || '-PERP' 
    AND t.industry = 'Crypto Futures'
)
AND os.ticker NOT LIKE '%-PERP';

SELECT 'Futures tickers updated with -PERP suffix!' as status;

