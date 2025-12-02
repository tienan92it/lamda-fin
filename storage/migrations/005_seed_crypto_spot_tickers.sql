-- Migration: Seed crypto spot tickers
-- Top cryptocurrencies by market cap (as of Dec 2024)

-- Insert spot crypto tickers
INSERT INTO tickers (ticker, name, asset_type, sector, industry, market_cap, country, exchange, updated_at)
VALUES 
    ('BTCUSDT', 'Bitcoin', 'crypto', 'Cryptocurrency', 'Crypto Spot', 1900000000000, 'Global', 'Binance', NOW()),
    ('ETHUSDT', 'Ethereum', 'crypto', 'Cryptocurrency', 'Crypto Spot', 450000000000, 'Global', 'Binance', NOW()),
    ('XRPUSDT', 'XRP', 'crypto', 'Cryptocurrency', 'Crypto Spot', 140000000000, 'Global', 'Binance', NOW()),
    ('BNBUSDT', 'BNB', 'crypto', 'Cryptocurrency', 'Crypto Spot', 100000000000, 'Global', 'Binance', NOW()),
    ('SOLUSDT', 'Solana', 'crypto', 'Cryptocurrency', 'Crypto Spot', 110000000000, 'Global', 'Binance', NOW()),
    ('TRXUSDT', 'TRON', 'crypto', 'Cryptocurrency', 'Crypto Spot', 20000000000, 'Global', 'Binance', NOW()),
    ('DOGEUSDT', 'Dogecoin', 'crypto', 'Cryptocurrency', 'Crypto Spot', 60000000000, 'Global', 'Binance', NOW()),
    ('ADAUSDT', 'Cardano', 'crypto', 'Cryptocurrency', 'Crypto Spot', 35000000000, 'Global', 'Binance', NOW()),
    ('USDTUSD', 'Tether USD', 'crypto', 'Cryptocurrency', 'Crypto Spot', 140000000000, 'Global', 'Binance', NOW())
ON CONFLICT (ticker) DO UPDATE
SET name = EXCLUDED.name,
    asset_type = EXCLUDED.asset_type,
    sector = EXCLUDED.sector,
    industry = EXCLUDED.industry,
    market_cap = EXCLUDED.market_cap,
    exchange = EXCLUDED.exchange,
    updated_at = NOW();

-- Verify seeded tickers
SELECT ticker, name, industry, market_cap 
FROM tickers 
WHERE industry = 'Crypto Spot' 
ORDER BY market_cap DESC;

SELECT 'Crypto spot tickers seeded successfully!' as status;

