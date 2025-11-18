-- TimescaleDB Schema for Real-time Trading Data
-- This schema handles time-series data from the Speed Layer

-- Enable TimescaleDB extension
CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE;

-- Price Ticks Table - stores real-time price data
CREATE TABLE IF NOT EXISTS price_ticks (
    timestamp TIMESTAMPTZ NOT NULL,
    ticker VARCHAR(10) NOT NULL,
    open NUMERIC(12, 4),
    high NUMERIC(12, 4),
    low NUMERIC(12, 4),
    close NUMERIC(12, 4),
    volume BIGINT,
    PRIMARY KEY (timestamp, ticker)
);

-- Convert to hypertable for time-series optimization
SELECT create_hypertable('price_ticks', 'timestamp', if_not_exists => TRUE);

-- Create indexes for efficient queries
CREATE INDEX IF NOT EXISTS idx_price_ticks_ticker_timestamp 
    ON price_ticks (ticker, timestamp DESC);

-- Technical Indicators Table - stores real-time calculated indicators
CREATE TABLE IF NOT EXISTS technical_indicators (
    timestamp TIMESTAMPTZ NOT NULL,
    ticker VARCHAR(10) NOT NULL,
    indicator_name VARCHAR(50) NOT NULL,
    value NUMERIC(20, 8),
    PRIMARY KEY (timestamp, ticker, indicator_name)
);

-- Convert to hypertable
SELECT create_hypertable('technical_indicators', 'timestamp', if_not_exists => TRUE);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_indicators_ticker_name_timestamp 
    ON technical_indicators (ticker, indicator_name, timestamp DESC);

-- Order Flow Table - stores order book and trade data
CREATE TABLE IF NOT EXISTS order_flow (
    timestamp TIMESTAMPTZ NOT NULL,
    ticker VARCHAR(10) NOT NULL,
    order_type VARCHAR(10),  -- 'bid', 'ask', 'trade'
    price NUMERIC(12, 4),
    quantity BIGINT,
    side VARCHAR(4),  -- 'buy' or 'sell'
    PRIMARY KEY (timestamp, ticker, order_type)
);

-- Convert to hypertable
SELECT create_hypertable('order_flow', 'timestamp', if_not_exists => TRUE);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_order_flow_ticker_timestamp 
    ON order_flow (ticker, timestamp DESC);

-- Market Events Table - stores significant market events
CREATE TABLE IF NOT EXISTS market_events (
    timestamp TIMESTAMPTZ NOT NULL,
    ticker VARCHAR(10),
    event_type VARCHAR(50) NOT NULL,  -- 'halt', 'news', 'earnings', 'split', etc.
    event_data JSONB,
    PRIMARY KEY (timestamp, event_type, ticker)
);

-- Convert to hypertable
SELECT create_hypertable('market_events', 'timestamp', if_not_exists => TRUE);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_market_events_ticker_timestamp 
    ON market_events (ticker, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_market_events_type 
    ON market_events (event_type);

-- Real-time Aggregations Table - stores pre-computed aggregations
CREATE TABLE IF NOT EXISTS realtime_aggregations (
    timestamp TIMESTAMPTZ NOT NULL,
    ticker VARCHAR(10) NOT NULL,
    window_size VARCHAR(10) NOT NULL,  -- '1min', '5min', '15min', '1hour'
    open NUMERIC(12, 4),
    high NUMERIC(12, 4),
    low NUMERIC(12, 4),
    close NUMERIC(12, 4),
    volume BIGINT,
    vwap NUMERIC(12, 4),
    trade_count INTEGER,
    PRIMARY KEY (timestamp, ticker, window_size)
);

-- Convert to hypertable
SELECT create_hypertable('realtime_aggregations', 'timestamp', if_not_exists => TRUE);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_realtime_agg_ticker_window 
    ON realtime_aggregations (ticker, window_size, timestamp DESC);

-- Create continuous aggregates for common queries
-- 1-minute OHLCV aggregate
CREATE MATERIALIZED VIEW IF NOT EXISTS price_1min
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 minute', timestamp) AS bucket,
    ticker,
    first(open, timestamp) AS open,
    max(high) AS high,
    min(low) AS low,
    last(close, timestamp) AS close,
    sum(volume) AS volume
FROM price_ticks
GROUP BY bucket, ticker
WITH NO DATA;

-- Refresh policy for continuous aggregate
SELECT add_continuous_aggregate_policy('price_1min',
    start_offset => INTERVAL '1 hour',
    end_offset => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists => TRUE
);

-- 5-minute OHLCV aggregate
CREATE MATERIALIZED VIEW IF NOT EXISTS price_5min
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('5 minutes', timestamp) AS bucket,
    ticker,
    first(open, timestamp) AS open,
    max(high) AS high,
    min(low) AS low,
    last(close, timestamp) AS close,
    sum(volume) AS volume
FROM price_ticks
GROUP BY bucket, ticker
WITH NO DATA;

-- Refresh policy for 5-minute aggregate
SELECT add_continuous_aggregate_policy('price_5min',
    start_offset => INTERVAL '1 day',
    end_offset => INTERVAL '5 minutes',
    schedule_interval => INTERVAL '5 minutes',
    if_not_exists => TRUE
);

-- Trades Table - Individual trade executions (high-frequency)
CREATE TABLE IF NOT EXISTS trades (
    timestamp TIMESTAMPTZ NOT NULL,
    ticker VARCHAR(20) NOT NULL,
    trade_id BIGINT NOT NULL,
    price NUMERIC(12, 4) NOT NULL,
    quantity NUMERIC(15, 8) NOT NULL,
    quote_quantity NUMERIC(15, 4),
    is_buyer_maker BOOLEAN NOT NULL,
    side VARCHAR(4),
    PRIMARY KEY (timestamp, ticker, trade_id)
);

-- Convert to hypertable
SELECT create_hypertable('trades', 'timestamp', if_not_exists => TRUE);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_trades_ticker_timestamp 
    ON trades (ticker, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_trades_side 
    ON trades (side, timestamp DESC);

-- Order Book Snapshots - Level 2 market depth
CREATE TABLE IF NOT EXISTS orderbook_snapshots (
    timestamp TIMESTAMPTZ NOT NULL,
    ticker VARCHAR(20) NOT NULL,
    best_bid_price NUMERIC(12, 4),
    best_bid_volume NUMERIC(15, 8),
    best_ask_price NUMERIC(12, 4),
    best_ask_volume NUMERIC(15, 8),
    bid_volume_l1_5 NUMERIC(15, 8),
    ask_volume_l1_5 NUMERIC(15, 8),
    bid_prices NUMERIC(12,4)[],
    bid_volumes NUMERIC(15,8)[],
    ask_prices NUMERIC(12,4)[],
    ask_volumes NUMERIC(15,8)[],
    spread NUMERIC(12, 4),
    spread_pct NUMERIC(8, 6),
    mid_price NUMERIC(12, 4),
    imbalance NUMERIC(8, 4),
    PRIMARY KEY (timestamp, ticker)
);

-- Convert to hypertable
SELECT create_hypertable('orderbook_snapshots', 'timestamp', if_not_exists => TRUE);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_orderbook_ticker_timestamp 
    ON orderbook_snapshots (ticker, timestamp DESC);

-- Trade Aggregations - Pre-computed metrics per window
CREATE TABLE IF NOT EXISTS trade_aggregations (
    timestamp TIMESTAMPTZ NOT NULL,
    ticker VARCHAR(20) NOT NULL,
    window_size VARCHAR(10) NOT NULL,
    total_trades INTEGER,
    buy_trades INTEGER,
    sell_trades INTEGER,
    total_volume NUMERIC(15, 8),
    buy_volume NUMERIC(15, 8),
    sell_volume NUMERIC(15, 8),
    volume_delta NUMERIC(15, 8),
    vwap NUMERIC(12, 4),
    buy_vwap NUMERIC(12, 4),
    sell_vwap NUMERIC(12, 4),
    buy_sell_ratio NUMERIC(8, 4),
    volume_imbalance NUMERIC(8, 4),
    PRIMARY KEY (timestamp, ticker, window_size)
);

-- Convert to hypertable
SELECT create_hypertable('trade_aggregations', 'timestamp', if_not_exists => TRUE);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_trade_agg_ticker_window 
    ON trade_aggregations (ticker, window_size, timestamp DESC);

-- Continuous aggregate for trades (1-minute)
CREATE MATERIALIZED VIEW IF NOT EXISTS trades_1min
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 minute', timestamp) AS bucket,
    ticker,
    COUNT(*) AS trade_count,
    COUNT(*) FILTER (WHERE NOT is_buyer_maker) AS buy_count,
    COUNT(*) FILTER (WHERE is_buyer_maker) AS sell_count,
    SUM(quantity) AS total_volume,
    SUM(quantity) FILTER (WHERE NOT is_buyer_maker) AS buy_volume,
    SUM(quantity) FILTER (WHERE is_buyer_maker) AS sell_volume,
    SUM(quantity) FILTER (WHERE NOT is_buyer_maker) - SUM(quantity) FILTER (WHERE is_buyer_maker) AS volume_delta,
    SUM(price * quantity) / NULLIF(SUM(quantity), 0) AS vwap,
    SUM(price * quantity) FILTER (WHERE NOT is_buyer_maker) / NULLIF(SUM(quantity) FILTER (WHERE NOT is_buyer_maker), 0) AS buy_vwap,
    SUM(price * quantity) FILTER (WHERE is_buyer_maker) / NULLIF(SUM(quantity) FILTER (WHERE is_buyer_maker), 0) AS sell_vwap
FROM trades
GROUP BY bucket, ticker
WITH NO DATA;

-- Refresh policy for trades aggregate
SELECT add_continuous_aggregate_policy('trades_1min',
    start_offset => INTERVAL '1 hour',
    end_offset => INTERVAL '1 minute',
    schedule_interval => INTERVAL '1 minute',
    if_not_exists => TRUE
);

-- Data retention policy (keep raw data for 30 days)
SELECT add_retention_policy('price_ticks', INTERVAL '30 days', if_not_exists => TRUE);
SELECT add_retention_policy('order_flow', INTERVAL '7 days', if_not_exists => TRUE);
SELECT add_retention_policy('technical_indicators', INTERVAL '30 days', if_not_exists => TRUE);
SELECT add_retention_policy('trades', INTERVAL '7 days', if_not_exists => TRUE);
SELECT add_retention_policy('orderbook_snapshots', INTERVAL '3 days', if_not_exists => TRUE);

-- Grant permissions (adjust as needed)
-- GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA public TO your_application_user;

