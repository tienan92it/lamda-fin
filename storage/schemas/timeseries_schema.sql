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

-- Data retention policy (keep raw data for 30 days)
SELECT add_retention_policy('price_ticks', INTERVAL '30 days', if_not_exists => TRUE);
SELECT add_retention_policy('order_flow', INTERVAL '7 days', if_not_exists => TRUE);
SELECT add_retention_policy('technical_indicators', INTERVAL '30 days', if_not_exists => TRUE);

-- Grant permissions (adjust as needed)
-- GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA public TO your_application_user;

