-- Data Warehouse Schema for Batch-processed Trading Data
-- This schema handles aggregated and analytical data from the Batch Layer

-- Tickers Master Table - reference data for all tradeable instruments (stocks, crypto, etc.)
CREATE TABLE IF NOT EXISTS tickers (
    ticker VARCHAR(20) PRIMARY KEY,
    name VARCHAR(255),
    asset_type VARCHAR(50) DEFAULT 'stock',  -- 'stock', 'crypto', 'futures', 'option'
    sector VARCHAR(100),
    industry VARCHAR(100),
    market_cap BIGINT,
    country VARCHAR(50),
    exchange VARCHAR(50),
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_tickers_sector ON tickers (sector);
CREATE INDEX IF NOT EXISTS idx_tickers_industry ON tickers (industry);
CREATE INDEX IF NOT EXISTS idx_tickers_asset_type ON tickers (asset_type);
CREATE INDEX IF NOT EXISTS idx_tickers_exchange ON tickers (exchange);

-- Daily Candles Table - EOD price data
CREATE TABLE IF NOT EXISTS daily_candles (
    date DATE NOT NULL,
    ticker VARCHAR(10) NOT NULL,
    open NUMERIC(12, 4),
    high NUMERIC(12, 4),
    low NUMERIC(12, 4),
    close NUMERIC(12, 4),
    adjusted_close NUMERIC(12, 4),
    volume BIGINT,
    dividend NUMERIC(12, 4) DEFAULT 0,
    split_coefficient NUMERIC(8, 4) DEFAULT 1,
    PRIMARY KEY (date, ticker),
    FOREIGN KEY (ticker) REFERENCES tickers(ticker)
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_daily_candles_ticker_date 
    ON daily_candles (ticker, date DESC);
CREATE INDEX IF NOT EXISTS idx_daily_candles_date 
    ON daily_candles (date DESC);

-- Technical Indicators Warehouse - batch-calculated indicators
CREATE TABLE IF NOT EXISTS technical_indicators_warehouse (
    date DATE NOT NULL,
    ticker VARCHAR(10) NOT NULL,
    sma_20 NUMERIC(12, 4),
    sma_50 NUMERIC(12, 4),
    sma_200 NUMERIC(12, 4),
    ema_12 NUMERIC(12, 4),
    ema_26 NUMERIC(12, 4),
    rsi_14 NUMERIC(8, 4),
    macd NUMERIC(12, 4),
    macd_signal NUMERIC(12, 4),
    macd_histogram NUMERIC(12, 4),
    bollinger_upper NUMERIC(12, 4),
    bollinger_middle NUMERIC(12, 4),
    bollinger_lower NUMERIC(12, 4),
    atr_14 NUMERIC(12, 4),
    adx_14 NUMERIC(8, 4),
    obv BIGINT,
    PRIMARY KEY (date, ticker),
    FOREIGN KEY (ticker) REFERENCES tickers(ticker)
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_tech_indicators_ticker_date 
    ON technical_indicators_warehouse (ticker, date DESC);

-- Fundamental Data Table - company fundamentals
CREATE TABLE IF NOT EXISTS fundamentals (
    ticker VARCHAR(20) NOT NULL,
    report_date DATE NOT NULL,
    period_type VARCHAR(10),  -- 'Q1', 'Q2', 'Q3', 'Q4', 'FY'
    revenue BIGINT,
    net_income BIGINT,
    earnings_per_share NUMERIC(12, 4),
    total_assets BIGINT,
    total_liabilities BIGINT,
    shareholders_equity BIGINT,
    operating_cash_flow BIGINT,
    free_cash_flow BIGINT,
    debt_to_equity NUMERIC(8, 4),
    return_on_equity NUMERIC(8, 4),
    return_on_assets NUMERIC(8, 4),
    profit_margin NUMERIC(8, 4),
    PRIMARY KEY (ticker, report_date, period_type),
    FOREIGN KEY (ticker) REFERENCES tickers(ticker)
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_fundamentals_ticker_date 
    ON fundamentals (ticker, report_date DESC);

-- ML Features Table - engineered features for machine learning
CREATE TABLE IF NOT EXISTS ml_features (
    date DATE NOT NULL,
    ticker VARCHAR(20) NOT NULL,
    feature_name VARCHAR(100) NOT NULL,
    feature_value NUMERIC(20, 8),
    feature_type VARCHAR(50),  -- 'technical', 'fundamental', 'sentiment', 'derived'
    PRIMARY KEY (date, ticker, feature_name),
    FOREIGN KEY (ticker) REFERENCES tickers(ticker)
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_ml_features_ticker_date 
    ON ml_features (ticker, date DESC);
CREATE INDEX IF NOT EXISTS idx_ml_features_type 
    ON ml_features (feature_type);

-- Backtesting Results Table - stores backtest results
CREATE TABLE IF NOT EXISTS backtest_results (
    backtest_id UUID PRIMARY KEY,
    strategy_name VARCHAR(100) NOT NULL,
    ticker VARCHAR(10),
    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    initial_capital NUMERIC(15, 2),
    final_value NUMERIC(15, 2),
    total_return NUMERIC(10, 4),
    sharpe_ratio NUMERIC(8, 4),
    max_drawdown NUMERIC(8, 4),
    win_rate NUMERIC(6, 4),
    num_trades INTEGER,
    parameters JSONB,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    FOREIGN KEY (ticker) REFERENCES tickers(ticker)
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_backtest_strategy 
    ON backtest_results (strategy_name);
CREATE INDEX IF NOT EXISTS idx_backtest_ticker 
    ON backtest_results (ticker);
CREATE INDEX IF NOT EXISTS idx_backtest_created 
    ON backtest_results (created_at DESC);

-- Portfolio Holdings Table - track portfolio positions
CREATE TABLE IF NOT EXISTS portfolio_holdings (
    portfolio_id VARCHAR(50) NOT NULL,
    date DATE NOT NULL,
    ticker VARCHAR(20) NOT NULL,
    quantity NUMERIC(15, 4),
    average_cost NUMERIC(12, 4),
    current_price NUMERIC(12, 4),
    market_value NUMERIC(15, 2),
    unrealized_pnl NUMERIC(15, 2),
    weight NUMERIC(6, 4),
    PRIMARY KEY (portfolio_id, date, ticker),
    FOREIGN KEY (ticker) REFERENCES tickers(ticker)
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_portfolio_id_date 
    ON portfolio_holdings (portfolio_id, date DESC);
CREATE INDEX IF NOT EXISTS idx_portfolio_ticker 
    ON portfolio_holdings (ticker);

-- Data Quality Metrics Table - track data quality
CREATE TABLE IF NOT EXISTS data_quality_metrics (
    check_date DATE NOT NULL,
    table_name VARCHAR(100) NOT NULL,
    metric_name VARCHAR(100) NOT NULL,
    metric_value NUMERIC(20, 2),
    status VARCHAR(20),  -- 'pass', 'warning', 'fail'
    details JSONB,
    PRIMARY KEY (check_date, table_name, metric_name)
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_dq_metrics_date 
    ON data_quality_metrics (check_date DESC);
CREATE INDEX IF NOT EXISTS idx_dq_metrics_status 
    ON data_quality_metrics (status);

-- Market Statistics Table - aggregated market statistics
CREATE TABLE IF NOT EXISTS market_statistics (
    date DATE NOT NULL,
    statistic_name VARCHAR(100) NOT NULL,
    statistic_value NUMERIC(20, 8),
    description TEXT,
    PRIMARY KEY (date, statistic_name)
);

-- Create indexes
CREATE INDEX IF NOT EXISTS idx_market_stats_date 
    ON market_statistics (date DESC);

-- Create a view for latest indicators with prices
CREATE OR REPLACE VIEW latest_indicators_with_prices AS
SELECT 
    dc.date,
    dc.ticker,
    dc.close as current_price,
    dc.volume,
    ti.sma_20,
    ti.sma_50,
    ti.sma_200,
    ti.rsi_14,
    ti.macd,
    ti.macd_signal,
    ti.bollinger_upper,
    ti.bollinger_lower,
    s.company_name,
    s.sector,
    s.industry
FROM daily_candles dc
JOIN technical_indicators_warehouse ti ON dc.date = ti.date AND dc.ticker = ti.ticker
JOIN tickers s ON dc.ticker = s.ticker
WHERE dc.date = (SELECT MAX(date) FROM daily_candles WHERE ticker = dc.ticker);

-- Create a view for stock performance summary
CREATE OR REPLACE VIEW stock_performance_summary AS
SELECT 
    ticker,
    MAX(date) as latest_date,
    (SELECT close FROM daily_candles WHERE ticker = dc.ticker ORDER BY date DESC LIMIT 1) as current_price,
    (SELECT close FROM daily_candles WHERE ticker = dc.ticker ORDER BY date DESC LIMIT 1 OFFSET 1) as prev_close,
    ROUND(((SELECT close FROM daily_candles WHERE ticker = dc.ticker ORDER BY date DESC LIMIT 1) / 
           NULLIF((SELECT close FROM daily_candles WHERE ticker = dc.ticker ORDER BY date DESC LIMIT 1 OFFSET 1), 0) - 1) * 100, 2) as daily_change_pct,
    AVG(volume) as avg_volume_30d
FROM daily_candles dc
WHERE date >= CURRENT_DATE - INTERVAL '30 days'
GROUP BY ticker;

-- Grant permissions (adjust as needed)
-- GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO your_application_user;
-- GRANT SELECT ON ALL VIEWS IN SCHEMA public TO your_application_user;

