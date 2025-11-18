# Cryptocurrency Data Integration Guide

## 🪙 Overview

Your Lambda Trading Data Platform now supports cryptocurrency futures data from **Binance Vision** ([https://data.binance.vision/](https://data.binance.vision/)) - a completely **FREE** public data repository with **NO API keys** and **NO rate limits**!

## ✅ What's Integrated

### **Data Source: Binance Vision**
- **Type**: Historical Kline (Candlestick) Data
- **Market**: USDT-M Futures
- **Cost**: FREE (public CDN)
- **Rate Limits**: NONE
- **Data Quality**: Official Binance data
- **Update Frequency**: Daily

### **Supported Intervals**
- `1m` - 1 minute (1440 rows per day)
- `5m` - 5 minutes (288 rows per day)
- `15m` - 15 minutes (96 rows per day)
- `1h` - 1 hour (24 rows per day)
- `1d` - 1 day (1 row per day) ✅ **Recommended for batch layer**

### **Default Symbols**
- `BTCUSDT` - Bitcoin
- `ETHUSDT` - Ethereum
- `BNBUSDT` - Binance Coin

## 🚀 Quick Start

### **1. Collect Daily Data (Recommended)**

```bash
# Collect 30 days of BTCUSDT daily data
make collect-crypto

# Or manually specify parameters:
docker-compose exec fastapi python -m ingestion.batch.collectors.binance_collector BTCUSDT 1d 30
```

### **2. Collect Intraday Data (5-minute)**

```bash
# Collect 3 days of 5-minute klines
make collect-crypto-intraday

# Or manually:
docker-compose exec fastapi python -m ingestion.batch.collectors.crypto_intraday_collector 5m 3
```

### **3. Collect Multiple Symbols**

```bash
# BTCUSDT
docker-compose exec fastapi python -m ingestion.batch.collectors.binance_collector BTCUSDT 1d 30

# ETHUSDT
docker-compose exec fastapi python -m ingestion.batch.collectors.binance_collector ETHUSDT 1d 30

# BNBUSDT
docker-compose exec fastapi python -m ingestion.batch.collectors.binance_collector BNBUSDT 1d 30
```

## 📊 Data Flow

### **Batch Layer (Daily Collection)**

```
Binance Vision CDN → Download ZIP → Extract CSV → Parse Klines
                                                        ↓
                                            Transform to OHLCV
                                                        ↓
                                ┌───────────────────────┴────────────────────┐
                                ↓                                            ↓
                    MinIO Data Lake (Parquet)               PostgreSQL Warehouse
                    - Raw kline data                        - daily_candles table
                    - Partitioned by date                   - stocks table (metadata)
                                                                    ↓
                                                        Technical Indicators Job
                                                                    ↓
                                                        technical_indicators_warehouse
```

### **Speed Layer (Intraday Data)**

For intraday intervals (1m, 5m), data goes to:
- **TimescaleDB** (`price_ticks` table) for real-time queries
- **MinIO** for historical archive

## 📁 Data Format

### **Binance Kline CSV Columns:**
```
open_time,open,high,low,close,volume,close_time,quote_volume,count,
taker_buy_volume,taker_buy_quote_volume,ignore
```

### **Mapped to Our Schema:**
| Binance | Our Schema | Description |
|---------|------------|-------------|
| open_time | timestamp/date | Opening time (milliseconds) |
| open | open | Opening price |
| high | high | Highest price |
| low | low | Lowest price |
| close | close | Closing price |
| volume | volume | Base asset volume |
| quote_volume | - | Quote asset volume (USDT) |
| count | - | Number of trades |

## 🔍 Query Crypto Data

### **Via API:**

```bash
# Get daily candles
curl "http://localhost:8000/api/v1/prices/BTCUSDT/daily?limit=10"

# Get technical indicators (after running indicator job)
curl "http://localhost:8000/api/v1/indicators/BTCUSDT/latest"
```

### **Via TablePlus/psql:**

```sql
-- Latest BTCUSDT prices
SELECT date, ticker, close, volume
FROM daily_candles
WHERE ticker = 'BTCUSDT'
ORDER BY date DESC
LIMIT 10;

-- Compare crypto vs stocks
SELECT 
    ticker,
    COUNT(*) as records,
    sector,
    exchange
FROM daily_candles dc
JOIN stocks s USING (ticker)
GROUP BY ticker, sector, exchange
ORDER BY sector, ticker;
```

### **Via Grafana:**

The existing dashboard will automatically include BTCUSDT in all charts!

## 📈 Calculate Indicators for Crypto

```bash
# Calculate technical indicators for all symbols (including BTCUSDT)
make job-indicators

# Build ML features
make job-features
```

## 🎯 Advantages of Binance Vision

### **vs Alpha Vantage:**
- ✅ No API key required
- ✅ No rate limits (25 calls/day limit removed!)
- ✅ No daily limits
- ✅ Historical data goes back years
- ✅ Multiple timeframes available

### **vs Yahoo Finance:**
- ✅ No 429 rate limiting errors
- ✅ More reliable for crypto data
- ✅ Official exchange data
- ✅ Tick-level data available

## 🌟 Example Use Cases

### **1. Collect Historical Bitcoin Data**

```bash
# Last 365 days of BTCUSDT (takes ~1 minute)
docker-compose exec fastapi python -m ingestion.batch.collectors.binance_collector BTCUSDT 1d 365
```

### **2. Collect Multiple Crypto Pairs**

Create a script:
```bash
for SYMBOL in BTCUSDT ETHUSDT BNBUSDT SOLUSDT ADAUSDT; do
    docker-compose exec fastapi python -m ingestion.batch.collectors.binance_collector $SYMBOL 1d 90
    echo "Completed $SYMBOL"
done
```

### **3. Collect Intraday for Backtesting**

```bash
# 1-minute data for last 7 days (10,080 rows)
docker-compose exec fastapi python -m ingestion.batch.collectors.binance_collector BTCUSDT 1m 7
```

## 📊 Current Data Status

After running `make collect-crypto`:

| Asset Class | Symbol | Records | Date Range | Source |
|-------------|--------|---------|------------|--------|
| **Crypto** | BTCUSDT | 30 | Oct 10 - Nov 8 | Binance Vision |
| Stock | AAPL | 100 | Jun 18 - Nov 7 | Alpha Vantage |
| Stock | GOOGL | 100 | Jun 18 - Nov 7 | Alpha Vantage |
| Stock | MSFT | 100 | Jun 18 - Nov 7 | Alpha Vantage |
| Stock | AMZN | 100 | Jun 18 - Nov 7 | Alpha Vantage |
| Stock | TSLA | 100 | Jun 18 - Nov 7 | Alpha Vantage |

**Total**: 530 daily candles across stocks and crypto!

## 🔄 Automation

The crypto collector can be added to the scheduler for daily updates:

```python
# In ingestion/batch/orchestrator/scheduler.py
def collect_crypto_data(self):
    """Collect daily crypto data from Binance."""
    from ingestion.batch.collectors.binance_collector import BinanceDataCollector
    
    collector = BinanceDataCollector()
    for symbol in ['BTCUSDT', 'ETHUSDT', 'BNBUSDT']:
        collector.collect_recent_data(symbol, '1d', 1)  # Yesterday's data
```

## 💡 Tips

1. **Daily Collection**: Run once per day for yesterday's complete candle
2. **Bulk Historical**: Collect years of data without worrying about limits
3. **Intraday Use Carefully**: 1-minute data creates large datasets
4. **Multiple Exchanges**: Binance Vision also has spot market data

## 🌐 Data Sources Available

- **Futures USDT-M**: `futures/um/` (what we're using)
- **Futures COIN-M**: `futures/cm/`
- **Spot Market**: `spot/`
- **Options**: `option/`

---

**Your platform now supports both traditional markets AND cryptocurrency!** 🎉

