# Architecture Documentation

## Lambda Architecture Overview

This platform implements the Lambda Architecture pattern, which combines batch and stream processing to provide both real-time and historical views of data.

```
┌─────────────────────────────────────────────────────────────┐
│                     DATA SOURCES                            │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐       │
│  │ Yahoo Finance│  │Alpha Vantage │  │  Simulated   │       │
│  │   (Real-time)│  │(Fundamentals)│  │    Data      │       │
│  └──────────────┘  └──────────────┘  └──────────────┘       │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                   INGESTION LAYER                           │
│                                                             │
│  ╔═══════════════════════╗    ╔════════════════════════╗    │
│  ║   SPEED LAYER         ║    ║   BATCH LAYER          ║    │
│  ║                       ║    ║                        ║    │
│  ║  • Kafka Producers    ║    ║  • Historical Collector║    │
│  ║  • WebSocket Connect  ║    ║  • Market Data Collect ║    │
│  ║  • API Connectors     ║    ║  • Scheduled Jobs      ║    │
│  ╚═══════════════════════╝    ╚════════════════════════╝    │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                   MESSAGE QUEUE                             │
│                                                             │
│               Apache Kafka (Topics)                         │
│   ┌───────────────┐  ┌──────────────┐  ┌───────────────┐    │
│   │price-streaming│  │  order-flow  │  │ market-events │    │
│   └───────────────┘  └──────────────┘  └───────────────┘    │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                  PROCESSING LAYER                           │
│                                                             │
│  ╔═══════════════════════╗    ╔════════════════════════╗    │
│  ║  SPEED LAYER          ║    ║  BATCH LAYER           ║    │
│  ║                       ║    ║                        ║    │
│  ║  • Kafka Consumers    ║    ║  • Daily Aggregation   ║    │
│  ║  • VWAP Processor     ║    ║  • Tech Indicators     ║    │
│  ║  • Moving Averages    ║    ║  • Feature Engineering ║    │
│  ║  • Anomaly Detection  ║    ║  • Data Quality Checks ║    │
│  ║  • Real-time Windows  ║    ║  • Scheduled Jobs      ║    │
│  ╚═══════════════════════╝    ╚════════════════════════╝    │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                   STORAGE LAYER                             │
│                                                             │
│  ┌──────────────┐  ┌──────────────┐  ┌───────────────┐      │
│  │ TimescaleDB  │  │    MinIO     │  │  PostgreSQL   │      │
│  │ (Time-Series)│  │ (Data Lake)  │  │ (Warehouse)   │      │
│  ├──────────────┤  ├──────────────┤  ├───────────────┤      │
│  │• price_ticks │  │• Raw Parquet │  │• daily_candles│      │
│  │• indicators  │  │• Partitioned │  │• indicators_wh│      │
│  │• aggregations│  │• year/month/ │  │• ml_features  │      │
│  │              │  │  day/ticker  │  │• fundamentals │      │
│  └──────────────┘  └──────────────┘  └───────────────┘      │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
┌─────────────────────────────────────────────────────────────┐
│                   SERVING LAYER                             │
│                                                             │
│       ┌───────────────────┐      ┌───────────────────┐      │
│       │     FastAPI       │      │     Grafana       │      │
│       │  (REST API)       │      │   (Dashboards)    │      │
│       ├───────────────────┤      ├───────────────────┤      │
│       │ • /prices         │      │ • Real-time Price │      │
│       │ • /indicators     │      │ • Volume Charts   │      │
│       │ • /features       │      │ • Tech Indicators │      │
│       │ • /health         │      │ • Anomaly Alerts  │      │
│       └───────────────────┘      └───────────────────┘      │
└─────────────────────────────────────────────────────────────┘
                            │
                            ▼
                    ┌───────────────┐
                    │   CONSUMERS   │
                    │               │
                    │ • Trading Bots│
                    │ • Analysts    │
                    │ • ML Models   │
                    └───────────────┘
```

## Component Details

### 1. Ingestion Layer

#### Speed Layer Components
- **Price Producer** (`ingestion/streaming/producers/price_producer.py`)
  - Fetches real-time prices via Yahoo Finance API
  - Supports simulated data for testing
  - Publishes to Kafka `price-streaming` topic
  - Configurable polling interval

- **Order Producer** (`ingestion/streaming/producers/order_producer.py`)
  - Simulates order book data
  - Generates bid/ask/trade events
  - Publishes to Kafka `order-flow` topic

#### Batch Layer Components
- **Historical Data Collector** (`ingestion/batch/collectors/historical_data_collector.py`)
  - Collects EOD prices from Yahoo Finance
  - Stores in both MinIO (Parquet) and PostgreSQL
  - Configurable date ranges

- **Market Data Collector** (`ingestion/batch/collectors/market_data_collector.py`)
  - Fetches fundamentals from Alpha Vantage
  - Collects company overview and financials
  - Rate-limited API calls

### 2. Processing Layer

#### Speed Layer Processors
- **VWAP Processor** (`processing/speed_layer/processors/vwap_processor.py`)
  - Calculates Volume Weighted Average Price
  - Maintains sliding time windows
  - Real-time computation

- **Moving Average Processor** (`processing/speed_layer/processors/moving_average_processor.py`)
  - Computes SMA and EMA
  - Sliding window implementation
  - Configurable periods

- **Anomaly Detector** (`processing/speed_layer/processors/anomaly_detector.py`)
  - Detects price anomalies using z-scores
  - Volume spike detection
  - Rapid price change detection

#### Batch Layer Jobs
- **Daily Aggregation** (`processing/batch_layer/jobs/daily_aggregation_job.py`)
  - Aggregates intraday data to daily candles
  - Reads from both TimescaleDB and MinIO
  - Saves to warehouse

- **Technical Indicators** (`processing/batch_layer/jobs/technical_indicators_job.py`)
  - Calculates SMA (20, 50, 200 days)
  - Computes RSI, MACD, Bollinger Bands, ATR
  - Stores in warehouse

- **Feature Builder** (`processing/batch_layer/transformations/feature_builder.py`)
  - Creates ML features from price/volume data
  - Price returns, momentum, volatility
  - Technical indicator features
  - Time-based features

- **Data Quality** (`processing/batch_layer/jobs/data_quality_job.py`)
  - Checks for missing data
  - Validates null values
  - Data freshness checks
  - Price anomaly detection

### 3. Storage Layer

#### TimescaleDB (Time-Series)
Tables:
- `price_ticks`: Real-time price data
- `technical_indicators`: Real-time indicators
- `order_flow`: Order book data
- `market_events`: Market events and alerts
- `realtime_aggregations`: Pre-computed aggregations

Continuous Aggregates:
- `price_1min`: 1-minute OHLCV
- `price_5min`: 5-minute OHLCV

#### MinIO (Data Lake)
Structure:
```
trading-data-lake/
├── historical_prices/
│   ├── year=2024/
│   │   ├── month=01/
│   │   │   ├── day=15/
│   │   │   │   ├── AAPL/
│   │   │   │   │   └── data_20240115_180000.parquet
```

#### PostgreSQL (Warehouse)
Tables:
- `stocks`: Stock master data
- `daily_candles`: Daily OHLCV
- `technical_indicators_warehouse`: Daily indicators
- `fundamentals`: Company fundamentals
- `ml_features`: Engineered features
- `backtest_results`: Backtesting results
- `portfolio_holdings`: Portfolio positions
- `data_quality_metrics`: Quality metrics

### 4. Serving Layer

#### FastAPI Routes

**Price Routes** (`/api/v1/prices`)
- `GET /{ticker}/latest` - Latest prices
- `GET /{ticker}/realtime` - Real-time prices (last N minutes)
- `GET /{ticker}/daily` - Daily candles
- `GET /{ticker}/current` - Current price
- `GET /` - List available tickers

**Indicator Routes** (`/api/v1/indicators`)
- `GET /{ticker}/realtime/{indicator_name}` - Real-time indicators
- `GET /{ticker}/daily` - Daily indicators
- `GET /{ticker}/latest` - Latest indicator values
- `GET /available` - List available indicators

**Feature Routes** (`/api/v1/features`)
- `GET /{ticker}` - Get all features
- `GET /{ticker}/latest` - Latest feature values
- `GET /{ticker}/feature/{feature_name}` - Feature history
- `GET /` - List available features

## Data Flow Patterns

### Real-time Data Flow
1. **Ingestion**: API → Kafka Producer → Topic
2. **Processing**: Consumer → Processor → Computation
3. **Storage**: TimescaleDB (write)
4. **Serving**: FastAPI/Grafana (read)

**Latency**: < 1 second end-to-end

### Batch Data Flow
1. **Collection**: Scheduler → API → MinIO (Parquet)
2. **Processing**: Batch Job → Read MinIO → Transform
3. **Storage**: PostgreSQL Warehouse (write)
4. **Serving**: FastAPI (read)

**Latency**: Daily updates, typically evening hours

## Scalability Considerations

### Speed Layer
- **Kafka Partitioning**: Partition by ticker for parallel processing
- **Consumer Groups**: Multiple consumers for load distribution
- **Window State**: In-memory with periodic checkpointing

### Batch Layer
- **Data Partitioning**: Parquet files partitioned by date/ticker
- **Parallel Processing**: Process multiple tickers concurrently
- **Incremental Updates**: Only process new/changed data

### Storage
- **TimescaleDB**: Automatic time-based partitioning (hypertables)
- **Data Retention**: Automated policies for old data
- **Compression**: Columnar compression for warehouse

## Monitoring & Observability

### Logs
- Structured JSON logging
- Centralized log collection
- Log levels: DEBUG, INFO, WARNING, ERROR

### Metrics (Future)
- Prometheus metrics
- Kafka lag monitoring
- Processing latency metrics
- API response times

### Dashboards
- Grafana for real-time visualization
- Custom dashboards for each component
- Alert rules for anomalies

## Security Considerations

### Network
- Internal Docker network for service communication
- External ports only for user-facing services
- API rate limiting (to be implemented)

### Data
- MinIO access control
- Database user permissions
- API key management via environment variables

### API
- CORS configuration
- Authentication (to be implemented)
- Input validation with Pydantic

## Performance Characteristics

### Throughput
- **Speed Layer**: ~1000 messages/second/consumer
- **Batch Layer**: ~100K rows/minute

### Latency
- **Real-time Processing**: < 100ms
- **API Response**: < 50ms (p95)
- **Batch Job**: 5-30 minutes depending on data volume

### Storage
- **TimescaleDB**: 10GB+ for 30 days of tick data
- **MinIO**: 1GB+ per month per ticker (compressed Parquet)
- **Warehouse**: 500MB+ for indicators and features

## Technology Choices

### Why Kafka?
- Industry standard for streaming
- High throughput and low latency
- Fault-tolerant and scalable
- Strong ecosystem

### Why TimescaleDB?
- PostgreSQL compatibility
- Excellent time-series performance
- Continuous aggregates
- SQL interface for analytics

### Why MinIO?
- S3-compatible API
- Self-hosted solution
- Good performance
- Easy Docker deployment

### Why FastAPI?
- Fast performance (async support)
- Automatic API documentation
- Pydantic validation
- Modern Python framework

## Future Enhancements

1. **Kubernetes Deployment**: Production-ready orchestration
2. **Prometheus Monitoring**: Comprehensive metrics
3. **Feature Store**: Centralized feature management
4. **ML Pipeline**: Model training and inference
5. **WebSocket API**: Real-time data streaming
6. **Authentication**: API security
7. **Rate Limiting**: API protection
8. **Caching**: Redis for hot data
9. **CDC**: Change data capture for updates
10. **Multi-region**: Geographic distribution

---

**Architecture Status**: Production-ready prototype
**Last Updated**: 2025-01-08

