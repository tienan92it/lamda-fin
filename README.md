# Lambda Trading Data Platform

A comprehensive data platform implementing Lambda Architecture for real-time and batch processing of trading data. This platform is designed to handle both streaming price data (Speed Layer) and historical batch processing (Batch Layer), serving processed data through a unified API and visualization layer.

## 🏗️ Architecture Overview

The platform follows the **Lambda Architecture** pattern with four main layers:

### 1. **Ingestion Layer**
- **Speed Layer (Real-time)**: Kafka producers for streaming price and order data
- **Batch Layer**: Scheduled collectors for historical data from Yahoo Finance and Alpha Vantage

### 2. **Storage Layer**
- **TimescaleDB**: Time-series database for real-time price ticks and indicators
- **MinIO**: S3-compatible data lake for raw historical data (Parquet format)
- **PostgreSQL**: Data warehouse for aggregated data and analytics

### 3. **Processing Layer**
- **Speed Layer**: Kafka consumers with real-time processors (VWAP, Moving Averages, Anomaly Detection)
- **Batch Layer**: Daily jobs for aggregations, technical indicators, and ML feature engineering

### 4. **Serving Layer**
- **FastAPI**: REST API for accessing prices, indicators, and features
- **Grafana**: Real-time dashboards for monitoring trading data

## 📁 Project Structure

```
lambda-fin/
├── docker-compose.yml           # Infrastructure setup
├── Dockerfile                   # Application container
├── requirements.txt             # Python dependencies
├── .env                        # Environment variables (create from .env.example)
│
├── common/                     # Shared utilities
│   ├── config.py              # Configuration management
│   ├── logger.py              # Centralized logging
│   └── utils/
│       ├── kafka_utils.py     # Kafka helpers
│       ├── db_utils.py        # Database helpers
│       └── parquet_utils.py   # Data lake utilities
│
├── ingestion/                 # Data collection layer
│   ├── streaming/            # Real-time data ingestion
│   │   ├── connectors/      # API connectors
│   │   └── producers/       # Kafka producers
│   └── batch/               # Batch data collection
│       ├── collectors/      # Historical data collectors
│       └── orchestrator/    # Job scheduler
│
├── storage/                  # Storage configuration
│   ├── schemas/             # Database schemas
│   └── config/              # Storage setup
│
├── processing/              # Data processing layer
│   ├── speed_layer/        # Real-time processing
│   │   ├── consumers/      # Kafka consumers
│   │   └── processors/     # Real-time calculators
│   └── batch_layer/        # Batch processing
│       ├── jobs/           # Batch jobs
│       └── transformations/ # Feature engineering
│
├── serving/                # Serving layer
│   ├── api/               # FastAPI application
│   │   ├── main.py       # API entry point
│   │   ├── routers/      # API routes
│   │   └── models/       # Response models
│   └── dashboards/       # Grafana dashboards
│
└── tests/                # Test suite
    ├── unit/
    └── integration/
```

## 🚀 Quick Start

### Prerequisites

- Docker and Docker Compose
- Python 3.11+
- 8GB+ RAM recommended

### 1. Clone and Setup

```bash
# Clone the repository
cd lambda-fin

# Create environment file from template
cp .env.example .env

# Edit .env with your configuration
# Set ALPHA_VANTAGE_API_KEY if you have one (optional)
```

### 2. Start Infrastructure

```bash
# Start all services
docker-compose up -d

# Check service status
docker-compose ps

# View logs
docker-compose logs -f
```

Services will be available at:
- **FastAPI**: http://localhost:8000 (API docs at /docs)
- **Grafana**: http://localhost:3000 (admin/admin)
- **MinIO Console**: http://localhost:9001 (minioadmin/minioadmin)
- **Kafka**: localhost:9092
- **TimescaleDB**: localhost:5432

### 3. Initialize Database

```bash
# Run database initialization
docker-compose exec fastapi python -m storage.config.storage_config
```

### 4. Start Data Ingestion

#### Real-time Price Streaming (Speed Layer)

```bash
# Start price producer (simulated data for testing)
docker-compose exec fastapi python -m ingestion.streaming.producers.price_producer --simulated

# Or use real Yahoo Finance data
docker-compose exec fastapi python -m ingestion.streaming.producers.price_producer

# Start order flow producer (optional)
docker-compose exec fastapi python -m ingestion.streaming.producers.order_producer
```

#### Start Stream Processors

```bash
# Start price consumer (VWAP, MA, anomaly detection)
docker-compose exec fastapi python -m processing.speed_layer.consumers.price_consumer

# Start analytics consumer (aggregations)
docker-compose exec fastapi python -m processing.speed_layer.consumers.analytics_consumer
```

### 5. Run Batch Jobs

#### Collect Historical Data

```bash
# Collect historical prices from Yahoo Finance
docker-compose exec fastapi python -m ingestion.batch.collectors.historical_data_collector

# Collect market data from Alpha Vantage (requires API key)
docker-compose exec fastapi python -m ingestion.batch.collectors.market_data_collector
```

#### Run Processing Jobs

```bash
# Daily aggregation
docker-compose exec fastapi python -m processing.batch_layer.jobs.daily_aggregation_job

# Calculate technical indicators
docker-compose exec fastapi python -m processing.batch_layer.jobs.technical_indicators_job

# Build ML features
docker-compose exec fastapi python -m processing.batch_layer.transformations.feature_builder

# Run data quality checks
docker-compose exec fastapi python -m processing.batch_layer.jobs.data_quality_job
```

### 6. Start Job Scheduler

```bash
# Start the scheduler for automated batch processing
docker-compose exec fastapi python -m ingestion.batch.orchestrator.scheduler
```

## 📊 Using the API

### Access API Documentation

Visit http://localhost:8000/docs for interactive API documentation.

### Example API Calls

```bash
# Get current price for a ticker
curl http://localhost:8000/api/v1/prices/AAPL/current

# Get latest 100 prices
curl http://localhost:8000/api/v1/prices/AAPL/latest?limit=100

# Get daily candles
curl "http://localhost:8000/api/v1/prices/AAPL/daily?limit=30"

# Get technical indicators
curl http://localhost:8000/api/v1/indicators/AAPL/latest

# Get daily indicators
curl "http://localhost:8000/api/v1/indicators/AAPL/daily?limit=30"

# Get ML features
curl http://localhost:8000/api/v1/features/AAPL/latest

# Health check
curl http://localhost:8000/health
```

## 📈 Grafana Dashboards

1. Access Grafana at http://localhost:3000
2. Login with `admin/admin`
3. Navigate to Dashboards → Trading Data Platform
4. View real-time price charts, volume, indicators, and VWAP

## 🔧 Configuration

### Environment Variables (.env)

```bash
# PostgreSQL/TimescaleDB
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres
POSTGRES_DB=trading

# MinIO
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin
MINIO_BUCKET=trading-data-lake

# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# API Keys
ALPHA_VANTAGE_API_KEY=your_api_key_here  # Optional
YAHOO_FINANCE_ENABLED=true

# Application
ENVIRONMENT=development
LOG_LEVEL=INFO
DEFAULT_TICKERS=AAPL,GOOGL,MSFT,AMZN,TSLA
PRICE_FETCH_INTERVAL_SECONDS=60
STREAM_WINDOW_SIZE_SECONDS=60
```

### Customizing Tickers

Edit the `DEFAULT_TICKERS` variable in `.env` to change the list of stocks to track:

```bash
DEFAULT_TICKERS=AAPL,GOOGL,MSFT,TSLA,NVDA,AMD,NFLX
```

## 🏃 Running Without Docker

### 1. Install Dependencies

```bash
# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

### 2. Start External Services

You still need Kafka, PostgreSQL/TimescaleDB, and MinIO. Use Docker for these:

```bash
docker-compose up -d kafka zookeeper timescaledb minio grafana
```

### 3. Run Components

```bash
# Initialize database
python -m storage.config.storage_config

# Start API
python -m serving.api.main

# Start producers
python -m ingestion.streaming.producers.price_producer --simulated

# Start consumers
python -m processing.speed_layer.consumers.price_consumer

# Run batch jobs
python -m ingestion.batch.collectors.historical_data_collector
```

## 🧪 Testing

```bash
# Run unit tests
pytest tests/unit/

# Run integration tests
pytest tests/integration/

# Run all tests with coverage
pytest --cov=. --cov-report=html
```

## 📝 Data Flow

### Real-time Flow (Speed Layer)

```
API/Simulated Data → Kafka Producer → Kafka Topic (price-streaming)
                                          ↓
                              Kafka Consumer (price_consumer)
                                          ↓
                    Real-time Processors (VWAP, MA, Anomaly Detection)
                                          ↓
                              TimescaleDB (price_ticks, technical_indicators)
                                          ↓
                              FastAPI / Grafana (serving)
```

### Batch Flow (Batch Layer)

```
Yahoo Finance API → Historical Data Collector → MinIO (Parquet files)
                                                    ↓
                                        Daily Aggregation Job
                                                    ↓
                                    PostgreSQL Warehouse (daily_candles)
                                                    ↓
                                    Technical Indicators Job
                                                    ↓
                                PostgreSQL (technical_indicators_warehouse)
                                                    ↓
                                        Feature Builder
                                                    ↓
                                    PostgreSQL (ml_features)
                                                    ↓
                                    FastAPI (serving)
```

## 🛠️ Development

### Adding New Processors

1. Create processor in `processing/speed_layer/processors/`
2. Implement processing logic
3. Add to consumer in `processing/speed_layer/consumers/`

### Adding New Batch Jobs

1. Create job in `processing/batch_layer/jobs/`
2. Implement job logic
3. Add to scheduler in `ingestion/batch/orchestrator/scheduler.py`

### Adding New API Endpoints

1. Create router in `serving/api/routers/`
2. Define response models in `serving/api/models/`
3. Include router in `serving/api/main.py`

## 🔍 Monitoring and Logging

### View Logs

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f fastapi

# Filter by level
docker-compose logs -f | grep ERROR
```

### Database Queries

```bash
# Connect to TimescaleDB
docker-compose exec timescaledb psql -U postgres -d trading

# Example queries
SELECT COUNT(*) FROM price_ticks;
SELECT * FROM technical_indicators ORDER BY timestamp DESC LIMIT 10;
SELECT * FROM daily_candles WHERE ticker = 'AAPL' ORDER BY date DESC LIMIT 5;
```

## ⚙️ Kafka KRaft Mode

The dev stack runs Kafka in KRaft mode (no ZooKeeper required). A single `kafka` container handles both controller and broker roles:

- **Internal controller**: port 9093 (for Raft consensus)
- **Internal broker**: port 29092 (for inter-container communication)
- **External client**: port 9092 (for localhost access)

If you need a custom cluster ID, set `KAFKA_CLUSTER_ID=<uuid>` in your shell before `docker-compose up`. For background on KRaft see the [Confluent guide](https://docs.confluent.io/platform/current/installation/migrate-zk-kraft.html).

## 🚨 Troubleshooting

### Kafka Connection Issues

```bash
# Check Kafka is running
docker-compose ps kafka

# Check Kafka topics
docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Database Connection Issues

```bash
# Check TimescaleDB is running
docker-compose ps timescaledb

# Test connection
docker-compose exec timescaledb psql -U postgres -d trading -c "SELECT 1;"
```

### Memory Issues

If services crash due to memory:

1. Increase Docker memory limit (8GB+ recommended)
2. Reduce `DEFAULT_TICKERS` to fewer stocks
3. Reduce Kafka retention settings

## 📚 Technology Stack

- **Message Queue**: Apache Kafka
- **Time-Series DB**: TimescaleDB (PostgreSQL extension)
- **Data Lake**: MinIO (S3-compatible)
- **Data Warehouse**: PostgreSQL
- **Stream Processing**: Python + Confluent Kafka
- **Batch Processing**: Python + Pandas + PyArrow
- **API Framework**: FastAPI + Uvicorn
- **Visualization**: Grafana
- **Orchestration**: APScheduler
- **Containerization**: Docker + Docker Compose

## 🎯 Next Steps

1. **Add Monitoring**: Integrate Prometheus for metrics collection
2. **Error Handling**: Implement dead letter queues for failed messages
3. **Backtesting**: Add backtesting framework for trading strategies
4. **Feature Store**: Implement proper feature store pattern
5. **Scale to Cloud**: Deploy on Kubernetes
6. **Real-time WebSocket**: Add WebSocket API for live price feeds
7. **Machine Learning**: Integrate ML model training and inference
8. **Authentication**: Add API authentication and rate limiting

## 📄 License

This project is provided as-is for educational and research purposes.

## 🤝 Contributing

Contributions are welcome! Please follow these guidelines:

1. Fork the repository
2. Create a feature branch
3. Follow the existing code style (DRY, KISS, SRP principles)
4. Write tests for new features
5. Submit a pull request

## 📞 Support

For issues and questions:
- Check the troubleshooting section
- Review logs with `docker-compose logs -f`
- Check API documentation at http://localhost:8000/docs

---

**Built with ❤️ following Lambda Architecture principles**

