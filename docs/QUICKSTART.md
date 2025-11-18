# Quick Start Guide

Get the Lambda Trading Data Platform up and running in 5 minutes!

## Prerequisites

- Docker and Docker Compose installed
- 8GB+ RAM available
- Terminal/Command prompt

## 🚀 5-Minute Setup

### Step 1: Start the Infrastructure (2 minutes)

```bash
# Navigate to the project directory
cd lambda-fin

# Start all services
docker-compose up -d

# Wait for services to start (about 30 seconds)
# Check status
docker-compose ps
```

All services should show as "Up".

### Step 2: Initialize the Database (30 seconds)

```bash
# Initialize database schemas
docker-compose exec fastapi python -m storage.config.storage_config
```

### Step 3: Start Data Streaming (1 minute)

Open **3 terminal windows** and run these commands:

**Terminal 1 - Start Price Producer (Simulated Data)**:
```bash
docker-compose exec fastapi python -m ingestion.streaming.producers.price_producer --simulated
```

**Terminal 2 - Start Price Consumer**:
```bash
docker-compose exec fastapi python -m processing.speed_layer.consumers.price_consumer
```

**Terminal 3 - Start Analytics Consumer**:
```bash
docker-compose exec fastapi python -m processing.speed_layer.consumers.analytics_consumer
```

You should see logs showing price data being processed in real-time!

### Step 4: Collect Historical Data (1 minute)

In a new terminal:

```bash
# Collect last 30 days of historical data
docker-compose exec fastapi python -m ingestion.batch.collectors.historical_data_collector
```

This will collect data for AAPL, GOOGL, MSFT, AMZN, and TSLA.

### Step 5: Calculate Indicators (30 seconds)

```bash
# Calculate technical indicators
docker-compose exec fastapi python -m processing.batch_layer.jobs.technical_indicators_job
```

## 🎉 You're Ready!

### Access the Platform

1. **API Documentation**: http://localhost:8000/docs
   - Try the interactive API endpoints
   - Example: `/api/v1/prices/AAPL/current`

2. **Grafana Dashboard**: http://localhost:3000
   - Login: `admin` / `admin`
   - Navigate to "Trading Data Platform - Real-time Dashboard"
   - Watch real-time price charts and indicators

3. **MinIO Console**: http://localhost:9001
   - Login: `minioadmin` / `minioadmin`
   - Browse your data lake

## 📊 Try Some API Calls

```bash
# Get current price
curl http://localhost:8000/api/v1/prices/AAPL/current

# Get latest 10 prices
curl "http://localhost:8000/api/v1/prices/AAPL/latest?limit=10"

# Get technical indicators
curl http://localhost:8000/api/v1/indicators/AAPL/latest

# Get daily candles
curl "http://localhost:8000/api/v1/prices/AAPL/daily?limit=5"
```

## 🛑 Stop Everything

```bash
# Stop all services
docker-compose down

# Stop and remove all data (clean slate)
docker-compose down -v
```

## 🐛 Troubleshooting

### Services won't start?

```bash
# Check logs
docker-compose logs -f

# Restart a specific service
docker-compose restart kafka
```

### No data showing up?

1. Make sure all 3 consumers are running
2. Wait 60 seconds for first data collection cycle
3. Check producer logs for errors

### Can't connect to API?

```bash
# Check if FastAPI is running
docker-compose ps fastapi

# View FastAPI logs
docker-compose logs -f fastapi
```

## 📚 Next Steps

- Read the full [README.md](README.md) for detailed documentation
- Customize tickers in `.env` file
- Explore the API at http://localhost:8000/docs
- Create custom Grafana dashboards
- Run batch jobs for more indicators

## 💡 Tips

- **Real Data**: Remove `--simulated` flag to use real Yahoo Finance data
- **More Tickers**: Edit `DEFAULT_TICKERS` in `.env`
- **Scheduled Jobs**: Run `make scheduler` to automate batch processing
- **Monitor Everything**: Use Grafana to visualize all your data

---

Happy Trading! 📈

