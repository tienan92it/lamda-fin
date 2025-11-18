.PHONY: help build up down restart logs clean init-db test

help:
	@echo "Lambda Trading Data Platform - Makefile Commands"
	@echo ""
	@echo "Infrastructure:"
	@echo "  make build       - Build Docker images"
	@echo "  make up          - Start all services"
	@echo "  make down        - Stop all services"
	@echo "  make restart     - Restart all services"
	@echo "  make logs        - View logs (all services)"
	@echo "  make clean       - Remove all containers, volumes, and networks"
	@echo ""
	@echo "Database:"
	@echo "  make init-db     - Initialize database schemas"
	@echo "  make db-shell    - Connect to TimescaleDB shell"
	@echo ""
	@echo "Data Collection:"
	@echo "  make producer-sim     - Start price producer (simulated)"
	@echo "  make producer-binance - Start Binance LIVE price (WebSocket, BTCUSDT)"
	@echo "  make producer-trades  - Start Binance trades stream (WebSocket)"
	@echo "  make producer-orderbook - Start Binance order book stream (WebSocket)"
	@echo "  make consumer-price   - Start price consumer (all sources)"
	@echo "  make consumer-analytics - Start analytics consumer"
	@echo "  make consumer-trades  - Start trades consumer (order flow)"
	@echo "  make consumer-orderbook - Start order book consumer"
	@echo "  make collect-historical - Collect stock data (Alpha Vantage, 5 API calls)"
	@echo "  make collect-crypto   - Collect crypto data (Binance, FREE, no limits!)"
	@echo "  make collect-crypto-intraday - Collect crypto 5m data (last 3 days)"
	@echo "  make scheduler        - Start job scheduler"
	@echo ""
	@echo "Processing:"
	@echo "  make job-aggregation  - Run daily aggregation"
	@echo "  make job-indicators   - Calculate technical indicators"
	@echo "  make job-features     - Build ML features"
	@echo "  make job-quality      - Run data quality checks"
	@echo ""
	@echo "Testing:"
	@echo "  make test        - Run all tests"
	@echo "  make test-unit   - Run unit tests"
	@echo ""
	@echo "Development:"
	@echo "  make shell       - Open Python shell in container"

build:
	docker-compose build

up:
	docker-compose up -d
	@echo "Services started. Waiting for services to be ready..."
	@sleep 10
	@echo "Access points:"
	@echo "  - FastAPI:  http://localhost:8000"
	@echo "  - API Docs: http://localhost:8000/docs"
	@echo "  - Grafana:  http://localhost:3000 (admin/admin)"
	@echo "  - MinIO:    http://localhost:9001 (minioadmin/minioadmin)"

down:
	docker-compose down

restart:
	docker-compose restart

logs:
	docker-compose logs -f

clean:
	docker-compose down -v
	docker system prune -f

init-db:
	docker-compose exec fastapi python -m storage.config.storage_config
	@echo "Database initialized successfully"

db-shell:
	docker-compose exec timescaledb psql -U postgres -d trading

producer-sim:
	docker-compose exec fastapi python -m ingestion.streaming.producers.price_producer --simulated

producer-real:
	docker-compose exec fastapi python -m ingestion.streaming.producers.price_producer

consumer-price:
	docker-compose exec fastapi python -m processing.speed_layer.consumers.price_consumer

consumer-analytics:
	docker-compose exec fastapi python -m processing.speed_layer.consumers.analytics_consumer

consumer-trades:
	@echo "Starting trades consumer (processes real-time trade executions)"
	docker-compose exec fastapi python -m processing.speed_layer.consumers.trades_consumer

consumer-orderbook:
	@echo "Starting order book consumer (processes market depth updates)"
	docker-compose exec fastapi python -m processing.speed_layer.consumers.orderbook_consumer

producer-trades:
	@echo "Starting Binance trades producer (WebSocket stream)"
	docker-compose exec fastapi python -m ingestion.streaming.producers.trades_producer BTCUSDT

producer-orderbook:
	@echo "Starting Binance order book producer (WebSocket stream, 20 levels)"
	docker-compose exec fastapi python -m ingestion.streaming.producers.orderbook_producer BTCUSDT 20

producer-binance:
	@echo "Starting Binance LIVE price producer (WebSocket 1m klines)"
	@echo "This replaces simulated data with real BTCUSDT prices from Binance Futures"
	docker-compose exec fastapi python -m ingestion.streaming.producers.binance_price_producer BTCUSDT 1m

collect-historical:
	@echo "Collecting historical data from Alpha Vantage (5 tickers = ~1 minute with delays)"
	@echo "Note: Free tier allows 5 calls/minute, 25 calls/day"
	docker-compose exec fastapi python -m ingestion.batch.collectors.historical_data_collector --skip-company-info

collect-historical-full:
	@echo "Collecting historical data WITH company info (10 API calls for 5 tickers)"
	@echo "This will take ~2 minutes and use 10 of your 25 daily API calls"
	docker-compose exec fastapi python -m ingestion.batch.collectors.historical_data_collector

collect-crypto:
	@echo "Collecting crypto data from Binance Vision (FREE, no API key needed)"
	@echo "Default: BTCUSDT 1d interval, last 30 days"
	docker-compose exec fastapi python -m ingestion.batch.collectors.binance_collector BTCUSDT 1d 30

collect-crypto-intraday:
	@echo "Collecting crypto intraday data (5-minute klines, last 3 days)"
	docker-compose exec fastapi python -m ingestion.batch.collectors.crypto_intraday_collector 5m 3

scheduler:
	docker-compose exec fastapi python -m ingestion.batch.orchestrator.scheduler

job-aggregation:
	docker-compose exec fastapi python -m processing.batch_layer.jobs.daily_aggregation_job

job-indicators:
	docker-compose exec fastapi python -m processing.batch_layer.jobs.technical_indicators_job

job-features:
	docker-compose exec fastapi python -m processing.batch_layer.transformations.feature_builder

job-quality:
	docker-compose exec fastapi python -m processing.batch_layer.jobs.data_quality_job

test:
	docker-compose exec fastapi pytest tests/ -v

test-unit:
	docker-compose exec fastapi pytest tests/unit/ -v

shell:
	docker-compose exec fastapi python

# Crypto Real-time Streaming
stream-crypto-all:
	@echo "Starting all crypto streams for BTCUSDT (4 terminals needed)"
	@echo "Run these in separate terminals:"
	@echo "  Terminal 1: make producer-trades"
	@echo "  Terminal 2: make producer-orderbook"
	@echo "  Terminal 3: make consumer-trades"
	@echo "  Terminal 4: make consumer-orderbook"

