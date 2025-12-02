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
	@echo "Data Collection (Futures):"
	@echo "  make producer-sim     - Start price producer (simulated)"
	@echo "  make producer-binance - Start Binance Futures price (WebSocket, BTCUSDT)"
	@echo "  make producer-trades  - Start Binance Futures trades stream"
	@echo "  make producer-orderbook - Start Binance Futures order book stream"
	@echo ""
	@echo "Data Collection (Spot):"
	@echo "  make producer-spot    - Start Binance SPOT price (single symbol)"
	@echo "  make producer-spot-multi - Start SPOT price for all symbols"
	@echo "  make producer-spot-trades - Start SPOT trades stream"
	@echo "  make producer-spot-trades-multi - Start SPOT trades for all symbols"
	@echo "  make producer-spot-orderbook - Start SPOT orderbook stream"
	@echo "  make producer-spot-orderbook-multi - Start SPOT orderbook for all symbols"
	@echo ""
	@echo "Consumers:"
	@echo "  make consumer-price   - Start price consumer (all sources)"
	@echo "  make consumer-analytics - Start analytics consumer"
	@echo "  make consumer-trades  - Start trades consumer (order flow)"
	@echo "  make consumer-orderbook - Start order book consumer"
	@echo ""
	@echo "Batch Collection:"
	@echo "  make collect-historical - Collect stock data (Alpha Vantage)"
	@echo "  make collect-crypto   - Collect crypto futures data (Binance)"
	@echo "  make collect-crypto-spot - Collect crypto spot data (30 days)"
	@echo "  make collect-crypto-spot-historical - Collect 1 year spot data"
	@echo "  make collect-crypto-spot-update - Incremental spot data update"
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
	@echo ""
	@echo "Monitoring:"
	@echo "  make monitor-kafka   - Kafka health check + open dashboard"
	@echo "  make monitor-metrics - Check Prometheus metrics"
	@echo "  make monitor-flow    - Data flow statistics"
	@echo ""
	@echo "Troubleshooting:"
	@echo "  make wait-kafka      - Wait for Kafka to be ready"
	@echo "  make check-health    - Check health of all services"
	@echo "  make diagnose-kafka  - Detailed Kafka diagnostics"
	@echo "  make fix-kafka       - Attempt to fix Kafka connection issues"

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
	@echo "  - Prometheus: http://localhost:9090"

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

# Spot Consumers
consumer-spot-ticker:
	@echo "Starting spot ticker consumer (1-second price updates)"
	docker-compose exec fastapi python -m processing.speed_layer.consumers.spot_ticker_consumer

consumer-spot-trades:
	@echo "Starting spot trades consumer (order flow analysis)"
	docker-compose exec fastapi python -m processing.speed_layer.consumers.spot_trades_consumer

consumer-spot-orderbook:
	@echo "Starting spot orderbook consumer (market depth snapshots)"
	docker-compose exec fastapi python -m processing.speed_layer.consumers.spot_orderbook_consumer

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

producer-spot:
	@echo "Starting Binance SPOT price producer (WebSocket 1m klines)"
	docker-compose exec fastapi python -m ingestion.streaming.producers.binance_spot_price_producer BTCUSDT 1m

producer-spot-multi:
	@echo "Starting Binance SPOT multi-symbol price producer (all spot symbols)"
	docker-compose exec fastapi python -m ingestion.streaming.producers.binance_spot_price_producer multi 1m db

producer-spot-trades:
	@echo "Starting Binance SPOT trades producer (WebSocket stream)"
	docker-compose exec fastapi python -m ingestion.streaming.producers.binance_spot_trades_producer BTCUSDT

producer-spot-trades-multi:
	@echo "Starting Binance SPOT multi-symbol trades producer"
	docker-compose exec fastapi python -m ingestion.streaming.producers.binance_spot_trades_producer multi db

producer-spot-orderbook:
	@echo "Starting Binance SPOT orderbook producer (20 levels)"
	docker-compose exec fastapi python -m ingestion.streaming.producers.binance_spot_orderbook_producer BTCUSDT 20

producer-spot-orderbook-multi:
	@echo "Starting Binance SPOT multi-symbol orderbook producer"
	docker-compose exec fastapi python -m ingestion.streaming.producers.binance_spot_orderbook_producer multi 20 db

# Spot Ticker Streaming (1-second updates)
producer-spot-ticker:
	@echo "Starting Binance SPOT ticker producer (price updates every second)"
	docker-compose exec fastapi python -m ingestion.streaming.producers.binance_spot_ticker_producer BTCUSDT

producer-spot-ticker-multi:
	@echo "Starting Binance SPOT multi-symbol ticker producer (all configured symbols)"
	docker-compose exec fastapi python -m ingestion.streaming.producers.binance_spot_ticker_producer multi db

producer-spot-ticker-all:
	@echo "Starting Binance SPOT all-tickers producer (filtered by database)"
	docker-compose exec fastapi python -m ingestion.streaming.producers.binance_spot_ticker_producer all db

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

collect-crypto-spot:
	@echo "Collecting crypto spot data from Binance Vision (FREE)"
	@echo "Default: All spot tickers, 1d interval, last 30 days"
	docker-compose exec fastapi python -m ingestion.batch.collectors.crypto_spot_historical_collector 30

collect-crypto-spot-historical:
	@echo "Collecting 1 year of crypto spot data (this will take a while)"
	docker-compose exec fastapi python -m ingestion.batch.collectors.crypto_spot_historical_collector 365

collect-crypto-spot-update:
	@echo "Running incremental update for crypto spot data"
	docker-compose exec fastapi python -m ingestion.batch.collectors.crypto_spot_historical_collector update

job-crypto-spot:
	@echo "Running crypto spot daily job"
	docker-compose exec fastapi python -m processing.batch_layer.jobs.crypto_spot_daily_job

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

# Monitoring
monitor-kafka:
	@echo "Opening Kafka monitoring dashboard..."
	@echo "URL: http://localhost:3000/d/kafka-monitoring"
	@echo ""
	@echo "Quick Kafka health check:"
	@docker-compose exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092 > /dev/null 2>&1 && echo "✅ Kafka broker is UP" || echo "❌ Kafka broker is DOWN"
	@echo ""
	@echo "Topics:"
	@docker-compose exec kafka kafka-topics --list --bootstrap-server localhost:9092 | grep -v "^_"
	@echo ""
	@echo "Consumer Groups:"
	@docker-compose exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list

monitor-metrics:
	@echo "Checking Prometheus metrics..."
	@curl -s http://localhost:9308/metrics | grep kafka_brokers || echo "Kafka Exporter not responding"
	@echo ""
	@echo "Prometheus targets:"
	@curl -s http://localhost:9090/api/v1/targets 2>/dev/null | python -m json.tool | grep -A 2 "kafka" || echo "Check http://localhost:9090"

monitor-flow:
	@echo "📊 Data Flow (Last 5 minutes):"
	@docker-compose exec timescaledb psql -U postgres -d trading -c "SELECT 'Price Ticks' as type, COUNT(*) FROM price_ticks WHERE timestamp >= NOW() - INTERVAL '5 minutes' UNION ALL SELECT 'Trades', COUNT(*) FROM trades WHERE timestamp >= NOW() - INTERVAL '5 minutes' UNION ALL SELECT 'Order Book', COUNT(*) FROM orderbook_snapshots WHERE timestamp >= NOW() - INTERVAL '5 minutes';"

# Crypto Real-time Streaming
stream-crypto-all:
	@echo "Starting all crypto streams for BTCUSDT (4 terminals needed)"
	@echo "Run these in separate terminals:"
	@echo "  Terminal 1: make producer-trades"
	@echo "  Terminal 2: make producer-orderbook"
	@echo "  Terminal 3: make consumer-trades"
	@echo "  Terminal 4: make consumer-orderbook"

# Troubleshooting
wait-kafka:
	@echo "⏳ Waiting for Kafka to be ready..."
	@./scripts/wait_for_kafka.sh

check-health:
	@echo "🏥 Health Check Summary"
	@echo "======================"
	@echo ""
	@echo "📊 Service Status:"
	@docker-compose ps
	@echo ""
	@echo "🔧 Kafka Health:"
	@docker-compose exec -T kafka kafka-broker-api-versions --bootstrap-server localhost:9092 > /dev/null 2>&1 && echo "✅ Kafka is UP" || echo "❌ Kafka is DOWN"
	@echo ""
	@echo "🗄️  TimescaleDB Health:"
	@docker-compose exec -T timescaledb pg_isready -U postgres > /dev/null 2>&1 && echo "✅ TimescaleDB is UP" || echo "❌ TimescaleDB is DOWN"
	@echo ""
	@echo "💾 MinIO Health:"
	@curl -sf http://localhost:9000/minio/health/live > /dev/null 2>&1 && echo "✅ MinIO is UP" || echo "❌ MinIO is DOWN"
	@echo ""
	@echo "🌐 FastAPI Health:"
	@curl -sf http://localhost:8000/health > /dev/null 2>&1 && echo "✅ FastAPI is UP" || echo "❌ FastAPI is DOWN"

diagnose-kafka:
	@echo "🔍 Kafka Diagnostics"
	@echo "===================="
	@echo ""
	@echo "1. Container Status:"
	@docker-compose ps kafka kafka-controller
	@echo ""
	@echo "2. Kafka Logs (last 20 lines):"
	@docker-compose logs --tail=20 kafka
	@echo ""
	@echo "3. Topics:"
	@docker-compose exec -T kafka kafka-topics --list --bootstrap-server localhost:9092 2>/dev/null || echo "❌ Cannot connect to Kafka"
	@echo ""
	@echo "4. Consumer Groups:"
	@docker-compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list 2>/dev/null || echo "❌ Cannot connect to Kafka"
	@echo ""
	@echo "5. Network Test (from fastapi container):"
	@docker-compose exec -T fastapi ping -c 2 kafka 2>/dev/null && echo "✅ Can reach kafka hostname" || echo "❌ Cannot reach kafka hostname"

fix-kafka:
	@echo "🔧 Attempting to fix Kafka connection issues..."
	@echo ""
	@echo "Step 1: Restarting Kafka services..."
	@docker-compose restart kafka-controller kafka
	@echo ""
	@echo "Step 2: Waiting 15 seconds for startup..."
	@sleep 15
	@echo ""
	@echo "Step 3: Testing connection..."
	@$(MAKE) wait-kafka
	@echo ""
	@echo "✅ Fix complete! Try your producers/consumers again."

