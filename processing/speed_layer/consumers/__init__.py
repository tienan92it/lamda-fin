# Kafka consumers for speed layer - Binance Spot Crypto

# Spot-specific consumers
from processing.speed_layer.consumers.spot_ticker_consumer import SpotTickerConsumer
from processing.speed_layer.consumers.spot_trades_consumer import SpotTradesConsumer
from processing.speed_layer.consumers.spot_orderbook_consumer import SpotOrderBookConsumer

# Generic consumers (work with any data source)
from processing.speed_layer.consumers.analytics_consumer import AnalyticsConsumer

__all__ = [
    # Spot Crypto Consumers
    'SpotTickerConsumer',
    'SpotTradesConsumer',
    'SpotOrderBookConsumer',
    # Generic Consumers
    'AnalyticsConsumer',
]
