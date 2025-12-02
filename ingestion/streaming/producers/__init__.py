# Kafka producers for Binance Spot real-time streaming
from ingestion.streaming.producers.binance_spot_price_producer import (
    BinanceSpotPriceProducer,
    BinanceSpotMultiPriceProducer
)
from ingestion.streaming.producers.binance_spot_trades_producer import (
    BinanceSpotTradesProducer,
    BinanceSpotMultiTradesProducer
)
from ingestion.streaming.producers.binance_spot_orderbook_producer import (
    BinanceSpotOrderBookProducer,
    BinanceSpotMultiOrderBookProducer
)
from ingestion.streaming.producers.binance_spot_ticker_producer import (
    BinanceSpotTickerProducer,
    BinanceSpotMultiTickerProducer,
    BinanceSpotAllTickersProducer
)

__all__ = [
    # Price/Kline Producers
    'BinanceSpotPriceProducer',
    'BinanceSpotMultiPriceProducer',
    # Trades Producers
    'BinanceSpotTradesProducer',
    'BinanceSpotMultiTradesProducer',
    # OrderBook Producers
    'BinanceSpotOrderBookProducer',
    'BinanceSpotMultiOrderBookProducer',
    # Ticker Producers (1-second updates)
    'BinanceSpotTickerProducer',
    'BinanceSpotMultiTickerProducer',
    'BinanceSpotAllTickersProducer',
]
