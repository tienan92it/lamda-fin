# WebSocket connectors for Binance Spot real-time data
from ingestion.streaming.connectors.binance_spot_kline_websocket import BinanceSpotKlineWebSocket
from ingestion.streaming.connectors.binance_spot_trades_websocket import (
    BinanceSpotTradesWebSocket,
    BinanceSpotMultiTradesWebSocket
)
from ingestion.streaming.connectors.binance_spot_orderbook_websocket import (
    BinanceSpotOrderBookWebSocket,
    BinanceSpotMultiOrderBookWebSocket
)
from ingestion.streaming.connectors.binance_spot_ticker_websocket import (
    BinanceSpotTickerWebSocket,
    BinanceSpotMultiTickerWebSocket,
    BinanceSpotAllTickersWebSocket
)

__all__ = [
    # Kline/Price WebSocket
    'BinanceSpotKlineWebSocket',
    # Trades WebSocket
    'BinanceSpotTradesWebSocket',
    'BinanceSpotMultiTradesWebSocket',
    # OrderBook WebSocket
    'BinanceSpotOrderBookWebSocket',
    'BinanceSpotMultiOrderBookWebSocket',
    # Ticker WebSocket (1-second updates)
    'BinanceSpotTickerWebSocket',
    'BinanceSpotMultiTickerWebSocket',
    'BinanceSpotAllTickersWebSocket',
]
