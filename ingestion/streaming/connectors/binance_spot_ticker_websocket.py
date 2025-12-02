"""
Binance Spot WebSocket connector for real-time ticker updates.
Provides price updates every second via mini ticker or individual ticker streams.
Source: https://binance-docs.github.io/apidocs/spot/en/#individual-symbol-mini-ticker-stream
        https://binance-docs.github.io/apidocs/spot/en/#individual-symbol-ticker-streams
"""

import websocket
import json
from datetime import datetime
from typing import Callable, Dict, Any, List
from common.logger import setup_logger

logger = setup_logger(__name__)


class BinanceSpotTickerWebSocket:
    """
    WebSocket connector for Binance Spot real-time ticker data.
    Updates every second with current price, volume, and 24h stats.
    """
    
    def __init__(self, symbol: str = "btcusdt", use_mini: bool = True):
        """
        Initialize Binance spot ticker WebSocket.
        
        Args:
            symbol: Trading pair in lowercase (e.g., 'btcusdt')
            use_mini: Use mini ticker (smaller payload, faster) vs full ticker
        """
        self.symbol = symbol.lower()
        self.use_mini = use_mini
        
        # Mini ticker is lighter weight, full ticker has more data
        stream_type = "miniTicker" if use_mini else "ticker"
        self.url = f"wss://stream.binance.com:9443/ws/{self.symbol}@{stream_type}"
        self.ws = None
        logger.info(f"Binance SPOT ticker WebSocket initialized for {symbol.upper()} ({'mini' if use_mini else 'full'})")
    
    def on_message(self, ws, message: str, callback: Callable):
        """
        Handle incoming ticker message.
        
        Mini Ticker format (updates every second):
        {
          "e": "24hrMiniTicker",
          "E": 123456789,     // Event time
          "s": "BTCUSDT",     // Symbol
          "c": "0.0025",      // Close price (current price)
          "o": "0.0010",      // Open price (24h)
          "h": "0.0025",      // High price (24h)
          "l": "0.0010",      // Low price (24h)
          "v": "10000",       // Total traded base asset volume (24h)
          "q": "18"           // Total traded quote asset volume (24h)
        }
        
        Full Ticker format (updates every second):
        {
          "e": "24hrTicker",
          "E": 123456789,
          "s": "BTCUSDT",
          "p": "0.0015",      // Price change
          "P": "250.00",      // Price change percent
          "w": "0.0018",      // Weighted average price
          "x": "0.0009",      // First trade(F)-1 price
          "c": "0.0025",      // Last price
          "Q": "10",          // Last quantity
          "b": "0.0024",      // Best bid price
          "B": "10",          // Best bid quantity
          "a": "0.0026",      // Best ask price
          "A": "100",         // Best ask quantity
          "o": "0.0010",      // Open price
          "h": "0.0025",      // High price
          "l": "0.0010",      // Low price
          "v": "10000",       // Total traded base asset volume
          "q": "18",          // Total traded quote asset volume
          "O": 0,             // Statistics open time
          "C": 86400000,      // Statistics close time
          "F": 0,             // First trade ID
          "L": 18150,         // Last trade Id
          "n": 18151          // Total number of trades
        }
        """
        try:
            data = json.loads(message)
            
            # Transform to our price schema
            price_data = {
                'timestamp': datetime.fromtimestamp(data['E'] / 1000).isoformat(),
                'ticker': data['s'],
                'close': float(data['c']),  # Current/last price
                'open': float(data['o']),   # 24h open
                'high': float(data['h']),   # 24h high
                'low': float(data['l']),    # 24h low
                'volume': float(data['v']), # 24h volume (base)
                'quote_volume': float(data['q']),  # 24h volume (quote)
                'source': 'binance_spot_ticker'
            }
            
            # Add extra fields for full ticker
            if not self.use_mini and 'p' in data:
                price_data.update({
                    'price_change': float(data['p']),
                    'price_change_pct': float(data['P']),
                    'weighted_avg_price': float(data['w']),
                    'best_bid': float(data['b']),
                    'best_bid_qty': float(data['B']),
                    'best_ask': float(data['a']),
                    'best_ask_qty': float(data['A']),
                    'trade_count': int(data['n'])
                })
            
            callback(price_data)
            
        except Exception as e:
            logger.error(f"Failed to parse spot ticker message", extra={'error': str(e)})
    
    def on_error(self, ws, error):
        """Handle errors."""
        logger.error(f"Spot ticker WebSocket error", extra={'error': str(error)})
    
    def on_close(self, ws, close_status_code, close_msg):
        """Handle closure."""
        logger.info(f"Spot ticker WebSocket closed", extra={
            'code': close_status_code,
            'message': close_msg
        })
    
    def on_open(self, ws):
        """Handle connection."""
        logger.info(f"Connected to Binance SPOT ticker stream for {self.symbol.upper()}")
    
    def connect(self, callback: Callable[[Dict[str, Any]], None]) -> None:
        """
        Connect and start streaming ticker updates.
        
        Args:
            callback: Function to call with each ticker update (every ~1 second)
        """
        websocket.enableTrace(False)
        
        self.ws = websocket.WebSocketApp(
            self.url,
            on_open=self.on_open,
            on_message=lambda ws, msg: self.on_message(ws, msg, callback),
            on_error=self.on_error,
            on_close=self.on_close
        )
        
        logger.info(f"Starting SPOT ticker stream for {self.symbol.upper()} (updates every second)")
        self.ws.run_forever()
    
    def disconnect(self):
        """Disconnect from WebSocket."""
        if self.ws:
            self.ws.close()
            logger.info("Spot ticker WebSocket disconnected")


class BinanceSpotMultiTickerWebSocket:
    """WebSocket connector for multiple Binance Spot ticker streams."""
    
    def __init__(self, symbols: List[str], use_mini: bool = True):
        """
        Initialize multi-symbol spot ticker WebSocket.
        
        Args:
            symbols: List of trading pairs (e.g., ['btcusdt', 'ethusdt'])
            use_mini: Use mini ticker vs full ticker
        """
        self.symbols = [s.lower() for s in symbols]
        self.use_mini = use_mini
        
        stream_type = "miniTicker" if use_mini else "ticker"
        streams = "/".join([f"{s}@{stream_type}" for s in self.symbols])
        self.url = f"wss://stream.binance.com:9443/stream?streams={streams}"
        self.ws = None
        logger.info(f"Binance SPOT multi-ticker WebSocket initialized for {len(symbols)} symbols")
    
    def on_message(self, ws, message: str, callback: Callable):
        """Handle incoming ticker message from combined stream."""
        try:
            data = json.loads(message)
            stream_data = data.get('data', data)
            
            price_data = {
                'timestamp': datetime.fromtimestamp(stream_data['E'] / 1000).isoformat(),
                'ticker': stream_data['s'],
                'close': float(stream_data['c']),
                'open': float(stream_data['o']),
                'high': float(stream_data['h']),
                'low': float(stream_data['l']),
                'volume': float(stream_data['v']),
                'quote_volume': float(stream_data['q']),
                'source': 'binance_spot_ticker'
            }
            
            if not self.use_mini and 'p' in stream_data:
                price_data.update({
                    'price_change': float(stream_data['p']),
                    'price_change_pct': float(stream_data['P']),
                    'weighted_avg_price': float(stream_data['w']),
                    'best_bid': float(stream_data['b']),
                    'best_bid_qty': float(stream_data['B']),
                    'best_ask': float(stream_data['a']),
                    'best_ask_qty': float(stream_data['A']),
                    'trade_count': int(stream_data['n'])
                })
            
            callback(price_data)
            
        except Exception as e:
            logger.error(f"Failed to parse spot multi-ticker message", extra={'error': str(e)})
    
    def on_error(self, ws, error):
        """Handle errors."""
        logger.error(f"Spot multi-ticker WebSocket error", extra={'error': str(error)})
    
    def on_close(self, ws, close_status_code, close_msg):
        """Handle closure."""
        logger.info("Spot multi-ticker WebSocket closed")
    
    def on_open(self, ws):
        """Handle connection."""
        logger.info(f"Connected to Binance SPOT combined ticker stream for {len(self.symbols)} symbols")
    
    def connect(self, callback: Callable[[Dict[str, Any]], None]) -> None:
        """Start streaming ticker updates for all symbols."""
        websocket.enableTrace(False)
        
        self.ws = websocket.WebSocketApp(
            self.url,
            on_open=self.on_open,
            on_message=lambda ws, msg: self.on_message(ws, msg, callback),
            on_error=self.on_error,
            on_close=self.on_close
        )
        
        logger.info(f"Starting SPOT combined ticker stream for {self.symbols}")
        self.ws.run_forever()
    
    def disconnect(self):
        """Disconnect from WebSocket."""
        if self.ws:
            self.ws.close()


class BinanceSpotAllTickersWebSocket:
    """
    WebSocket connector for ALL Binance Spot tickers.
    Receives updates for all trading pairs every second.
    """
    
    def __init__(self, use_mini: bool = True):
        """
        Initialize all-tickers WebSocket.
        
        Args:
            use_mini: Use mini ticker (recommended for all tickers)
        """
        self.use_mini = use_mini
        stream_type = "!miniTicker@arr" if use_mini else "!ticker@arr"
        self.url = f"wss://stream.binance.com:9443/ws/{stream_type}"
        self.ws = None
        logger.info(f"Binance SPOT all-tickers WebSocket initialized ({'mini' if use_mini else 'full'})")
    
    def on_message(self, ws, message: str, callback: Callable):
        """Handle incoming array of ticker messages."""
        try:
            tickers = json.loads(message)
            
            for data in tickers:
                price_data = {
                    'timestamp': datetime.fromtimestamp(data['E'] / 1000).isoformat(),
                    'ticker': data['s'],
                    'close': float(data['c']),
                    'open': float(data['o']),
                    'high': float(data['h']),
                    'low': float(data['l']),
                    'volume': float(data['v']),
                    'quote_volume': float(data['q']),
                    'source': 'binance_spot_ticker'
                }
                callback(price_data)
            
        except Exception as e:
            logger.error(f"Failed to parse all-tickers message", extra={'error': str(e)})
    
    def on_error(self, ws, error):
        """Handle errors."""
        logger.error(f"All-tickers WebSocket error", extra={'error': str(error)})
    
    def on_close(self, ws, close_status_code, close_msg):
        """Handle closure."""
        logger.info("All-tickers WebSocket closed")
    
    def on_open(self, ws):
        """Handle connection."""
        logger.info("Connected to Binance SPOT all-tickers stream")
    
    def connect(self, callback: Callable[[Dict[str, Any]], None]) -> None:
        """Start streaming all ticker updates."""
        websocket.enableTrace(False)
        
        self.ws = websocket.WebSocketApp(
            self.url,
            on_open=self.on_open,
            on_message=lambda ws, msg: self.on_message(ws, msg, callback),
            on_error=self.on_error,
            on_close=self.on_close
        )
        
        logger.info("Starting SPOT all-tickers stream (updates every second)")
        self.ws.run_forever()
    
    def disconnect(self):
        """Disconnect from WebSocket."""
        if self.ws:
            self.ws.close()


if __name__ == "__main__":
    import sys
    
    def print_ticker(ticker):
        print(f"{ticker['ticker']}: ${ticker['close']:.2f} "
              f"(24h: O:{ticker['open']:.2f} H:{ticker['high']:.2f} L:{ticker['low']:.2f} V:{ticker['volume']:.0f})")
    
    symbol = sys.argv[1] if len(sys.argv) > 1 else "btcusdt"
    
    if symbol == "all":
        # All tickers stream
        connector = BinanceSpotAllTickersWebSocket(use_mini=True)
    elif len(sys.argv) > 2 and sys.argv[2] == "multi":
        # Multi-symbol
        symbols = ["btcusdt", "ethusdt", "bnbusdt"]
        connector = BinanceSpotMultiTickerWebSocket(symbols, use_mini=True)
    else:
        # Single symbol
        use_mini = "--full" not in sys.argv
        connector = BinanceSpotTickerWebSocket(symbol, use_mini=use_mini)
    
    connector.connect(print_ticker)

