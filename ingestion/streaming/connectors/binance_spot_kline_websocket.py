"""
Binance Spot WebSocket connector for real-time kline (candlestick) data.
Streams klines for spot market price updates.
Source: https://binance-docs.github.io/apidocs/spot/en/#kline-candlestick-streams
"""

import websocket
import json
from datetime import datetime
from typing import Callable, Dict, Any, List, Optional
from common.logger import setup_logger

logger = setup_logger(__name__)


class BinanceSpotKlineWebSocket:
    """WebSocket connector for Binance Spot real-time kline/candlestick data."""
    
    def __init__(self, symbol: str = "btcusdt", interval: str = "1m"):
        """
        Initialize Binance spot kline WebSocket.
        
        Args:
            symbol: Trading pair in lowercase (e.g., 'btcusdt')
            interval: Kline interval ('1m', '5m', '15m', '1h', etc.)
        """
        self.symbol = symbol.lower()
        self.interval = interval
        # Spot WebSocket endpoint (different from futures)
        self.url = f"wss://stream.binance.com:9443/ws/{self.symbol}@kline_{interval}"
        self.ws = None
        logger.info(f"Binance SPOT kline WebSocket initialized for {symbol.upper()} ({interval})")
    
    def on_message(self, ws, message: str, callback: Callable):
        """
        Handle incoming kline message.
        
        Message format (same as futures):
        {
          "e": "kline",
          "E": 123456789,
          "s": "BTCUSDT",
          "k": {
            "t": 123400000,    // Kline start time
            "T": 123460000,    // Kline close time
            "s": "BTCUSDT",    // Symbol
            "i": "1m",         // Interval
            "f": 100,          // First trade ID
            "L": 200,          // Last trade ID
            "o": "0.0010",     // Open price
            "c": "0.0020",     // Close price
            "h": "0.0025",     // High price
            "l": "0.0015",     // Low price
            "v": "1000",       // Base asset volume
            "n": 100,          // Number of trades
            "x": false,        // Is this kline closed?
            "q": "1.0000",     // Quote asset volume
            "V": "500",        // Taker buy base asset volume
            "Q": "0.500",      // Taker buy quote asset volume
            "B": "123456"      // Ignore
          }
        }
        """
        try:
            data = json.loads(message)
            kline = data.get('k', {})
            
            # Transform to our price schema
            price_data = {
                'timestamp': datetime.fromtimestamp(kline['t'] / 1000).isoformat(),
                'ticker': kline['s'],
                'open': float(kline['o']),
                'high': float(kline['h']),
                'low': float(kline['l']),
                'close': float(kline['c']),
                'volume': int(float(kline['v'])),
                'is_closed': kline['x'],  # True when candle completes
                'trade_count': int(kline['n']),
                'buy_volume': int(float(kline['V'])),  # Taker buy volume
                'sell_volume': int(float(kline['v'])) - int(float(kline['V'])),  # Total - buy
                'interval': kline['i'],
                'source': 'binance_spot'
            }
            
            callback(price_data)
            
        except Exception as e:
            logger.error(f"Failed to parse spot kline message", extra={'error': str(e)})
    
    def on_error(self, ws, error):
        """Handle errors."""
        logger.error(f"Spot WebSocket error", extra={'error': str(error)})
    
    def on_close(self, ws, close_status_code, close_msg):
        """Handle closure."""
        logger.info(f"Spot WebSocket closed", extra={
            'code': close_status_code,
            'message': close_msg
        })
    
    def on_open(self, ws):
        """Handle connection."""
        logger.info(f"Connected to Binance SPOT kline stream for {self.symbol.upper()} ({self.interval})")
    
    def connect(self, callback: Callable[[Dict[str, Any]], None]) -> None:
        """
        Connect and start streaming klines.
        
        Args:
            callback: Function to call with each kline update
        """
        websocket.enableTrace(False)
        
        self.ws = websocket.WebSocketApp(
            self.url,
            on_open=self.on_open,
            on_message=lambda ws, msg: self.on_message(ws, msg, callback),
            on_error=self.on_error,
            on_close=self.on_close
        )
        
        logger.info(f"Starting SPOT kline stream for {self.symbol.upper()}")
        self.ws.run_forever()
    
    def disconnect(self):
        """Disconnect from WebSocket."""
        if self.ws:
            self.ws.close()
            logger.info("Spot kline WebSocket disconnected")


class BinanceSpotMultiKlineWebSocket:
    """WebSocket connector for multiple Binance Spot kline streams."""
    
    def __init__(self, symbols: List[str], interval: str = "1m"):
        """
        Initialize multi-symbol spot kline WebSocket.
        
        Args:
            symbols: List of trading pairs (e.g., ['btcusdt', 'ethusdt'])
            interval: Kline interval
        """
        self.symbols = [s.lower() for s in symbols]
        self.interval = interval
        
        # Combined streams URL
        streams = "/".join([f"{s}@kline_{interval}" for s in self.symbols])
        self.url = f"wss://stream.binance.com:9443/stream?streams={streams}"
        self.ws = None
        logger.info(f"Binance SPOT multi-kline WebSocket initialized for {len(symbols)} symbols ({interval})")
    
    def on_message(self, ws, message: str, callback: Callable):
        """Handle incoming kline message from combined stream."""
        try:
            data = json.loads(message)
            # Combined stream wraps data in {"stream": "...", "data": {...}}
            stream_data = data.get('data', data)
            kline = stream_data.get('k', {})
            
            price_data = {
                'timestamp': datetime.fromtimestamp(kline['t'] / 1000).isoformat(),
                'ticker': kline['s'],
                'open': float(kline['o']),
                'high': float(kline['h']),
                'low': float(kline['l']),
                'close': float(kline['c']),
                'volume': int(float(kline['v'])),
                'is_closed': kline['x'],
                'trade_count': int(kline['n']),
                'buy_volume': int(float(kline['V'])),
                'sell_volume': int(float(kline['v'])) - int(float(kline['V'])),
                'interval': kline['i'],
                'source': 'binance_spot'
            }
            
            callback(price_data)
            
        except Exception as e:
            logger.error(f"Failed to parse spot multi-kline message", extra={'error': str(e)})
    
    def on_error(self, ws, error):
        """Handle errors."""
        logger.error(f"Spot multi-stream WebSocket error", extra={'error': str(error)})
    
    def on_close(self, ws, close_status_code, close_msg):
        """Handle closure."""
        logger.info("Spot multi-stream WebSocket closed")
    
    def on_open(self, ws):
        """Handle connection."""
        logger.info(f"Connected to Binance SPOT combined stream for {len(self.symbols)} symbols")
    
    def connect(self, callback: Callable[[Dict[str, Any]], None]) -> None:
        """Start streaming klines for all symbols."""
        websocket.enableTrace(False)
        
        self.ws = websocket.WebSocketApp(
            self.url,
            on_open=self.on_open,
            on_message=lambda ws, msg: self.on_message(ws, msg, callback),
            on_error=self.on_error,
            on_close=self.on_close
        )
        
        logger.info(f"Starting SPOT combined stream for {self.symbols}")
        self.ws.run_forever()
    
    def disconnect(self):
        """Disconnect from WebSocket."""
        if self.ws:
            self.ws.close()


if __name__ == "__main__":
    import sys
    
    # Test single symbol
    def print_kline(kline):
        status = "CLOSED" if kline['is_closed'] else "UPDATING"
        print(f"[{status}] {kline['ticker']} {kline['interval']}: "
              f"O:{kline['open']:.2f} H:{kline['high']:.2f} L:{kline['low']:.2f} C:{kline['close']:.2f} "
              f"V:{kline['volume']} (Buy:{kline['buy_volume']} Sell:{kline['sell_volume']})")
    
    symbol = sys.argv[1] if len(sys.argv) > 1 else "btcusdt"
    
    if len(sys.argv) > 2 and sys.argv[2] == "multi":
        # Test multi-symbol
        symbols = ["btcusdt", "ethusdt", "bnbusdt"]
        connector = BinanceSpotMultiKlineWebSocket(symbols, "1m")
    else:
        connector = BinanceSpotKlineWebSocket(symbol, "1m")
    
    connector.connect(print_kline)

