"""
Binance WebSocket connector for real-time kline (candlestick) data.
Streams 1-minute klines for price updates.
Source: https://binance-docs.github.io/apidocs/futures/en/#kline-candlestick-streams
"""

import websocket
import json
from datetime import datetime
from typing import Callable, Dict, Any
from common.logger import setup_logger

logger = setup_logger(__name__)


class BinanceKlineWebSocket:
    """WebSocket connector for Binance real-time kline/candlestick data."""
    
    def __init__(self, symbol: str = "btcusdt", interval: str = "1m"):
        """
        Initialize Binance kline WebSocket.
        
        Args:
            symbol: Trading pair in lowercase (e.g., 'btcusdt')
            interval: Kline interval ('1m', '5m', '15m', '1h', etc.)
        """
        self.symbol = symbol.lower()
        self.interval = interval
        # Use kline stream (updates every second for current candle)
        self.url = f"wss://fstream.binance.com/ws/{self.symbol}@kline_{interval}"
        self.ws = None
        logger.info(f"Binance kline WebSocket initialized for {symbol.upper()} ({interval})")
    
    def on_message(self, ws, message: str, callback: Callable):
        """
        Handle incoming kline message.
        
        Message format:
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
                'source': 'binance_futures'
            }
            
            callback(price_data)
            
        except Exception as e:
            logger.error(f"Failed to parse kline message", extra={'error': str(e)})
    
    def on_error(self, ws, error):
        """Handle errors."""
        logger.error(f"WebSocket error", extra={'error': str(error)})
    
    def on_close(self, ws, close_status_code, close_msg):
        """Handle closure."""
        logger.info(f"WebSocket closed", extra={
            'code': close_status_code,
            'message': close_msg
        })
    
    def on_open(self, ws):
        """Handle connection."""
        logger.info(f"Connected to Binance kline stream for {self.symbol.upper()} ({self.interval})")
    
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
        
        logger.info(f"Starting kline stream for {self.symbol.upper()}")
        self.ws.run_forever()
    
    def disconnect(self):
        """Disconnect from WebSocket."""
        if self.ws:
            self.ws.close()
            logger.info("Kline WebSocket disconnected")


if __name__ == "__main__":
    # Test the connector
    def print_kline(kline):
        status = "CLOSED" if kline['is_closed'] else "UPDATING"
        print(f"[{status}] {kline['ticker']} {kline['interval']}: "
              f"O:{kline['open']:.2f} H:{kline['high']:.2f} L:{kline['low']:.2f} C:{kline['close']:.2f} "
              f"V:{kline['volume']} (Buy:{kline['buy_volume']} Sell:{kline['sell_volume']})")
    
    connector = BinanceKlineWebSocket("btcusdt", "1m")
    connector.connect(print_kline)

