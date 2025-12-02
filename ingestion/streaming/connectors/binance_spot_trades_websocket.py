"""
Binance Spot WebSocket connector for real-time trades.
Streams individual trade executions from spot market.
Source: https://binance-docs.github.io/apidocs/spot/en/#aggregate-trade-streams
"""

import websocket
import json
from datetime import datetime
from typing import Callable, Dict, Any, List
from common.logger import setup_logger

logger = setup_logger(__name__)


class BinanceSpotTradesWebSocket:
    """WebSocket connector for Binance Spot real-time trades."""
    
    def __init__(self, symbol: str = "btcusdt"):
        """
        Initialize Binance spot trades WebSocket.
        
        Args:
            symbol: Trading pair in lowercase (e.g., 'btcusdt')
        """
        self.symbol = symbol.lower()
        # Spot WebSocket endpoint for aggregate trades
        self.url = f"wss://stream.binance.com:9443/ws/{self.symbol}@aggTrade"
        self.ws = None
        logger.info(f"Binance SPOT trades WebSocket initialized for {symbol.upper()}")
    
    def on_message(self, ws, message: str, callback: Callable):
        """
        Handle incoming trade message.
        
        Message format:
        {
          "e": "aggTrade",
          "E": 123456789,     // Event time
          "s": "BTCUSDT",     // Symbol
          "a": 26129,         // Aggregate trade ID
          "p": "0.001",       // Price
          "q": "100",         // Quantity
          "f": 100,           // First trade ID
          "l": 105,           // Last trade ID
          "T": 123456785,     // Trade time
          "m": true           // Is buyer maker?
        }
        """
        try:
            data = json.loads(message)
            
            # Transform to our schema
            trade = {
                'timestamp': datetime.fromtimestamp(data['T'] / 1000).isoformat(),
                'ticker': data['s'],
                'trade_id': int(data['a']),
                'price': float(data['p']),
                'quantity': float(data['q']),
                'quote_quantity': float(data['p']) * float(data['q']),
                'is_buyer_maker': data['m'],
                'side': 'sell' if data['m'] else 'buy',  # Taker side
                'source': 'binance_spot'
            }
            
            callback(trade)
            
        except Exception as e:
            logger.error(f"Failed to parse spot trade message", extra={'error': str(e)})
    
    def on_error(self, ws, error):
        """Handle errors."""
        logger.error(f"Spot trades WebSocket error", extra={'error': str(error)})
    
    def on_close(self, ws, close_status_code, close_msg):
        """Handle closure."""
        logger.info(f"Spot trades WebSocket closed", extra={
            'code': close_status_code,
            'message': close_msg
        })
    
    def on_open(self, ws):
        """Handle connection."""
        logger.info(f"Connected to Binance SPOT trades stream for {self.symbol.upper()}")
    
    def connect(self, callback: Callable[[Dict[str, Any]], None]) -> None:
        """
        Connect and start streaming trades.
        
        Args:
            callback: Function to call with each trade
        """
        websocket.enableTrace(False)
        
        self.ws = websocket.WebSocketApp(
            self.url,
            on_open=self.on_open,
            on_message=lambda ws, msg: self.on_message(ws, msg, callback),
            on_error=self.on_error,
            on_close=self.on_close
        )
        
        logger.info(f"Starting SPOT trades stream for {self.symbol.upper()}")
        self.ws.run_forever()
    
    def disconnect(self):
        """Disconnect from WebSocket."""
        if self.ws:
            self.ws.close()
            logger.info("Spot trades WebSocket disconnected")


class BinanceSpotMultiTradesWebSocket:
    """WebSocket connector for multiple Binance Spot trade streams."""
    
    def __init__(self, symbols: List[str]):
        """
        Initialize multi-symbol spot trades WebSocket.
        
        Args:
            symbols: List of trading pairs (e.g., ['btcusdt', 'ethusdt'])
        """
        self.symbols = [s.lower() for s in symbols]
        
        # Combined streams URL
        streams = "/".join([f"{s}@aggTrade" for s in self.symbols])
        self.url = f"wss://stream.binance.com:9443/stream?streams={streams}"
        self.ws = None
        logger.info(f"Binance SPOT multi-trades WebSocket initialized for {len(symbols)} symbols")
    
    def on_message(self, ws, message: str, callback: Callable):
        """Handle incoming trade message from combined stream."""
        try:
            data = json.loads(message)
            # Combined stream wraps data
            stream_data = data.get('data', data)
            
            trade = {
                'timestamp': datetime.fromtimestamp(stream_data['T'] / 1000).isoformat(),
                'ticker': stream_data['s'],
                'trade_id': int(stream_data['a']),
                'price': float(stream_data['p']),
                'quantity': float(stream_data['q']),
                'quote_quantity': float(stream_data['p']) * float(stream_data['q']),
                'is_buyer_maker': stream_data['m'],
                'side': 'sell' if stream_data['m'] else 'buy',
                'source': 'binance_spot'
            }
            
            callback(trade)
            
        except Exception as e:
            logger.error(f"Failed to parse spot multi-trade message", extra={'error': str(e)})
    
    def on_error(self, ws, error):
        """Handle errors."""
        logger.error(f"Spot multi-trades WebSocket error", extra={'error': str(error)})
    
    def on_close(self, ws, close_status_code, close_msg):
        """Handle closure."""
        logger.info("Spot multi-trades WebSocket closed")
    
    def on_open(self, ws):
        """Handle connection."""
        logger.info(f"Connected to Binance SPOT combined trades stream for {len(self.symbols)} symbols")
    
    def connect(self, callback: Callable[[Dict[str, Any]], None]) -> None:
        """Start streaming trades for all symbols."""
        websocket.enableTrace(False)
        
        self.ws = websocket.WebSocketApp(
            self.url,
            on_open=self.on_open,
            on_message=lambda ws, msg: self.on_message(ws, msg, callback),
            on_error=self.on_error,
            on_close=self.on_close
        )
        
        logger.info(f"Starting SPOT combined trades stream for {self.symbols}")
        self.ws.run_forever()
    
    def disconnect(self):
        """Disconnect from WebSocket."""
        if self.ws:
            self.ws.close()


if __name__ == "__main__":
    import sys
    
    def print_trade(trade):
        print(f"Trade: {trade['ticker']} {trade['side'].upper()} {trade['quantity']:.6f} @ ${trade['price']:.2f}")
    
    symbol = sys.argv[1] if len(sys.argv) > 1 else "btcusdt"
    
    if len(sys.argv) > 2 and sys.argv[2] == "multi":
        symbols = ["btcusdt", "ethusdt", "bnbusdt"]
        connector = BinanceSpotMultiTradesWebSocket(symbols)
    else:
        connector = BinanceSpotTradesWebSocket(symbol)
    
    connector.connect(print_trade)

