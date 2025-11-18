"""
Binance WebSocket connector for real-time trades.
Streams individual trade executions.
Source: https://binance-docs.github.io/apidocs/futures/en/#aggregate-trade-streams
"""

import websocket
import json
from datetime import datetime
from typing import Callable, Dict, Any
from common.logger import setup_logger

logger = setup_logger(__name__)


class BinanceTradesWebSocket:
    """WebSocket connector for Binance real-time trades."""
    
    def __init__(self, symbol: str = "btcusdt"):
        """
        Initialize Binance trades WebSocket.
        
        Args:
            symbol: Trading pair in lowercase (e.g., 'btcusdt')
        """
        self.symbol = symbol.lower()
        # Use aggregate trades stream (combines multiple trades at same price)
        self.url = f"wss://fstream.binance.com/ws/{self.symbol}@aggTrade"
        self.ws = None
        logger.info(f"Binance trades WebSocket initialized for {symbol.upper()}")
    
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
                'side': 'sell' if data['m'] else 'buy'  # Taker side
            }
            
            callback(trade)
            
        except Exception as e:
            logger.error(f"Failed to parse trade message", extra={'error': str(e)})
    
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
        logger.info(f"Connected to Binance trades stream for {self.symbol.upper()}")
    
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
        
        logger.info(f"Starting trades stream for {self.symbol.upper()}")
        self.ws.run_forever()
    
    def disconnect(self):
        """Disconnect from WebSocket."""
        if self.ws:
            self.ws.close()
            logger.info("Trades WebSocket disconnected")


if __name__ == "__main__":
    # Test the connector
    def print_trade(trade):
        print(f"Trade: {trade['ticker']} {trade['side'].upper()} {trade['quantity']} @ ${trade['price']}")
    
    connector = BinanceTradesWebSocket("btcusdt")
    connector.connect(print_trade)

