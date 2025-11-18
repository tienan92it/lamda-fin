"""
Binance WebSocket connector for real-time order book depth.
Streams market depth updates.
Source: https://binance-docs.github.io/apidocs/futures/en/#partial-book-depth-streams
"""

import websocket
import json
from datetime import datetime
from typing import Callable, Dict, Any
from common.logger import setup_logger

logger = setup_logger(__name__)


class BinanceOrderBookWebSocket:
    """WebSocket connector for Binance order book depth."""
    
    def __init__(self, symbol: str = "btcusdt", levels: int = 20):
        """
        Initialize Binance depth WebSocket.
        
        Args:
            symbol: Trading pair in lowercase
            levels: Depth levels (5, 10, or 20)
        """
        self.symbol = symbol.lower()
        self.levels = levels
        # Use partial depth stream for efficiency (updates every 100ms or 250ms)
        self.url = f"wss://fstream.binance.com/ws/{self.symbol}@depth{levels}@100ms"
        self.ws = None
        logger.info(f"Binance orderbook WebSocket initialized for {symbol.upper()} ({levels} levels)")
    
    def parse_orderbook(self, data: Dict) -> Dict[str, Any]:
        """
        Parse order book message.
        
        Message format:
        {
          "e": "depthUpdate",
          "E": 123456789,     // Event time
          "T": 123456788,     // Transaction time
          "s": "BTCUSDT",
          "U": 157,           // First update ID
          "u": 160,           // Final update ID
          "pu": 149,          // Previous final update ID
          "b": [              // Bids
            ["0.0024", "10"]  // [Price, Quantity]
          ],
          "a": [              // Asks
            ["0.0026", "100"]
          ]
        }
        """
        bids = [[float(p), float(q)] for p, q in data.get('b', [])]
        asks = [[float(p), float(q)] for p, q in data.get('a', [])]
        
        # Sort: bids descending, asks ascending
        bids.sort(key=lambda x: x[0], reverse=True)
        asks.sort(key=lambda x: x[0])
        
        # Calculate metrics
        best_bid = bids[0][0] if bids else 0
        best_ask = asks[0][0] if asks else 0
        mid_price = (best_bid + best_ask) / 2 if best_bid and best_ask else 0
        spread = best_ask - best_bid if best_ask and best_bid else 0
        spread_pct = (spread / mid_price * 100) if mid_price > 0 else 0
        
        # Aggregate volume in top 5 levels
        bid_vol_l1_5 = sum(q for _, q in bids[:5])
        ask_vol_l1_5 = sum(q for _, q in asks[:5])
        
        # Order book imbalance
        total_bid_vol = sum(q for _, q in bids)
        total_ask_vol = sum(q for _, q in asks)
        imbalance = ((total_bid_vol - total_ask_vol) / 
                     (total_bid_vol + total_ask_vol) 
                     if (total_bid_vol + total_ask_vol) > 0 else 0)
        
        return {
            'timestamp': datetime.fromtimestamp(data['E'] / 1000).isoformat(),
            'ticker': data['s'],
            'best_bid_price': best_bid,
            'best_bid_volume': bids[0][1] if bids else 0,
            'best_ask_price': best_ask,
            'best_ask_volume': asks[0][1] if asks else 0,
            'bid_volume_l1_5': bid_vol_l1_5,
            'ask_volume_l1_5': ask_vol_l1_5,
            'bid_prices': [p for p, _ in bids],
            'bid_volumes': [q for _, q in bids],
            'ask_prices': [p for p, _ in asks],
            'ask_volumes': [q for _, q in asks],
            'spread': spread,
            'spread_pct': spread_pct,
            'mid_price': mid_price,
            'imbalance': imbalance
        }
    
    def on_message(self, ws, message: str, callback: Callable):
        """Handle incoming message."""
        try:
            data = json.loads(message)
            orderbook = self.parse_orderbook(data)
            callback(orderbook)
        except Exception as e:
            logger.error(f"Failed to parse orderbook", extra={'error': str(e)})
    
    def on_error(self, ws, error):
        """Handle errors."""
        logger.error(f"WebSocket error", extra={'error': str(error)})
    
    def on_close(self, ws, close_status_code, close_msg):
        """Handle closure."""
        logger.info("WebSocket closed")
    
    def on_open(self, ws):
        """Handle connection."""
        logger.info(f"Connected to Binance depth stream for {self.symbol.upper()}")
    
    def connect(self, callback: Callable[[Dict[str, Any]], None]) -> None:
        """Start streaming order book updates."""
        websocket.enableTrace(False)
        
        self.ws = websocket.WebSocketApp(
            self.url,
            on_open=self.on_open,
            on_message=lambda ws, msg: self.on_message(ws, msg, callback),
            on_error=self.on_error,
            on_close=self.on_close
        )
        
        self.ws.run_forever()
    
    def disconnect(self):
        """Disconnect from WebSocket."""
        if self.ws:
            self.ws.close()
            logger.info("Order book WebSocket disconnected")


if __name__ == "__main__":
    # Test the connector
    def print_orderbook(ob):
        print(f"{ob['ticker']} - Bid: ${ob['best_bid_price']} Ask: ${ob['best_ask_price']} "
              f"Spread: ${ob['spread']:.2f} ({ob['spread_pct']:.4f}%) Imbalance: {ob['imbalance']:.3f}")
    
    connector = BinanceOrderBookWebSocket("btcusdt", levels=20)
    connector.connect(print_orderbook)

