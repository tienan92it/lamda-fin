"""
Binance Spot WebSocket connector for real-time order book depth.
Streams market depth updates from spot market.
Source: https://binance-docs.github.io/apidocs/spot/en/#partial-book-depth-streams
"""

import websocket
import json
from datetime import datetime
from typing import Callable, Dict, Any, List
from common.logger import setup_logger

logger = setup_logger(__name__)


class BinanceSpotOrderBookWebSocket:
    """WebSocket connector for Binance Spot order book depth."""
    
    def __init__(self, symbol: str = "btcusdt", levels: int = 20):
        """
        Initialize Binance spot depth WebSocket.
        
        Args:
            symbol: Trading pair in lowercase
            levels: Depth levels (5, 10, or 20)
        """
        self.symbol = symbol.lower()
        self.levels = levels
        # Spot WebSocket endpoint for partial depth (updates every 100ms)
        self.url = f"wss://stream.binance.com:9443/ws/{self.symbol}@depth{levels}@100ms"
        self.ws = None
        logger.info(f"Binance SPOT orderbook WebSocket initialized for {symbol.upper()} ({levels} levels)")
    
    def parse_orderbook(self, data: Dict) -> Dict[str, Any]:
        """
        Parse order book message.
        
        Spot depth message format:
        {
          "lastUpdateId": 160,
          "bids": [
            ["0.0024", "10"]
          ],
          "asks": [
            ["0.0026", "100"]
          ]
        }
        """
        bids = [[float(p), float(q)] for p, q in data.get('bids', data.get('b', []))]
        asks = [[float(p), float(q)] for p, q in data.get('asks', data.get('a', []))]
        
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
            'timestamp': datetime.utcnow().isoformat(),
            'ticker': self.symbol.upper(),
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
            'imbalance': imbalance,
            'source': 'binance_spot'
        }
    
    def on_message(self, ws, message: str, callback: Callable):
        """Handle incoming message."""
        try:
            data = json.loads(message)
            orderbook = self.parse_orderbook(data)
            callback(orderbook)
        except Exception as e:
            logger.error(f"Failed to parse spot orderbook", extra={'error': str(e)})
    
    def on_error(self, ws, error):
        """Handle errors."""
        logger.error(f"Spot orderbook WebSocket error", extra={'error': str(error)})
    
    def on_close(self, ws, close_status_code, close_msg):
        """Handle closure."""
        logger.info("Spot orderbook WebSocket closed")
    
    def on_open(self, ws):
        """Handle connection."""
        logger.info(f"Connected to Binance SPOT depth stream for {self.symbol.upper()}")
    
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
        
        logger.info(f"Starting SPOT depth stream for {self.symbol.upper()}")
        self.ws.run_forever()
    
    def disconnect(self):
        """Disconnect from WebSocket."""
        if self.ws:
            self.ws.close()
            logger.info("Spot order book WebSocket disconnected")


class BinanceSpotMultiOrderBookWebSocket:
    """WebSocket connector for multiple Binance Spot orderbook streams."""
    
    def __init__(self, symbols: List[str], levels: int = 20):
        """
        Initialize multi-symbol spot orderbook WebSocket.
        
        Args:
            symbols: List of trading pairs
            levels: Depth levels (5, 10, or 20)
        """
        self.symbols = [s.lower() for s in symbols]
        self.levels = levels
        
        # Combined streams URL
        streams = "/".join([f"{s}@depth{levels}@100ms" for s in self.symbols])
        self.url = f"wss://stream.binance.com:9443/stream?streams={streams}"
        self.ws = None
        logger.info(f"Binance SPOT multi-orderbook WebSocket initialized for {len(symbols)} symbols")
    
    def parse_orderbook(self, data: Dict, symbol: str) -> Dict[str, Any]:
        """Parse order book from combined stream."""
        bids = [[float(p), float(q)] for p, q in data.get('bids', data.get('b', []))]
        asks = [[float(p), float(q)] for p, q in data.get('asks', data.get('a', []))]
        
        bids.sort(key=lambda x: x[0], reverse=True)
        asks.sort(key=lambda x: x[0])
        
        best_bid = bids[0][0] if bids else 0
        best_ask = asks[0][0] if asks else 0
        mid_price = (best_bid + best_ask) / 2 if best_bid and best_ask else 0
        spread = best_ask - best_bid if best_ask and best_bid else 0
        spread_pct = (spread / mid_price * 100) if mid_price > 0 else 0
        
        bid_vol_l1_5 = sum(q for _, q in bids[:5])
        ask_vol_l1_5 = sum(q for _, q in asks[:5])
        
        total_bid_vol = sum(q for _, q in bids)
        total_ask_vol = sum(q for _, q in asks)
        imbalance = ((total_bid_vol - total_ask_vol) / 
                     (total_bid_vol + total_ask_vol) 
                     if (total_bid_vol + total_ask_vol) > 0 else 0)
        
        return {
            'timestamp': datetime.utcnow().isoformat(),
            'ticker': symbol.upper(),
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
            'imbalance': imbalance,
            'source': 'binance_spot'
        }
    
    def on_message(self, ws, message: str, callback: Callable):
        """Handle incoming message from combined stream."""
        try:
            data = json.loads(message)
            stream_name = data.get('stream', '')
            stream_data = data.get('data', data)
            
            # Extract symbol from stream name (e.g., "btcusdt@depth20@100ms")
            symbol = stream_name.split('@')[0] if '@' in stream_name else self.symbols[0]
            
            orderbook = self.parse_orderbook(stream_data, symbol)
            callback(orderbook)
        except Exception as e:
            logger.error(f"Failed to parse spot multi-orderbook", extra={'error': str(e)})
    
    def on_error(self, ws, error):
        """Handle errors."""
        logger.error(f"Spot multi-orderbook WebSocket error", extra={'error': str(error)})
    
    def on_close(self, ws, close_status_code, close_msg):
        """Handle closure."""
        logger.info("Spot multi-orderbook WebSocket closed")
    
    def on_open(self, ws):
        """Handle connection."""
        logger.info(f"Connected to Binance SPOT combined depth stream for {len(self.symbols)} symbols")
    
    def connect(self, callback: Callable[[Dict[str, Any]], None]) -> None:
        """Start streaming orderbook for all symbols."""
        websocket.enableTrace(False)
        
        self.ws = websocket.WebSocketApp(
            self.url,
            on_open=self.on_open,
            on_message=lambda ws, msg: self.on_message(ws, msg, callback),
            on_error=self.on_error,
            on_close=self.on_close
        )
        
        logger.info(f"Starting SPOT combined depth stream for {self.symbols}")
        self.ws.run_forever()
    
    def disconnect(self):
        """Disconnect from WebSocket."""
        if self.ws:
            self.ws.close()


if __name__ == "__main__":
    import sys
    
    def print_orderbook(ob):
        print(f"{ob['ticker']} - Bid: ${ob['best_bid_price']:.2f} Ask: ${ob['best_ask_price']:.2f} "
              f"Spread: ${ob['spread']:.2f} ({ob['spread_pct']:.4f}%) Imbalance: {ob['imbalance']:.3f}")
    
    symbol = sys.argv[1] if len(sys.argv) > 1 else "btcusdt"
    
    if len(sys.argv) > 2 and sys.argv[2] == "multi":
        symbols = ["btcusdt", "ethusdt", "bnbusdt"]
        connector = BinanceSpotMultiOrderBookWebSocket(symbols, levels=20)
    else:
        connector = BinanceSpotOrderBookWebSocket(symbol, levels=20)
    
    connector.connect(print_orderbook)

