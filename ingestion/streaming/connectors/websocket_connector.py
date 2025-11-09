"""
WebSocket connector for real-time streaming data.
Placeholder for WebSocket-based data sources.
"""

import websocket
import json
from typing import Callable, Dict, Any
from common.logger import setup_logger

logger = setup_logger(__name__)


class WebSocketConnector:
    """Generic WebSocket connector for streaming data."""
    
    def __init__(self, url: str):
        """
        Initialize WebSocket connector.
        
        Args:
            url: WebSocket URL to connect to
        """
        self.url = url
        self.ws = None
        logger.info(f"WebSocket connector initialized for {url}")
    
    def on_message(self, ws, message: str, callback: Callable):
        """
        Handle incoming WebSocket messages.
        
        Args:
            ws: WebSocket instance
            message: Received message
            callback: Function to call with parsed data
        """
        try:
            data = json.loads(message)
            callback(data)
        except json.JSONDecodeError as e:
            logger.error(f"Failed to parse WebSocket message", extra={'error': str(e)})
    
    def on_error(self, ws, error):
        """
        Handle WebSocket errors.
        
        Args:
            ws: WebSocket instance
            error: Error that occurred
        """
        logger.error(f"WebSocket error", extra={'error': str(error)})
    
    def on_close(self, ws, close_status_code, close_msg):
        """
        Handle WebSocket closure.
        
        Args:
            ws: WebSocket instance
            close_status_code: Status code
            close_msg: Close message
        """
        logger.info(f"WebSocket connection closed", extra={
            'status_code': close_status_code,
            'message': close_msg
        })
    
    def on_open(self, ws):
        """
        Handle WebSocket connection opening.
        
        Args:
            ws: WebSocket instance
        """
        logger.info("WebSocket connection opened")
    
    def connect(self, message_callback: Callable[[Dict[str, Any]], None]) -> None:
        """
        Connect to WebSocket and start receiving messages.
        
        Args:
            message_callback: Function to call with each message
        """
        websocket.enableTrace(False)
        
        self.ws = websocket.WebSocketApp(
            self.url,
            on_open=self.on_open,
            on_message=lambda ws, msg: self.on_message(ws, msg, message_callback),
            on_error=self.on_error,
            on_close=self.on_close
        )
        
        # Run forever
        self.ws.run_forever()
    
    def disconnect(self) -> None:
        """Disconnect from WebSocket."""
        if self.ws:
            self.ws.close()
            logger.info("WebSocket disconnected")


# Example: Finnhub WebSocket connector (requires API key)
class FinnhubWebSocketConnector(WebSocketConnector):
    """WebSocket connector for Finnhub real-time trades."""
    
    def __init__(self, api_key: str):
        """
        Initialize Finnhub WebSocket connector.
        
        Args:
            api_key: Finnhub API key
        """
        url = f"wss://ws.finnhub.io?token={api_key}"
        super().__init__(url)
        self.subscribed_symbols = []
    
    def subscribe(self, symbol: str) -> None:
        """
        Subscribe to a symbol.
        
        Args:
            symbol: Stock symbol to subscribe to
        """
        if self.ws and self.ws.sock and self.ws.sock.connected:
            subscribe_msg = json.dumps({'type': 'subscribe', 'symbol': symbol})
            self.ws.send(subscribe_msg)
            self.subscribed_symbols.append(symbol)
            logger.info(f"Subscribed to {symbol}")
    
    def unsubscribe(self, symbol: str) -> None:
        """
        Unsubscribe from a symbol.
        
        Args:
            symbol: Stock symbol to unsubscribe from
        """
        if self.ws and self.ws.sock and self.ws.sock.connected:
            unsubscribe_msg = json.dumps({'type': 'unsubscribe', 'symbol': symbol})
            self.ws.send(unsubscribe_msg)
            if symbol in self.subscribed_symbols:
                self.subscribed_symbols.remove(symbol)
            logger.info(f"Unsubscribed from {symbol}")

