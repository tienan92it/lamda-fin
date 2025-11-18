"""
Kafka producer for real-time BTCUSDT prices from Binance Futures.
Uses kline (candlestick) WebSocket stream for 1-minute updates.
"""

from typing import Dict, Any
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_producer, produce_message
from ingestion.streaming.connectors.binance_kline_websocket import BinanceKlineWebSocket

logger = setup_logger(__name__)


class BinancePriceProducer:
    """Produces real-time BTCUSDT price data to Kafka."""
    
    def __init__(self, symbol: str = "BTCUSDT", interval: str = "1m"):
        """
        Initialize Binance price producer.
        
        Args:
            symbol: Trading pair (e.g., 'BTCUSDT')
            interval: Kline interval ('1m', '5m', '15m')
        """
        self.producer = create_producer()
        self.topic = settings.kafka_price_topic  # Use existing price-streaming topic
        self.symbol = symbol
        self.interval = interval
        self.connector = BinanceKlineWebSocket(symbol.lower(), interval)
        self.update_count = 0
        self.closed_candle_count = 0
        logger.info(f"Binance price producer initialized for {symbol} ({interval})")
    
    def send_price_to_kafka(self, price_data: Dict[str, Any]) -> None:
        """
        Send price update to Kafka.
        
        Args:
            price_data: Price data from kline stream
        """
        ticker = price_data.get('ticker')
        if not ticker:
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=price_data
            )
            
            self.update_count += 1
            
            # Log closed candles (complete bars)
            if price_data.get('is_closed'):
                self.closed_candle_count += 1
                logger.info(f"Closed candle #{self.closed_candle_count}", extra={
                    'ticker': ticker,
                    'interval': price_data.get('interval'),
                    'close': price_data.get('close'),
                    'volume': price_data.get('volume'),
                    'buy_volume': price_data.get('buy_volume'),
                    'sell_volume': price_data.get('sell_volume'),
                    'trades': price_data.get('trade_count')
                })
            
            # Log progress every 100 updates
            if self.update_count % 100 == 0:
                logger.info(f"Sent {self.update_count} price updates to Kafka", extra={
                    'ticker': ticker,
                    'topic': self.topic,
                    'closed_candles': self.closed_candle_count
                })
                
        except Exception as e:
            logger.error(f"Failed to send price", extra={'error': str(e)})
    
    def start_streaming(self) -> None:
        """Start streaming prices to Kafka."""
        logger.info(f"Starting Binance price streaming for {self.symbol} ({self.interval}) to topic: {self.topic}")
        logger.info("This will stream LIVE prices from Binance Futures!")
        
        try:
            self.connector.connect(callback=self.send_price_to_kafka)
        except KeyboardInterrupt:
            logger.info("Price streaming stopped by user")
        except Exception as e:
            logger.error(f"Price streaming failed", extra={'error': str(e)})
            raise
        finally:
            self.producer.flush()
            logger.info(f"Producer flushed. Total updates: {self.update_count}, Closed candles: {self.closed_candle_count}")
    
    def __del__(self):
        """Cleanup on deletion."""
        if hasattr(self, 'producer'):
            self.producer.flush()


if __name__ == "__main__":
    import sys
    
    symbol = sys.argv[1] if len(sys.argv) > 1 else "BTCUSDT"
    interval = sys.argv[2] if len(sys.argv) > 2 else "1m"
    
    logger.info(f"Starting Binance LIVE price producer for {symbol} ({interval} candles)")
    producer = BinancePriceProducer(symbol, interval)
    producer.start_streaming()

