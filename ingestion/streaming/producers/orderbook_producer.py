"""
Kafka producer for real-time order book from Binance.
"""

from typing import Dict, Any
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_producer, produce_message
from ingestion.streaming.connectors.binance_orderbook_websocket import BinanceOrderBookWebSocket

logger = setup_logger(__name__)


class OrderBookProducer:
    """Produces order book data to Kafka."""
    
    def __init__(self, symbol: str = "BTCUSDT", levels: int = 20):
        """Initialize order book producer."""
        self.producer = create_producer()
        self.topic = "orderbook-stream"
        self.symbol = symbol
        self.connector = BinanceOrderBookWebSocket(symbol.lower(), levels)
        self.update_count = 0
        logger.info(f"Order book producer initialized for {symbol}")
    
    def send_orderbook_to_kafka(self, orderbook_data: Dict[str, Any]) -> None:
        """Send order book snapshot to Kafka."""
        ticker = orderbook_data.get('ticker')
        if not ticker:
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=orderbook_data
            )
            
            self.update_count += 1
            
            if self.update_count % 100 == 0:
                logger.info(f"Sent {self.update_count} orderbook updates to Kafka", extra={
                    'ticker': ticker,
                    'topic': self.topic,
                    'spread': orderbook_data.get('spread'),
                    'imbalance': orderbook_data.get('imbalance')
                })
                
        except Exception as e:
            logger.error(f"Failed to send orderbook", extra={'error': str(e)})
    
    def start_streaming(self) -> None:
        """Start streaming order book to Kafka."""
        logger.info(f"Starting orderbook streaming for {self.symbol} to topic: {self.topic}")
        
        try:
            self.connector.connect(callback=self.send_orderbook_to_kafka)
        except KeyboardInterrupt:
            logger.info("Order book streaming stopped by user")
        except Exception as e:
            logger.error(f"Order book streaming failed", extra={'error': str(e)})
            raise
        finally:
            self.producer.flush()
            logger.info(f"Producer flushed. Total updates sent: {self.update_count}")
    
    def __del__(self):
        """Cleanup on deletion."""
        if hasattr(self, 'producer'):
            self.producer.flush()


if __name__ == "__main__":
    import sys
    
    symbol = sys.argv[1] if len(sys.argv) > 1 else "BTCUSDT"
    levels = int(sys.argv[2]) if len(sys.argv) > 2 else 20
    
    logger.info(f"Starting Binance order book producer for {symbol} ({levels} levels)")
    producer = OrderBookProducer(symbol, levels)
    producer.start_streaming()

