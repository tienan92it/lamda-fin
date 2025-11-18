"""
Kafka producer for real-time trades from Binance.
"""

from typing import Dict, Any
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_producer, produce_message
from ingestion.streaming.connectors.binance_trades_websocket import BinanceTradesWebSocket

logger = setup_logger(__name__)


class TradesProducer:
    """Produces trade data to Kafka."""
    
    def __init__(self, symbol: str = "BTCUSDT"):
        """Initialize trades producer."""
        self.producer = create_producer()
        self.topic = "trades-stream"
        self.symbol = symbol
        self.connector = BinanceTradesWebSocket(symbol.lower())
        self.trade_count = 0
        logger.info(f"Trades producer initialized for {symbol}")
    
    def send_trade_to_kafka(self, trade_data: Dict[str, Any]) -> None:
        """Send trade to Kafka."""
        ticker = trade_data.get('ticker')
        if not ticker:
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=trade_data
            )
            
            self.trade_count += 1
            
            if self.trade_count % 100 == 0:
                logger.info(f"Sent {self.trade_count} trades to Kafka", extra={
                    'ticker': ticker,
                    'topic': self.topic
                })
                
        except Exception as e:
            logger.error(f"Failed to send trade", extra={'error': str(e)})
    
    def start_streaming(self) -> None:
        """Start streaming trades to Kafka."""
        logger.info(f"Starting trades streaming for {self.symbol} to topic: {self.topic}")
        
        try:
            self.connector.connect(callback=self.send_trade_to_kafka)
        except KeyboardInterrupt:
            logger.info("Trades streaming stopped by user")
        except Exception as e:
            logger.error(f"Trades streaming failed", extra={'error': str(e)})
            raise
        finally:
            self.producer.flush()
            logger.info(f"Producer flushed. Total trades sent: {self.trade_count}")
    
    def __del__(self):
        """Cleanup on deletion."""
        if hasattr(self, 'producer'):
            self.producer.flush()


if __name__ == "__main__":
    import sys
    
    symbol = sys.argv[1] if len(sys.argv) > 1 else "BTCUSDT"
    
    logger.info(f"Starting Binance trades producer for {symbol}")
    producer = TradesProducer(symbol)
    producer.start_streaming()

