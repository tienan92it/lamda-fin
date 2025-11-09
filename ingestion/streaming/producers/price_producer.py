"""
Kafka producer for real-time price streaming.
Sends price data to Kafka topics.
"""

from typing import List, Dict, Any
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_producer, produce_message
from ingestion.streaming.connectors.api_connector import YahooFinanceConnector, SimulatedDataConnector

logger = setup_logger(__name__)


class PriceProducer:
    """Produces price data to Kafka."""
    
    def __init__(self, use_simulated: bool = False):
        """
        Initialize the price producer.
        
        Args:
            use_simulated: Whether to use simulated data instead of real API
        """
        self.producer = create_producer()
        self.topic = settings.kafka_price_topic
        
        # Choose connector based on configuration
        if use_simulated:
            self.connector = SimulatedDataConnector()
            logger.info("Using simulated data connector")
        else:
            self.connector = YahooFinanceConnector()
            logger.info("Using Yahoo Finance connector")
    
    def send_price_to_kafka(self, price_data: Dict[str, Any]) -> None:
        """
        Send a single price record to Kafka.
        
        Args:
            price_data: Price data dictionary
        """
        ticker = price_data.get('ticker')
        if not ticker:
            logger.warning("Price data missing ticker, skipping")
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=price_data
            )
            logger.debug(f"Sent price to Kafka", extra={
                'ticker': ticker,
                'topic': self.topic,
                'price': price_data.get('close')
            })
        except Exception as e:
            logger.error(f"Failed to send price to Kafka", extra={
                'ticker': ticker,
                'error': str(e)
            })
    
    def send_batch_to_kafka(self, prices: List[Dict[str, Any]]) -> None:
        """
        Send a batch of price records to Kafka.
        
        Args:
            prices: List of price data dictionaries
        """
        for price_data in prices:
            self.send_price_to_kafka(price_data)
        
        # Flush to ensure all messages are sent
        self.producer.flush()
        
        logger.info(f"Sent batch of {len(prices)} prices to Kafka", extra={
            'topic': self.topic,
            'count': len(prices)
        })
    
    def start_streaming(self, interval: int = None) -> None:
        """
        Start streaming prices to Kafka.
        
        Args:
            interval: Polling interval in seconds (defaults to config value)
        """
        logger.info(f"Starting price streaming to topic: {self.topic}")
        
        try:
            # Use the connector's stream method with our callback
            self.connector.stream_prices(
                callback=self.send_batch_to_kafka,
                interval=interval
            )
        except KeyboardInterrupt:
            logger.info("Price streaming stopped by user")
        except Exception as e:
            logger.error(f"Price streaming failed", extra={'error': str(e)})
            raise
        finally:
            self.producer.flush()
            logger.info("Producer flushed and closed")
    
    def __del__(self):
        """Cleanup on deletion."""
        if hasattr(self, 'producer'):
            self.producer.flush()


if __name__ == "__main__":
    # Example usage - use simulated data by default for testing
    import sys
    
    use_simulated = "--simulated" in sys.argv or "--sim" in sys.argv
    
    producer = PriceProducer(use_simulated=use_simulated)
    
    if use_simulated:
        logger.info("Starting with SIMULATED data (for testing)")
    else:
        logger.info("Starting with REAL Yahoo Finance data")
    
    producer.start_streaming()

