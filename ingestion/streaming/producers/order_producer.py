"""
Kafka producer for order flow data.
Simulates order book and trade data for testing.
"""

import random
from datetime import datetime
from typing import Dict, Any
import time
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_producer, produce_message

logger = setup_logger(__name__)


class OrderProducer:
    """Produces simulated order flow data to Kafka."""
    
    def __init__(self):
        """Initialize the order producer."""
        self.producer = create_producer()
        self.topic = settings.kafka_order_topic
        self.tickers = settings.ticker_list
        logger.info(f"Order producer initialized for topic: {self.topic}")
    
    def generate_order(self, ticker: str, base_price: float) -> Dict[str, Any]:
        """
        Generate a simulated order.
        
        Args:
            ticker: Stock ticker symbol
            base_price: Base price for the order
            
        Returns:
            Order data dictionary
        """
        order_types = ['bid', 'ask', 'trade']
        order_type = random.choice(order_types)
        
        # Generate price with spread
        if order_type == 'bid':
            price = base_price * random.uniform(0.995, 0.999)
        elif order_type == 'ask':
            price = base_price * random.uniform(1.001, 1.005)
        else:  # trade
            price = base_price * random.uniform(0.998, 1.002)
        
        order = {
            'timestamp': datetime.now().isoformat(),
            'ticker': ticker,
            'order_type': order_type,
            'price': round(price, 2),
            'quantity': random.randint(100, 10000),
            'side': random.choice(['buy', 'sell']),
            'source': 'simulated'
        }
        
        return order
    
    def send_order_to_kafka(self, order_data: Dict[str, Any]) -> None:
        """
        Send an order to Kafka.
        
        Args:
            order_data: Order data dictionary
        """
        ticker = order_data.get('ticker')
        if not ticker:
            logger.warning("Order data missing ticker, skipping")
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=order_data
            )
            logger.debug(f"Sent order to Kafka", extra={
                'ticker': ticker,
                'order_type': order_data.get('order_type'),
                'price': order_data.get('price')
            })
        except Exception as e:
            logger.error(f"Failed to send order to Kafka", extra={
                'ticker': ticker,
                'error': str(e)
            })
    
    def start_streaming(self, interval: float = 1.0) -> None:
        """
        Start streaming simulated orders to Kafka.
        
        Args:
            interval: Time between order batches in seconds
        """
        logger.info(f"Starting order streaming to topic: {self.topic}")
        
        # Base prices for simulation
        base_prices = {
            'AAPL': 150.0,
            'GOOGL': 140.0,
            'MSFT': 330.0,
            'AMZN': 145.0,
            'TSLA': 240.0
        }
        
        try:
            while True:
                # Generate orders for each ticker
                for ticker in self.tickers:
                    base_price = base_prices.get(ticker, 100.0)
                    
                    # Generate multiple orders per ticker
                    num_orders = random.randint(1, 5)
                    for _ in range(num_orders):
                        order = self.generate_order(ticker, base_price)
                        self.send_order_to_kafka(order)
                    
                    # Update base price with random walk
                    base_prices[ticker] *= random.uniform(0.999, 1.001)
                
                # Flush messages
                self.producer.flush()
                
                # Wait before next batch
                time.sleep(interval)
                
        except KeyboardInterrupt:
            logger.info("Order streaming stopped by user")
        except Exception as e:
            logger.error(f"Order streaming failed", extra={'error': str(e)})
            raise
        finally:
            self.producer.flush()
            logger.info("Producer flushed and closed")
    
    def __del__(self):
        """Cleanup on deletion."""
        if hasattr(self, 'producer'):
            self.producer.flush()


if __name__ == "__main__":
    producer = OrderProducer()
    producer.start_streaming()

