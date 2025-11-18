"""
Kafka consumer for processing real-time order book updates.
Stores order book snapshots for market microstructure analysis.
"""

from datetime import datetime
from typing import Dict, Any
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_consumer, consume_messages
from common.utils.db_utils import db_manager

logger = setup_logger(__name__)


class OrderBookConsumer:
    """Consumes and processes real-time order book data."""
    
    def __init__(self):
        """Initialize the order book consumer."""
        self.consumer = create_consumer(
            group_id='orderbook-consumer-group',
            topics=['orderbook-stream']
        )
        
        self.snapshot_count = 0
        logger.info("Order book consumer initialized")
    
    def process_orderbook_message(self, key: str, value: Dict[str, Any]) -> None:
        """Process a single order book message."""
        try:
            ticker = value.get('ticker')
            timestamp_str = value.get('timestamp')
            
            if not all([ticker, timestamp_str]):
                return
            
            timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            
            # Save order book snapshot
            self.save_orderbook(value, timestamp)
            
            self.snapshot_count += 1
            
            if self.snapshot_count % 100 == 0:
                logger.info(f"Processed {self.snapshot_count} orderbook snapshots", extra={
                    'ticker': ticker,
                    'spread': value.get('spread'),
                    'spread_pct': value.get('spread_pct'),
                    'imbalance': value.get('imbalance')
                })
            
        except Exception as e:
            logger.error(f"Failed to process orderbook", extra={'error': str(e)})
    
    def save_orderbook(self, orderbook: Dict[str, Any], timestamp: datetime) -> None:
        """Save order book snapshot to database."""
        try:
            record = {
                'timestamp': timestamp,
                'ticker': orderbook['ticker'],
                'best_bid_price': orderbook.get('best_bid_price'),
                'best_bid_volume': orderbook.get('best_bid_volume'),
                'best_ask_price': orderbook.get('best_ask_price'),
                'best_ask_volume': orderbook.get('best_ask_volume'),
                'bid_volume_l1_5': orderbook.get('bid_volume_l1_5'),
                'ask_volume_l1_5': orderbook.get('ask_volume_l1_5'),
                'bid_prices': orderbook.get('bid_prices', []),
                'bid_volumes': orderbook.get('bid_volumes', []),
                'ask_prices': orderbook.get('ask_prices', []),
                'ask_volumes': orderbook.get('ask_volumes', []),
                'spread': orderbook.get('spread'),
                'spread_pct': orderbook.get('spread_pct'),
                'mid_price': orderbook.get('mid_price'),
                'imbalance': orderbook.get('imbalance')
            }
            
            query = """
            INSERT INTO orderbook_snapshots 
            (timestamp, ticker, best_bid_price, best_bid_volume, best_ask_price, best_ask_volume,
             bid_volume_l1_5, ask_volume_l1_5, bid_prices, bid_volumes, ask_prices, ask_volumes,
             spread, spread_pct, mid_price, imbalance)
            VALUES (:timestamp, :ticker, :best_bid_price, :best_bid_volume, :best_ask_price, :best_ask_volume,
                    :bid_volume_l1_5, :ask_volume_l1_5, :bid_prices, :bid_volumes, :ask_prices, :ask_volumes,
                    :spread, :spread_pct, :mid_price, :imbalance)
            ON CONFLICT (timestamp, ticker) DO UPDATE
            SET best_bid_price = EXCLUDED.best_bid_price,
                best_bid_volume = EXCLUDED.best_bid_volume,
                best_ask_price = EXCLUDED.best_ask_price,
                best_ask_volume = EXCLUDED.best_ask_volume,
                bid_volume_l1_5 = EXCLUDED.bid_volume_l1_5,
                ask_volume_l1_5 = EXCLUDED.ask_volume_l1_5,
                bid_prices = EXCLUDED.bid_prices,
                bid_volumes = EXCLUDED.bid_volumes,
                ask_prices = EXCLUDED.ask_prices,
                ask_volumes = EXCLUDED.ask_volumes,
                spread = EXCLUDED.spread,
                spread_pct = EXCLUDED.spread_pct,
                mid_price = EXCLUDED.mid_price,
                imbalance = EXCLUDED.imbalance;
            """
            
            db_manager.execute_many(query, [record])
            
        except Exception as e:
            logger.error(f"Failed to save orderbook", extra={'error': str(e)})
    
    def start_consuming(self) -> None:
        """Start consuming order book updates."""
        logger.info("Starting orderbook consumer from topic: orderbook-stream")
        
        try:
            consume_messages(
                consumer=self.consumer,
                message_handler=self.process_orderbook_message,
                poll_timeout=1.0
            )
        except Exception as e:
            logger.error(f"Order book consumer failed", extra={'error': str(e)})
            raise


if __name__ == "__main__":
    consumer = OrderBookConsumer()
    consumer.start_consuming()
