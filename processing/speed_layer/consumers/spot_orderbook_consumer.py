"""
Kafka consumer for processing real-time spot order book updates.
Stores order book snapshots for market microstructure analysis.
"""

from datetime import datetime
from typing import Dict, Any
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_consumer, consume_messages
from common.utils.db_utils import db_manager

logger = setup_logger(__name__)


class SpotOrderBookConsumer:
    """
    Consumes and processes real-time spot order book data.
    Stores snapshots with bid/ask levels and computed metrics.
    """
    
    def __init__(self, group_id: str = 'spot-orderbook-consumer-group'):
        """
        Initialize the spot order book consumer.
        
        Args:
            group_id: Kafka consumer group ID
        """
        self.consumer = create_consumer(
            group_id=group_id,
            topics=['spot-orderbook-stream']
        )
        
        self.snapshot_count = 0
        self.tickers_seen = set()
        
        logger.info("Spot order book consumer initialized")
    
    def process_orderbook_message(self, key: str, value: Dict[str, Any]) -> None:
        """
        Process a single spot order book message.
        
        Args:
            key: Message key (ticker)
            value: Order book snapshot data
        """
        try:
            # Only process spot orderbook messages
            source = value.get('source', '')
            if 'spot' not in source.lower():
                return
            
            ticker = value.get('ticker')
            timestamp_str = value.get('timestamp')
            
            if not all([ticker, timestamp_str]):
                return
            
            timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            
            self.tickers_seen.add(ticker)
            
            # Save order book snapshot
            self.save_orderbook(value, timestamp)
            
            self.snapshot_count += 1
            
            # Log progress every 100 snapshots
            if self.snapshot_count % 100 == 0:
                logger.info(f"Processed {self.snapshot_count} spot orderbook snapshots", extra={
                    'tickers': len(self.tickers_seen),
                    'latest': ticker,
                    'spread': value.get('spread'),
                    'spread_pct': f"{value.get('spread_pct', 0):.4f}%",
                    'imbalance': f"{value.get('imbalance', 0):.2%}"
                })
            
        except Exception as e:
            logger.error(f"Failed to process spot orderbook", extra={'error': str(e)})
    
    def save_orderbook(self, orderbook: Dict[str, Any], timestamp: datetime) -> None:
        """
        Save spot order book snapshot to database.
        
        Args:
            orderbook: Order book data with bids, asks, and metrics
            timestamp: Snapshot timestamp
        """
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
            logger.error(f"Failed to save spot orderbook", extra={'error': str(e)})
    
    def start_consuming(self) -> None:
        """Start consuming spot order book updates."""
        logger.info("Starting spot orderbook consumer from topic: spot-orderbook-stream")
        
        try:
            consume_messages(
                consumer=self.consumer,
                message_handler=self.process_orderbook_message,
                poll_timeout=1.0
            )
        except KeyboardInterrupt:
            logger.info("Spot orderbook consumer stopped by user")
        except Exception as e:
            logger.error(f"Spot orderbook consumer failed", extra={'error': str(e)})
            raise
        finally:
            logger.info(f"Consumer stopped. Total snapshots: {self.snapshot_count}, Tickers: {len(self.tickers_seen)}")


if __name__ == "__main__":
    consumer = SpotOrderBookConsumer()
    consumer.start_consuming()

