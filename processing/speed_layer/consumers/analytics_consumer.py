"""
Analytics consumer for aggregating real-time metrics.
Computes windowed aggregations and writes to realtime_aggregations table.
"""

from datetime import datetime, timedelta
from typing import Dict, Any
from collections import defaultdict, deque
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_consumer, consume_messages
from common.utils.db_utils import db_manager

logger = setup_logger(__name__)


class AnalyticsConsumer:
    """Consumes price data and computes real-time aggregations."""
    
    def __init__(self, window_size: int = 60):
        """
        Initialize the analytics consumer.
        
        Args:
            window_size: Window size in seconds for aggregations
        """
        self.consumer = create_consumer(
            group_id='analytics-consumer-group',
            topics=[settings.kafka_price_topic]
        )
        
        self.window_size = window_size
        
        # Store price ticks: ticker -> deque of price data
        self.price_windows = defaultdict(deque)
        
        # Track last aggregation time: ticker -> datetime
        self.last_aggregation = {}
        
        logger.info(f"Analytics consumer initialized with {window_size}s window")
    
    def _clean_old_data(self, ticker: str, current_time: datetime) -> None:
        """
        Remove data outside the time window.
        
        Args:
            ticker: Stock ticker symbol
            current_time: Current timestamp
        """
        cutoff_time = current_time - timedelta(seconds=self.window_size)
        
        while self.price_windows[ticker] and self.price_windows[ticker][0]['timestamp'] < cutoff_time:
            self.price_windows[ticker].popleft()
    
    def compute_aggregation(self, ticker: str, current_time: datetime) -> Dict[str, Any]:
        """
        Compute aggregation for a ticker.
        
        Args:
            ticker: Stock ticker symbol
            current_time: Current timestamp
            
        Returns:
            Aggregation results
        """
        if not self.price_windows[ticker]:
            return {}
        
        prices = [d['close'] for d in self.price_windows[ticker]]
        volumes = [d['volume'] for d in self.price_windows[ticker]]
        
        # OHLCV
        open_price = self.price_windows[ticker][0]['open']
        high_price = max(d['high'] for d in self.price_windows[ticker])
        low_price = min(d['low'] for d in self.price_windows[ticker])
        close_price = self.price_windows[ticker][-1]['close']
        total_volume = sum(volumes)
        
        # VWAP
        total_pv = sum(d['close'] * d['volume'] for d in self.price_windows[ticker])
        vwap = total_pv / total_volume if total_volume > 0 else close_price
        
        # Trade count
        trade_count = len(self.price_windows[ticker])
        
        aggregation = {
            'timestamp': current_time,
            'ticker': ticker,
            'window_size': f'{self.window_size}s',
            'open': open_price,
            'high': high_price,
            'low': low_price,
            'close': close_price,
            'volume': total_volume,
            'vwap': vwap,
            'trade_count': trade_count
        }
        
        return aggregation
    
    def process_price_message(self, key: str, value: Dict[str, Any]) -> None:
        """
        Process a price message and update aggregations.
        
        Args:
            key: Message key (ticker)
            value: Message value (price data)
        """
        try:
            ticker = value.get('ticker') or key
            timestamp_str = value.get('timestamp')
            
            if not ticker or not timestamp_str:
                return
            
            # Parse timestamp
            try:
                timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            except (ValueError, AttributeError):
                timestamp = datetime.now()
            
            # Add to window
            price_data = {
                'timestamp': timestamp,
                'open': value.get('open', value.get('close')),
                'high': value.get('high', value.get('close')),
                'low': value.get('low', value.get('close')),
                'close': value.get('close'),
                'volume': value.get('volume', 0)
            }
            
            self.price_windows[ticker].append(price_data)
            
            # Clean old data
            self._clean_old_data(ticker, timestamp)
            
            # Check if we should compute aggregation
            last_agg_time = self.last_aggregation.get(ticker)
            
            if last_agg_time is None or (timestamp - last_agg_time).total_seconds() >= self.window_size:
                # Compute and save aggregation
                aggregation = self.compute_aggregation(ticker, timestamp)
                
                if aggregation:
                    self.save_aggregation(aggregation)
                    self.last_aggregation[ticker] = timestamp
                    
                    logger.info(f"Computed aggregation for {ticker}", extra={
                        'ticker': ticker,
                        'window': aggregation['window_size'],
                        'vwap': aggregation['vwap'],
                        'volume': aggregation['volume']
                    })
            
        except Exception as e:
            logger.error(f"Failed to process analytics message", extra={
                'error': str(e),
                'key': key
            })
    
    def save_aggregation(self, aggregation: Dict[str, Any]) -> None:
        """
        Save aggregation to database.
        
        Args:
            aggregation: Aggregation data
        """
        try:
            # Use :param syntax for SQLAlchemy 2.0
            query = """
            INSERT INTO realtime_aggregations 
            (timestamp, ticker, window_size, open, high, low, close, volume, vwap, trade_count)
            VALUES (:timestamp, :ticker, :window_size, :open, :high, 
                    :low, :close, :volume, :vwap, :trade_count)
            ON CONFLICT (timestamp, ticker, window_size) DO UPDATE
            SET open = EXCLUDED.open,
                high = EXCLUDED.high,
                low = EXCLUDED.low,
                close = EXCLUDED.close,
                volume = EXCLUDED.volume,
                vwap = EXCLUDED.vwap,
                trade_count = EXCLUDED.trade_count;
            """
            
            db_manager.execute_many(query, [aggregation])
            
        except Exception as e:
            logger.error(f"Failed to save aggregation", extra={
                'ticker': aggregation.get('ticker'),
                'error': str(e)
            })
    
    def start_consuming(self) -> None:
        """Start consuming messages from Kafka."""
        logger.info(f"Starting analytics consumer from topic: {settings.kafka_price_topic}")
        
        try:
            consume_messages(
                consumer=self.consumer,
                message_handler=self.process_price_message,
                poll_timeout=1.0
            )
        except Exception as e:
            logger.error(f"Analytics consumer failed", extra={'error': str(e)})
            raise


if __name__ == "__main__":
    consumer = AnalyticsConsumer()
    consumer.start_consuming()

