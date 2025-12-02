"""
Kafka consumer for processing real-time spot trades.
Computes order flow metrics for Binance Spot market.
"""

from datetime import datetime, timedelta
from typing import Dict, Any
from collections import defaultdict, deque
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_consumer, consume_messages
from common.utils.db_utils import db_manager

logger = setup_logger(__name__)


class SpotTradesConsumer:
    """
    Consumes and processes real-time spot trade data.
    Aggregates trades into time windows for order flow analysis.
    """
    
    def __init__(self, window_size: int = 60, group_id: str = 'spot-trades-consumer-group'):
        """
        Initialize the spot trades consumer.
        
        Args:
            window_size: Aggregation window in seconds
            group_id: Kafka consumer group ID
        """
        self.consumer = create_consumer(
            group_id=group_id,
            topics=['spot-trades-stream']
        )
        
        self.window_size = window_size
        self.trade_windows = defaultdict(deque)  # ticker -> deque of trades
        self.last_aggregation = {}  # ticker -> last aggregation time
        
        self.trade_count = 0
        self.tickers_seen = set()
        
        logger.info(f"Spot trades consumer initialized with {window_size}s window")
    
    def process_trade_message(self, key: str, value: Dict[str, Any]) -> None:
        """
        Process a single spot trade message.
        
        Args:
            key: Message key (ticker)
            value: Trade data
        """
        try:
            # Only process spot trade messages
            source = value.get('source', '')
            if 'spot' not in source.lower():
                return
            
            ticker = value.get('ticker')
            timestamp_str = value.get('timestamp')
            
            if not all([ticker, timestamp_str]):
                return
            
            timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            
            self.tickers_seen.add(ticker)
            self.trade_count += 1
            
            # Save individual trade
            self.save_trade(value, timestamp)
            
            # Add to aggregation window
            self.trade_windows[ticker].append({
                'timestamp': timestamp,
                'price': value.get('price'),
                'quantity': value.get('quantity'),
                'quote_quantity': value.get('quote_quantity'),
                'side': value.get('side'),
                'is_buyer_maker': value.get('is_buyer_maker')
            })
            
            # Clean old trades
            self.clean_old_trades(ticker, timestamp)
            
            # Compute aggregation if window elapsed
            last_agg = self.last_aggregation.get(ticker)
            if last_agg is None or (timestamp - last_agg).total_seconds() >= self.window_size:
                self.compute_trade_aggregation(ticker, timestamp)
                self.last_aggregation[ticker] = timestamp
            
            # Log progress
            if self.trade_count % 1000 == 0:
                logger.info(f"Processed {self.trade_count} spot trades", extra={
                    'tickers': len(self.tickers_seen),
                    'latest': ticker
                })
            
        except Exception as e:
            logger.error(f"Failed to process spot trade", extra={'error': str(e)})
    
    def save_trade(self, trade: Dict[str, Any], timestamp: datetime) -> None:
        """Save individual spot trade to database."""
        try:
            record = {
                'timestamp': timestamp,
                'ticker': trade['ticker'],
                'trade_id': trade.get('trade_id', 0),
                'price': trade['price'],
                'quantity': trade['quantity'],
                'quote_quantity': trade.get('quote_quantity'),
                'is_buyer_maker': trade.get('is_buyer_maker', False),
                'side': trade.get('side', 'unknown')
            }
            
            query = """
            INSERT INTO trades (timestamp, ticker, trade_id, price, quantity, 
                               quote_quantity, is_buyer_maker, side)
            VALUES (:timestamp, :ticker, :trade_id, :price, :quantity, 
                    :quote_quantity, :is_buyer_maker, :side)
            ON CONFLICT (timestamp, ticker, trade_id) DO NOTHING;
            """
            
            db_manager.execute_many(query, [record])
            
        except Exception as e:
            logger.error(f"Failed to save spot trade", extra={'error': str(e)})
    
    def clean_old_trades(self, ticker: str, current_time: datetime) -> None:
        """Remove trades outside the aggregation window."""
        cutoff_time = current_time - timedelta(seconds=self.window_size)
        
        while self.trade_windows[ticker] and self.trade_windows[ticker][0]['timestamp'] < cutoff_time:
            self.trade_windows[ticker].popleft()
    
    def compute_trade_aggregation(self, ticker: str, timestamp: datetime) -> None:
        """
        Compute trade aggregations for time window.
        Calculates order flow metrics like volume delta, VWAP, imbalance.
        """
        if not self.trade_windows[ticker]:
            return
        
        trades = list(self.trade_windows[ticker])
        
        # Calculate metrics
        total_trades = len(trades)
        buy_trades = sum(1 for t in trades if t['side'] == 'buy')
        sell_trades = sum(1 for t in trades if t['side'] == 'sell')
        
        total_volume = sum(t['quantity'] for t in trades if t['quantity'])
        buy_volume = sum(t['quantity'] for t in trades if t['side'] == 'buy' and t['quantity'])
        sell_volume = sum(t['quantity'] for t in trades if t['side'] == 'sell' and t['quantity'])
        volume_delta = buy_volume - sell_volume
        
        # VWAP calculations
        total_pv = sum(t['price'] * t['quantity'] for t in trades if t['price'] and t['quantity'])
        vwap = total_pv / total_volume if total_volume > 0 else 0
        
        buy_pv = sum(t['price'] * t['quantity'] for t in trades if t['side'] == 'buy' and t['price'] and t['quantity'])
        buy_vwap = buy_pv / buy_volume if buy_volume > 0 else 0
        
        sell_pv = sum(t['price'] * t['quantity'] for t in trades if t['side'] == 'sell' and t['price'] and t['quantity'])
        sell_vwap = sell_pv / sell_volume if sell_volume > 0 else 0
        
        buy_sell_ratio = buy_trades / sell_trades if sell_trades > 0 else 0
        volume_imbalance = volume_delta / total_volume if total_volume > 0 else 0
        
        aggregation = {
            'timestamp': timestamp,
            'ticker': ticker,
            'window_size': f'{self.window_size}s',
            'total_trades': total_trades,
            'buy_trades': buy_trades,
            'sell_trades': sell_trades,
            'total_volume': total_volume,
            'buy_volume': buy_volume,
            'sell_volume': sell_volume,
            'volume_delta': volume_delta,
            'vwap': vwap,
            'buy_vwap': buy_vwap,
            'sell_vwap': sell_vwap,
            'buy_sell_ratio': buy_sell_ratio,
            'volume_imbalance': volume_imbalance
        }
        
        self.save_aggregation(aggregation)
    
    def save_aggregation(self, agg: Dict[str, Any]) -> None:
        """Save trade aggregation to database."""
        try:
            query = """
            INSERT INTO trade_aggregations 
            (timestamp, ticker, window_size, total_trades, buy_trades, sell_trades,
             total_volume, buy_volume, sell_volume, volume_delta, vwap, buy_vwap, 
             sell_vwap, buy_sell_ratio, volume_imbalance)
            VALUES (:timestamp, :ticker, :window_size, :total_trades, :buy_trades, :sell_trades,
                    :total_volume, :buy_volume, :sell_volume, :volume_delta, :vwap, :buy_vwap,
                    :sell_vwap, :buy_sell_ratio, :volume_imbalance)
            ON CONFLICT (timestamp, ticker, window_size) DO UPDATE
            SET total_trades = EXCLUDED.total_trades,
                buy_trades = EXCLUDED.buy_trades,
                sell_trades = EXCLUDED.sell_trades,
                total_volume = EXCLUDED.total_volume,
                buy_volume = EXCLUDED.buy_volume,
                sell_volume = EXCLUDED.sell_volume,
                volume_delta = EXCLUDED.volume_delta,
                vwap = EXCLUDED.vwap,
                buy_vwap = EXCLUDED.buy_vwap,
                sell_vwap = EXCLUDED.sell_vwap,
                buy_sell_ratio = EXCLUDED.buy_sell_ratio,
                volume_imbalance = EXCLUDED.volume_imbalance;
            """
            
            db_manager.execute_many(query, [agg])
            
            logger.info(f"Saved spot trade aggregation", extra={
                'ticker': agg['ticker'],
                'trades': agg['total_trades'],
                'buy_vol': f"{agg['buy_volume']:.4f}",
                'sell_vol': f"{agg['sell_volume']:.4f}",
                'delta': f"{agg['volume_delta']:.4f}",
                'imbalance': f"{agg['volume_imbalance']:.2%}"
            })
            
        except Exception as e:
            logger.error(f"Failed to save spot trade aggregation", extra={'error': str(e)})
    
    def start_consuming(self) -> None:
        """Start consuming spot trades."""
        logger.info("Starting spot trades consumer from topic: spot-trades-stream")
        logger.info(f"Aggregation window: {self.window_size} seconds")
        
        try:
            consume_messages(
                consumer=self.consumer,
                message_handler=self.process_trade_message,
                poll_timeout=1.0
            )
        except KeyboardInterrupt:
            logger.info("Spot trades consumer stopped by user")
        except Exception as e:
            logger.error(f"Spot trades consumer failed", extra={'error': str(e)})
            raise
        finally:
            logger.info(f"Consumer stopped. Total trades: {self.trade_count}, Tickers: {len(self.tickers_seen)}")


if __name__ == "__main__":
    import sys
    
    window_size = int(sys.argv[1]) if len(sys.argv) > 1 else 60
    
    consumer = SpotTradesConsumer(window_size=window_size)
    consumer.start_consuming()

