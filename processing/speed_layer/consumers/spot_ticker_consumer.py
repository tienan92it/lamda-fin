"""
Kafka consumer for processing real-time spot ticker data.
Receives price updates every second from Binance Spot ticker stream.
Calculates indicators and stores to TimescaleDB.
"""

from datetime import datetime
from typing import Dict, Any
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_consumer, consume_messages
from common.utils.db_utils import db_manager
from processing.speed_layer.processors.vwap_processor import VWAPProcessor
from processing.speed_layer.processors.moving_average_processor import MovingAverageProcessor
from processing.speed_layer.processors.anomaly_detector import AnomalyDetector

logger = setup_logger(__name__)


class SpotTickerConsumer:
    """
    Consumes real-time spot ticker data from Kafka.
    Processes 1-second ticker updates with 24h stats.
    """
    
    def __init__(self, group_id: str = 'spot-ticker-consumer-group'):
        """
        Initialize the spot ticker consumer.
        
        Args:
            group_id: Kafka consumer group ID
        """
        self.consumer = create_consumer(
            group_id=group_id,
            topics=[settings.kafka_price_topic]
        )
        
        # Initialize processors
        self.vwap_processor = VWAPProcessor()
        self.ma_processor = MovingAverageProcessor()
        self.anomaly_detector = AnomalyDetector()
        
        self.message_count = 0
        self.tickers_seen = set()
        
        logger.info("Spot ticker consumer initialized with processors")
    
    def process_ticker_message(self, key: str, value: Dict[str, Any]) -> None:
        """
        Process a single ticker message (1-second update).
        
        Args:
            key: Message key (ticker symbol)
            value: Ticker data with price, volume, 24h stats
        """
        try:
            # Only process spot ticker messages
            source = value.get('source', '')
            if 'spot_ticker' not in source and 'spot' not in source.lower():
                return
            
            ticker = value.get('ticker') or key
            price = value.get('close')
            volume = value.get('volume', 0)
            timestamp_str = value.get('timestamp')
            
            if not all([ticker, price, timestamp_str]):
                logger.warning("Incomplete spot ticker message", extra={'value': value})
                return
            
            # Parse timestamp
            try:
                timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            except (ValueError, AttributeError):
                timestamp = datetime.now()
            
            self.tickers_seen.add(ticker)
            
            # Process with VWAP (using 24h volume from ticker)
            vwap = self.vwap_processor.process(ticker, price, volume, timestamp)
            
            # Process with moving averages
            ma_results = self.ma_processor.process(ticker, price, timestamp)
            
            # Detect anomalies
            anomaly_results = self.anomaly_detector.process(ticker, price, volume, timestamp)
            
            # Save to database
            self.save_to_database(
                ticker=ticker,
                timestamp=timestamp,
                ticker_data=value,
                vwap=vwap,
                sma=ma_results.get('sma'),
                ema=ma_results.get('ema'),
                anomaly=anomaly_results
            )
            
            self.message_count += 1
            
            # Log progress every 100 messages
            if self.message_count % 100 == 0:
                logger.info(f"Processed {self.message_count} spot ticker messages", extra={
                    'tickers': len(self.tickers_seen),
                    'latest_ticker': ticker,
                    'price': price
                })
            
        except Exception as e:
            logger.error(f"Failed to process spot ticker", extra={
                'error': str(e),
                'key': key
            })
    
    def save_to_database(
        self,
        ticker: str,
        timestamp: datetime,
        ticker_data: Dict[str, Any],
        vwap: float,
        sma: float,
        ema: float,
        anomaly: Dict[str, Any]
    ) -> None:
        """
        Save processed ticker data to TimescaleDB.
        
        Args:
            ticker: Trading pair symbol
            timestamp: Data timestamp
            ticker_data: Raw ticker data from stream
            vwap: VWAP value
            sma: Simple moving average
            ema: Exponential moving average
            anomaly: Anomaly detection results
        """
        try:
            # Save price tick
            price_record = [{
                'timestamp': timestamp,
                'ticker': ticker,
                'open': ticker_data.get('open'),
                'high': ticker_data.get('high'),
                'low': ticker_data.get('low'),
                'close': ticker_data.get('close'),
                'volume': ticker_data.get('volume'),
                'buy_volume': 0,  # Ticker stream doesn't have buy/sell split
                'sell_volume': 0
            }]
            db_manager.insert_prices_batch(price_record)
            
            # Save indicators
            indicators = []
            
            if vwap is not None:
                indicators.append({
                    'timestamp': timestamp,
                    'ticker': ticker,
                    'indicator_name': 'vwap_1s',
                    'value': vwap
                })
            
            if sma is not None:
                indicators.append({
                    'timestamp': timestamp,
                    'ticker': ticker,
                    'indicator_name': 'sma_1s',
                    'value': sma
                })
            
            if ema is not None:
                indicators.append({
                    'timestamp': timestamp,
                    'ticker': ticker,
                    'indicator_name': 'ema_1s',
                    'value': ema
                })
            
            # Save 24h stats as indicators
            if ticker_data.get('quote_volume'):
                indicators.append({
                    'timestamp': timestamp,
                    'ticker': ticker,
                    'indicator_name': 'quote_volume_24h',
                    'value': ticker_data['quote_volume']
                })
            
            if ticker_data.get('price_change_pct'):
                indicators.append({
                    'timestamp': timestamp,
                    'ticker': ticker,
                    'indicator_name': 'price_change_pct_24h',
                    'value': ticker_data['price_change_pct']
                })
            
            if indicators:
                db_manager.insert_indicators_batch(indicators)
            
            # Log anomalies
            if anomaly.get('has_anomaly'):
                logger.warning(f"Spot ticker anomaly detected", extra={
                    'ticker': ticker,
                    'timestamp': timestamp.isoformat(),
                    'anomalies': anomaly.get('anomalies')
                })
            
        except Exception as e:
            logger.error(f"Failed to save spot ticker to database", extra={
                'ticker': ticker,
                'error': str(e)
            })
    
    def start_consuming(self) -> None:
        """Start consuming spot ticker messages from Kafka."""
        logger.info(f"Starting spot ticker consumer from topic: {settings.kafka_price_topic}")
        logger.info("Expecting 1-second price updates from Binance Spot ticker stream")
        
        try:
            consume_messages(
                consumer=self.consumer,
                message_handler=self.process_ticker_message,
                poll_timeout=1.0
            )
        except KeyboardInterrupt:
            logger.info("Spot ticker consumer stopped by user")
        except Exception as e:
            logger.error(f"Spot ticker consumer failed", extra={'error': str(e)})
            raise
        finally:
            logger.info(f"Consumer stopped. Total messages: {self.message_count}, Tickers: {len(self.tickers_seen)}")


if __name__ == "__main__":
    import sys
    
    group_id = sys.argv[1] if len(sys.argv) > 1 else 'spot-ticker-consumer-group'
    
    consumer = SpotTickerConsumer(group_id=group_id)
    consumer.start_consuming()

