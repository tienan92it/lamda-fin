"""
Kafka consumer for processing real-time price data.
Integrates with processors to calculate indicators and detect anomalies.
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


class PriceConsumer:
    """Consumes and processes real-time price data from Kafka."""
    
    def __init__(self):
        """Initialize the price consumer."""
        self.consumer = create_consumer(
            group_id='price-consumer-group',
            topics=[settings.kafka_price_topic]
        )
        
        # Initialize processors
        self.vwap_processor = VWAPProcessor()
        self.ma_processor = MovingAverageProcessor()
        self.anomaly_detector = AnomalyDetector()
        
        logger.info("Price consumer initialized with all processors")
    
    def process_price_message(self, key: str, value: Dict[str, Any]) -> None:
        """
        Process a single price message.
        
        Args:
            key: Message key (ticker)
            value: Message value (price data)
        """
        try:
            ticker = value.get('ticker') or key
            price = value.get('close')
            volume = value.get('volume', 0)
            timestamp_str = value.get('timestamp')
            
            if not all([ticker, price, timestamp_str]):
                logger.warning("Incomplete price message", extra={'value': value})
                return
            
            # Parse timestamp
            try:
                timestamp = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))
            except (ValueError, AttributeError):
                timestamp = datetime.now()
            
            # Extract buy/sell volume if available (from Binance kline stream)
            buy_volume = value.get('buy_volume', 0)
            sell_volume = value.get('sell_volume', 0)
            
            # Process with VWAP processor
            vwap = self.vwap_processor.process(ticker, price, volume, timestamp)
            
            # Process with moving average processor
            ma_results = self.ma_processor.process(ticker, price, timestamp)
            
            # Detect anomalies
            anomaly_results = self.anomaly_detector.process(ticker, price, volume, timestamp)
            
            # Save to database
            self.save_to_database(
                ticker=ticker,
                timestamp=timestamp,
                price_data=value,
                vwap=vwap,
                sma=ma_results.get('sma'),
                ema=ma_results.get('ema'),
                anomaly=anomaly_results,
                buy_volume=buy_volume,
                sell_volume=sell_volume
            )
            
            logger.debug(f"Processed price message", extra={
                'ticker': ticker,
                'price': price,
                'vwap': vwap,
                'sma': ma_results.get('sma'),
                'ema': ma_results.get('ema'),
                'has_anomaly': anomaly_results.get('has_anomaly', False)
            })
            
        except Exception as e:
            logger.error(f"Failed to process price message", extra={
                'error': str(e),
                'key': key,
                'value': value
            })
    
    def save_to_database(
        self,
        ticker: str,
        timestamp: datetime,
        price_data: Dict[str, Any],
        vwap: float,
        sma: float,
        ema: float,
        anomaly: Dict[str, Any],
        buy_volume: int = 0,
        sell_volume: int = 0
    ) -> None:
        """
        Save processed data to TimescaleDB.
        
        Args:
            ticker: Stock ticker symbol
            timestamp: Data timestamp
            price_data: Raw price data
            vwap: VWAP value
            sma: Simple moving average
            ema: Exponential moving average
            anomaly: Anomaly detection results
            buy_volume: Buy volume (from Binance klines)
            sell_volume: Sell volume (from Binance klines)
        """
        try:
            # Save price tick with buy/sell volume
            price_record = [{
                'timestamp': timestamp,
                'ticker': ticker,
                'open': price_data.get('open'),
                'high': price_data.get('high'),
                'low': price_data.get('low'),
                'close': price_data.get('close'),
                'volume': price_data.get('volume'),
                'buy_volume': buy_volume,
                'sell_volume': sell_volume
            }]
            db_manager.insert_prices_batch(price_record)
            
            # Save indicators
            indicators = []
            
            if vwap is not None:
                indicators.append({
                    'timestamp': timestamp,
                    'ticker': ticker,
                    'indicator_name': 'vwap_1min',
                    'value': vwap
                })
            
            if sma is not None:
                indicators.append({
                    'timestamp': timestamp,
                    'ticker': ticker,
                    'indicator_name': 'sma_1min',
                    'value': sma
                })
            
            if ema is not None:
                indicators.append({
                    'timestamp': timestamp,
                    'ticker': ticker,
                    'indicator_name': 'ema_1min',
                    'value': ema
                })
            
            if indicators:
                db_manager.insert_indicators_batch(indicators)
            
            # Log anomalies
            if anomaly.get('has_anomaly'):
                logger.warning(f"Anomaly detected", extra={
                    'ticker': ticker,
                    'timestamp': timestamp.isoformat(),
                    'anomaly_count': anomaly.get('anomaly_count'),
                    'anomalies': anomaly.get('anomalies')
                })
                
                # Optionally save anomalies to market_events table
                for anom in anomaly.get('anomalies', []):
                    event_data = {
                        'timestamp': timestamp,
                        'ticker': ticker,
                        'event_type': anom['type'],
                        'event_data': anom['details']
                    }
                    # Could insert into market_events table here
            
        except Exception as e:
            logger.error(f"Failed to save to database", extra={
                'ticker': ticker,
                'error': str(e)
            })
    
    def start_consuming(self) -> None:
        """Start consuming messages from Kafka."""
        logger.info(f"Starting to consume from topic: {settings.kafka_price_topic}")
        
        try:
            consume_messages(
                consumer=self.consumer,
                message_handler=self.process_price_message,
                poll_timeout=1.0
            )
        except Exception as e:
            logger.error(f"Consumer failed", extra={'error': str(e)})
            raise


if __name__ == "__main__":
    consumer = PriceConsumer()
    consumer.start_consuming()

