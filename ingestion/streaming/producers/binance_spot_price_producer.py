"""
Kafka producer for real-time crypto spot prices from Binance.
Uses kline (candlestick) WebSocket stream for price updates.
Supports single symbol or multi-symbol streaming.
"""

from typing import Dict, Any, List, Optional
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_producer, produce_message
from common.utils.db_utils import db_manager
from ingestion.streaming.connectors.binance_spot_kline_websocket import (
    BinanceSpotKlineWebSocket,
    BinanceSpotMultiKlineWebSocket
)

logger = setup_logger(__name__)


class BinanceSpotPriceProducer:
    """Produces real-time crypto spot price data to Kafka."""
    
    def __init__(self, symbol: str = "BTCUSDT", interval: str = "1m"):
        """
        Initialize Binance spot price producer for single symbol.
        
        Args:
            symbol: Trading pair (e.g., 'BTCUSDT')
            interval: Kline interval ('1m', '5m', '15m')
        """
        self.producer = create_producer()
        self.topic = settings.kafka_price_topic
        self.symbol = symbol
        self.interval = interval
        self.connector = BinanceSpotKlineWebSocket(symbol.lower(), interval)
        self.update_count = 0
        self.closed_candle_count = 0
        logger.info(f"Binance SPOT price producer initialized for {symbol} ({interval})")
    
    def send_price_to_kafka(self, price_data: Dict[str, Any]) -> None:
        """Send price update to Kafka."""
        ticker = price_data.get('ticker')
        if not ticker:
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=price_data
            )
            
            self.update_count += 1
            
            if price_data.get('is_closed'):
                self.closed_candle_count += 1
                logger.info(f"SPOT closed candle #{self.closed_candle_count}", extra={
                    'ticker': ticker,
                    'interval': price_data.get('interval'),
                    'close': price_data.get('close'),
                    'volume': price_data.get('volume'),
                    'buy_volume': price_data.get('buy_volume'),
                    'sell_volume': price_data.get('sell_volume'),
                    'trades': price_data.get('trade_count')
                })
            
            if self.update_count % 100 == 0:
                logger.info(f"Sent {self.update_count} SPOT price updates to Kafka", extra={
                    'ticker': ticker,
                    'topic': self.topic,
                    'closed_candles': self.closed_candle_count
                })
                
        except Exception as e:
            logger.error(f"Failed to send SPOT price", extra={'error': str(e)})
    
    def start_streaming(self) -> None:
        """Start streaming prices to Kafka."""
        logger.info(f"Starting Binance SPOT price streaming for {self.symbol} ({self.interval}) to topic: {self.topic}")
        logger.info("This will stream LIVE prices from Binance SPOT market!")
        
        try:
            self.connector.connect(callback=self.send_price_to_kafka)
        except KeyboardInterrupt:
            logger.info("SPOT price streaming stopped by user")
        except Exception as e:
            logger.error(f"SPOT price streaming failed", extra={'error': str(e)})
            raise
        finally:
            self.producer.flush()
            logger.info(f"Producer flushed. Total updates: {self.update_count}, Closed candles: {self.closed_candle_count}")
    
    def __del__(self):
        """Cleanup on deletion."""
        if hasattr(self, 'producer'):
            self.producer.flush()


class BinanceSpotMultiPriceProducer:
    """Produces real-time price data for multiple crypto spot symbols."""
    
    def __init__(self, symbols: Optional[List[str]] = None, interval: str = "1m"):
        """
        Initialize multi-symbol spot price producer.
        
        Args:
            symbols: List of trading pairs (defaults to crypto_spot_list from config)
            interval: Kline interval
        """
        self.producer = create_producer()
        self.topic = settings.kafka_price_topic
        self.interval = interval
        
        # Use config symbols or provided list
        self.symbols = symbols or settings.crypto_spot_list
        
        self.connector = BinanceSpotMultiKlineWebSocket(self.symbols, interval)
        self.update_counts = {s: 0 for s in self.symbols}
        self.closed_candle_counts = {s: 0 for s in self.symbols}
        self.total_updates = 0
        
        logger.info(f"Binance SPOT multi-price producer initialized for {len(self.symbols)} symbols ({interval})")
    
    @classmethod
    def from_database(cls, interval: str = "1m") -> 'BinanceSpotMultiPriceProducer':
        """
        Create producer with symbols from database.
        
        Args:
            interval: Kline interval
            
        Returns:
            Configured producer instance
        """
        query = """
        SELECT ticker 
        FROM tickers 
        WHERE asset_type = 'crypto' 
          AND industry = 'Crypto Spot'
        ORDER BY market_cap DESC NULLS LAST;
        """
        
        try:
            result = db_manager.execute_query(query)
            symbols = [row['ticker'] for row in result]
            logger.info(f"Loaded {len(symbols)} spot symbols from database")
            return cls(symbols=symbols, interval=interval)
        except Exception as e:
            logger.error(f"Failed to load symbols from database: {e}")
            # Fallback to config
            return cls(interval=interval)
    
    def send_price_to_kafka(self, price_data: Dict[str, Any]) -> None:
        """Send price update to Kafka."""
        ticker = price_data.get('ticker')
        if not ticker:
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=price_data
            )
            
            self.total_updates += 1
            if ticker in self.update_counts:
                self.update_counts[ticker] += 1
            
            if price_data.get('is_closed'):
                if ticker in self.closed_candle_counts:
                    self.closed_candle_counts[ticker] += 1
                
                logger.info(f"SPOT closed candle for {ticker}", extra={
                    'ticker': ticker,
                    'interval': price_data.get('interval'),
                    'close': price_data.get('close'),
                    'volume': price_data.get('volume')
                })
            
            if self.total_updates % 500 == 0:
                logger.info(f"Sent {self.total_updates} SPOT price updates to Kafka", extra={
                    'topic': self.topic,
                    'symbols': len(self.symbols)
                })
                
        except Exception as e:
            logger.error(f"Failed to send SPOT price", extra={'error': str(e)})
    
    def start_streaming(self) -> None:
        """Start streaming prices for all symbols to Kafka."""
        logger.info(f"Starting Binance SPOT multi-price streaming for {len(self.symbols)} symbols")
        logger.info(f"Symbols: {self.symbols}")
        
        try:
            self.connector.connect(callback=self.send_price_to_kafka)
        except KeyboardInterrupt:
            logger.info("SPOT multi-price streaming stopped by user")
        except Exception as e:
            logger.error(f"SPOT multi-price streaming failed", extra={'error': str(e)})
            raise
        finally:
            self.producer.flush()
            logger.info(f"Producer flushed. Total updates: {self.total_updates}")
    
    def __del__(self):
        """Cleanup on deletion."""
        if hasattr(self, 'producer'):
            self.producer.flush()


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "multi":
        # Multi-symbol mode
        interval = sys.argv[2] if len(sys.argv) > 2 else "1m"
        
        if len(sys.argv) > 3 and sys.argv[3] == "db":
            # Load symbols from database
            logger.info("Starting SPOT multi-price producer with symbols from database")
            producer = BinanceSpotMultiPriceProducer.from_database(interval)
        else:
            # Use config symbols
            logger.info("Starting SPOT multi-price producer with config symbols")
            producer = BinanceSpotMultiPriceProducer(interval=interval)
        
        producer.start_streaming()
    else:
        # Single symbol mode
        symbol = sys.argv[1] if len(sys.argv) > 1 else "BTCUSDT"
        interval = sys.argv[2] if len(sys.argv) > 2 else "1m"
        
        logger.info(f"Starting Binance SPOT price producer for {symbol} ({interval} candles)")
        producer = BinanceSpotPriceProducer(symbol, interval)
        producer.start_streaming()

