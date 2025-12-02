"""
Kafka producer for real-time order book from Binance Spot market.
Supports single symbol or multi-symbol streaming.
"""

from typing import Dict, Any, List, Optional
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_producer, produce_message
from common.utils.db_utils import db_manager
from ingestion.streaming.connectors.binance_spot_orderbook_websocket import (
    BinanceSpotOrderBookWebSocket,
    BinanceSpotMultiOrderBookWebSocket
)

logger = setup_logger(__name__)


class BinanceSpotOrderBookProducer:
    """Produces spot order book data to Kafka."""
    
    def __init__(self, symbol: str = "BTCUSDT", levels: int = 20):
        """
        Initialize spot orderbook producer for single symbol.
        
        Args:
            symbol: Trading pair
            levels: Depth levels (5, 10, or 20)
        """
        self.producer = create_producer()
        self.topic = "spot-orderbook-stream"
        self.symbol = symbol
        self.levels = levels
        self.connector = BinanceSpotOrderBookWebSocket(symbol.lower(), levels)
        self.update_count = 0
        logger.info(f"Binance SPOT orderbook producer initialized for {symbol} ({levels} levels)")
    
    def send_orderbook_to_kafka(self, orderbook_data: Dict[str, Any]) -> None:
        """Send orderbook to Kafka."""
        ticker = orderbook_data.get('ticker')
        if not ticker:
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=orderbook_data
            )
            
            self.update_count += 1
            
            if self.update_count % 100 == 0:
                logger.info(f"Sent {self.update_count} SPOT orderbook updates to Kafka", extra={
                    'ticker': ticker,
                    'topic': self.topic,
                    'spread': orderbook_data.get('spread'),
                    'imbalance': orderbook_data.get('imbalance')
                })
                
        except Exception as e:
            logger.error(f"Failed to send SPOT orderbook", extra={'error': str(e)})
    
    def start_streaming(self) -> None:
        """Start streaming orderbook to Kafka."""
        logger.info(f"Starting SPOT orderbook streaming for {self.symbol} to topic: {self.topic}")
        
        try:
            self.connector.connect(callback=self.send_orderbook_to_kafka)
        except KeyboardInterrupt:
            logger.info("SPOT orderbook streaming stopped by user")
        except Exception as e:
            logger.error(f"SPOT orderbook streaming failed", extra={'error': str(e)})
            raise
        finally:
            self.producer.flush()
            logger.info(f"Producer flushed. Total updates sent: {self.update_count}")
    
    def __del__(self):
        """Cleanup on deletion."""
        if hasattr(self, 'producer'):
            self.producer.flush()


class BinanceSpotMultiOrderBookProducer:
    """Produces orderbook data for multiple crypto spot symbols."""
    
    def __init__(self, symbols: Optional[List[str]] = None, levels: int = 20):
        """
        Initialize multi-symbol spot orderbook producer.
        
        Args:
            symbols: List of trading pairs (defaults to crypto_spot_list from config)
            levels: Depth levels
        """
        self.producer = create_producer()
        self.topic = "spot-orderbook-stream"
        self.levels = levels
        
        self.symbols = symbols or settings.crypto_spot_list
        self.connector = BinanceSpotMultiOrderBookWebSocket(self.symbols, levels)
        self.update_counts = {s: 0 for s in self.symbols}
        self.total_updates = 0
        
        logger.info(f"Binance SPOT multi-orderbook producer initialized for {len(self.symbols)} symbols")
    
    @classmethod
    def from_database(cls, levels: int = 20) -> 'BinanceSpotMultiOrderBookProducer':
        """Create producer with symbols from database."""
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
            return cls(symbols=symbols, levels=levels)
        except Exception as e:
            logger.error(f"Failed to load symbols from database: {e}")
            return cls(levels=levels)
    
    def send_orderbook_to_kafka(self, orderbook_data: Dict[str, Any]) -> None:
        """Send orderbook to Kafka."""
        ticker = orderbook_data.get('ticker')
        if not ticker:
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=orderbook_data
            )
            
            self.total_updates += 1
            if ticker in self.update_counts:
                self.update_counts[ticker] += 1
            
            if self.total_updates % 500 == 0:
                logger.info(f"Sent {self.total_updates} SPOT orderbook updates to Kafka", extra={
                    'topic': self.topic,
                    'symbols': len(self.symbols)
                })
                
        except Exception as e:
            logger.error(f"Failed to send SPOT orderbook", extra={'error': str(e)})
    
    def start_streaming(self) -> None:
        """Start streaming orderbook for all symbols."""
        logger.info(f"Starting SPOT multi-orderbook streaming for {len(self.symbols)} symbols")
        logger.info(f"Symbols: {self.symbols}")
        
        try:
            self.connector.connect(callback=self.send_orderbook_to_kafka)
        except KeyboardInterrupt:
            logger.info("SPOT multi-orderbook streaming stopped by user")
        except Exception as e:
            logger.error(f"SPOT multi-orderbook streaming failed", extra={'error': str(e)})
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
        levels = int(sys.argv[2]) if len(sys.argv) > 2 else 20
        
        if len(sys.argv) > 3 and sys.argv[3] == "db":
            logger.info("Starting SPOT multi-orderbook producer with symbols from database")
            producer = BinanceSpotMultiOrderBookProducer.from_database(levels)
        else:
            logger.info("Starting SPOT multi-orderbook producer with config symbols")
            producer = BinanceSpotMultiOrderBookProducer(levels=levels)
        
        producer.start_streaming()
    else:
        symbol = sys.argv[1] if len(sys.argv) > 1 else "BTCUSDT"
        levels = int(sys.argv[2]) if len(sys.argv) > 2 else 20
        
        logger.info(f"Starting Binance SPOT orderbook producer for {symbol} ({levels} levels)")
        producer = BinanceSpotOrderBookProducer(symbol, levels)
        producer.start_streaming()

