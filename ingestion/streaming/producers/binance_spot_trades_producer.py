"""
Kafka producer for real-time trades from Binance Spot market.
Supports single symbol or multi-symbol streaming.
"""

from typing import Dict, Any, List, Optional
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_producer, produce_message
from common.utils.db_utils import db_manager
from ingestion.streaming.connectors.binance_spot_trades_websocket import (
    BinanceSpotTradesWebSocket,
    BinanceSpotMultiTradesWebSocket
)

logger = setup_logger(__name__)


class BinanceSpotTradesProducer:
    """Produces spot trade data to Kafka."""
    
    def __init__(self, symbol: str = "BTCUSDT"):
        """Initialize spot trades producer for single symbol."""
        self.producer = create_producer()
        self.topic = "spot-trades-stream"
        self.symbol = symbol
        self.connector = BinanceSpotTradesWebSocket(symbol.lower())
        self.trade_count = 0
        logger.info(f"Binance SPOT trades producer initialized for {symbol}")
    
    def send_trade_to_kafka(self, trade_data: Dict[str, Any]) -> None:
        """Send trade to Kafka."""
        ticker = trade_data.get('ticker')
        if not ticker:
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=trade_data
            )
            
            self.trade_count += 1
            
            if self.trade_count % 100 == 0:
                logger.info(f"Sent {self.trade_count} SPOT trades to Kafka", extra={
                    'ticker': ticker,
                    'topic': self.topic
                })
                
        except Exception as e:
            logger.error(f"Failed to send SPOT trade", extra={'error': str(e)})
    
    def start_streaming(self) -> None:
        """Start streaming trades to Kafka."""
        logger.info(f"Starting SPOT trades streaming for {self.symbol} to topic: {self.topic}")
        
        try:
            self.connector.connect(callback=self.send_trade_to_kafka)
        except KeyboardInterrupt:
            logger.info("SPOT trades streaming stopped by user")
        except Exception as e:
            logger.error(f"SPOT trades streaming failed", extra={'error': str(e)})
            raise
        finally:
            self.producer.flush()
            logger.info(f"Producer flushed. Total trades sent: {self.trade_count}")
    
    def __del__(self):
        """Cleanup on deletion."""
        if hasattr(self, 'producer'):
            self.producer.flush()


class BinanceSpotMultiTradesProducer:
    """Produces trade data for multiple crypto spot symbols."""
    
    def __init__(self, symbols: Optional[List[str]] = None):
        """
        Initialize multi-symbol spot trades producer.
        
        Args:
            symbols: List of trading pairs (defaults to crypto_spot_list from config)
        """
        self.producer = create_producer()
        self.topic = "spot-trades-stream"
        
        self.symbols = symbols or settings.crypto_spot_list
        self.connector = BinanceSpotMultiTradesWebSocket(self.symbols)
        self.trade_counts = {s: 0 for s in self.symbols}
        self.total_trades = 0
        
        logger.info(f"Binance SPOT multi-trades producer initialized for {len(self.symbols)} symbols")
    
    @classmethod
    def from_database(cls) -> 'BinanceSpotMultiTradesProducer':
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
            return cls(symbols=symbols)
        except Exception as e:
            logger.error(f"Failed to load symbols from database: {e}")
            return cls()
    
    def send_trade_to_kafka(self, trade_data: Dict[str, Any]) -> None:
        """Send trade to Kafka."""
        ticker = trade_data.get('ticker')
        if not ticker:
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=trade_data
            )
            
            self.total_trades += 1
            if ticker in self.trade_counts:
                self.trade_counts[ticker] += 1
            
            if self.total_trades % 500 == 0:
                logger.info(f"Sent {self.total_trades} SPOT trades to Kafka", extra={
                    'topic': self.topic,
                    'symbols': len(self.symbols)
                })
                
        except Exception as e:
            logger.error(f"Failed to send SPOT trade", extra={'error': str(e)})
    
    def start_streaming(self) -> None:
        """Start streaming trades for all symbols."""
        logger.info(f"Starting SPOT multi-trades streaming for {len(self.symbols)} symbols")
        logger.info(f"Symbols: {self.symbols}")
        
        try:
            self.connector.connect(callback=self.send_trade_to_kafka)
        except KeyboardInterrupt:
            logger.info("SPOT multi-trades streaming stopped by user")
        except Exception as e:
            logger.error(f"SPOT multi-trades streaming failed", extra={'error': str(e)})
            raise
        finally:
            self.producer.flush()
            logger.info(f"Producer flushed. Total trades: {self.total_trades}")
    
    def __del__(self):
        """Cleanup on deletion."""
        if hasattr(self, 'producer'):
            self.producer.flush()


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1 and sys.argv[1] == "multi":
        if len(sys.argv) > 2 and sys.argv[2] == "db":
            logger.info("Starting SPOT multi-trades producer with symbols from database")
            producer = BinanceSpotMultiTradesProducer.from_database()
        else:
            logger.info("Starting SPOT multi-trades producer with config symbols")
            producer = BinanceSpotMultiTradesProducer()
        
        producer.start_streaming()
    else:
        symbol = sys.argv[1] if len(sys.argv) > 1 else "BTCUSDT"
        
        logger.info(f"Starting Binance SPOT trades producer for {symbol}")
        producer = BinanceSpotTradesProducer(symbol)
        producer.start_streaming()

