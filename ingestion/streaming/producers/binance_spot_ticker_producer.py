"""
Kafka producer for real-time crypto spot ticker from Binance.
Receives price updates every second via ticker stream.
Supports single symbol, multi-symbol, or all tickers streaming.
"""

from typing import Dict, Any, List, Optional
from common.config import settings
from common.logger import setup_logger
from common.utils.kafka_utils import create_producer, produce_message
from common.utils.db_utils import db_manager
from ingestion.streaming.connectors.binance_spot_ticker_websocket import (
    BinanceSpotTickerWebSocket,
    BinanceSpotMultiTickerWebSocket,
    BinanceSpotAllTickersWebSocket
)

logger = setup_logger(__name__)


class BinanceSpotTickerProducer:
    """
    Produces real-time crypto spot ticker data to Kafka.
    Updates every second with current price and 24h stats.
    """
    
    def __init__(self, symbol: str = "BTCUSDT", use_mini: bool = True):
        """
        Initialize Binance spot ticker producer for single symbol.
        
        Args:
            symbol: Trading pair (e.g., 'BTCUSDT')
            use_mini: Use mini ticker (lighter payload) vs full ticker
        """
        self.producer = create_producer()
        self.topic = settings.kafka_price_topic
        self.symbol = symbol
        self.use_mini = use_mini
        self.connector = BinanceSpotTickerWebSocket(symbol.lower(), use_mini)
        self.update_count = 0
        logger.info(f"Binance SPOT ticker producer initialized for {symbol} (every second)")
    
    def send_ticker_to_kafka(self, ticker_data: Dict[str, Any]) -> None:
        """Send ticker update to Kafka."""
        ticker = ticker_data.get('ticker')
        if not ticker:
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=ticker_data
            )
            
            self.update_count += 1
            
            # Log every 60 updates (approximately every minute)
            if self.update_count % 60 == 0:
                logger.info(f"Sent {self.update_count} SPOT ticker updates to Kafka", extra={
                    'ticker': ticker,
                    'topic': self.topic,
                    'price': ticker_data.get('close')
                })
                
        except Exception as e:
            logger.error(f"Failed to send SPOT ticker", extra={'error': str(e)})
    
    def start_streaming(self) -> None:
        """Start streaming ticker updates to Kafka (every second)."""
        logger.info(f"Starting Binance SPOT ticker streaming for {self.symbol}")
        logger.info("Receiving price updates every second!")
        
        try:
            self.connector.connect(callback=self.send_ticker_to_kafka)
        except KeyboardInterrupt:
            logger.info("SPOT ticker streaming stopped by user")
        except Exception as e:
            logger.error(f"SPOT ticker streaming failed", extra={'error': str(e)})
            raise
        finally:
            self.producer.flush()
            logger.info(f"Producer flushed. Total updates: {self.update_count}")
    
    def __del__(self):
        """Cleanup on deletion."""
        if hasattr(self, 'producer'):
            self.producer.flush()


class BinanceSpotMultiTickerProducer:
    """Produces real-time ticker data for multiple crypto spot symbols (every second)."""
    
    def __init__(self, symbols: Optional[List[str]] = None, use_mini: bool = True):
        """
        Initialize multi-symbol spot ticker producer.
        
        Args:
            symbols: List of trading pairs (defaults to crypto_spot_list from config)
            use_mini: Use mini ticker vs full ticker
        """
        self.producer = create_producer()
        self.topic = settings.kafka_price_topic
        self.use_mini = use_mini
        
        self.symbols = symbols or settings.crypto_spot_list
        self.connector = BinanceSpotMultiTickerWebSocket(self.symbols, use_mini)
        self.update_counts = {s: 0 for s in self.symbols}
        self.total_updates = 0
        
        logger.info(f"Binance SPOT multi-ticker producer initialized for {len(self.symbols)} symbols")
    
    @classmethod
    def from_database(cls, use_mini: bool = True) -> 'BinanceSpotMultiTickerProducer':
        """
        Create producer with symbols from database.
        
        Args:
            use_mini: Use mini ticker vs full ticker
            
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
            return cls(symbols=symbols, use_mini=use_mini)
        except Exception as e:
            logger.error(f"Failed to load symbols from database: {e}")
            return cls(use_mini=use_mini)
    
    def send_ticker_to_kafka(self, ticker_data: Dict[str, Any]) -> None:
        """Send ticker update to Kafka."""
        ticker = ticker_data.get('ticker')
        if not ticker:
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=ticker_data
            )
            
            self.total_updates += 1
            if ticker in self.update_counts:
                self.update_counts[ticker] += 1
            
            # Log every 500 updates
            if self.total_updates % 500 == 0:
                logger.info(f"Sent {self.total_updates} SPOT ticker updates to Kafka", extra={
                    'topic': self.topic,
                    'symbols': len(self.symbols)
                })
                
        except Exception as e:
            logger.error(f"Failed to send SPOT ticker", extra={'error': str(e)})
    
    def start_streaming(self) -> None:
        """Start streaming ticker updates for all symbols (every second per symbol)."""
        logger.info(f"Starting Binance SPOT multi-ticker streaming for {len(self.symbols)} symbols")
        logger.info(f"Symbols: {self.symbols}")
        logger.info("Each symbol receives updates every second!")
        
        try:
            self.connector.connect(callback=self.send_ticker_to_kafka)
        except KeyboardInterrupt:
            logger.info("SPOT multi-ticker streaming stopped by user")
        except Exception as e:
            logger.error(f"SPOT multi-ticker streaming failed", extra={'error': str(e)})
            raise
        finally:
            self.producer.flush()
            logger.info(f"Producer flushed. Total updates: {self.total_updates}")
    
    def __del__(self):
        """Cleanup on deletion."""
        if hasattr(self, 'producer'):
            self.producer.flush()


class BinanceSpotAllTickersProducer:
    """
    Produces real-time ticker data for ALL Binance spot symbols.
    Receives updates for all trading pairs every second.
    """
    
    def __init__(self, use_mini: bool = True, filter_symbols: Optional[List[str]] = None):
        """
        Initialize all-tickers producer.
        
        Args:
            use_mini: Use mini ticker (recommended for all tickers)
            filter_symbols: Optional list of symbols to filter (only send these to Kafka)
        """
        self.producer = create_producer()
        self.topic = settings.kafka_price_topic
        self.use_mini = use_mini
        self.filter_symbols = set(s.upper() for s in filter_symbols) if filter_symbols else None
        self.connector = BinanceSpotAllTickersWebSocket(use_mini)
        self.total_updates = 0
        self.filtered_updates = 0
        
        if self.filter_symbols:
            logger.info(f"Binance SPOT all-tickers producer initialized (filtering {len(self.filter_symbols)} symbols)")
        else:
            logger.info("Binance SPOT all-tickers producer initialized (ALL symbols)")
    
    @classmethod
    def from_database(cls, use_mini: bool = True) -> 'BinanceSpotAllTickersProducer':
        """Create producer filtering only symbols from database."""
        query = """
        SELECT ticker 
        FROM tickers 
        WHERE asset_type = 'crypto' 
          AND industry = 'Crypto Spot';
        """
        
        try:
            result = db_manager.execute_query(query)
            symbols = [row['ticker'] for row in result]
            logger.info(f"Filtering for {len(symbols)} spot symbols from database")
            return cls(use_mini=use_mini, filter_symbols=symbols)
        except Exception as e:
            logger.error(f"Failed to load symbols from database: {e}")
            return cls(use_mini=use_mini)
    
    def send_ticker_to_kafka(self, ticker_data: Dict[str, Any]) -> None:
        """Send ticker update to Kafka (with optional filtering)."""
        ticker = ticker_data.get('ticker')
        if not ticker:
            return
        
        self.total_updates += 1
        
        # Apply filter if configured
        if self.filter_symbols and ticker not in self.filter_symbols:
            return
        
        try:
            produce_message(
                producer=self.producer,
                topic=self.topic,
                key=ticker,
                value=ticker_data
            )
            
            self.filtered_updates += 1
            
            # Log every 1000 filtered updates
            if self.filtered_updates % 1000 == 0:
                logger.info(f"Sent {self.filtered_updates} SPOT ticker updates to Kafka", extra={
                    'topic': self.topic,
                    'total_received': self.total_updates,
                    'filtered_sent': self.filtered_updates
                })
                
        except Exception as e:
            logger.error(f"Failed to send SPOT ticker", extra={'error': str(e)})
    
    def start_streaming(self) -> None:
        """Start streaming all ticker updates."""
        logger.info("Starting Binance SPOT all-tickers streaming")
        if self.filter_symbols:
            logger.info(f"Filtering for: {list(self.filter_symbols)[:10]}...")
        logger.info("Receiving updates for ALL symbols every second!")
        
        try:
            self.connector.connect(callback=self.send_ticker_to_kafka)
        except KeyboardInterrupt:
            logger.info("SPOT all-tickers streaming stopped by user")
        except Exception as e:
            logger.error(f"SPOT all-tickers streaming failed", extra={'error': str(e)})
            raise
        finally:
            self.producer.flush()
            logger.info(f"Producer flushed. Total: {self.total_updates}, Sent: {self.filtered_updates}")
    
    def __del__(self):
        """Cleanup on deletion."""
        if hasattr(self, 'producer'):
            self.producer.flush()


if __name__ == "__main__":
    import sys
    
    mode = sys.argv[1] if len(sys.argv) > 1 else "single"
    
    if mode == "all":
        # All tickers (optionally filtered by database)
        if len(sys.argv) > 2 and sys.argv[2] == "db":
            logger.info("Starting all-tickers producer with database filter")
            producer = BinanceSpotAllTickersProducer.from_database()
        else:
            logger.info("Starting all-tickers producer (ALL symbols)")
            producer = BinanceSpotAllTickersProducer()
        producer.start_streaming()
        
    elif mode == "multi":
        # Multi-symbol
        if len(sys.argv) > 2 and sys.argv[2] == "db":
            logger.info("Starting multi-ticker producer with symbols from database")
            producer = BinanceSpotMultiTickerProducer.from_database()
        else:
            logger.info("Starting multi-ticker producer with config symbols")
            producer = BinanceSpotMultiTickerProducer()
        producer.start_streaming()
        
    else:
        # Single symbol
        symbol = mode if mode != "single" else "BTCUSDT"
        use_mini = "--full" not in sys.argv
        
        logger.info(f"Starting Binance SPOT ticker producer for {symbol} (every second)")
        producer = BinanceSpotTickerProducer(symbol, use_mini)
        producer.start_streaming()

