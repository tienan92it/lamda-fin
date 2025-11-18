"""
Binance intraday data collector for high-frequency crypto data.
Collects 1-minute or 5-minute klines for recent days.
"""

from datetime import datetime, timedelta
from typing import List
from common.config import settings
from common.logger import setup_logger
from ingestion.batch.collectors.binance_collector import BinanceDataCollector

logger = setup_logger(__name__)


class CryptoIntradayCollector:
    """Collects intraday cryptocurrency data from Binance."""
    
    def __init__(self):
        """Initialize the collector."""
        self.binance = BinanceDataCollector()
        self.symbols = settings.crypto_list
        logger.info(f"Crypto intraday collector initialized for: {self.symbols}")
    
    def collect_recent_intraday(
        self,
        symbols: List[str] = None,
        interval: str = "1m",
        days: int = 7
    ) -> None:
        """
        Collect recent intraday data for crypto symbols.
        Note: 1-minute data creates large datasets (1440 rows per day).
        
        Args:
            symbols: List of symbols to collect
            interval: Kline interval ('1m', '5m', '15m', '1h')
            days: Number of recent days to collect
        """
        symbols = symbols or self.symbols
        
        # Binance limits: 1-minute data is heavy, limit to recent days
        if interval == "1m" and days > 7:
            logger.warning(f"1-minute data for {days} days is heavy. Limiting to 7 days.")
            days = 7
        
        logger.info(f"Collecting {interval} intraday data for {len(symbols)} symbols", extra={
            'symbols': symbols,
            'interval': interval,
            'days': days
        })
        
        for symbol in symbols:
            try:
                self.binance.collect_recent_data(symbol, interval, days)
                logger.info(f"Completed collection for {symbol}")
            except Exception as e:
                logger.error(f"Failed to collect {symbol}", extra={
                    'symbol': symbol,
                    'error': str(e)
                })
        
        logger.info("Intraday collection completed")


if __name__ == "__main__":
    import sys
    
    interval = sys.argv[1] if len(sys.argv) > 1 else "5m"
    days = int(sys.argv[2]) if len(sys.argv) > 2 else 3
    
    collector = CryptoIntradayCollector()
    collector.collect_recent_intraday(interval=interval, days=days)

