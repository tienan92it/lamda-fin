"""
Crypto spot historical data collector.
Queries spot crypto tickers from database and pulls historical klines from Binance Vision.
"""

from datetime import datetime, timedelta
from typing import List, Optional
from common.config import settings
from common.logger import setup_logger
from common.utils.db_utils import db_manager
from ingestion.batch.collectors.binance_spot_collector import BinanceSpotCollector

logger = setup_logger(__name__)


class CryptoSpotHistoricalCollector:
    """Collects historical spot data for all crypto tickers in database."""
    
    def __init__(self):
        """Initialize the collector."""
        self.binance_spot = BinanceSpotCollector()
        logger.info("Crypto spot historical collector initialized")
    
    def get_spot_tickers_from_db(self) -> List[str]:
        """
        Query spot crypto tickers from the database.
        
        Returns:
            List of ticker symbols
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
            tickers = [row['ticker'] for row in result]
            logger.info(f"Found {len(tickers)} spot crypto tickers in database")
            return tickers
        except Exception as e:
            logger.error(f"Failed to query spot tickers: {e}")
            return []
    
    def get_last_date_for_ticker(self, ticker: str) -> Optional[datetime]:
        """
        Get the last date we have data for a ticker.
        
        Args:
            ticker: Ticker symbol
            
        Returns:
            Last date with data or None
        """
        query = """
        SELECT MAX(date) as last_date 
        FROM daily_candles 
        WHERE ticker = :ticker;
        """
        
        try:
            result = db_manager.execute_query(query, {'ticker': ticker})
            if result and result[0]['last_date']:
                return datetime.combine(result[0]['last_date'], datetime.min.time())
            return None
        except Exception as e:
            logger.error(f"Failed to get last date for {ticker}: {e}")
            return None
    
    def collect_historical_data(
        self,
        days: int = 365,
        interval: str = "1d",
        delay_seconds: float = 0.2
    ) -> None:
        """
        Collect historical data for all spot crypto tickers.
        
        Args:
            days: Number of days to collect (default 1 year)
            interval: Kline interval
            delay_seconds: Delay between requests
        """
        tickers = self.get_spot_tickers_from_db()
        
        if not tickers:
            logger.warning("No spot crypto tickers found in database")
            return
        
        end_date = datetime.now() - timedelta(days=1)  # Yesterday (today's data not available yet)
        start_date = end_date - timedelta(days=days)
        
        logger.info(f"Collecting historical data for {len(tickers)} tickers", extra={
            'tickers': tickers,
            'start_date': start_date.date(),
            'end_date': end_date.date(),
            'interval': interval
        })
        
        total_success = 0
        total_failed = 0
        
        for ticker in tickers:
            try:
                logger.info(f"Collecting historical data for {ticker}")
                
                self.binance_spot.collect_date_range(
                    symbol=ticker,
                    interval=interval,
                    start_date=start_date,
                    end_date=end_date,
                    delay_seconds=delay_seconds
                )
                
                total_success += 1
                logger.info(f"Completed historical collection for {ticker}")
                
            except Exception as e:
                total_failed += 1
                logger.error(f"Failed to collect historical data for {ticker}", extra={
                    'ticker': ticker,
                    'error': str(e)
                })
        
        logger.info(f"Historical collection completed", extra={
            'successful': total_success,
            'failed': total_failed,
            'total': len(tickers)
        })
    
    def collect_incremental_update(
        self,
        interval: str = "1d",
        delay_seconds: float = 0.1
    ) -> None:
        """
        Collect incremental updates (new data since last collection).
        
        Args:
            interval: Kline interval
            delay_seconds: Delay between requests
        """
        tickers = self.get_spot_tickers_from_db()
        
        if not tickers:
            logger.warning("No spot crypto tickers found in database")
            return
        
        end_date = datetime.now() - timedelta(days=1)  # Yesterday
        
        logger.info(f"Running incremental update for {len(tickers)} tickers")
        
        total_success = 0
        total_failed = 0
        
        for ticker in tickers:
            try:
                # Get last date we have data for
                last_date = self.get_last_date_for_ticker(ticker)
                
                if last_date:
                    # Start from day after last data
                    start_date = last_date + timedelta(days=1)
                else:
                    # No data, collect last 30 days
                    start_date = end_date - timedelta(days=30)
                
                # Skip if already up to date
                if start_date > end_date:
                    logger.info(f"{ticker} is already up to date")
                    continue
                
                days_to_collect = (end_date - start_date).days + 1
                logger.info(f"Collecting {days_to_collect} days for {ticker}", extra={
                    'ticker': ticker,
                    'start_date': start_date.date(),
                    'end_date': end_date.date()
                })
                
                self.binance_spot.collect_date_range(
                    symbol=ticker,
                    interval=interval,
                    start_date=start_date,
                    end_date=end_date,
                    delay_seconds=delay_seconds
                )
                
                total_success += 1
                
            except Exception as e:
                total_failed += 1
                logger.error(f"Failed to update {ticker}", extra={
                    'ticker': ticker,
                    'error': str(e)
                })
        
        logger.info(f"Incremental update completed", extra={
            'successful': total_success,
            'failed': total_failed,
            'total': len(tickers)
        })


def run_historical_collection(days: int = 365):
    """Run historical data collection."""
    collector = CryptoSpotHistoricalCollector()
    collector.collect_historical_data(days=days)


def run_incremental_update():
    """Run incremental data update."""
    collector = CryptoSpotHistoricalCollector()
    collector.collect_incremental_update()


if __name__ == "__main__":
    import sys
    
    if len(sys.argv) > 1:
        if sys.argv[1] == "update":
            # Incremental update
            run_incremental_update()
        else:
            # Historical collection with custom days
            days = int(sys.argv[1])
            run_historical_collection(days=days)
    else:
        # Default: collect 1 year of historical data
        run_historical_collection(days=365)

