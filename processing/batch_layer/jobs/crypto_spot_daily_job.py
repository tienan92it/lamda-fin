"""
Daily job to update crypto spot klines data.
Runs daily to fetch the latest available klines from Binance Vision.
"""

from datetime import datetime, timedelta
from typing import List, Optional
from common.config import settings
from common.logger import setup_logger
from common.utils.db_utils import db_manager
from ingestion.batch.collectors.binance_spot_collector import BinanceSpotCollector

logger = setup_logger(__name__)


class CryptoSpotDailyJob:
    """Daily job to update crypto spot data."""
    
    def __init__(self):
        """Initialize the job."""
        self.binance_spot = BinanceSpotCollector()
        logger.info("Crypto spot daily job initialized")
    
    def get_spot_tickers(self) -> List[str]:
        """
        Get all spot crypto tickers from database.
        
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
            return [row['ticker'] for row in result]
        except Exception as e:
            logger.error(f"Failed to query spot tickers: {e}")
            return []
    
    def get_missing_dates(self, ticker: str, lookback_days: int = 7) -> List[datetime]:
        """
        Get dates missing data for a ticker.
        
        Args:
            ticker: Ticker symbol
            lookback_days: Number of days to check
            
        Returns:
            List of dates missing data
        """
        end_date = datetime.now() - timedelta(days=1)  # Yesterday
        start_date = end_date - timedelta(days=lookback_days)
        
        query = """
        SELECT date 
        FROM daily_candles 
        WHERE ticker = :ticker 
          AND date >= :start_date 
          AND date <= :end_date
        ORDER BY date;
        """
        
        try:
            result = db_manager.execute_query(query, {
                'ticker': ticker,
                'start_date': start_date.date(),
                'end_date': end_date.date()
            })
            
            existing_dates = {row['date'] for row in result}
            
            # Generate all dates in range
            all_dates = []
            current = start_date
            while current <= end_date:
                all_dates.append(current)
                current += timedelta(days=1)
            
            # Find missing dates
            missing = [d for d in all_dates if d.date() not in existing_dates]
            
            return missing
            
        except Exception as e:
            logger.error(f"Failed to get missing dates for {ticker}: {e}")
            return []
    
    def run(self, lookback_days: int = 3) -> dict:
        """
        Run the daily update job.
        
        Args:
            lookback_days: Number of days to check for missing data
            
        Returns:
            Dict with job results
        """
        start_time = datetime.now()
        logger.info("Starting crypto spot daily job", extra={
            'lookback_days': lookback_days
        })
        
        tickers = self.get_spot_tickers()
        
        if not tickers:
            logger.warning("No spot crypto tickers found")
            return {
                'status': 'warning',
                'message': 'No spot crypto tickers found',
                'tickers_processed': 0,
                'records_updated': 0,
                'records_failed': 0
            }
        
        total_updated = 0
        total_failed = 0
        
        for ticker in tickers:
            try:
                missing_dates = self.get_missing_dates(ticker, lookback_days)
                
                if not missing_dates:
                    logger.info(f"{ticker} is up to date")
                    continue
                
                logger.info(f"Updating {ticker} with {len(missing_dates)} missing dates")
                
                # Collect data for missing dates
                for date in missing_dates:
                    try:
                        df = self.binance_spot.download_daily_klines(ticker, "1d", date)
                        
                        if df is not None and not df.empty:
                            df = self.binance_spot.transform_klines_to_candles(df, "1d")
                            self.binance_spot.save_daily_to_warehouse(df)
                            total_updated += 1
                        
                    except Exception as e:
                        logger.warning(f"Failed to collect {ticker} for {date.date()}: {e}")
                        total_failed += 1
                
            except Exception as e:
                total_failed += 1
                logger.error(f"Failed to update {ticker}", extra={
                    'ticker': ticker,
                    'error': str(e)
                })
        
        duration = (datetime.now() - start_time).total_seconds()
        logger.info("Crypto spot daily job completed", extra={
            'duration_seconds': duration,
            'tickers_processed': len(tickers),
            'records_updated': total_updated,
            'records_failed': total_failed
        })
        
        return {
            'status': 'success',
            'duration_seconds': duration,
            'tickers_processed': len(tickers),
            'records_updated': total_updated,
            'records_failed': total_failed
        }


def main():
    """Main entry point."""
    job = CryptoSpotDailyJob()
    job.run()


if __name__ == "__main__":
    import sys
    
    lookback_days = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    
    job = CryptoSpotDailyJob()
    job.run(lookback_days=lookback_days)

