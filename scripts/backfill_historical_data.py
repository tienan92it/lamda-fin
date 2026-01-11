#!/usr/bin/env python3
"""
Backfill historical data from Binance Vision.
Fills gaps and extends data to 2 years for all crypto spot symbols.
"""

import sys
from datetime import datetime, timedelta
from typing import List, Set
from common.config import settings
from common.logger import setup_logger
from common.utils.db_utils import db_manager
from ingestion.batch.collectors.binance_spot_collector import BinanceSpotCollector

logger = setup_logger(__name__)


def get_existing_dates(ticker: str) -> Set[datetime]:
    """Get all existing dates for a ticker from warehouse."""
    query = """
    SELECT date FROM daily_candles WHERE ticker = :ticker ORDER BY date;
    """
    try:
        results = db_manager.execute_query(query, {'ticker': ticker})
        return {row['date'] for row in results}
    except Exception as e:
        logger.error(f"Failed to get existing dates for {ticker}: {e}")
        return set()


def get_missing_dates(ticker: str, start_date: datetime, end_date: datetime) -> List[datetime]:
    """Find all missing dates for a ticker in the given range."""
    existing_dates = get_existing_dates(ticker)
    
    missing = []
    current = start_date
    while current <= end_date:
        if current.date() not in existing_dates:
            missing.append(current)
        current += timedelta(days=1)
    
    return missing


def backfill_ticker(
    collector: BinanceSpotCollector,
    ticker: str,
    start_date: datetime,
    end_date: datetime,
    batch_size: int = 30
) -> dict:
    """
    Backfill data for a single ticker.
    
    Args:
        collector: BinanceSpotCollector instance
        ticker: Ticker symbol
        start_date: Start date for backfill
        end_date: End date for backfill
        batch_size: Number of days to process before logging progress
        
    Returns:
        Dict with results
    """
    logger.info(f"Checking {ticker} for missing data from {start_date.date()} to {end_date.date()}")
    
    missing_dates = get_missing_dates(ticker, start_date, end_date)
    
    if not missing_dates:
        logger.info(f"{ticker}: No missing dates, data is complete!")
        return {'ticker': ticker, 'status': 'complete', 'collected': 0, 'failed': 0}
    
    logger.info(f"{ticker}: Found {len(missing_dates)} missing dates to collect")
    
    collected = 0
    failed = 0
    
    for i, date in enumerate(missing_dates):
        try:
            df = collector.download_daily_klines(ticker, "1d", date)
            
            if df is not None and not df.empty:
                df = collector.transform_klines_to_candles(df, "1d")
                
                # Save to Bronze layer (Medallion)
                collector.save_to_data_lake(df, ticker, "klines/1d")
                
                # Save to warehouse (backward compatibility)
                collector.save_daily_to_warehouse(df)
                
                collected += 1
            else:
                failed += 1
                
        except Exception as e:
            failed += 1
            logger.warning(f"Failed to collect {ticker} for {date.date()}: {e}")
        
        # Progress logging
        if (i + 1) % batch_size == 0:
            logger.info(f"{ticker}: Progress {i+1}/{len(missing_dates)} - collected: {collected}, failed: {failed}")
    
    logger.info(f"{ticker}: Completed - collected: {collected}, failed: {failed}")
    
    return {
        'ticker': ticker,
        'status': 'success' if collected > 0 else 'no_data',
        'missing_dates': len(missing_dates),
        'collected': collected,
        'failed': failed
    }


def run_backfill(years: int = 2, tickers: List[str] = None):
    """
    Run the full backfill process.
    
    Args:
        years: Number of years of history to ensure
        tickers: List of tickers to process (default: all crypto spot)
    """
    # Calculate date range
    end_date = datetime.now() - timedelta(days=1)  # Yesterday
    start_date = end_date - timedelta(days=years * 365)
    
    logger.info(f"=" * 60)
    logger.info(f"BACKFILL HISTORICAL DATA")
    logger.info(f"=" * 60)
    logger.info(f"Target: {years} years of data")
    logger.info(f"Date range: {start_date.date()} to {end_date.date()}")
    logger.info(f"Total days: {(end_date - start_date).days + 1}")
    
    # Get tickers
    if tickers is None:
        tickers = settings.crypto_spot_list
    
    # Remove USDTUSD as it has limited history on Binance
    tickers = [t for t in tickers if t != 'USDTUSD']
    
    logger.info(f"Tickers: {tickers}")
    logger.info(f"=" * 60)
    
    collector = BinanceSpotCollector()
    
    results = []
    total_collected = 0
    total_failed = 0
    
    for ticker in tickers:
        result = backfill_ticker(collector, ticker, start_date, end_date)
        results.append(result)
        total_collected += result['collected']
        total_failed += result['failed']
        
        # Small delay between tickers to be nice to Binance servers
        import time
        time.sleep(1)
    
    # Summary
    logger.info(f"=" * 60)
    logger.info(f"BACKFILL COMPLETE")
    logger.info(f"=" * 60)
    logger.info(f"Total records collected: {total_collected}")
    logger.info(f"Total failed: {total_failed}")
    
    for r in results:
        status_icon = "✓" if r['status'] == 'complete' or r['collected'] > 0 else "✗"
        logger.info(f"  {status_icon} {r['ticker']}: {r['collected']} collected, {r['failed']} failed")
    
    return {
        'status': 'success',
        'total_collected': total_collected,
        'total_failed': total_failed,
        'results': results
    }


if __name__ == "__main__":
    # Parse arguments
    years = 2
    tickers = None
    
    for arg in sys.argv[1:]:
        if arg.startswith('--years='):
            years = int(arg.split('=')[1])
        elif arg.startswith('--ticker='):
            tickers = [arg.split('=')[1]]
    
    result = run_backfill(years=years, tickers=tickers)
    print(f"\nResult: {result}")
