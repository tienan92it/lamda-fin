#!/usr/bin/env python3
"""
Sync warehouse data to Bronze layer in MinIO.
Exports all historical data from TimescaleDB to the Bronze layer for medallion architecture.
"""

import pandas as pd
from datetime import datetime
from typing import List, Optional
from common.config import settings
from common.logger import setup_logger
from common.utils.db_utils import db_manager
from common.medallion.layer_manager import MedallionLayer, medallion_manager

logger = setup_logger(__name__)


def fetch_warehouse_data(ticker: str, start_date: Optional[str] = None, end_date: Optional[str] = None) -> pd.DataFrame:
    """Fetch all daily candles from warehouse for a ticker."""
    query = """
    SELECT 
        ticker, date, open, high, low, close, volume
    FROM daily_candles
    WHERE ticker = :ticker
    """
    params = {'ticker': ticker}
    
    if start_date:
        query += " AND date >= :start_date"
        params['start_date'] = start_date
    if end_date:
        query += " AND date <= :end_date"
        params['end_date'] = end_date
    
    query += " ORDER BY date"
    
    results = db_manager.execute_query(query, params)
    return pd.DataFrame(results)


def sync_ticker_to_bronze(ticker: str, batch_size: int = 100) -> dict:
    """
    Sync all warehouse data for a ticker to Bronze layer.
    
    Args:
        ticker: Ticker symbol
        batch_size: Number of days per parquet file
        
    Returns:
        Dict with results
    """
    logger.info(f"Syncing {ticker} from warehouse to Bronze layer")
    
    df = fetch_warehouse_data(ticker)
    
    if df.empty:
        logger.warning(f"No data found for {ticker}")
        return {'ticker': ticker, 'status': 'no_data', 'records': 0, 'files': 0}
    
    logger.info(f"Found {len(df)} records for {ticker} ({df['date'].min()} to {df['date'].max()})")
    
    # Convert date column
    df['date'] = pd.to_datetime(df['date'])
    
    # Add source metadata
    df['source'] = 'binance'
    df['market_type'] = 'spot'
    
    # Write in batches (by month for better organization)
    files_written = 0
    total_records = 0
    
    # Group by year-month
    df['year_month'] = df['date'].dt.to_period('M')
    
    for period, group_df in df.groupby('year_month'):
        try:
            # Remove helper column
            write_df = group_df.drop(columns=['year_month'])
            
            # Write to Bronze layer
            path = medallion_manager.write_dataframe(
                df=write_df,
                layer=MedallionLayer.BRONZE,
                source="binance",
                data_type="spot/klines/1d",
                ticker=ticker,
                timestamp=datetime.now(),
                metadata={
                    'market_type': 'spot',
                    'data_source': 'warehouse_sync',
                    'period': str(period),
                    'record_count': len(write_df)
                }
            )
            
            files_written += 1
            total_records += len(write_df)
            
        except Exception as e:
            logger.error(f"Failed to write batch for {ticker} {period}: {e}")
    
    logger.info(f"Synced {ticker}: {total_records} records in {files_written} files")
    
    return {
        'ticker': ticker,
        'status': 'success',
        'records': total_records,
        'files': files_written,
        'date_range': f"{df['date'].min().date()} to {df['date'].max().date()}"
    }


def run_sync(tickers: List[str] = None):
    """
    Sync all warehouse data to Bronze layer.
    
    Args:
        tickers: List of tickers to sync (default: all crypto spot)
    """
    if tickers is None:
        tickers = settings.crypto_spot_list
    
    # Remove USDTUSD as it has limited data
    tickers = [t for t in tickers if t != 'USDTUSD']
    
    logger.info("=" * 60)
    logger.info("SYNC WAREHOUSE TO BRONZE LAYER")
    logger.info("=" * 60)
    logger.info(f"Tickers: {tickers}")
    
    results = []
    total_records = 0
    total_files = 0
    
    for ticker in tickers:
        result = sync_ticker_to_bronze(ticker)
        results.append(result)
        total_records += result.get('records', 0)
        total_files += result.get('files', 0)
    
    # Summary
    logger.info("=" * 60)
    logger.info("SYNC COMPLETE")
    logger.info("=" * 60)
    logger.info(f"Total records synced: {total_records}")
    logger.info(f"Total files written: {total_files}")
    
    for r in results:
        status_icon = "✓" if r['status'] == 'success' else "✗"
        logger.info(f"  {status_icon} {r['ticker']}: {r.get('records', 0)} records, {r.get('files', 0)} files")
    
    return {
        'status': 'success',
        'total_records': total_records,
        'total_files': total_files,
        'results': results
    }


if __name__ == "__main__":
    import sys
    
    tickers = None
    for arg in sys.argv[1:]:
        if arg.startswith('--ticker='):
            tickers = [arg.split('=')[1]]
    
    result = run_sync(tickers=tickers)
    print(f"\nResult: {result}")
