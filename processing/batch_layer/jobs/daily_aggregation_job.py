"""
Daily aggregation job for batch processing.
Aggregates raw price data into daily candles and saves to warehouse.
"""

import pandas as pd
from datetime import datetime, timedelta
from typing import List, Optional
from common.config import settings
from common.logger import setup_logger
from common.utils.db_utils import db_manager
from common.utils.parquet_utils import parquet_manager

logger = setup_logger(__name__)


class DailyAggregationJob:
    """Aggregates price data into daily candles."""
    
    def __init__(self):
        """Initialize the aggregation job."""
        self.tickers = settings.ticker_list
        logger.info("Daily aggregation job initialized")
    
    def aggregate_from_timeseries(
        self,
        ticker: str,
        start_date: datetime,
        end_date: datetime
    ) -> pd.DataFrame:
        """
        Aggregate intraday data from TimescaleDB into daily candles.
        
        Args:
            ticker: Stock ticker symbol
            start_date: Start date
            end_date: End date
            
        Returns:
            DataFrame with daily candles
        """
        query = """
        SELECT 
            DATE(timestamp) as date,
            ticker,
            first(open, timestamp) as open,
            max(high) as high,
            min(low) as low,
            last(close, timestamp) as close,
            last(close, timestamp) as adjusted_close,
            sum(volume) as volume,
            0 as dividend,
            1 as split_coefficient
        FROM price_ticks
        WHERE ticker = :ticker
          AND timestamp >= :start_date
          AND timestamp < :end_date
        GROUP BY DATE(timestamp), ticker
        ORDER BY date;
        """
        
        try:
            results = db_manager.execute_query(query, {
                'ticker': ticker,
                'start_date': start_date,
                'end_date': end_date
            })
            
            if not results:
                logger.info(f"No timeseries data found for {ticker}")
                return pd.DataFrame()
            
            df = pd.DataFrame(results)
            logger.info(f"Aggregated {len(df)} daily candles for {ticker} from timeseries")
            return df
            
        except Exception as e:
            logger.error(f"Failed to aggregate from timeseries", extra={
                'ticker': ticker,
                'error': str(e)
            })
            return pd.DataFrame()
    
    def aggregate_from_data_lake(
        self,
        ticker: str,
        start_date: datetime,
        end_date: datetime
    ) -> pd.DataFrame:
        """
        Aggregate data from data lake (MinIO) into daily candles.
        
        Args:
            ticker: Stock ticker symbol
            start_date: Start date
            end_date: End date
            
        Returns:
            DataFrame with daily candles
        """
        try:
            # Read partitioned data from data lake
            df = parquet_manager.read_partitioned_data(
                ticker=ticker,
                data_type='historical_prices',
                start_date=start_date,
                end_date=end_date
            )
            
            if df.empty:
                logger.info(f"No data lake data found for {ticker}")
                return pd.DataFrame()
            
            # Ensure date column
            if 'date' in df.columns:
                df['date'] = pd.to_datetime(df['date'])
            elif 'timestamp' in df.columns:
                df['date'] = pd.to_datetime(df['timestamp']).dt.date
            
            # Group by date and aggregate
            daily_df = df.groupby('date').agg({
                'open': 'first',
                'high': 'max',
                'low': 'min',
                'close': 'last',
                'volume': 'sum'
            }).reset_index()
            
            daily_df['ticker'] = ticker
            daily_df['adjusted_close'] = daily_df['close']
            daily_df['dividend'] = 0
            daily_df['split_coefficient'] = 1
            
            logger.info(f"Aggregated {len(daily_df)} daily candles for {ticker} from data lake")
            return daily_df
            
        except Exception as e:
            logger.error(f"Failed to aggregate from data lake", extra={
                'ticker': ticker,
                'error': str(e)
            })
            return pd.DataFrame()
    
    def save_to_warehouse(self, df: pd.DataFrame) -> None:
        """
        Save daily candles to warehouse.
        
        Args:
            df: DataFrame with daily candles
        """
        if df.empty:
            return
        
        try:
            records = df.to_dict('records')
            
            # Use :param syntax for SQLAlchemy 2.0
            query = """
            INSERT INTO daily_candles (date, ticker, open, high, low, close, adjusted_close, volume, dividend, split_coefficient)
            VALUES (:date, :ticker, :open, :high, :low, :close, :adjusted_close, :volume, :dividend, :split_coefficient)
            ON CONFLICT (date, ticker) DO UPDATE
            SET open = EXCLUDED.open,
                high = EXCLUDED.high,
                low = EXCLUDED.low,
                close = EXCLUDED.close,
                adjusted_close = EXCLUDED.adjusted_close,
                volume = EXCLUDED.volume,
                dividend = EXCLUDED.dividend,
                split_coefficient = EXCLUDED.split_coefficient;
            """
            
            db_manager.execute_many(query, records)
            logger.info(f"Saved {len(records)} daily candles to warehouse")
            
        except Exception as e:
            logger.error(f"Failed to save daily candles", extra={
                'error': str(e),
                'records': len(df)
            })
    
    def run(
        self,
        tickers: Optional[List[str]] = None,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        source: str = 'timeseries'
    ) -> None:
        """
        Run daily aggregation job.
        
        Args:
            tickers: List of tickers to process
            start_date: Start date (defaults to yesterday)
            end_date: End date (defaults to today)
            source: Data source ('timeseries' or 'data_lake')
        """
        tickers = tickers or self.tickers
        
        if start_date is None:
            start_date = datetime.now() - timedelta(days=1)
        if end_date is None:
            end_date = datetime.now()
        
        logger.info(f"Starting daily aggregation job", extra={
            'tickers': len(tickers),
            'start_date': start_date.date(),
            'end_date': end_date.date(),
            'source': source
        })
        
        for ticker in tickers:
            try:
                if source == 'timeseries':
                    df = self.aggregate_from_timeseries(ticker, start_date, end_date)
                else:
                    df = self.aggregate_from_data_lake(ticker, start_date, end_date)
                
                if not df.empty:
                    self.save_to_warehouse(df)
                
            except Exception as e:
                logger.error(f"Failed to process {ticker}", extra={
                    'ticker': ticker,
                    'error': str(e)
                })
                continue
        
        logger.info("Daily aggregation job completed")


if __name__ == "__main__":
    job = DailyAggregationJob()
    job.run()

