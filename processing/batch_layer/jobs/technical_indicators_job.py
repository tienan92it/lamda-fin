"""
Technical indicators calculation job.
Calculates various technical indicators for daily candles.
"""

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from typing import List, Optional
from common.config import settings
from common.logger import setup_logger
from common.utils.db_utils import db_manager

logger = setup_logger(__name__)


class TechnicalIndicatorsJob:
    """Calculates technical indicators for daily price data."""
    
    def __init__(self):
        """Initialize the indicators job."""
        self.tickers = settings.crypto_spot_list
        logger.info("Technical indicators job initialized")
    
    def fetch_price_data(
        self,
        ticker: str,
        lookback_days: int = 250
    ) -> pd.DataFrame:
        """
        Fetch price data from warehouse.
        
        Args:
            ticker: Stock ticker symbol
            lookback_days: Number of days to fetch
            
        Returns:
            DataFrame with price data
        """
        query = """
        SELECT date, ticker, open, high, low, close, volume
        FROM daily_candles
        WHERE ticker = :ticker
        ORDER BY date DESC
        LIMIT :limit;
        """
        
        try:
            results = db_manager.execute_query(query, {
                'ticker': ticker,
                'limit': lookback_days
            })
            
            if not results:
                logger.warning(f"No price data found for {ticker}")
                return pd.DataFrame()
            
            df = pd.DataFrame(results)
            df['date'] = pd.to_datetime(df['date'])
            df = df.sort_values('date')
            
            logger.info(f"Fetched {len(df)} days of price data for {ticker}")
            return df
            
        except Exception as e:
            logger.error(f"Failed to fetch price data", extra={
                'ticker': ticker,
                'error': str(e)
            })
            return pd.DataFrame()
    
    def calculate_sma(self, df: pd.DataFrame, periods: List[int]) -> pd.DataFrame:
        """
        Calculate Simple Moving Averages.
        
        Args:
            df: DataFrame with price data
            periods: List of periods to calculate
            
        Returns:
            DataFrame with SMA columns added
        """
        for period in periods:
            df[f'sma_{period}'] = df['close'].rolling(window=period).mean()
        return df
    
    def calculate_ema(self, df: pd.DataFrame, periods: List[int]) -> pd.DataFrame:
        """
        Calculate Exponential Moving Averages.
        
        Args:
            df: DataFrame with price data
            periods: List of periods to calculate
            
        Returns:
            DataFrame with EMA columns added
        """
        for period in periods:
            df[f'ema_{period}'] = df['close'].ewm(span=period, adjust=False).mean()
        return df
    
    def calculate_rsi(self, df: pd.DataFrame, period: int = 14) -> pd.DataFrame:
        """
        Calculate Relative Strength Index.
        
        Args:
            df: DataFrame with price data
            period: RSI period
            
        Returns:
            DataFrame with RSI column added
        """
        delta = df['close'].diff()
        gain = (delta.where(delta > 0, 0)).rolling(window=period).mean()
        loss = (-delta.where(delta < 0, 0)).rolling(window=period).mean()
        
        rs = gain / loss
        df[f'rsi_{period}'] = 100 - (100 / (1 + rs))
        return df
    
    def calculate_macd(
        self,
        df: pd.DataFrame,
        fast: int = 12,
        slow: int = 26,
        signal: int = 9
    ) -> pd.DataFrame:
        """
        Calculate MACD (Moving Average Convergence Divergence).
        
        Args:
            df: DataFrame with price data
            fast: Fast EMA period
            slow: Slow EMA period
            signal: Signal line period
            
        Returns:
            DataFrame with MACD columns added
        """
        ema_fast = df['close'].ewm(span=fast, adjust=False).mean()
        ema_slow = df['close'].ewm(span=slow, adjust=False).mean()
        
        df['macd'] = ema_fast - ema_slow
        df['macd_signal'] = df['macd'].ewm(span=signal, adjust=False).mean()
        df['macd_histogram'] = df['macd'] - df['macd_signal']
        
        return df
    
    def calculate_bollinger_bands(
        self,
        df: pd.DataFrame,
        period: int = 20,
        std_dev: float = 2.0
    ) -> pd.DataFrame:
        """
        Calculate Bollinger Bands.
        
        Args:
            df: DataFrame with price data
            period: Moving average period
            std_dev: Number of standard deviations
            
        Returns:
            DataFrame with Bollinger Bands columns added
        """
        df['bollinger_middle'] = df['close'].rolling(window=period).mean()
        rolling_std = df['close'].rolling(window=period).std()
        
        df['bollinger_upper'] = df['bollinger_middle'] + (rolling_std * std_dev)
        df['bollinger_lower'] = df['bollinger_middle'] - (rolling_std * std_dev)
        
        return df
    
    def calculate_atr(self, df: pd.DataFrame, period: int = 14) -> pd.DataFrame:
        """
        Calculate Average True Range.
        
        Args:
            df: DataFrame with price data
            period: ATR period
            
        Returns:
            DataFrame with ATR column added
        """
        high_low = df['high'] - df['low']
        high_close = np.abs(df['high'] - df['close'].shift())
        low_close = np.abs(df['low'] - df['close'].shift())
        
        true_range = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
        df[f'atr_{period}'] = true_range.rolling(window=period).mean()
        
        return df
    
    def calculate_obv(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Calculate On-Balance Volume.
        
        Args:
            df: DataFrame with price data
            
        Returns:
            DataFrame with OBV column added
        """
        obv = []
        obv_value = 0
        
        for i in range(len(df)):
            if i == 0:
                obv.append(df['volume'].iloc[i])
            else:
                if df['close'].iloc[i] > df['close'].iloc[i-1]:
                    obv_value += df['volume'].iloc[i]
                elif df['close'].iloc[i] < df['close'].iloc[i-1]:
                    obv_value -= df['volume'].iloc[i]
                obv.append(obv_value)
        
        df['obv'] = obv
        return df
    
    def calculate_all_indicators(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Calculate all technical indicators.
        
        Args:
            df: DataFrame with price data
            
        Returns:
            DataFrame with all indicators
        """
        if df.empty or len(df) < 50:
            logger.warning("Insufficient data for indicator calculation")
            return df
        
        # Moving averages
        df = self.calculate_sma(df, [20, 50, 200])
        df = self.calculate_ema(df, [12, 26])
        
        # Momentum indicators
        df = self.calculate_rsi(df, 14)
        df = self.calculate_macd(df)
        
        # Volatility indicators
        df = self.calculate_bollinger_bands(df)
        df = self.calculate_atr(df, 14)
        
        # Volume indicators
        df = self.calculate_obv(df)
        
        logger.info("Calculated all technical indicators")
        return df
    
    def save_to_warehouse(self, df: pd.DataFrame, ticker: str) -> None:
        """
        Save indicators to warehouse.
        
        Args:
            df: DataFrame with indicators
            ticker: Stock ticker symbol
        """
        if df.empty:
            return
        
        try:
            # Filter to recent data (e.g., last 30 days)
            recent_df = df.tail(30).copy()
            
            # Prepare records
            records = []
            for _, row in recent_df.iterrows():
                record = {
                    'date': row['date'],
                    'ticker': ticker,
                    'sma_20': row.get('sma_20'),
                    'sma_50': row.get('sma_50'),
                    'sma_200': row.get('sma_200'),
                    'ema_12': row.get('ema_12'),
                    'ema_26': row.get('ema_26'),
                    'rsi_14': row.get('rsi_14'),
                    'macd': row.get('macd'),
                    'macd_signal': row.get('macd_signal'),
                    'macd_histogram': row.get('macd_histogram'),
                    'bollinger_upper': row.get('bollinger_upper'),
                    'bollinger_middle': row.get('bollinger_middle'),
                    'bollinger_lower': row.get('bollinger_lower'),
                    'atr_14': row.get('atr_14'),
                    'obv': row.get('obv')
                }
                # Remove None values
                record = {k: v for k, v in record.items() if pd.notna(v)}
                records.append(record)
            
            if not records:
                return
            
            # Build dynamic insert query with :param syntax for SQLAlchemy 2.0
            columns = list(records[0].keys())
            placeholders = ', '.join([f':{col}' for col in columns])
            columns_str = ', '.join(columns)
            
            # Build update clause (all columns except date and ticker)
            update_cols = [col for col in columns if col not in ['date', 'ticker']]
            update_clause = ', '.join([f'{col} = EXCLUDED.{col}' for col in update_cols])
            
            query = f"""
            INSERT INTO technical_indicators_warehouse ({columns_str})
            VALUES ({placeholders})
            ON CONFLICT (date, ticker) DO UPDATE
            SET {update_clause};
            """
            
            db_manager.execute_many(query, records)
            logger.info(f"Saved {len(records)} indicator records for {ticker}")
            
        except Exception as e:
            logger.error(f"Failed to save indicators", extra={
                'ticker': ticker,
                'error': str(e)
            })
    
    def run(self, tickers: Optional[List[str]] = None) -> dict:
        """
        Run technical indicators job.
        
        Args:
            tickers: List of tickers to process
            
        Returns:
            Dict with job results
        """
        tickers = tickers or self.tickers
        
        logger.info(f"Starting technical indicators job for {len(tickers)} tickers")
        
        successful = 0
        failed = 0
        
        for ticker in tickers:
            try:
                # Fetch price data
                df = self.fetch_price_data(ticker, lookback_days=250)
                
                if df.empty:
                    failed += 1
                    continue
                
                # Calculate indicators
                df = self.calculate_all_indicators(df)
                
                # Save to warehouse
                self.save_to_warehouse(df, ticker)
                successful += 1
                
            except Exception as e:
                failed += 1
                logger.error(f"Failed to process {ticker}", extra={
                    'ticker': ticker,
                    'error': str(e)
                })
                continue
        
        logger.info("Technical indicators job completed", extra={
            'successful': successful,
            'failed': failed
        })
        
        return {
            'status': 'success',
            'tickers_processed': successful,
            'tickers_failed': failed,
            'total': len(tickers)
        }


if __name__ == "__main__":
    job = TechnicalIndicatorsJob()
    job.run()

