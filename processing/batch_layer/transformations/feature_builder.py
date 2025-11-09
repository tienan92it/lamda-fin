"""
Feature builder for machine learning.
Creates engineered features from price and indicator data.
"""

import pandas as pd
import numpy as np
from datetime import datetime
from typing import List, Optional
from common.config import settings
from common.logger import setup_logger
from common.utils.db_utils import db_manager

logger = setup_logger(__name__)


class FeatureBuilder:
    """Builds ML features from raw data."""
    
    def __init__(self):
        """Initialize the feature builder."""
        self.tickers = settings.ticker_list
        logger.info("Feature builder initialized")
    
    def fetch_data(self, ticker: str, lookback_days: int = 100) -> pd.DataFrame:
        """
        Fetch price and indicator data.
        
        Args:
            ticker: Stock ticker symbol
            lookback_days: Number of days to fetch
            
        Returns:
            DataFrame with joined data
        """
        query = """
        SELECT 
            dc.date,
            dc.ticker,
            dc.open,
            dc.high,
            dc.low,
            dc.close,
            dc.volume,
            ti.sma_20,
            ti.sma_50,
            ti.sma_200,
            ti.rsi_14,
            ti.macd,
            ti.macd_signal,
            ti.bollinger_upper,
            ti.bollinger_lower,
            ti.atr_14
        FROM daily_candles dc
        LEFT JOIN technical_indicators_warehouse ti 
            ON dc.date = ti.date AND dc.ticker = ti.ticker
        WHERE dc.ticker = :ticker
        ORDER BY dc.date DESC
        LIMIT :limit;
        """
        
        try:
            results = db_manager.execute_query(query, {
                'ticker': ticker,
                'limit': lookback_days
            })
            
            if not results:
                logger.warning(f"No data found for {ticker}")
                return pd.DataFrame()
            
            df = pd.DataFrame(results)
            df['date'] = pd.to_datetime(df['date'])
            df = df.sort_values('date')
            
            logger.info(f"Fetched {len(df)} days of data for {ticker}")
            return df
            
        except Exception as e:
            logger.error(f"Failed to fetch data", extra={
                'ticker': ticker,
                'error': str(e)
            })
            return pd.DataFrame()
    
    def create_price_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Create price-based features.
        
        Args:
            df: DataFrame with price data
            
        Returns:
            DataFrame with additional features
        """
        # Returns
        df['return_1d'] = df['close'].pct_change(1)
        df['return_5d'] = df['close'].pct_change(5)
        df['return_20d'] = df['close'].pct_change(20)
        
        # Volatility
        df['volatility_5d'] = df['return_1d'].rolling(window=5).std()
        df['volatility_20d'] = df['return_1d'].rolling(window=20).std()
        
        # Price momentum
        df['momentum_5d'] = df['close'] / df['close'].shift(5) - 1
        df['momentum_20d'] = df['close'] / df['close'].shift(20) - 1
        
        # High-low range
        df['hl_range'] = (df['high'] - df['low']) / df['close']
        
        # Close position in range
        df['close_position'] = (df['close'] - df['low']) / (df['high'] - df['low'])
        
        return df
    
    def create_volume_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Create volume-based features.
        
        Args:
            df: DataFrame with volume data
            
        Returns:
            DataFrame with additional features
        """
        # Volume ratios
        df['volume_ratio_5d'] = df['volume'] / df['volume'].rolling(window=5).mean()
        df['volume_ratio_20d'] = df['volume'] / df['volume'].rolling(window=20).mean()
        
        # Volume trend
        df['volume_trend_5d'] = df['volume'].rolling(window=5).mean() / df['volume'].rolling(window=20).mean()
        
        return df
    
    def create_technical_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Create features from technical indicators.
        
        Args:
            df: DataFrame with technical indicators
            
        Returns:
            DataFrame with additional features
        """
        # SMA crossovers
        if 'sma_20' in df.columns and 'sma_50' in df.columns:
            df['sma_cross_20_50'] = df['sma_20'] / df['sma_50'] - 1
        
        if 'sma_50' in df.columns and 'sma_200' in df.columns:
            df['sma_cross_50_200'] = df['sma_50'] / df['sma_200'] - 1
        
        # RSI features
        if 'rsi_14' in df.columns:
            df['rsi_oversold'] = (df['rsi_14'] < 30).astype(int)
            df['rsi_overbought'] = (df['rsi_14'] > 70).astype(int)
        
        # MACD features
        if 'macd' in df.columns and 'macd_signal' in df.columns:
            df['macd_diff'] = df['macd'] - df['macd_signal']
            df['macd_cross'] = (df['macd'] > df['macd_signal']).astype(int)
        
        # Bollinger Band position
        if all(col in df.columns for col in ['close', 'bollinger_upper', 'bollinger_lower']):
            band_width = df['bollinger_upper'] - df['bollinger_lower']
            df['bb_position'] = (df['close'] - df['bollinger_lower']) / band_width
            df['bb_width'] = band_width / df['close']
        
        return df
    
    def create_time_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Create time-based features.
        
        Args:
            df: DataFrame with date column
            
        Returns:
            DataFrame with additional features
        """
        df['day_of_week'] = df['date'].dt.dayofweek
        df['day_of_month'] = df['date'].dt.day
        df['week_of_year'] = df['date'].dt.isocalendar().week
        df['month'] = df['date'].dt.month
        df['quarter'] = df['date'].dt.quarter
        
        # Is it end of month/quarter?
        df['is_month_end'] = df['date'].dt.is_month_end.astype(int)
        df['is_quarter_end'] = df['date'].dt.is_quarter_end.astype(int)
        
        return df
    
    def create_all_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Create all features.
        
        Args:
            df: DataFrame with raw data
            
        Returns:
            DataFrame with all features
        """
        if df.empty or len(df) < 30:
            logger.warning("Insufficient data for feature creation")
            return df
        
        df = self.create_price_features(df)
        df = self.create_volume_features(df)
        df = self.create_technical_features(df)
        df = self.create_time_features(df)
        
        logger.info(f"Created features", extra={
            'total_columns': len(df.columns),
            'rows': len(df)
        })
        
        return df
    
    def save_features(self, df: pd.DataFrame, ticker: str) -> None:
        """
        Save features to warehouse.
        
        Args:
            df: DataFrame with features
            ticker: Stock ticker symbol
        """
        if df.empty:
            return
        
        try:
            # Select feature columns (exclude raw data columns)
            feature_cols = [col for col in df.columns if col not in 
                           ['open', 'high', 'low', 'close', 'volume', 'ticker']]
            
            # Prepare records
            records = []
            for _, row in df.tail(30).iterrows():  # Save last 30 days
                for col in feature_cols:
                    if col == 'date':
                        continue
                    
                    value = row.get(col)
                    if pd.isna(value):
                        continue
                    
                    # Determine feature type
                    if 'return' in col or 'momentum' in col:
                        feature_type = 'technical'
                    elif 'volume' in col:
                        feature_type = 'technical'
                    elif any(x in col for x in ['sma', 'rsi', 'macd', 'bb']):
                        feature_type = 'technical'
                    elif any(x in col for x in ['day', 'week', 'month', 'quarter']):
                        feature_type = 'derived'
                    else:
                        feature_type = 'derived'
                    
                    record = {
                        'date': row['date'],
                        'ticker': ticker,
                        'feature_name': col,
                        'feature_value': float(value),
                        'feature_type': feature_type
                    }
                    records.append(record)
            
            if not records:
                return
            
            # Use :param syntax for SQLAlchemy 2.0
            query = """
            INSERT INTO ml_features (date, ticker, feature_name, feature_value, feature_type)
            VALUES (:date, :ticker, :feature_name, :feature_value, :feature_type)
            ON CONFLICT (date, ticker, feature_name) DO UPDATE
            SET feature_value = EXCLUDED.feature_value,
                feature_type = EXCLUDED.feature_type;
            """
            
            db_manager.execute_many(query, records)
            logger.info(f"Saved {len(records)} features for {ticker}")
            
        except Exception as e:
            logger.error(f"Failed to save features", extra={
                'ticker': ticker,
                'error': str(e)
            })
    
    def run(self, tickers: Optional[List[str]] = None) -> None:
        """
        Run feature building job.
        
        Args:
            tickers: List of tickers to process
        """
        tickers = tickers or self.tickers
        
        logger.info(f"Starting feature building for {len(tickers)} tickers")
        
        for ticker in tickers:
            try:
                # Fetch data
                df = self.fetch_data(ticker, lookback_days=100)
                
                if df.empty:
                    continue
                
                # Create features
                df = self.create_all_features(df)
                
                # Save features
                self.save_features(df, ticker)
                
            except Exception as e:
                logger.error(f"Failed to process {ticker}", extra={
                    'ticker': ticker,
                    'error': str(e)
                })
                continue
        
        logger.info("Feature building completed")


if __name__ == "__main__":
    builder = FeatureBuilder()
    builder.run()

