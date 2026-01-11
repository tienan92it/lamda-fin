"""
Silver to Gold layer transformation job.
Creates business-level aggregates, technical indicators, and ML features.

Storage Formats:
- Silver: Apache Iceberg (ACID transactions) or Parquet
- Gold: Apache Iceberg (ACID transactions, optimized for analytics)

Quality Gates Applied:
- Business rule validation (price > 0)
- Referential integrity checks
- Completeness validation
- Anomaly detection for extreme changes
"""

import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from typing import List, Optional, Dict, Any
from common.config import settings
from common.logger import setup_logger
from common.utils.db_utils import db_manager
from common.medallion.layer_manager import (
    MedallionLayer,
    MedallionParquetManager,
    DataQualityGate,
    DataQualityResult,
    check_null_values,
    check_positive_values,
    medallion_manager
)

logger = setup_logger(__name__)

# Lazy import Iceberg to handle optional dependency
_iceberg_available = None
_iceberg_writer = None
_iceberg_reader = None


def _init_iceberg():
    """Lazily load Iceberg components."""
    global _iceberg_available, _iceberg_writer, _iceberg_reader
    
    if _iceberg_available is None:
        try:
            from common.medallion.iceberg_manager import get_iceberg_writer, get_iceberg_reader
            _iceberg_writer = get_iceberg_writer()
            _iceberg_reader = get_iceberg_reader()
            _iceberg_available = True
            logger.info("Iceberg support enabled for Gold layer")
        except ImportError as e:
            _iceberg_available = False
            logger.warning(f"Iceberg not available, using Parquet: {e}")
    
    return _iceberg_available


def check_price_anomalies(max_pct_change: float = 50.0):
    """Create check for extreme price changes."""
    def _check(df: pd.DataFrame) -> DataQualityResult:
        if df.empty or 'close' not in df.columns:
            return DataQualityResult(
                passed=True,
                check_name="price_anomalies",
                records_checked=0,
                records_passed=0,
                records_failed=0
            )
        
        df_sorted = df.sort_values(['ticker', 'date']).copy()
        df_sorted['pct_change'] = df_sorted.groupby('ticker')['close'].pct_change() * 100
        
        anomaly_mask = df_sorted['pct_change'].abs() > max_pct_change
        records_failed = anomaly_mask.sum()
        records_passed = len(df_sorted) - records_failed
        
        failure_details = []
        if records_failed > 0:
            anomalies = df_sorted[anomaly_mask].head(5)
            failure_details = [{
                'ticker': row['ticker'],
                'date': str(row['date']),
                'pct_change': row['pct_change']
            } for _, row in anomalies.iterrows()]
        
        return DataQualityResult(
            passed=records_failed == 0,
            check_name="price_anomalies",
            records_checked=len(df_sorted),
            records_passed=records_passed,
            records_failed=records_failed,
            failure_details=failure_details
        )
    return _check


class SilverToGoldJob:
    """Transforms Silver data to Gold layer with technical indicators and features."""
    
    def __init__(self, use_iceberg: bool = True):
        """
        Initialize the Silver to Gold transformation job.
        
        Args:
            use_iceberg: If True, use Iceberg tables for Silver/Gold layers (ACID).
                        If False, use plain Parquet files.
        """
        self.medallion = medallion_manager
        self.quality_gate = self._create_quality_gate()
        self.use_iceberg = use_iceberg and _init_iceberg()
        
        storage_mode = "Iceberg (ACID)" if self.use_iceberg else "Parquet"
        logger.info(f"Silver to Gold job initialized ({storage_mode})")
    
    def _create_quality_gate(self) -> DataQualityGate:
        """Create quality gate for Silver -> Gold transition."""
        gate = DataQualityGate(MedallionLayer.SILVER, MedallionLayer.GOLD)
        
        # Business rule validations
        gate.add_check(check_null_values(['ticker', 'date', 'close']))
        gate.add_check(check_positive_values(['close']))
        gate.add_check(check_price_anomalies(max_pct_change=50.0))
        
        return gate
    
    def calculate_technical_indicators(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Calculate technical indicators for Gold layer.
        
        Args:
            df: DataFrame with OHLCV data
            
        Returns:
            DataFrame with technical indicators
        """
        if df.empty or len(df) < 50:
            logger.warning("Insufficient data for indicator calculation")
            return df
        
        result = df.copy()
        
        # Moving Averages
        result['sma_20'] = result['close'].rolling(window=20).mean()
        result['sma_50'] = result['close'].rolling(window=50).mean()
        result['sma_200'] = result['close'].rolling(window=200).mean()
        result['ema_12'] = result['close'].ewm(span=12, adjust=False).mean()
        result['ema_26'] = result['close'].ewm(span=26, adjust=False).mean()
        
        # RSI
        delta = result['close'].diff()
        gain = (delta.where(delta > 0, 0)).rolling(window=14).mean()
        loss = (-delta.where(delta < 0, 0)).rolling(window=14).mean()
        rs = gain / loss
        result['rsi_14'] = 100 - (100 / (1 + rs))
        
        # MACD
        result['macd'] = result['ema_12'] - result['ema_26']
        result['macd_signal'] = result['macd'].ewm(span=9, adjust=False).mean()
        result['macd_histogram'] = result['macd'] - result['macd_signal']
        
        # Bollinger Bands
        result['bollinger_middle'] = result['close'].rolling(window=20).mean()
        rolling_std = result['close'].rolling(window=20).std()
        result['bollinger_upper'] = result['bollinger_middle'] + (rolling_std * 2)
        result['bollinger_lower'] = result['bollinger_middle'] - (rolling_std * 2)
        
        # ATR
        high_low = result['high'] - result['low']
        high_close = np.abs(result['high'] - result['close'].shift())
        low_close = np.abs(result['low'] - result['close'].shift())
        true_range = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
        result['atr_14'] = true_range.rolling(window=14).mean()
        
        # OBV
        obv = []
        obv_value = 0
        for i in range(len(result)):
            if i == 0:
                obv.append(result['volume'].iloc[i] if 'volume' in result.columns else 0)
            else:
                if result['close'].iloc[i] > result['close'].iloc[i-1]:
                    obv_value += result['volume'].iloc[i] if 'volume' in result.columns else 0
                elif result['close'].iloc[i] < result['close'].iloc[i-1]:
                    obv_value -= result['volume'].iloc[i] if 'volume' in result.columns else 0
                obv.append(obv_value)
        result['obv'] = obv
        
        logger.info("Calculated technical indicators")
        return result
    
    def calculate_ml_features(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Calculate ML features for Gold layer.
        
        Args:
            df: DataFrame with OHLCV and indicator data
            
        Returns:
            DataFrame with ML features
        """
        if df.empty or len(df) < 30:
            logger.warning("Insufficient data for feature calculation")
            return df
        
        result = df.copy()
        
        # Price returns
        result['return_1d'] = result['close'].pct_change(1)
        result['return_5d'] = result['close'].pct_change(5)
        result['return_20d'] = result['close'].pct_change(20)
        
        # Volatility
        result['volatility_5d'] = result['return_1d'].rolling(window=5).std()
        result['volatility_20d'] = result['return_1d'].rolling(window=20).std()
        
        # Momentum
        result['momentum_5d'] = result['close'] / result['close'].shift(5) - 1
        result['momentum_20d'] = result['close'] / result['close'].shift(20) - 1
        
        # Price range features
        result['hl_range'] = (result['high'] - result['low']) / result['close']
        hl_diff = result['high'] - result['low']
        result['close_position'] = np.where(hl_diff != 0, 
                                            (result['close'] - result['low']) / hl_diff, 
                                            0.5)
        
        # Volume features
        if 'volume' in result.columns:
            result['volume_ratio_5d'] = result['volume'] / result['volume'].rolling(window=5).mean()
            result['volume_ratio_20d'] = result['volume'] / result['volume'].rolling(window=20).mean()
            result['volume_trend_5d'] = result['volume'].rolling(window=5).mean() / result['volume'].rolling(window=20).mean()
        
        # SMA crossover signals
        if 'sma_20' in result.columns and 'sma_50' in result.columns:
            result['sma_cross_20_50'] = result['sma_20'] / result['sma_50'] - 1
        
        if 'sma_50' in result.columns and 'sma_200' in result.columns:
            result['sma_cross_50_200'] = result['sma_50'] / result['sma_200'] - 1
        
        # RSI signals
        if 'rsi_14' in result.columns:
            result['rsi_oversold'] = (result['rsi_14'] < 30).astype(int)
            result['rsi_overbought'] = (result['rsi_14'] > 70).astype(int)
        
        # MACD signals
        if 'macd' in result.columns and 'macd_signal' in result.columns:
            result['macd_diff'] = result['macd'] - result['macd_signal']
            result['macd_cross'] = (result['macd'] > result['macd_signal']).astype(int)
        
        # Bollinger Band position
        if all(col in result.columns for col in ['bollinger_upper', 'bollinger_lower']):
            band_width = result['bollinger_upper'] - result['bollinger_lower']
            result['bb_position'] = np.where(band_width != 0,
                                             (result['close'] - result['bollinger_lower']) / band_width,
                                             0.5)
            result['bb_width'] = band_width / result['close']
        
        # Time features
        if 'date' in result.columns:
            result['date'] = pd.to_datetime(result['date'])
            result['day_of_week'] = result['date'].dt.dayofweek
            result['day_of_month'] = result['date'].dt.day
            result['month'] = result['date'].dt.month
            result['quarter'] = result['date'].dt.quarter
            result['is_month_end'] = result['date'].dt.is_month_end.astype(int)
        
        logger.info("Calculated ML features")
        return result
    
    def _log_lineage(
        self,
        ticker: str,
        data_type: str,
        source: str,
        records_input: int,
        records_output: int,
        status: str,
        target_path: str = "",
        error_message: Optional[str] = None
    ) -> None:
        """Log data lineage to database."""
        try:
            query = """
            SELECT log_data_lineage(
                :source_layer, :target_layer, :source_path, :target_path,
                :ticker, :data_type, :source_system,
                :records_input, :records_output, :records_filtered,
                :transformation_type, :status, :error_message
            );
            """
            db_manager.execute_query(query, {
                'source_layer': 'silver',
                'target_layer': 'gold',
                'source_path': '',
                'target_path': target_path,
                'ticker': ticker,
                'data_type': data_type,
                'source_system': source,
                'records_input': records_input,
                'records_output': records_output,
                'records_filtered': 0,
                'transformation_type': 'aggregate_enrich',
                'status': status,
                'error_message': error_message
            })
        except Exception as e:
            logger.warning(f"Failed to log lineage: {e}")
    
    def transform_ticker(
        self,
        ticker: str,
        source: str = "binance",
        lookback_days: int = 250
    ) -> bool:
        """
        Transform Silver data to Gold for a single ticker.
        
        Args:
            ticker: Ticker symbol to transform
            source: Data source
            lookback_days: Number of days to include for indicator calculation
            
        Returns:
            True if transformation successful
        """
        logger.info(f"Transforming {ticker} from Silver to Gold", extra={
            'ticker': ticker,
            'source': source
        })
        
        try:
            # Read from Silver layer
            start_date = datetime.now() - timedelta(days=lookback_days)
            df = pd.DataFrame()
            
            if self.use_iceberg and _iceberg_reader:
                # Try to read from Iceberg Silver table
                table_name = f"daily_candles_{ticker.replace('/', '_')}"
                df = _iceberg_reader.read_table(
                    namespace="silver",
                    table_name=table_name
                )
                if not df.empty:
                    logger.info(f"Read from Iceberg Silver table: silver.{table_name}")
            
            if df.empty:
                # Fallback to Parquet
                df = self.medallion.read_layer_data(
                    layer=MedallionLayer.SILVER,
                    data_type="daily_candles",
                    ticker=ticker,
                    start_date=start_date
                )
            
            if df.empty:
                logger.info(f"No Silver data found for {ticker}")
                return True
            
            records_input = len(df)
            logger.info(f"Read {records_input} records from Silver layer", extra={
                'ticker': ticker,
                'records': records_input
            })
            
            # Sort by date
            df = df.sort_values('date').reset_index(drop=True)
            
            # Run quality gate
            passed, results = self.quality_gate.validate(df)
            
            if not passed:
                logger.warning(f"Quality gate failed for {ticker}")
                self._log_lineage(
                    ticker=ticker,
                    data_type="technical_indicators",
                    source=source,
                    records_input=records_input,
                    records_output=0,
                    status='failed',
                    error_message='Quality gate checks failed'
                )
                return False
            
            # Calculate technical indicators
            df = self.calculate_technical_indicators(df)
            
            # Calculate ML features
            df = self.calculate_ml_features(df)
            
            # Remove medallion metadata columns if present
            meta_cols = ['_medallion_layer', '_ingestion_timestamp', '_source']
            for col in meta_cols:
                if col in df.columns:
                    df = df.drop(columns=[col])
            
            # Write to Gold layer
            indicators_path = ""
            features_path = ""
            
            if self.use_iceberg and _iceberg_writer:
                # Write to Iceberg Gold tables (ACID)
                indicators_table = f"technical_indicators_{ticker.replace('/', '_')}"
                features_table = f"ml_features_{ticker.replace('/', '_')}"
                
                # Write indicators
                if _iceberg_writer.upsert_to_table(
                    df=df,
                    namespace="gold",
                    table_name=indicators_table,
                    key_columns=["ticker", "date"]
                ):
                    indicators_path = f"iceberg://gold.{indicators_table}"
                    logger.info(f"Written to Iceberg Gold table: {indicators_table}")
                
                # Write features
                if _iceberg_writer.upsert_to_table(
                    df=df,
                    namespace="gold",
                    table_name=features_table,
                    key_columns=["ticker", "date"]
                ):
                    features_path = f"iceberg://gold.{features_table}"
                    logger.info(f"Written to Iceberg Gold table: {features_table}")
            else:
                # Fallback to Parquet
                indicators_path = self.medallion.write_dataframe(
                    df=df,
                    layer=MedallionLayer.GOLD,
                    source=source,
                    data_type="technical_indicators",
                    ticker=ticker,
                    timestamp=datetime.now()
                )
                
                features_path = self.medallion.write_dataframe(
                    df=df,
                    layer=MedallionLayer.GOLD,
                    source=source,
                    data_type="ml_features",
                    ticker=ticker,
                    timestamp=datetime.now()
                )
            
            # Log lineage
            self._log_lineage(
                ticker=ticker,
                data_type="technical_indicators",
                source=source,
                records_input=records_input,
                records_output=len(df),
                status='success',
                target_path=indicators_path
            )
            
            logger.info(f"Successfully transformed {ticker} to Gold layer", extra={
                'ticker': ticker,
                'records_input': records_input,
                'records_output': len(df),
                'indicators_path': indicators_path,
                'features_path': features_path
            })
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to transform {ticker}", extra={
                'ticker': ticker,
                'error': str(e)
            })
            self._log_lineage(
                ticker=ticker,
                data_type="technical_indicators",
                source=source,
                records_input=0,
                records_output=0,
                status='failed',
                error_message=str(e)
            )
            return False
    
    def save_indicators_to_warehouse(
        self,
        ticker: str,
        source: str = "binance"
    ) -> bool:
        """
        Save Gold layer technical indicators to warehouse.
        
        Args:
            ticker: Ticker symbol
            source: Data source
            
        Returns:
            True if save successful
        """
        try:
            # Read from Gold layer
            df = self.medallion.read_layer_data(
                layer=MedallionLayer.GOLD,
                data_type="technical_indicators",
                ticker=ticker
            )
            
            if df.empty:
                return True
            
            # Get recent 30 days
            df = df.tail(30).copy()
            
            # Prepare records
            records = []
            for _, row in df.iterrows():
                date_value = row['date']
                if pd.isna(date_value):
                    continue
                
                # Ensure date is a Python date object
                if isinstance(date_value, pd.Timestamp):
                    date_value = date_value.date()
                elif isinstance(date_value, datetime):
                    date_value = date_value.date()
                
                record = {
                    'date': date_value,
                    'ticker': row['ticker'],
                    'sma_20': float(row['sma_20']) if pd.notna(row.get('sma_20')) else None,
                    'sma_50': float(row['sma_50']) if pd.notna(row.get('sma_50')) else None,
                    'sma_200': float(row['sma_200']) if pd.notna(row.get('sma_200')) else None,
                    'ema_12': float(row['ema_12']) if pd.notna(row.get('ema_12')) else None,
                    'ema_26': float(row['ema_26']) if pd.notna(row.get('ema_26')) else None,
                    'rsi_14': float(row['rsi_14']) if pd.notna(row.get('rsi_14')) else None,
                    'macd': float(row['macd']) if pd.notna(row.get('macd')) else None,
                    'macd_signal': float(row['macd_signal']) if pd.notna(row.get('macd_signal')) else None,
                    'macd_histogram': float(row['macd_histogram']) if pd.notna(row.get('macd_histogram')) else None,
                    'bollinger_upper': float(row['bollinger_upper']) if pd.notna(row.get('bollinger_upper')) else None,
                    'bollinger_middle': float(row['bollinger_middle']) if pd.notna(row.get('bollinger_middle')) else None,
                    'bollinger_lower': float(row['bollinger_lower']) if pd.notna(row.get('bollinger_lower')) else None,
                    'atr_14': float(row['atr_14']) if pd.notna(row.get('atr_14')) else None,
                    'obv': int(row['obv']) if pd.notna(row.get('obv')) else None
                }
                
                # Remove None values
                record = {k: v for k, v in record.items() if v is not None}
                records.append(record)
            
            if not records:
                return True
            
            # Build dynamic query
            columns = list(records[0].keys())
            placeholders = ', '.join([f':{col}' for col in columns])
            columns_str = ', '.join(columns)
            
            update_cols = [col for col in columns if col not in ['date', 'ticker']]
            update_clause = ', '.join([f'{col} = EXCLUDED.{col}' for col in update_cols])
            
            query = f"""
            INSERT INTO technical_indicators_warehouse ({columns_str})
            VALUES ({placeholders})
            ON CONFLICT (date, ticker) DO UPDATE
            SET {update_clause};
            """
            
            db_manager.execute_many(query, records)
            logger.info(f"Saved {len(records)} Gold indicators to warehouse for {ticker}")
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to save indicators to warehouse: {e}")
            return False
    
    def save_features_to_warehouse(
        self,
        ticker: str,
        source: str = "binance"
    ) -> bool:
        """
        Save Gold layer ML features to warehouse.
        
        Args:
            ticker: Ticker symbol
            source: Data source
            
        Returns:
            True if save successful
        """
        try:
            # Read from Gold layer
            df = self.medallion.read_layer_data(
                layer=MedallionLayer.GOLD,
                data_type="ml_features",
                ticker=ticker
            )
            
            if df.empty:
                return True
            
            # Get recent 30 days
            df = df.tail(30).copy()
            
            # Feature columns (exclude raw data and time columns)
            exclude_cols = ['open', 'high', 'low', 'close', 'volume', 'ticker', 'date',
                           'adjusted_close', 'dividend', 'split_coefficient',
                           '_medallion_layer', '_ingestion_timestamp', '_source',
                           'buy_volume', 'sell_volume', 'volume_delta', 'trade_count']
            
            feature_cols = [col for col in df.columns if col not in exclude_cols]
            
            # Prepare feature records
            records = []
            for _, row in df.iterrows():
                date_value = row['date']
                if pd.isna(date_value):
                    continue
                
                if isinstance(date_value, pd.Timestamp):
                    date_value = date_value.date()
                elif isinstance(date_value, datetime):
                    date_value = date_value.date()
                
                for col in feature_cols:
                    value = row.get(col)
                    if pd.isna(value):
                        continue
                    
                    # Determine feature type
                    if any(x in col for x in ['return', 'momentum', 'volatility']):
                        feature_type = 'technical'
                    elif any(x in col for x in ['sma', 'ema', 'rsi', 'macd', 'bb', 'atr', 'obv']):
                        feature_type = 'technical'
                    elif any(x in col for x in ['volume']):
                        feature_type = 'technical'
                    elif any(x in col for x in ['day', 'week', 'month', 'quarter', 'is_']):
                        feature_type = 'derived'
                    else:
                        feature_type = 'derived'
                    
                    records.append({
                        'date': date_value,
                        'ticker': row['ticker'],
                        'feature_name': col,
                        'feature_value': float(value),
                        'feature_type': feature_type
                    })
            
            if not records:
                return True
            
            query = """
            INSERT INTO ml_features (date, ticker, feature_name, feature_value, feature_type)
            VALUES (:date, :ticker, :feature_name, :feature_value, :feature_type)
            ON CONFLICT (date, ticker, feature_name) DO UPDATE
            SET feature_value = EXCLUDED.feature_value,
                feature_type = EXCLUDED.feature_type;
            """
            
            db_manager.execute_many(query, records)
            logger.info(f"Saved {len(records)} Gold features to warehouse for {ticker}")
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to save features to warehouse: {e}")
            return False
    
    def run(
        self,
        tickers: Optional[List[str]] = None,
        source: str = "binance",
        lookback_days: int = 250,
        save_to_warehouse: bool = True
    ) -> Dict[str, Any]:
        """
        Run Silver to Gold transformation for multiple tickers.
        
        Args:
            tickers: List of tickers to transform (None = get from Silver layer)
            source: Data source
            lookback_days: Number of days for indicator calculation
            save_to_warehouse: Also save to PostgreSQL warehouse
            
        Returns:
            Summary of transformation results
        """
        if tickers is None:
            tickers = self._get_silver_tickers()
        
        logger.info(f"Starting Silver to Gold transformation", extra={
            'tickers': len(tickers),
            'source': source
        })
        
        results = {
            'total': len(tickers),
            'successful': 0,
            'failed': 0,
            'tickers_processed': [],
            'tickers_failed': []
        }
        
        for ticker in tickers:
            success = self.transform_ticker(
                ticker=ticker,
                source=source,
                lookback_days=lookback_days
            )
            
            if success:
                results['successful'] += 1
                results['tickers_processed'].append(ticker)
                
                # Optionally save to warehouse
                if save_to_warehouse:
                    self.save_indicators_to_warehouse(ticker, source)
                    self.save_features_to_warehouse(ticker, source)
            else:
                results['failed'] += 1
                results['tickers_failed'].append(ticker)
        
        logger.info(f"Silver to Gold transformation completed", extra={
            'successful': results['successful'],
            'failed': results['failed'],
            'total': results['total']
        })
        
        return results
    
    def _get_silver_tickers(self) -> List[str]:
        """Get list of tickers available in Silver layer."""
        try:
            files = self.medallion.list_files(MedallionLayer.SILVER, "daily_candles/")
            
            tickers = set()
            for file in files:
                parts = file.split('/')
                for i, part in enumerate(parts):
                    if part == 'daily_candles' and i + 1 < len(parts):
                        ticker = parts[i + 1]
                        if not ticker.startswith('year='):
                            tickers.add(ticker)
                            break
            
            return list(tickers)
        except Exception as e:
            logger.error(f"Failed to get Silver tickers: {e}")
            return []


if __name__ == "__main__":
    import sys
    
    job = SilverToGoldJob()
    
    # Get optional ticker argument
    ticker = sys.argv[1] if len(sys.argv) > 1 else None
    tickers = [ticker] if ticker else None
    
    results = job.run(
        tickers=tickers,
        source="binance",
        lookback_days=250,
        save_to_warehouse=True
    )
    
    print(f"Transformation results: {results}")

