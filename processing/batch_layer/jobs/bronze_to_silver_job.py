"""
Bronze to Silver layer transformation job.
Validates, cleans, and deduplicates raw data from Bronze layer.

Storage Formats:
- Bronze: Plain Parquet (raw data, no ACID)
- Silver: Apache Iceberg (ACID transactions, schema evolution)

Quality Gates Applied:
- Null value checks on critical fields
- Duplicate detection and removal
- Data type validation
- Timestamp range validation
"""

import pandas as pd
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
    check_duplicates,
    check_positive_values,
    check_date_range,
    medallion_manager
)

logger = setup_logger(__name__)

# Lazy import Iceberg to handle optional dependency
_iceberg_available = None
_iceberg_writer = None


def _get_iceberg_writer():
    """Lazily load Iceberg writer."""
    global _iceberg_available, _iceberg_writer
    
    if _iceberg_available is None:
        try:
            from common.medallion.iceberg_manager import get_iceberg_writer
            _iceberg_writer = get_iceberg_writer()
            _iceberg_available = True
            logger.info("Iceberg support enabled for Silver layer")
        except ImportError as e:
            _iceberg_available = False
            logger.warning(f"Iceberg not available, using Parquet: {e}")
    
    return _iceberg_writer if _iceberg_available else None


class BronzeToSilverJob:
    """Transforms data from Bronze to Silver layer with quality validation."""
    
    def __init__(self, use_iceberg: bool = True):
        """
        Initialize the Bronze to Silver transformation job.
        
        Args:
            use_iceberg: If True, write Silver layer to Iceberg tables (ACID).
                        If False, use plain Parquet files.
        """
        self.medallion = medallion_manager
        self.quality_gate = self._create_quality_gate()
        self.use_iceberg = use_iceberg
        self.iceberg_writer = _get_iceberg_writer() if use_iceberg else None
        
        storage_mode = "Iceberg (ACID)" if self.iceberg_writer else "Parquet"
        logger.info(f"Bronze to Silver job initialized ({storage_mode})")
    
    def _create_quality_gate(self) -> DataQualityGate:
        """Create quality gate with standard checks for Bronze -> Silver transition."""
        gate = DataQualityGate(MedallionLayer.BRONZE, MedallionLayer.SILVER)
        
        # Add standard quality checks
        gate.add_check(check_null_values(['ticker', 'date', 'close']))
        gate.add_check(check_duplicates(['ticker', 'date']))
        gate.add_check(check_positive_values(['close', 'volume']))
        gate.add_check(check_date_range('date', min_date=datetime(2010, 1, 1)))
        
        return gate
    
    def _clean_dataframe(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Clean and standardize DataFrame for Silver layer.
        
        Args:
            df: Raw DataFrame from Bronze layer
            
        Returns:
            Cleaned DataFrame
        """
        if df.empty:
            return df
        
        cleaned = df.copy()
        
        # Remove medallion metadata columns (they'll be re-added)
        meta_cols = ['_medallion_layer', '_ingestion_timestamp', '_source']
        for col in meta_cols:
            if col in cleaned.columns:
                cleaned = cleaned.drop(columns=[col])
        
        # Standardize date column
        if 'date' in cleaned.columns:
            cleaned['date'] = pd.to_datetime(cleaned['date']).dt.date
        elif 'timestamp' in cleaned.columns:
            cleaned['date'] = pd.to_datetime(cleaned['timestamp']).dt.date
        
        # Ensure ticker is uppercase
        if 'ticker' in cleaned.columns:
            cleaned['ticker'] = cleaned['ticker'].str.upper()
        
        # Fill missing values with sensible defaults
        numeric_cols = ['open', 'high', 'low', 'close', 'volume', 'adjusted_close']
        for col in numeric_cols:
            if col in cleaned.columns:
                cleaned[col] = pd.to_numeric(cleaned[col], errors='coerce')
        
        # Forward fill missing OHLC values within same ticker
        if 'ticker' in cleaned.columns:
            for col in ['open', 'high', 'low', 'close']:
                if col in cleaned.columns:
                    cleaned[col] = cleaned.groupby('ticker')[col].ffill()
        
        # Set adjusted_close to close if missing
        if 'adjusted_close' in cleaned.columns and 'close' in cleaned.columns:
            cleaned['adjusted_close'] = cleaned['adjusted_close'].fillna(cleaned['close'])
        
        # Drop rows with null critical values after cleaning
        critical_cols = ['ticker', 'date', 'close']
        existing_critical = [c for c in critical_cols if c in cleaned.columns]
        cleaned = cleaned.dropna(subset=existing_critical)
        
        return cleaned
    
    def _deduplicate(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Remove duplicate records, keeping the latest ingestion.
        
        Args:
            df: DataFrame with potential duplicates
            
        Returns:
            Deduplicated DataFrame
        """
        if df.empty:
            return df
        
        key_cols = ['ticker', 'date']
        existing_keys = [c for c in key_cols if c in df.columns]
        
        if not existing_keys:
            return df
        
        # Sort by ingestion timestamp if available, keep last
        if '_ingestion_timestamp' in df.columns:
            df = df.sort_values('_ingestion_timestamp')
        
        original_count = len(df)
        deduplicated = df.drop_duplicates(subset=existing_keys, keep='last')
        removed_count = original_count - len(deduplicated)
        
        if removed_count > 0:
            logger.info(f"Removed {removed_count} duplicate records")
        
        return deduplicated
    
    def _log_lineage(
        self,
        ticker: str,
        data_type: str,
        source: str,
        records_input: int,
        records_output: int,
        records_filtered: int,
        status: str,
        source_path: str = "",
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
                'source_layer': 'bronze',
                'target_layer': 'silver',
                'source_path': source_path,
                'target_path': target_path,
                'ticker': ticker,
                'data_type': data_type,
                'source_system': source,
                'records_input': records_input,
                'records_output': records_output,
                'records_filtered': records_filtered,
                'transformation_type': 'clean_dedupe',
                'status': status,
                'error_message': error_message
            })
        except Exception as e:
            logger.warning(f"Failed to log lineage: {e}")
    
    def _log_quality_results(
        self,
        lineage_id: Optional[str],
        ticker: str,
        results: List[DataQualityResult]
    ) -> None:
        """Log quality gate results to database."""
        for result in results:
            try:
                query = """
                INSERT INTO quality_gate_results (
                    check_name, source_layer, target_layer, ticker,
                    passed, records_checked, records_passed, records_failed,
                    pass_rate, failure_details
                ) VALUES (
                    :check_name, :source_layer, :target_layer, :ticker,
                    :passed, :records_checked, :records_passed, :records_failed,
                    :pass_rate, :failure_details::jsonb
                );
                """
                db_manager.execute_query(query, {
                    'check_name': result.check_name,
                    'source_layer': 'bronze',
                    'target_layer': 'silver',
                    'ticker': ticker,
                    'passed': result.passed,
                    'records_checked': result.records_checked,
                    'records_passed': result.records_passed,
                    'records_failed': result.records_failed,
                    'pass_rate': result.pass_rate,
                    'failure_details': str(result.failure_details[:5]) if result.failure_details else '{}'
                })
            except Exception as e:
                logger.warning(f"Failed to log quality result: {e}")
    
    def transform_ticker(
        self,
        ticker: str,
        data_type: str = "spot/klines/1d",
        source: str = "binance",
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None
    ) -> bool:
        """
        Transform Bronze data to Silver for a single ticker.
        
        Args:
            ticker: Ticker symbol to transform
            data_type: Type of data
            source: Data source
            start_date: Optional start date filter
            end_date: Optional end date filter
            
        Returns:
            True if transformation successful
        """
        logger.info(f"Transforming {ticker} from Bronze to Silver", extra={
            'ticker': ticker,
            'data_type': data_type,
            'source': source
        })
        
        try:
            # Read from Bronze layer
            df = self.medallion.read_layer_data(
                layer=MedallionLayer.BRONZE,
                data_type=data_type,
                ticker=ticker,
                start_date=start_date,
                end_date=end_date,
                source=source
            )
            
            if df.empty:
                logger.info(f"No Bronze data found for {ticker}")
                return True
            
            records_input = len(df)
            logger.info(f"Read {records_input} records from Bronze layer", extra={
                'ticker': ticker,
                'records': records_input
            })
            
            # Clean data
            df = self._clean_dataframe(df)
            
            # Deduplicate
            df = self._deduplicate(df)
            
            records_after_clean = len(df)
            records_filtered = records_input - records_after_clean
            
            # Run quality gate
            passed, results = self.quality_gate.validate(df)
            
            if not passed:
                # Log failure
                self._log_lineage(
                    ticker=ticker,
                    data_type=data_type,
                    source=source,
                    records_input=records_input,
                    records_output=0,
                    records_filtered=records_filtered,
                    status='failed',
                    error_message='Quality gate checks failed'
                )
                self._log_quality_results(None, ticker, results)
                logger.warning(f"Quality gate failed for {ticker}")
                return False
            
            # Write to Silver layer
            output_path = ""
            
            if self.iceberg_writer:
                # Write to Iceberg table (ACID transactions)
                table_name = f"daily_candles_{ticker.replace('/', '_')}"
                success = self.iceberg_writer.upsert_to_table(
                    df=df,
                    namespace="silver",
                    table_name=table_name,
                    key_columns=["ticker", "date"]
                )
                if success:
                    output_path = f"iceberg://silver.{table_name}"
                    logger.info(f"Written to Iceberg Silver table: {table_name}")
                else:
                    # Fallback to Parquet
                    logger.warning(f"Iceberg write failed, falling back to Parquet")
                    output_path = self.medallion.write_dataframe(
                        df=df,
                        layer=MedallionLayer.SILVER,
                        source=source,
                        data_type="daily_candles",
                        ticker=ticker,
                        timestamp=datetime.now()
                    )
            else:
                # Write to Parquet (no ACID)
                output_path = self.medallion.write_dataframe(
                    df=df,
                    layer=MedallionLayer.SILVER,
                    source=source,
                    data_type="daily_candles",
                    ticker=ticker,
                    timestamp=datetime.now()
                )
            
            # Log success
            self._log_lineage(
                ticker=ticker,
                data_type=data_type,
                source=source,
                records_input=records_input,
                records_output=len(df),
                records_filtered=records_filtered,
                status='success',
                target_path=output_path
            )
            self._log_quality_results(None, ticker, results)
            
            logger.info(f"Successfully transformed {ticker} to Silver layer", extra={
                'ticker': ticker,
                'records_input': records_input,
                'records_output': len(df),
                'output_path': output_path
            })
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to transform {ticker}", extra={
                'ticker': ticker,
                'error': str(e)
            })
            self._log_lineage(
                ticker=ticker,
                data_type=data_type,
                source=source,
                records_input=0,
                records_output=0,
                records_filtered=0,
                status='failed',
                error_message=str(e)
            )
            return False
    
    def transform_daily_candles_to_warehouse(
        self,
        ticker: str,
        source: str = "binance"
    ) -> bool:
        """
        Also save Silver layer data to warehouse for backward compatibility.
        
        Args:
            ticker: Ticker symbol
            source: Data source
            
        Returns:
            True if save successful
        """
        try:
            # Read from Silver layer
            df = self.medallion.read_layer_data(
                layer=MedallionLayer.SILVER,
                data_type="daily_candles",
                ticker=ticker
            )
            
            if df.empty:
                return True
            
            # Prepare records for warehouse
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
                    'open': float(row['open']) if pd.notna(row['open']) else None,
                    'high': float(row['high']) if pd.notna(row['high']) else None,
                    'low': float(row['low']) if pd.notna(row['low']) else None,
                    'close': float(row['close']),
                    'adjusted_close': float(row.get('adjusted_close', row['close'])),
                    'volume': int(row['volume']) if pd.notna(row.get('volume')) else 0,
                    'dividend': 0,
                    'split_coefficient': 1
                }
                
                # Add order flow columns if available
                if 'buy_volume' in row:
                    record['buy_volume'] = int(row['buy_volume']) if pd.notna(row['buy_volume']) else 0
                if 'sell_volume' in row:
                    record['sell_volume'] = int(row['sell_volume']) if pd.notna(row['sell_volume']) else 0
                if 'volume_delta' in row:
                    record['volume_delta'] = int(row['volume_delta']) if pd.notna(row['volume_delta']) else 0
                if 'trade_count' in row:
                    record['trade_count'] = int(row['trade_count']) if pd.notna(row['trade_count']) else 0
                
                records.append(record)
            
            if not records:
                return True
            
            # Build query based on available columns
            base_cols = ['date', 'ticker', 'open', 'high', 'low', 'close', 'adjusted_close', 'volume', 'dividend', 'split_coefficient']
            extra_cols = ['buy_volume', 'sell_volume', 'volume_delta', 'trade_count']
            
            # Check which extra cols exist in records
            available_extra = [c for c in extra_cols if c in records[0]]
            all_cols = base_cols + available_extra
            
            placeholders = ', '.join([f':{col}' for col in all_cols])
            columns_str = ', '.join(all_cols)
            
            update_cols = [c for c in all_cols if c not in ['date', 'ticker']]
            update_clause = ', '.join([f'{col} = EXCLUDED.{col}' for col in update_cols])
            
            query = f"""
            INSERT INTO daily_candles ({columns_str})
            VALUES ({placeholders})
            ON CONFLICT (date, ticker) DO UPDATE
            SET {update_clause};
            """
            
            db_manager.execute_many(query, records)
            logger.info(f"Saved {len(records)} Silver records to warehouse for {ticker}")
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to save Silver data to warehouse: {e}")
            return False
    
    def run(
        self,
        tickers: Optional[List[str]] = None,
        data_type: str = "spot/klines/1d",
        source: str = "binance",
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        save_to_warehouse: bool = True
    ) -> Dict[str, Any]:
        """
        Run Bronze to Silver transformation for multiple tickers.
        
        Args:
            tickers: List of tickers to transform (None = get from config)
            data_type: Type of data in Bronze layer
            source: Data source
            start_date: Optional start date filter
            end_date: Optional end date filter
            save_to_warehouse: Also save to PostgreSQL warehouse
            
        Returns:
            Summary of transformation results
        """
        if tickers is None:
            tickers = self._get_bronze_tickers(data_type, source)
        
        logger.info(f"Starting Bronze to Silver transformation", extra={
            'tickers': len(tickers),
            'data_type': data_type,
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
                data_type=data_type,
                source=source,
                start_date=start_date,
                end_date=end_date
            )
            
            if success:
                results['successful'] += 1
                results['tickers_processed'].append(ticker)
                
                # Optionally save to warehouse
                if save_to_warehouse:
                    self.transform_daily_candles_to_warehouse(ticker, source)
            else:
                results['failed'] += 1
                results['tickers_failed'].append(ticker)
        
        logger.info(f"Bronze to Silver transformation completed", extra={
            'successful': results['successful'],
            'failed': results['failed'],
            'total': results['total']
        })
        
        return results
    
    def _get_bronze_tickers(self, data_type: str, source: str) -> List[str]:
        """Get list of tickers available in Bronze layer."""
        try:
            files = self.medallion.list_files(MedallionLayer.BRONZE, f"{source}/{data_type}/")
            
            tickers = set()
            for file in files:
                parts = file.split('/')
                for i, part in enumerate(parts):
                    if part == data_type.split('/')[-1] and i + 1 < len(parts):
                        ticker = parts[i + 1]
                        if not ticker.startswith('year='):
                            tickers.add(ticker)
                            break
            
            return list(tickers)
        except Exception as e:
            logger.error(f"Failed to get Bronze tickers: {e}")
            return []


if __name__ == "__main__":
    import sys
    
    job = BronzeToSilverJob()
    
    # Get optional ticker argument
    ticker = sys.argv[1] if len(sys.argv) > 1 else None
    tickers = [ticker] if ticker else None
    
    results = job.run(
        tickers=tickers,
        data_type="spot/klines/1d",
        source="binance",
        save_to_warehouse=True
    )
    
    print(f"Transformation results: {results}")

