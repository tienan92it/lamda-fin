"""
Medallion Architecture layer manager.
Handles Bronze/Silver/Gold layer data operations with quality gates.
"""

from enum import Enum
from minio import Minio
from minio.error import S3Error
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from io import BytesIO
from datetime import datetime
from typing import Optional, List, Dict, Any, Callable
from dataclasses import dataclass, field
from common.config import settings
from common.logger import setup_logger

logger = setup_logger(__name__)


class MedallionLayer(Enum):
    """Medallion architecture layers."""
    BRONZE = "bronze"
    SILVER = "silver"
    GOLD = "gold"


@dataclass
class DataQualityResult:
    """Result of a data quality check."""
    passed: bool
    check_name: str
    records_checked: int
    records_passed: int
    records_failed: int
    failure_details: List[Dict[str, Any]] = field(default_factory=list)
    
    @property
    def pass_rate(self) -> float:
        """Calculate pass rate percentage."""
        if self.records_checked == 0:
            return 100.0
        return (self.records_passed / self.records_checked) * 100


class DataQualityGate:
    """Data quality gate for layer transitions."""
    
    def __init__(self, source_layer: MedallionLayer, target_layer: MedallionLayer):
        """
        Initialize quality gate.
        
        Args:
            source_layer: Source medallion layer
            target_layer: Target medallion layer
        """
        self.source_layer = source_layer
        self.target_layer = target_layer
        self.checks: List[Callable[[pd.DataFrame], DataQualityResult]] = []
        logger.info(f"Quality gate initialized: {source_layer.value} -> {target_layer.value}")
    
    def add_check(self, check_func: Callable[[pd.DataFrame], DataQualityResult]) -> None:
        """Add a quality check function."""
        self.checks.append(check_func)
    
    def run_checks(self, df: pd.DataFrame) -> List[DataQualityResult]:
        """
        Run all quality checks on DataFrame.
        
        Args:
            df: DataFrame to validate
            
        Returns:
            List of quality check results
        """
        results = []
        for check in self.checks:
            try:
                result = check(df)
                results.append(result)
            except Exception as e:
                logger.error(f"Quality check failed with error: {e}")
                results.append(DataQualityResult(
                    passed=False,
                    check_name="error",
                    records_checked=len(df),
                    records_passed=0,
                    records_failed=len(df),
                    failure_details=[{"error": str(e)}]
                ))
        return results
    
    def validate(self, df: pd.DataFrame) -> tuple[bool, List[DataQualityResult]]:
        """
        Validate DataFrame against all quality checks.
        
        Args:
            df: DataFrame to validate
            
        Returns:
            Tuple of (all_passed, results)
        """
        results = self.run_checks(df)
        all_passed = all(r.passed for r in results)
        
        if all_passed:
            logger.info(f"Quality gate passed: {self.source_layer.value} -> {self.target_layer.value}")
        else:
            failed_checks = [r.check_name for r in results if not r.passed]
            logger.warning(f"Quality gate failed checks: {failed_checks}")
        
        return all_passed, results


# Standard quality check functions
def check_null_values(columns: List[str]) -> Callable[[pd.DataFrame], DataQualityResult]:
    """Create a null value check for specified columns."""
    def _check(df: pd.DataFrame) -> DataQualityResult:
        if df.empty:
            return DataQualityResult(
                passed=True,
                check_name="null_values",
                records_checked=0,
                records_passed=0,
                records_failed=0
            )
        
        null_mask = df[columns].isnull().any(axis=1)
        records_failed = null_mask.sum()
        records_passed = len(df) - records_failed
        
        failure_details = []
        if records_failed > 0:
            failed_rows = df[null_mask].head(5)
            for _, row in failed_rows.iterrows():
                null_cols = [col for col in columns if pd.isna(row[col])]
                failure_details.append({
                    "row": row.to_dict(),
                    "null_columns": null_cols
                })
        
        return DataQualityResult(
            passed=records_failed == 0,
            check_name="null_values",
            records_checked=len(df),
            records_passed=records_passed,
            records_failed=records_failed,
            failure_details=failure_details
        )
    return _check


def check_duplicates(key_columns: List[str]) -> Callable[[pd.DataFrame], DataQualityResult]:
    """Create a duplicate check for specified key columns."""
    def _check(df: pd.DataFrame) -> DataQualityResult:
        if df.empty:
            return DataQualityResult(
                passed=True,
                check_name="duplicates",
                records_checked=0,
                records_passed=0,
                records_failed=0
            )
        
        duplicated = df.duplicated(subset=key_columns, keep=False)
        records_failed = duplicated.sum()
        records_passed = len(df) - records_failed
        
        failure_details = []
        if records_failed > 0:
            dup_rows = df[duplicated].head(5)
            failure_details = dup_rows[key_columns].to_dict('records')
        
        return DataQualityResult(
            passed=records_failed == 0,
            check_name="duplicates",
            records_checked=len(df),
            records_passed=records_passed,
            records_failed=records_failed,
            failure_details=failure_details
        )
    return _check


def check_positive_values(columns: List[str]) -> Callable[[pd.DataFrame], DataQualityResult]:
    """Create a positive value check for specified columns."""
    def _check(df: pd.DataFrame) -> DataQualityResult:
        if df.empty:
            return DataQualityResult(
                passed=True,
                check_name="positive_values",
                records_checked=0,
                records_passed=0,
                records_failed=0
            )
        
        negative_mask = (df[columns] < 0).any(axis=1)
        records_failed = negative_mask.sum()
        records_passed = len(df) - records_failed
        
        failure_details = []
        if records_failed > 0:
            failed_rows = df[negative_mask].head(5)
            failure_details = failed_rows[columns].to_dict('records')
        
        return DataQualityResult(
            passed=records_failed == 0,
            check_name="positive_values",
            records_checked=len(df),
            records_passed=records_passed,
            records_failed=records_failed,
            failure_details=failure_details
        )
    return _check


def check_date_range(
    date_column: str,
    min_date: Optional[datetime] = None,
    max_date: Optional[datetime] = None
) -> Callable[[pd.DataFrame], DataQualityResult]:
    """Create a date range validation check."""
    def _check(df: pd.DataFrame) -> DataQualityResult:
        if df.empty:
            return DataQualityResult(
                passed=True,
                check_name="date_range",
                records_checked=0,
                records_passed=0,
                records_failed=0
            )
        
        dates = pd.to_datetime(df[date_column])
        invalid_mask = pd.Series([False] * len(df))
        
        if min_date:
            invalid_mask |= dates < min_date
        if max_date:
            invalid_mask |= dates > max_date
        
        records_failed = invalid_mask.sum()
        records_passed = len(df) - records_failed
        
        failure_details = []
        if records_failed > 0:
            failed_rows = df[invalid_mask].head(5)
            failure_details = [{date_column: str(row[date_column])} for _, row in failed_rows.iterrows()]
        
        return DataQualityResult(
            passed=records_failed == 0,
            check_name="date_range",
            records_checked=len(df),
            records_passed=records_passed,
            records_failed=records_failed,
            failure_details=failure_details
        )
    return _check


class MedallionParquetManager:
    """Manages Parquet file operations with Medallion layer support."""
    
    def __init__(self):
        """Initialize MinIO client with medallion support."""
        self.client = Minio(
            settings.minio_endpoint,
            access_key=settings.minio_access_key,
            secret_key=settings.minio_secret_key,
            secure=settings.minio_secure
        )
        self.bucket = settings.minio_bucket
        self._ensure_bucket_exists()
        logger.info("Medallion Parquet manager initialized", extra={
            'endpoint': settings.minio_endpoint,
            'bucket': self.bucket
        })
    
    def _ensure_bucket_exists(self) -> None:
        """Create bucket if it doesn't exist."""
        try:
            if not self.client.bucket_exists(self.bucket):
                self.client.make_bucket(self.bucket)
                logger.info(f"Created bucket: {self.bucket}")
        except S3Error as e:
            logger.error(f"Error ensuring bucket exists", extra={'error': str(e)})
            raise
    
    def generate_path(
        self,
        layer: MedallionLayer,
        source: str,
        data_type: str,
        ticker: str,
        timestamp: Optional[datetime] = None
    ) -> str:
        """
        Generate a medallion-aware path for Parquet file.
        
        Format: 
            bronze: bronze/{source}/{data_type}/{ticker}/year=YYYY/month=MM/day=DD/data_{timestamp}.parquet
            silver: silver/{data_type}/{ticker}/year=YYYY/data_{timestamp}.parquet
            gold: gold/{data_type}/{ticker}/data_{timestamp}.parquet
        
        Args:
            layer: Medallion layer
            source: Data source (e.g., 'binance', 'yahoo')
            data_type: Type of data (e.g., 'spot/klines', 'daily_candles')
            ticker: Ticker symbol
            timestamp: Timestamp for partitioning
            
        Returns:
            Object path string
        """
        ts = timestamp or datetime.now()
        
        if layer == MedallionLayer.BRONZE:
            # Bronze: Full partitioning by date, include source
            path = (
                f"{layer.value}/{source}/{data_type}/{ticker}/"
                f"year={ts.year}/month={ts.month:02d}/day={ts.day:02d}/"
                f"data_{ts.strftime('%Y%m%d_%H%M%S')}.parquet"
            )
        elif layer == MedallionLayer.SILVER:
            # Silver: Partition by year only, cleaned data
            path = (
                f"{layer.value}/{data_type}/{ticker}/"
                f"year={ts.year}/"
                f"data_{ts.strftime('%Y%m%d_%H%M%S')}.parquet"
            )
        else:  # GOLD
            # Gold: No date partitioning, just latest aggregates
            path = (
                f"{layer.value}/{data_type}/{ticker}/"
                f"data_{ts.strftime('%Y%m%d_%H%M%S')}.parquet"
            )
        
        return path
    
    def write_dataframe(
        self,
        df: pd.DataFrame,
        layer: MedallionLayer,
        source: str,
        data_type: str,
        ticker: str,
        timestamp: Optional[datetime] = None,
        metadata: Optional[Dict[str, str]] = None
    ) -> str:
        """
        Write DataFrame to Parquet file in specified medallion layer.
        
        Args:
            df: Pandas DataFrame to write
            layer: Medallion layer
            source: Data source
            data_type: Type of data
            ticker: Ticker symbol
            timestamp: Timestamp for partitioning
            metadata: Optional metadata to include
            
        Returns:
            Object path where data was written
        """
        if df.empty:
            logger.warning("Attempted to write empty DataFrame")
            return ""
        
        path = self.generate_path(layer, source, data_type, ticker, timestamp)
        
        try:
            # Add medallion metadata
            df_with_meta = df.copy()
            df_with_meta['_medallion_layer'] = layer.value
            df_with_meta['_ingestion_timestamp'] = datetime.now().isoformat()
            df_with_meta['_source'] = source
            
            # Convert DataFrame to Parquet in memory
            buffer = BytesIO()
            table = pa.Table.from_pandas(df_with_meta)
            
            # Add custom metadata
            custom_metadata = {
                'medallion_layer': layer.value,
                'source': source,
                'data_type': data_type,
                'ticker': ticker,
                'ingestion_timestamp': datetime.now().isoformat(),
                'record_count': str(len(df))
            }
            if metadata:
                # Convert all metadata values to strings
                custom_metadata.update({k: str(v) for k, v in metadata.items()})
            
            existing_metadata = table.schema.metadata or {}
            merged_metadata = {
                **{k.decode() if isinstance(k, bytes) else str(k): 
                   v.decode() if isinstance(v, bytes) else str(v) 
                   for k, v in existing_metadata.items()},
                **custom_metadata
            }
            table = table.replace_schema_metadata({
                k.encode() if isinstance(k, str) else k: v.encode() if isinstance(v, str) else v 
                for k, v in merged_metadata.items()
            })
            
            pq.write_table(table, buffer, compression='snappy')
            buffer.seek(0)
            
            # Upload to MinIO
            self.client.put_object(
                bucket_name=self.bucket,
                object_name=path,
                data=buffer,
                length=buffer.getbuffer().nbytes,
                content_type='application/octet-stream'
            )
            
            logger.info(f"Written Parquet file to {layer.value} layer", extra={
                'path': path,
                'layer': layer.value,
                'rows': len(df),
                'size_bytes': buffer.getbuffer().nbytes
            })
            return path
            
        except S3Error as e:
            logger.error(f"Failed to write Parquet file", extra={
                'path': path,
                'layer': layer.value,
                'error': str(e)
            })
            raise
    
    def read_dataframe(self, path: str) -> pd.DataFrame:
        """
        Read Parquet file from MinIO into DataFrame.
        
        Args:
            path: Object path in MinIO
            
        Returns:
            Pandas DataFrame
        """
        try:
            response = self.client.get_object(self.bucket, path)
            data = response.read()
            buffer = BytesIO(data)
            df = pd.read_parquet(buffer)
            
            logger.info(f"Read Parquet file", extra={
                'path': path,
                'rows': len(df)
            })
            return df
            
        except S3Error as e:
            logger.error(f"Failed to read Parquet file", extra={
                'path': path,
                'error': str(e)
            })
            raise
        finally:
            response.close()
            response.release_conn()
    
    def list_files(
        self,
        layer: MedallionLayer,
        prefix: str = ""
    ) -> List[str]:
        """
        List all Parquet files in a medallion layer.
        
        Args:
            layer: Medallion layer to list
            prefix: Additional path prefix to filter by
            
        Returns:
            List of object paths
        """
        full_prefix = f"{layer.value}/{prefix}" if prefix else f"{layer.value}/"
        
        try:
            objects = self.client.list_objects(
                self.bucket,
                prefix=full_prefix,
                recursive=True
            )
            paths = [obj.object_name for obj in objects if obj.object_name.endswith('.parquet')]
            logger.info(f"Listed {len(paths)} Parquet files in {layer.value}", extra={
                'layer': layer.value,
                'prefix': prefix
            })
            return paths
            
        except S3Error as e:
            logger.error(f"Failed to list files", extra={
                'layer': layer.value,
                'prefix': prefix,
                'error': str(e)
            })
            raise
    
    def read_layer_data(
        self,
        layer: MedallionLayer,
        data_type: str,
        ticker: str,
        start_date: Optional[datetime] = None,
        end_date: Optional[datetime] = None,
        source: Optional[str] = None
    ) -> pd.DataFrame:
        """
        Read data from a medallion layer.
        
        Args:
            layer: Medallion layer
            data_type: Type of data
            ticker: Ticker symbol
            start_date: Optional start date filter
            end_date: Optional end date filter
            source: Data source (required for bronze layer)
            
        Returns:
            Combined DataFrame from all matching files
        """
        if layer == MedallionLayer.BRONZE and source:
            prefix = f"{source}/{data_type}/{ticker}/"
        else:
            prefix = f"{data_type}/{ticker}/"
        
        files = self.list_files(layer, prefix)
        
        # Filter files by date range if specified
        if start_date or end_date:
            filtered_files = []
            for file in files:
                try:
                    # Extract date from path
                    parts = file.split('/')
                    year_part = [p for p in parts if p.startswith('year=')]
                    month_part = [p for p in parts if p.startswith('month=')]
                    day_part = [p for p in parts if p.startswith('day=')]
                    
                    if year_part:
                        year = int(year_part[0].split('=')[1])
                        month = int(month_part[0].split('=')[1]) if month_part else 1
                        day = int(day_part[0].split('=')[1]) if day_part else 1
                        file_date = datetime(year, month, day)
                        
                        if start_date and file_date < start_date:
                            continue
                        if end_date and file_date > end_date:
                            continue
                    
                    filtered_files.append(file)
                except (IndexError, ValueError):
                    filtered_files.append(file)  # Include if can't parse date
            files = filtered_files
        
        if not files:
            logger.warning(f"No files found in {layer.value} layer", extra={
                'data_type': data_type,
                'ticker': ticker
            })
            return pd.DataFrame()
        
        # Read and combine all files
        dfs = []
        for file in files:
            try:
                df = self.read_dataframe(file)
                dfs.append(df)
            except Exception as e:
                logger.error(f"Failed to read file: {file}", extra={'error': str(e)})
        
        if not dfs:
            return pd.DataFrame()
        
        combined_df = pd.concat(dfs, ignore_index=True)
        logger.info(f"Combined {len(dfs)} files from {layer.value} layer", extra={
            'data_type': data_type,
            'ticker': ticker,
            'total_rows': len(combined_df)
        })
        
        return combined_df
    
    def promote_data(
        self,
        df: pd.DataFrame,
        source_layer: MedallionLayer,
        target_layer: MedallionLayer,
        quality_gate: Optional[DataQualityGate],
        source: str,
        data_type: str,
        ticker: str,
        timestamp: Optional[datetime] = None
    ) -> tuple[bool, str, List[DataQualityResult]]:
        """
        Promote data from one layer to the next with quality checks.
        
        Args:
            df: DataFrame to promote
            source_layer: Current layer
            target_layer: Target layer
            quality_gate: Quality gate with checks
            source: Data source
            data_type: Type of data
            ticker: Ticker symbol
            timestamp: Timestamp for output file
            
        Returns:
            Tuple of (success, output_path, quality_results)
        """
        quality_results = []
        
        # Run quality gate if provided
        if quality_gate:
            passed, quality_results = quality_gate.validate(df)
            if not passed:
                logger.warning(f"Quality gate failed for {source_layer.value} -> {target_layer.value}")
                return False, "", quality_results
        
        # Write to target layer
        output_path = self.write_dataframe(
            df=df,
            layer=target_layer,
            source=source,
            data_type=data_type,
            ticker=ticker,
            timestamp=timestamp,
            metadata={
                'source_layer': source_layer.value,
                'promotion_timestamp': datetime.now().isoformat()
            }
        )
        
        logger.info(f"Promoted data from {source_layer.value} to {target_layer.value}", extra={
            'ticker': ticker,
            'data_type': data_type,
            'output_path': output_path
        })
        
        return True, output_path, quality_results


# Global medallion manager instance
medallion_manager = MedallionParquetManager()

