"""
Apache Iceberg table manager for Silver and Gold layers.
Provides ACID transactions, schema evolution, and time travel capabilities.

Bronze layer uses plain Parquet for raw data landing.
Silver and Gold layers use Iceberg for data quality and reliability.
"""
import os
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime
from typing import Optional, List, Dict, Any
from pathlib import Path
from io import BytesIO

from pyiceberg.catalog import load_catalog
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import (
    NestedField, StringType, LongType, DoubleType, 
    TimestampType, DateType, BooleanType, IntegerType
)
from pyiceberg.partitioning import PartitionSpec, PartitionField
from pyiceberg.transforms import YearTransform, IdentityTransform
from pyiceberg.table import Table
from pyiceberg.exceptions import NoSuchTableError, NamespaceNotEmptyError

from common.config import settings
from common.logger import setup_logger

logger = setup_logger(__name__)


# Standard schemas for Medallion layers
DAILY_CANDLES_SCHEMA = Schema(
    NestedField(1, "date", DateType(), required=True),
    NestedField(2, "ticker", StringType(), required=True),
    NestedField(3, "open", DoubleType(), required=False),
    NestedField(4, "high", DoubleType(), required=False),
    NestedField(5, "low", DoubleType(), required=False),
    NestedField(6, "close", DoubleType(), required=True),
    NestedField(7, "adjusted_close", DoubleType(), required=False),
    NestedField(8, "volume", LongType(), required=False),
    NestedField(9, "dividend", DoubleType(), required=False),
    NestedField(10, "split_coefficient", DoubleType(), required=False),
    NestedField(11, "buy_volume", LongType(), required=False),
    NestedField(12, "sell_volume", LongType(), required=False),
    NestedField(13, "volume_delta", LongType(), required=False),
    NestedField(14, "trade_count", IntegerType(), required=False),
    NestedField(15, "_ingestion_timestamp", TimestampType(), required=False),
    NestedField(16, "_source", StringType(), required=False),
)

TECHNICAL_INDICATORS_SCHEMA = Schema(
    NestedField(1, "date", DateType(), required=True),
    NestedField(2, "ticker", StringType(), required=True),
    NestedField(3, "close", DoubleType(), required=True),
    NestedField(4, "volume", LongType(), required=False),
    NestedField(5, "sma_20", DoubleType(), required=False),
    NestedField(6, "sma_50", DoubleType(), required=False),
    NestedField(7, "sma_200", DoubleType(), required=False),
    NestedField(8, "ema_12", DoubleType(), required=False),
    NestedField(9, "ema_26", DoubleType(), required=False),
    NestedField(10, "rsi_14", DoubleType(), required=False),
    NestedField(11, "macd", DoubleType(), required=False),
    NestedField(12, "macd_signal", DoubleType(), required=False),
    NestedField(13, "macd_histogram", DoubleType(), required=False),
    NestedField(14, "bollinger_upper", DoubleType(), required=False),
    NestedField(15, "bollinger_middle", DoubleType(), required=False),
    NestedField(16, "bollinger_lower", DoubleType(), required=False),
    NestedField(17, "atr_14", DoubleType(), required=False),
    NestedField(18, "obv", LongType(), required=False),
    NestedField(19, "_ingestion_timestamp", TimestampType(), required=False),
)


class IcebergCatalogManager:
    """Manages Apache Iceberg catalog and tables for Medallion layers."""
    
    def __init__(self):
        """Initialize Iceberg catalog with MinIO as storage."""
        self.catalog = self._create_catalog()
        self._ensure_namespaces()
        logger.info("Iceberg catalog manager initialized")
    
    def _create_catalog(self) -> SqlCatalog:
        """
        Create Iceberg SQL catalog with MinIO storage.
        
        Uses SQLite for catalog metadata (suitable for development).
        For production, consider using PostgreSQL or Hive Metastore.
        """
        # Build S3 endpoint URL for MinIO
        minio_endpoint = settings.minio_endpoint
        if not minio_endpoint.startswith('http'):
            minio_endpoint = f"http://{minio_endpoint}"
        
        # Use /tmp for SQLite catalog in Docker, or ~/.iceberg locally
        if os.path.exists('/app'):
            # Running in Docker container
            catalog_dir = Path('/tmp/iceberg')
        else:
            # Running locally
            catalog_dir = Path.home() / '.iceberg'
        
        catalog_dir.mkdir(parents=True, exist_ok=True)
        catalog_db = catalog_dir / 'medallion_catalog.db'
        
        catalog = SqlCatalog(
            "medallion_catalog",
            **{
                "uri": f"sqlite:///{catalog_db}",
                "warehouse": f"s3://{settings.minio_bucket}/iceberg",
                "s3.endpoint": minio_endpoint,
                "s3.access-key-id": settings.minio_access_key,
                "s3.secret-access-key": settings.minio_secret_key,
                "s3.path-style-access": "true",  # Required for MinIO
            }
        )
        
        return catalog
    
    def _ensure_namespaces(self) -> None:
        """Ensure medallion namespaces exist."""
        namespaces = ["silver", "gold"]
        
        for ns in namespaces:
            try:
                self.catalog.create_namespace(ns)
                logger.info(f"Created Iceberg namespace: {ns}")
            except Exception as e:
                # Namespace might already exist
                if "already exists" not in str(e).lower():
                    logger.debug(f"Namespace {ns} check: {e}")
    
    def get_schema_for_table(self, table_type: str) -> Schema:
        """Get Iceberg schema for a table type."""
        schemas = {
            "daily_candles": DAILY_CANDLES_SCHEMA,
            "technical_indicators": TECHNICAL_INDICATORS_SCHEMA,
        }
        return schemas.get(table_type, DAILY_CANDLES_SCHEMA)
    
    def create_table(
        self,
        namespace: str,
        table_name: str,
        schema: Optional[Schema] = None,
        partition_by: Optional[List[str]] = None
    ) -> Table:
        """
        Create an Iceberg table if it doesn't exist.
        
        Args:
            namespace: Iceberg namespace (silver/gold)
            table_name: Table name (e.g., 'daily_candles_BTCUSDT')
            schema: Iceberg schema (auto-detected if not provided)
            partition_by: List of columns to partition by
            
        Returns:
            Iceberg Table object
        """
        table_identifier = f"{namespace}.{table_name}"
        
        try:
            # Try to load existing table
            return self.catalog.load_table(table_identifier)
        except NoSuchTableError:
            pass
        
        # Create new table
        if schema is None:
            # Infer schema from table name
            if "daily_candles" in table_name:
                schema = DAILY_CANDLES_SCHEMA
            elif "technical_indicators" in table_name or "ml_features" in table_name:
                schema = TECHNICAL_INDICATORS_SCHEMA
            else:
                schema = DAILY_CANDLES_SCHEMA
        
        # Create partition spec
        partition_spec = PartitionSpec()
        if partition_by:
            for i, col in enumerate(partition_by):
                if col == "date":
                    # Partition by year for date columns
                    partition_spec = PartitionSpec(
                        PartitionField(
                            source_id=1,  # date field
                            field_id=1000 + i,
                            transform=YearTransform(),
                            name=f"{col}_year"
                        )
                    )
                else:
                    # Identity partition for other columns
                    field_id = next(
                        (f.field_id for f in schema.fields if f.name == col),
                        None
                    )
                    if field_id:
                        partition_spec = PartitionSpec(
                            PartitionField(
                                source_id=field_id,
                                field_id=1000 + i,
                                transform=IdentityTransform(),
                                name=col
                            )
                        )
        
        table = self.catalog.create_table(
            identifier=table_identifier,
            schema=schema,
            partition_spec=partition_spec
        )
        
        logger.info(f"Created Iceberg table: {table_identifier}")
        return table
    
    def table_exists(self, namespace: str, table_name: str) -> bool:
        """Check if a table exists."""
        try:
            self.catalog.load_table(f"{namespace}.{table_name}")
            return True
        except NoSuchTableError:
            return False
    
    def drop_table(self, namespace: str, table_name: str) -> bool:
        """Drop an Iceberg table."""
        try:
            self.catalog.drop_table(f"{namespace}.{table_name}")
            logger.info(f"Dropped Iceberg table: {namespace}.{table_name}")
            return True
        except NoSuchTableError:
            return False
    
    def list_tables(self, namespace: str) -> List[str]:
        """List all tables in a namespace."""
        try:
            return [t[1] for t in self.catalog.list_tables(namespace)]
        except Exception as e:
            logger.error(f"Failed to list tables in {namespace}: {e}")
            return []


class IcebergTableWriter:
    """Writes DataFrames to Iceberg tables with ACID guarantees."""
    
    def __init__(self, catalog_manager: IcebergCatalogManager):
        """Initialize with catalog manager."""
        self.catalog_manager = catalog_manager
        self.catalog = catalog_manager.catalog
    
    def _prepare_dataframe(self, df: pd.DataFrame, table_type: str) -> pd.DataFrame:
        """Prepare DataFrame for Iceberg write."""
        result = df.copy()
        
        # Ensure date column is proper date type
        if 'date' in result.columns:
            result['date'] = pd.to_datetime(result['date']).dt.date
        
        # Add ingestion timestamp if not present
        if '_ingestion_timestamp' not in result.columns:
            result['_ingestion_timestamp'] = datetime.now()
        
        # Convert timestamp columns
        if '_ingestion_timestamp' in result.columns:
            result['_ingestion_timestamp'] = pd.to_datetime(result['_ingestion_timestamp'])
        
        # Ensure ticker is uppercase string
        if 'ticker' in result.columns:
            result['ticker'] = result['ticker'].astype(str).str.upper()
        
        # Handle numeric columns
        numeric_cols = ['open', 'high', 'low', 'close', 'adjusted_close', 
                       'sma_20', 'sma_50', 'sma_200', 'ema_12', 'ema_26',
                       'rsi_14', 'macd', 'macd_signal', 'macd_histogram',
                       'bollinger_upper', 'bollinger_middle', 'bollinger_lower',
                       'atr_14', 'dividend', 'split_coefficient']
        
        for col in numeric_cols:
            if col in result.columns:
                result[col] = pd.to_numeric(result[col], errors='coerce')
        
        # Handle integer columns
        int_cols = ['volume', 'buy_volume', 'sell_volume', 'volume_delta', 
                   'trade_count', 'obv']
        
        for col in int_cols:
            if col in result.columns:
                result[col] = pd.to_numeric(result[col], errors='coerce').fillna(0).astype('int64')
        
        return result
    
    def write_to_table(
        self,
        df: pd.DataFrame,
        namespace: str,
        table_name: str,
        mode: str = "append"
    ) -> bool:
        """
        Write DataFrame to Iceberg table with ACID transaction.
        
        Args:
            df: DataFrame to write
            namespace: Iceberg namespace (silver/gold)
            table_name: Table name
            mode: Write mode ('append' or 'overwrite')
            
        Returns:
            True if successful
        """
        if df.empty:
            logger.warning("Attempted to write empty DataFrame")
            return False
        
        table_identifier = f"{namespace}.{table_name}"
        
        try:
            # Prepare DataFrame
            df_prepared = self._prepare_dataframe(df, table_name)
            
            # Ensure table exists
            table = self.catalog_manager.create_table(
                namespace=namespace,
                table_name=table_name,
                partition_by=["date"] if "date" in df_prepared.columns else None
            )
            
            # Convert to PyArrow table
            arrow_table = pa.Table.from_pandas(df_prepared)
            
            # Write using append or overwrite
            if mode == "overwrite":
                table.overwrite(arrow_table)
            else:
                table.append(arrow_table)
            
            logger.info(f"Written {len(df)} records to Iceberg table {table_identifier}", extra={
                'table': table_identifier,
                'records': len(df),
                'mode': mode
            })
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to write to Iceberg table {table_identifier}", extra={
                'error': str(e),
                'records': len(df)
            })
            return False
    
    def upsert_to_table(
        self,
        df: pd.DataFrame,
        namespace: str,
        table_name: str,
        key_columns: List[str]
    ) -> bool:
        """
        Upsert DataFrame to Iceberg table (merge on key columns).
        
        This performs a delete-then-append operation for matching keys.
        
        Args:
            df: DataFrame to upsert
            namespace: Iceberg namespace
            table_name: Table name
            key_columns: Columns to use as merge key
            
        Returns:
            True if successful
        """
        if df.empty:
            return False
        
        table_identifier = f"{namespace}.{table_name}"
        
        try:
            # Prepare DataFrame
            df_prepared = self._prepare_dataframe(df, table_name)
            
            # Ensure table exists
            table = self.catalog_manager.create_table(
                namespace=namespace,
                table_name=table_name,
                partition_by=["date"] if "date" in df_prepared.columns else None
            )
            
            # For upsert, we need to:
            # 1. Read existing data
            # 2. Remove matching records
            # 3. Append new records
            
            # Get existing data
            existing_df = table.scan().to_pandas()
            
            if not existing_df.empty:
                # Create merge key
                new_keys = set(df_prepared[key_columns].apply(tuple, axis=1))
                
                # Filter out existing records that match new keys
                existing_keys = existing_df[key_columns].apply(tuple, axis=1)
                mask = ~existing_keys.isin(new_keys)
                remaining_df = existing_df[mask]
                
                # Combine remaining with new
                combined_df = pd.concat([remaining_df, df_prepared], ignore_index=True)
            else:
                combined_df = df_prepared
            
            # Overwrite table with combined data
            arrow_table = pa.Table.from_pandas(combined_df)
            table.overwrite(arrow_table)
            
            logger.info(f"Upserted {len(df)} records to Iceberg table {table_identifier}", extra={
                'table': table_identifier,
                'new_records': len(df),
                'total_records': len(combined_df)
            })
            
            return True
            
        except Exception as e:
            logger.error(f"Failed to upsert to Iceberg table {table_identifier}", extra={
                'error': str(e)
            })
            return False


class IcebergTableReader:
    """Reads data from Iceberg tables with time travel support."""
    
    def __init__(self, catalog_manager: IcebergCatalogManager):
        """Initialize with catalog manager."""
        self.catalog_manager = catalog_manager
        self.catalog = catalog_manager.catalog
    
    def read_table(
        self,
        namespace: str,
        table_name: str,
        columns: Optional[List[str]] = None,
        filter_expr: Optional[str] = None
    ) -> pd.DataFrame:
        """
        Read data from Iceberg table.
        
        Args:
            namespace: Iceberg namespace
            table_name: Table name
            columns: Optional list of columns to select
            filter_expr: Optional filter expression
            
        Returns:
            DataFrame with table data
        """
        table_identifier = f"{namespace}.{table_name}"
        
        try:
            table = self.catalog.load_table(table_identifier)
            
            # Build scan
            scan = table.scan()
            
            if columns:
                scan = scan.select(*columns)
            
            # Execute scan and convert to pandas
            df = scan.to_pandas()
            
            logger.info(f"Read {len(df)} records from Iceberg table {table_identifier}")
            return df
            
        except NoSuchTableError:
            logger.warning(f"Table does not exist: {table_identifier}")
            return pd.DataFrame()
        except Exception as e:
            logger.error(f"Failed to read Iceberg table {table_identifier}", extra={
                'error': str(e)
            })
            return pd.DataFrame()
    
    def read_table_at_snapshot(
        self,
        namespace: str,
        table_name: str,
        snapshot_id: int
    ) -> pd.DataFrame:
        """
        Read table at a specific snapshot (time travel).
        
        Args:
            namespace: Iceberg namespace
            table_name: Table name
            snapshot_id: Snapshot ID to read from
            
        Returns:
            DataFrame with table data at snapshot
        """
        table_identifier = f"{namespace}.{table_name}"
        
        try:
            table = self.catalog.load_table(table_identifier)
            
            # Scan at specific snapshot
            scan = table.scan(snapshot_id=snapshot_id)
            df = scan.to_pandas()
            
            logger.info(f"Read {len(df)} records from snapshot {snapshot_id}")
            return df
            
        except Exception as e:
            logger.error(f"Failed to read snapshot {snapshot_id}", extra={
                'error': str(e)
            })
            return pd.DataFrame()
    
    def get_table_history(
        self,
        namespace: str,
        table_name: str
    ) -> List[Dict[str, Any]]:
        """
        Get table snapshot history.
        
        Args:
            namespace: Iceberg namespace
            table_name: Table name
            
        Returns:
            List of snapshot metadata
        """
        table_identifier = f"{namespace}.{table_name}"
        
        try:
            table = self.catalog.load_table(table_identifier)
            
            history = []
            for snapshot in table.snapshots():
                history.append({
                    'snapshot_id': snapshot.snapshot_id,
                    'timestamp_ms': snapshot.timestamp_ms,
                    'operation': snapshot.operation if hasattr(snapshot, 'operation') else 'unknown',
                    'summary': dict(snapshot.summary) if snapshot.summary else {}
                })
            
            return history
            
        except Exception as e:
            logger.error(f"Failed to get table history", extra={
                'error': str(e)
            })
            return []


# Global instances (lazy initialization)
_iceberg_catalog: Optional[IcebergCatalogManager] = None
_iceberg_writer: Optional[IcebergTableWriter] = None
_iceberg_reader: Optional[IcebergTableReader] = None


def get_iceberg_catalog() -> IcebergCatalogManager:
    """Get or create global Iceberg catalog manager."""
    global _iceberg_catalog
    if _iceberg_catalog is None:
        _iceberg_catalog = IcebergCatalogManager()
    return _iceberg_catalog


def get_iceberg_writer() -> IcebergTableWriter:
    """Get or create global Iceberg table writer."""
    global _iceberg_writer
    if _iceberg_writer is None:
        _iceberg_writer = IcebergTableWriter(get_iceberg_catalog())
    return _iceberg_writer


def get_iceberg_reader() -> IcebergTableReader:
    """Get or create global Iceberg table reader."""
    global _iceberg_reader
    if _iceberg_reader is None:
        _iceberg_reader = IcebergTableReader(get_iceberg_catalog())
    return _iceberg_reader

