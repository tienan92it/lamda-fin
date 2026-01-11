"""
Medallion Architecture module for data lake layer management.
Provides Bronze/Silver/Gold layer abstractions and data quality gates.

Bronze Layer: Plain Parquet files (raw data landing zone)
Silver/Gold Layers: Apache Iceberg tables (ACID transactions)
"""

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

from common.medallion.iceberg_manager import (
    IcebergCatalogManager,
    IcebergTableWriter,
    IcebergTableReader,
    get_iceberg_catalog,
    get_iceberg_writer,
    get_iceberg_reader,
    DAILY_CANDLES_SCHEMA,
    TECHNICAL_INDICATORS_SCHEMA
)

__all__ = [
    # Layer management
    'MedallionLayer',
    'MedallionParquetManager',
    'medallion_manager',
    
    # Quality gates
    'DataQualityGate',
    'DataQualityResult',
    'check_null_values',
    'check_duplicates',
    'check_positive_values',
    'check_date_range',
    
    # Iceberg (ACID transactions)
    'IcebergCatalogManager',
    'IcebergTableWriter',
    'IcebergTableReader',
    'get_iceberg_catalog',
    'get_iceberg_writer',
    'get_iceberg_reader',
    'DAILY_CANDLES_SCHEMA',
    'TECHNICAL_INDICATORS_SCHEMA'
]
