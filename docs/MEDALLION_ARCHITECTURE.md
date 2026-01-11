# Medallion Architecture Guide

This document describes the Medallion Architecture implementation in the Lambda Trading Data Platform.

## Overview

Medallion Architecture organizes data into three progressive refinement layers, improving data quality and enabling clear data lineage tracking.

### Storage Formats

| Layer | Format | ACID Transactions | Time Travel |
|-------|--------|-------------------|-------------|
| **Bronze** | Plain Parquet | No | No |
| **Silver** | Apache Iceberg | Yes | Yes |
| **Gold** | Apache Iceberg | Yes | Yes |

- **Bronze Layer**: Uses plain Parquet for raw data landing (append-only, no ACID needed)
- **Silver/Gold Layers**: Use Apache Iceberg for ACID transactions, schema evolution, and time travel

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│                           MEDALLION ARCHITECTURE                                  │
├──────────────────────────────────────────────────────────────────────────────────┤
│                                                                                  │
│   DATA SOURCES              BRONZE              SILVER              GOLD         │
│  ┌──────────────┐      ┌──────────────┐    ┌──────────────┐   ┌──────────────┐  │
│  │              │      │   RAW DATA   │    │   CLEANED    │   │  AGGREGATES  │  │
│  │   Binance    │─────►│              │───►│   VALIDATED  │──►│  INDICATORS  │  │
│  │   Vision     │      │  • As-is     │    │              │   │  ML FEATURES │  │
│  │              │      │  • Append    │    │  • Deduped   │   │              │  │
│  └──────────────┘      │  • No xform  │    │  • Schema    │   │  • Technical │  │
│                        │              │    │    enforced  │   │    analysis  │  │
│                        │  MinIO:      │    │              │   │  • Business  │  │
│                        │  bronze/     │    │  MinIO:      │   │    metrics   │  │
│                        │              │    │  silver/     │   │              │  │
│                        └──────────────┘    └──────────────┘   │  MinIO:      │  │
│                               │                  │            │  gold/       │  │
│                               │                  │            └──────────────┘  │
│                               │                  │                   │          │
│                               ▼                  ▼                   ▼          │
│                        ┌──────────────────────────────────────────────────────┐ │
│                        │                  WAREHOUSE                            │ │
│                        │   PostgreSQL (backward compatibility)                 │ │
│                        │   • daily_candles  • technical_indicators_warehouse   │ │
│                        │   • ml_features    • data_lineage                     │ │
│                        └──────────────────────────────────────────────────────┘ │
│                                                                                  │
└──────────────────────────────────────────────────────────────────────────────────┘
```

## Layer Definitions

### Bronze Layer (Raw Data Landing Zone)

**Purpose**: Store raw data exactly as received from source systems.

**Characteristics**:
- No transformations applied
- Append-only writes
- Full historical data preserved
- Source metadata included

**Storage Location**: `bronze/{source}/{data_type}/{ticker}/year=YYYY/month=MM/day=DD/`

**Data Types**:
- `bronze/binance/spot/klines/{ticker}/` - Raw Binance kline data
- `bronze/binance/spot/trades/{ticker}/` - Raw trade data

**Metadata Columns Added**:
- `_medallion_layer`: 'bronze'
- `_ingestion_timestamp`: When data was ingested
- `_source`: Source system identifier

### Silver Layer (Cleaned and Validated)

**Purpose**: Validated, deduplicated, and standardized data ready for analysis.

**Characteristics**:
- Quality gates applied
- Duplicates removed
- Schema enforced
- Business rules validated

**Storage Location**: `silver/{data_type}/{ticker}/year=YYYY/`

**Data Types**:
- `silver/daily_candles/{ticker}/` - Clean daily OHLCV data

**Quality Gates Applied**:
1. Null value checks on critical fields (ticker, date, close)
2. Duplicate detection and removal by (ticker, date)
3. Positive value validation (close, volume)
4. Timestamp range validation

### Gold Layer (Business Aggregates)

**Purpose**: Analytics-ready data with calculated indicators and ML features.

**Characteristics**:
- Pre-computed aggregations
- Technical indicators
- ML-ready features
- Optimized for querying

**Storage Location**: `gold/{data_type}/{ticker}/`

**Data Types**:
- `gold/technical_indicators/{ticker}/` - Technical analysis indicators
- `gold/ml_features/{ticker}/` - Machine learning features

**Quality Gates Applied**:
1. Business rule validation (price > 0)
2. Anomaly detection (extreme price changes > 50%)
3. Completeness checks

## Data Flow

### Batch Pipeline (Daily)

```
1 AM UTC     2 AM UTC          3 AM UTC          4 AM UTC
    │            │                 │                 │
    ▼            ▼                 ▼                 ▼
┌────────┐  ┌─────────────┐  ┌─────────────┐  ┌───────────┐
│ Ingest │─►│ Bronze to   │─►│ Silver to   │─►│ Quality   │
│ Bronze │  │ Silver      │  │ Gold        │  │ Checks    │
└────────┘  └─────────────┘  └─────────────┘  └───────────┘
    │            │                 │
    ▼            ▼                 ▼
 MinIO        MinIO             MinIO
 bronze/      silver/           gold/
```

### Jobs and Schedule

| Time (UTC) | Job | Description |
|------------|-----|-------------|
| 1:00 AM | Bronze Ingest | Fetch data from Binance Vision to Bronze layer |
| 2:00 AM | Bronze → Silver | Validate, clean, and deduplicate |
| 3:00 AM | Silver → Gold | Calculate indicators and features |
| 4:00 AM | Data Quality | Run comprehensive quality checks |

## Implementation Details

### Key Components

#### `common/medallion/layer_manager.py`

Main classes:
- `MedallionLayer` - Enum for Bronze/Silver/Gold
- `MedallionParquetManager` - Layer-aware Parquet operations
- `DataQualityGate` - Quality validation framework
- `DataQualityResult` - Check result container

Standard quality checks:
- `check_null_values(columns)` - Null value validation
- `check_duplicates(key_columns)` - Duplicate detection
- `check_positive_values(columns)` - Positive number validation
- `check_date_range(column, min_date, max_date)` - Date range validation

#### `processing/batch_layer/jobs/bronze_to_silver_job.py`

- Reads from Bronze layer
- Applies cleaning transformations
- Runs quality gate validation
- Writes to Silver layer
- Logs data lineage

#### `processing/batch_layer/jobs/silver_to_gold_job.py`

- Reads from Silver layer
- Calculates technical indicators
- Generates ML features
- Writes to Gold layer
- Logs data lineage

### Database Schema

#### `data_lineage` Table

Tracks all data transformations between layers:

```sql
CREATE TABLE data_lineage (
    lineage_id UUID PRIMARY KEY,
    source_layer VARCHAR(10),      -- 'bronze', 'silver', 'gold'
    target_layer VARCHAR(10),
    ticker VARCHAR(20),
    data_type VARCHAR(100),
    source_system VARCHAR(50),
    records_input INTEGER,
    records_output INTEGER,
    records_filtered INTEGER,
    status VARCHAR(20),            -- 'success', 'failed'
    processing_start_time TIMESTAMPTZ,
    processing_end_time TIMESTAMPTZ,
    ...
);
```

#### `layer_metadata` Table

Tracks freshness and statistics per layer:

```sql
CREATE TABLE layer_metadata (
    layer VARCHAR(10),
    data_type VARCHAR(100),
    ticker VARCHAR(20),
    latest_data_date DATE,
    latest_ingestion_time TIMESTAMPTZ,
    record_count BIGINT,
    file_count INTEGER,
    ...
);
```

#### `quality_gate_results` Table

Stores quality check results:

```sql
CREATE TABLE quality_gate_results (
    result_id UUID PRIMARY KEY,
    lineage_id UUID,
    check_name VARCHAR(100),
    passed BOOLEAN,
    records_checked INTEGER,
    records_passed INTEGER,
    records_failed INTEGER,
    pass_rate NUMERIC(5, 2),
    failure_details JSONB,
    ...
);
```

## Usage

### Running the Medallion Pipeline

```bash
# Run full pipeline
docker-compose exec fastapi python -m ingestion.batch.orchestrator.scheduler --run=medallion_pipeline

# Run individual layer transformations
docker-compose exec fastapi python -m ingestion.batch.orchestrator.scheduler --run=bronze_to_silver
docker-compose exec fastapi python -m ingestion.batch.orchestrator.scheduler --run=silver_to_gold

# Run specific ticker
docker-compose exec fastapi python -m processing.batch_layer.jobs.bronze_to_silver_job BTCUSDT
docker-compose exec fastapi python -m processing.batch_layer.jobs.silver_to_gold_job BTCUSDT
```

### Starting the Scheduler

```bash
# Medallion mode (default)
docker-compose exec fastapi python -m ingestion.batch.orchestrator.scheduler

# Legacy mode (direct to warehouse)
docker-compose exec fastapi python -m ingestion.batch.orchestrator.scheduler --legacy
```

### Querying Lineage Data

```sql
-- View recent transformations
SELECT * FROM recent_lineage;

-- Check data freshness
SELECT * FROM data_freshness_alerts WHERE freshness_status != 'ok';

-- View layer statistics
SELECT * FROM layer_statistics;

-- Quality check history
SELECT 
    check_name,
    COUNT(*) as total_runs,
    SUM(CASE WHEN passed THEN 1 ELSE 0 END) as passed,
    AVG(pass_rate) as avg_pass_rate
FROM quality_gate_results
GROUP BY check_name;
```

## Migration from Legacy Pipeline

The Medallion Architecture runs alongside the existing pipeline:

1. **Bronze layer**: New raw data storage (MinIO)
2. **Silver layer**: Clean data (MinIO + warehouse)
3. **Gold layer**: Aggregates (MinIO + warehouse)

Both systems write to the same warehouse tables (`daily_candles`, `technical_indicators_warehouse`, `ml_features`) for backward compatibility.

### Switching Modes

To switch between pipelines:

```bash
# Use Medallion (recommended)
python -m ingestion.batch.orchestrator.scheduler

# Use Legacy
python -m ingestion.batch.orchestrator.scheduler --legacy
```

## Apache Iceberg Features

### ACID Transactions

Silver and Gold layers use Apache Iceberg for:
- **Atomic commits**: All-or-nothing writes
- **Consistent reads**: Snapshot isolation
- **Upserts**: Merge operations by key columns (ticker, date)

### Time Travel

Query historical data using snapshots:

```python
from common.medallion.iceberg_manager import get_iceberg_reader

reader = get_iceberg_reader()

# Get table history
history = reader.get_table_history("silver", "daily_candles_BTCUSDT")
print(history)  # List of snapshots with timestamps

# Read at specific snapshot
df = reader.read_table_at_snapshot("silver", "daily_candles_BTCUSDT", snapshot_id=123456)
```

### Schema Evolution

Iceberg handles schema changes automatically:
- Adding new columns
- Renaming columns
- Type promotions (e.g., int -> long)

### Key Components

| Component | Purpose |
|-----------|---------|
| `IcebergCatalogManager` | Manages Iceberg catalog and namespaces |
| `IcebergTableWriter` | Writes/upserts DataFrames to Iceberg tables |
| `IcebergTableReader` | Reads data with time travel support |

### Iceberg Table Naming

Tables are named by layer and ticker:
- Silver: `silver.daily_candles_{ticker}`
- Gold: `gold.technical_indicators_{ticker}`
- Gold: `gold.ml_features_{ticker}`

## Best Practices

1. **Always check data lineage** after pipeline runs to verify data flow
2. **Monitor quality gate results** for data quality degradation
3. **Review freshness alerts** daily to catch stale data
4. **Keep Bronze immutable** - never modify Bronze layer data
5. **Document custom quality checks** when adding new validation rules
6. **Use time travel for debugging** - query historical snapshots when investigating issues
7. **Leverage upserts** - Iceberg handles duplicate prevention automatically

## Troubleshooting

### Common Issues

**Quality Gate Failures**:
- Check `quality_gate_results` table for failure details
- Review `failure_details` JSONB column for specific records

**Missing Data in Silver/Gold**:
- Verify Bronze layer has data: check MinIO `bronze/` prefix
- Check lineage table for failed transformations

**Stale Data Alerts**:
- Verify scheduled jobs are running
- Check job logs for errors
- Ensure source data (Binance Vision) is available

### Monitoring Queries

```sql
-- Failed transformations in last 24 hours
SELECT * FROM data_lineage 
WHERE status = 'failed' 
AND created_at > NOW() - INTERVAL '24 hours';

-- Quality gate failure rate
SELECT 
    check_name,
    ROUND(AVG(CASE WHEN passed THEN 100.0 ELSE 0 END), 2) as success_rate
FROM quality_gate_results
WHERE executed_at > NOW() - INTERVAL '7 days'
GROUP BY check_name;
```

