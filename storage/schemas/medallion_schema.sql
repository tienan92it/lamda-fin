-- Medallion Architecture Schema
-- Metadata tables for tracking data lineage and layer status

-- Data Lineage Table - tracks data transformations between layers
CREATE TABLE IF NOT EXISTS data_lineage (
    lineage_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_layer VARCHAR(10) NOT NULL,  -- 'bronze', 'silver', 'gold'
    target_layer VARCHAR(10) NOT NULL,
    source_path TEXT,
    target_path TEXT,
    ticker VARCHAR(20),
    data_type VARCHAR(100),
    source_system VARCHAR(50),  -- 'binance', 'yahoo', 'alpha_vantage'
    records_input INTEGER,
    records_output INTEGER,
    records_filtered INTEGER DEFAULT 0,
    transformation_type VARCHAR(50),  -- 'raw_ingest', 'clean', 'dedupe', 'aggregate', 'enrich'
    quality_checks_passed INTEGER DEFAULT 0,
    quality_checks_failed INTEGER DEFAULT 0,
    processing_start_time TIMESTAMPTZ,
    processing_end_time TIMESTAMPTZ,
    processing_duration_seconds NUMERIC(10, 2),
    status VARCHAR(20) DEFAULT 'pending',  -- 'pending', 'running', 'success', 'failed'
    error_message TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Create indexes for lineage queries
CREATE INDEX IF NOT EXISTS idx_lineage_layers ON data_lineage (source_layer, target_layer);
CREATE INDEX IF NOT EXISTS idx_lineage_ticker ON data_lineage (ticker);
CREATE INDEX IF NOT EXISTS idx_lineage_status ON data_lineage (status);
CREATE INDEX IF NOT EXISTS idx_lineage_created ON data_lineage (created_at DESC);

-- Layer Metadata Table - tracks freshness and status of each layer
CREATE TABLE IF NOT EXISTS layer_metadata (
    metadata_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    layer VARCHAR(10) NOT NULL,  -- 'bronze', 'silver', 'gold'
    data_type VARCHAR(100) NOT NULL,
    ticker VARCHAR(20) NOT NULL,
    source_system VARCHAR(50),
    latest_data_date DATE,
    latest_ingestion_time TIMESTAMPTZ,
    record_count BIGINT DEFAULT 0,
    file_count INTEGER DEFAULT 0,
    total_size_bytes BIGINT DEFAULT 0,
    schema_version VARCHAR(20) DEFAULT '1.0',
    is_current BOOLEAN DEFAULT TRUE,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (layer, data_type, ticker, source_system)
);

-- Create indexes for metadata queries
CREATE INDEX IF NOT EXISTS idx_layer_meta_layer ON layer_metadata (layer);
CREATE INDEX IF NOT EXISTS idx_layer_meta_ticker ON layer_metadata (ticker);
CREATE INDEX IF NOT EXISTS idx_layer_meta_freshness ON layer_metadata (latest_data_date DESC);

-- Quality Gate Results Table - stores quality check results
CREATE TABLE IF NOT EXISTS quality_gate_results (
    result_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    lineage_id UUID REFERENCES data_lineage(lineage_id),
    check_name VARCHAR(100) NOT NULL,
    source_layer VARCHAR(10) NOT NULL,
    target_layer VARCHAR(10) NOT NULL,
    ticker VARCHAR(20),
    passed BOOLEAN NOT NULL,
    records_checked INTEGER,
    records_passed INTEGER,
    records_failed INTEGER,
    pass_rate NUMERIC(5, 2),
    failure_details JSONB,
    executed_at TIMESTAMPTZ DEFAULT NOW()
);

-- Create indexes for quality results
CREATE INDEX IF NOT EXISTS idx_quality_lineage ON quality_gate_results (lineage_id);
CREATE INDEX IF NOT EXISTS idx_quality_check ON quality_gate_results (check_name);
CREATE INDEX IF NOT EXISTS idx_quality_passed ON quality_gate_results (passed);

-- Layer Statistics View - aggregate stats per layer
CREATE OR REPLACE VIEW layer_statistics AS
SELECT 
    layer,
    COUNT(DISTINCT ticker) as ticker_count,
    COUNT(DISTINCT data_type) as data_type_count,
    SUM(record_count) as total_records,
    SUM(file_count) as total_files,
    SUM(total_size_bytes) as total_size_bytes,
    MAX(latest_data_date) as latest_data,
    MAX(latest_ingestion_time) as latest_ingestion
FROM layer_metadata
WHERE is_current = TRUE
GROUP BY layer;

-- Recent Lineage View - recent data transformations
CREATE OR REPLACE VIEW recent_lineage AS
SELECT 
    dl.lineage_id,
    dl.source_layer,
    dl.target_layer,
    dl.ticker,
    dl.data_type,
    dl.source_system,
    dl.records_input,
    dl.records_output,
    dl.status,
    dl.processing_duration_seconds,
    dl.created_at,
    COUNT(qgr.result_id) as quality_checks_count,
    SUM(CASE WHEN qgr.passed THEN 1 ELSE 0 END) as checks_passed,
    SUM(CASE WHEN NOT qgr.passed THEN 1 ELSE 0 END) as checks_failed
FROM data_lineage dl
LEFT JOIN quality_gate_results qgr ON dl.lineage_id = qgr.lineage_id
WHERE dl.created_at >= NOW() - INTERVAL '7 days'
GROUP BY dl.lineage_id, dl.source_layer, dl.target_layer, dl.ticker, 
         dl.data_type, dl.source_system, dl.records_input, dl.records_output,
         dl.status, dl.processing_duration_seconds, dl.created_at
ORDER BY dl.created_at DESC;

-- Data Freshness Alert View - identifies stale data
CREATE OR REPLACE VIEW data_freshness_alerts AS
SELECT 
    layer,
    data_type,
    ticker,
    source_system,
    latest_data_date,
    latest_ingestion_time,
    NOW() - latest_ingestion_time as time_since_ingestion,
    CASE 
        WHEN NOW() - latest_ingestion_time > INTERVAL '24 hours' THEN 'critical'
        WHEN NOW() - latest_ingestion_time > INTERVAL '12 hours' THEN 'warning'
        ELSE 'ok'
    END as freshness_status
FROM layer_metadata
WHERE is_current = TRUE
ORDER BY latest_ingestion_time ASC;

-- Function to update layer metadata
CREATE OR REPLACE FUNCTION update_layer_metadata(
    p_layer VARCHAR(10),
    p_data_type VARCHAR(100),
    p_ticker VARCHAR(20),
    p_source_system VARCHAR(50),
    p_latest_data_date DATE,
    p_record_count BIGINT,
    p_file_count INTEGER DEFAULT 1,
    p_size_bytes BIGINT DEFAULT 0
) RETURNS UUID AS $$
DECLARE
    v_metadata_id UUID;
BEGIN
    INSERT INTO layer_metadata (
        layer, data_type, ticker, source_system, 
        latest_data_date, latest_ingestion_time,
        record_count, file_count, total_size_bytes
    ) VALUES (
        p_layer, p_data_type, p_ticker, p_source_system,
        p_latest_data_date, NOW(),
        p_record_count, p_file_count, p_size_bytes
    )
    ON CONFLICT (layer, data_type, ticker, source_system) 
    DO UPDATE SET
        latest_data_date = GREATEST(layer_metadata.latest_data_date, EXCLUDED.latest_data_date),
        latest_ingestion_time = NOW(),
        record_count = layer_metadata.record_count + EXCLUDED.record_count,
        file_count = layer_metadata.file_count + EXCLUDED.file_count,
        total_size_bytes = layer_metadata.total_size_bytes + EXCLUDED.total_size_bytes,
        updated_at = NOW()
    RETURNING metadata_id INTO v_metadata_id;
    
    RETURN v_metadata_id;
END;
$$ LANGUAGE plpgsql;

-- Function to log data lineage
CREATE OR REPLACE FUNCTION log_data_lineage(
    p_source_layer VARCHAR(10),
    p_target_layer VARCHAR(10),
    p_source_path TEXT,
    p_target_path TEXT,
    p_ticker VARCHAR(20),
    p_data_type VARCHAR(100),
    p_source_system VARCHAR(50),
    p_records_input INTEGER,
    p_records_output INTEGER,
    p_records_filtered INTEGER DEFAULT 0,
    p_transformation_type VARCHAR(50) DEFAULT 'unknown',
    p_status VARCHAR(20) DEFAULT 'success',
    p_error_message TEXT DEFAULT NULL
) RETURNS UUID AS $$
DECLARE
    v_lineage_id UUID;
BEGIN
    INSERT INTO data_lineage (
        source_layer, target_layer, source_path, target_path,
        ticker, data_type, source_system,
        records_input, records_output, records_filtered,
        transformation_type, status, error_message,
        processing_start_time, processing_end_time
    ) VALUES (
        p_source_layer, p_target_layer, p_source_path, p_target_path,
        p_ticker, p_data_type, p_source_system,
        p_records_input, p_records_output, p_records_filtered,
        p_transformation_type, p_status, p_error_message,
        NOW(), NOW()
    )
    RETURNING lineage_id INTO v_lineage_id;
    
    RETURN v_lineage_id;
END;
$$ LANGUAGE plpgsql;

-- Grant permissions (adjust as needed)
-- GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO your_application_user;
-- GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA public TO your_application_user;

