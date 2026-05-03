-- ─── Schémas ──────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE SCHEMA IF NOT EXISTS snapshots;
CREATE SCHEMA IF NOT EXISTS metadata;
CREATE SCHEMA IF NOT EXISTS quarantine;

-- ─── Tables de Métadonnées ───────────────────────────
CREATE TABLE IF NOT EXISTS metadata.ingestion_watermarks (
    source_name VARCHAR(255) PRIMARY KEY,
    last_watermark TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT '2025-01-01 00:00:00+00',
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS metadata.pipeline_runs (
    run_id UUID PRIMARY KEY,
    pipeline_name VARCHAR(255) NOT NULL,
    start_time TIMESTAMP WITH TIME ZONE NOT NULL,
    end_time TIMESTAMP WITH TIME ZONE,
    status VARCHAR(50) NOT NULL,
    rows_processed INTEGER DEFAULT 0,
    rows_quarantined INTEGER DEFAULT 0,
    error_message TEXT
);

-- Initialisation watermark par défaut
INSERT INTO metadata.ingestion_watermarks (source_name) 
VALUES ('orders'), ('sessions'), ('products'), ('marketing'), ('returns')
ON CONFLICT (source_name) DO NOTHING;
