-- CogniStream Analytical Database Schema (ClickHouse)
-- Authoritative UnifiedEvent 12-field contract (docs/DATA_DICTIONARY.md)
-- plus internal ReplacingMergeTree version column (_ingested_at).

CREATE DATABASE IF NOT EXISTS cognistream;

CREATE TABLE IF NOT EXISTS cognistream.raw_events
(
    event_id String,
    source LowCardinality(String),
    provenance_type LowCardinality(String),
    event_type LowCardinality(String),
    timestamp DateTime64(6, 'UTC'),
    developer_id String,
    application Nullable(String),
    activity_category LowCardinality(String),
    repository Nullable(String),
    duration_seconds Nullable(Float64),
    is_simulated Bool,
    metadata Nullable(String),
    _ingested_at DateTime64(6, 'UTC') DEFAULT now64(6, 'UTC')
)
ENGINE = ReplacingMergeTree(_ingested_at)
PARTITION BY toYYYYMM(timestamp)
ORDER BY (developer_id, timestamp, event_id);
