-- =============================================================================
-- Target Landing DDL: kumparan_dw.raw_articles (ClickHouse 24.8)
-- =============================================================================
CREATE DATABASE IF NOT EXISTS kumparan_dw;

CREATE TABLE IF NOT EXISTS kumparan_dw.raw_articles
(
    id           UInt64,
    title        String,
    content      String,
    published_at DateTime64(6, 'UTC'),
    author_id    UInt64,
    created_at   DateTime64(6, 'UTC'),
    updated_at   DateTime64(6, 'UTC'),
    deleted_at   Nullable(DateTime64(6, 'UTC')),
    version_ts   DateTime64(6, 'UTC') DEFAULT greatest(updated_at, coalesce(deleted_at, updated_at)),
    _ingested_at DateTime64(6, 'UTC') DEFAULT now64(6, 'UTC')
)
ENGINE = ReplacingMergeTree(version_ts)
PARTITION BY toYear(created_at)
ORDER BY (id)
COMMENT 'Raw landing table for Kumparan articles (composite version_ts + immutable yearly partitioning)';
