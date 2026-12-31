-- =============================================================================
-- scripts/verify_pipeline.sql
-- ClickHouse Data Warehouse verification suite (`clickhouse-client --multiquery`)
--
-- Companion PostgreSQL source count query for side-by-side comparison:
--   psql -U postgres -d kumparan_source -c "
--     SELECT COUNT(*) AS pg_total,
--            COUNT(*) FILTER (WHERE deleted_at IS NULL) AS pg_active,
--            COUNT(*) FILTER (WHERE deleted_at IS NOT NULL) AS pg_soft_deleted
--     FROM public.articles;"
-- =============================================================================

-- 1. Layer-by-layer row count reconciliation
SELECT
    layer,
    total_rows,
    active_rows,
    soft_deleted_rows
FROM
(
    SELECT
        1 AS ord,
        'raw_articles (physical unmerged)' AS layer,
        count() AS total_rows,
        countIf(deleted_at IS NULL) AS active_rows,
        countIf(deleted_at IS NOT NULL) AS soft_deleted_rows
    FROM kumparan_dw.raw_articles

    UNION ALL

    SELECT
        2 AS ord,
        'raw_articles FINAL (deduplicated)' AS layer,
        count() AS total_rows,
        countIf(deleted_at IS NULL) AS active_rows,
        countIf(deleted_at IS NOT NULL) AS soft_deleted_rows
    FROM kumparan_dw.raw_articles FINAL

    UNION ALL

    SELECT
        3 AS ord,
        'stg_articles (dbt FINAL view)' AS layer,
        count() AS total_rows,
        countIf(not is_deleted) AS active_rows,
        countIf(is_deleted) AS soft_deleted_rows
    FROM kumparan_dw.stg_articles

    UNION ALL

    SELECT
        4 AS ord,
        'fct_articles (dbt MergeTree audit mart)' AS layer,
        count() AS total_rows,
        countIf(not is_deleted) AS active_rows,
        countIf(is_deleted) AS soft_deleted_rows
    FROM kumparan_dw.fct_articles

    UNION ALL

    SELECT
        5 AS ord,
        'fct_active_articles (dbt active view)' AS layer,
        count() AS total_rows,
        count() AS active_rows,
        toUInt64(0) AS soft_deleted_rows
    FROM kumparan_dw.fct_active_articles
)
ORDER BY ord
FORMAT PrettyCompactMonoBlock;

-- 2. Anti-duplicate & soft-delete isolation checks (all counts MUST equal 0)
SELECT
    (SELECT count() FROM (SELECT id FROM kumparan_dw.stg_articles GROUP BY id HAVING count() > 1)) AS dup_stg_articles,
    (SELECT count() FROM (SELECT id FROM kumparan_dw.fct_articles GROUP BY id HAVING count() > 1)) AS dup_fct_articles,
    (SELECT count() FROM (SELECT id FROM kumparan_dw.fct_active_articles GROUP BY id HAVING count() > 1)) AS dup_fct_active_articles,
    (
        SELECT count()
        FROM kumparan_dw.fct_active_articles AS act
        INNER JOIN kumparan_dw.fct_articles AS fct ON act.id = fct.id
        WHERE fct.deleted_at IS NOT NULL
    ) AS leaked_soft_deleted_in_active
FORMAT PrettyCompactMonoBlock;

-- 3A. Physical history inside raw_articles for id IN (1, 2) (shows raw versions prior to background merge)
SELECT
    id,
    title,
    updated_at,
    deleted_at,
    version_ts,
    _ingested_at
FROM kumparan_dw.raw_articles
WHERE id IN (1, 2)
ORDER BY id, version_ts, _ingested_at
FORMAT PrettyCompactMonoBlock;

-- 3B. Deduplicated audit state in fct_articles for id IN (1, 2) and new inserts (id > 1000000)
SELECT
    id,
    title,
    updated_at,
    deleted_at,
    is_deleted,
    version_ts
FROM kumparan_dw.fct_articles
WHERE id IN (1, 2) OR id > 1000000
ORDER BY id
FORMAT PrettyCompactMonoBlock;

-- 3C. Active analytics state in fct_active_articles for id IN (1, 2) and new inserts (id = 2 MUST be absent)
SELECT
    id,
    title,
    updated_at,
    version_ts
FROM kumparan_dw.fct_active_articles
WHERE id IN (1, 2) OR id > 1000000
ORDER BY id
FORMAT PrettyCompactMonoBlock;

-- 4. Partition layout check confirming immutable yearly partitioning `toYear(created_at)`
SELECT
    table,
    partition,
    count() AS active_parts,
    sum(rows) AS physical_rows,
    formatReadableSize(sum(bytes_on_disk)) AS disk_size
FROM system.parts
WHERE database = 'kumparan_dw'
  AND table IN ('raw_articles', 'fct_articles')
  AND active = 1
GROUP BY table, partition
ORDER BY table, partition
FORMAT PrettyCompactMonoBlock;
