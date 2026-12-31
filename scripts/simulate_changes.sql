-- =============================================================================
-- scripts/simulate_changes.sql
-- Simulates realistic OLTP mutations on PostgreSQL `kumparan_source.public.articles`
-- between two consecutive `@hourly` Airflow ELT runs:
--   1. UPDATE on existing active article `id = 1` (updates title, content, updated_at)
--   2. SOFT DELETE on existing active article `id = 2` WITHOUT touching `updated_at`
--      (specifically tests composite `version_ts = greatest(updated_at, coalesce(deleted_at, updated_at))`
--       and partial index `idx_articles_deleted_at`)
--   3. INSERT of 3 new breaking-news articles
-- =============================================================================

SET TIME ZONE 'UTC';

BEGIN;

-- 1. Editorial UPDATE on article id = 1
UPDATE public.articles
SET
    title = '[UPDATED] [Ekonomi] Transformasi Digital UMKM Indonesia di Jakarta #1',
    content = 'Jakarta - [PEMBARUAN REDAKSI] Artikel #1 telah diperbarui untuk memvalidasi deduplikasi incremental ELT ke ClickHouse.',
    updated_at = NOW()
WHERE id = 1;

-- 2. SOFT DELETE on article id = 2 (deliberately preserving historical updated_at!)
UPDATE public.articles
SET
    deleted_at = NOW()
WHERE id = 2;

-- 3. INSERT 3 brand-new active articles
INSERT INTO public.articles (
    title,
    content,
    published_at,
    author_id,
    created_at,
    updated_at,
    deleted_at
)
VALUES
    (
        '[Teknologi] Peluncuran Pipeline ELT ClickHouse Kumparan #1000001',
        'Jakarta - Artikel baru #1000001 hasil simulasi transaksi incremental antar-run Airflow.',
        NOW(),
        101,
        NOW(),
        NOW(),
        NULL
    ),
    (
        '[Sains] Optimasi Memori Docker 6GB pada Apple Silicon M1 Pro #1000002',
        'Bandung - Artikel baru #1000002 membuktikan streaming named cursor hemat memori.',
        NOW(),
        102,
        NOW(),
        NOW(),
        NULL
    ),
    (
        '[Nasional] Standar Data Quality dbt Core di Data Warehouse #1000003',
        'Surabaya - Artikel baru #1000003 tervalidasi otomatis melalui unique dan not_null tests.',
        NOW(),
        103,
        NOW(),
        NOW(),
        NULL
    );

COMMIT;

-- Display mutated & newly inserted records in PostgreSQL
SELECT
    id,
    title,
    created_at,
    updated_at,
    deleted_at
FROM public.articles
WHERE id IN (1, 2)
   OR id > 1000000
ORDER BY id;

-- Display updated PostgreSQL source population counts
SELECT
    COUNT(*) AS pg_total_rows,
    COUNT(*) FILTER (WHERE deleted_at IS NULL) AS pg_active_rows,
    COUNT(*) FILTER (WHERE deleted_at IS NOT NULL) AS pg_soft_deleted_rows
FROM public.articles;
