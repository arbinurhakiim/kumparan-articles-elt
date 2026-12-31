-- =============================================================================
-- Source Database DDL: kumparan_source (PostgreSQL 16)
-- =============================================================================
SET TIME ZONE 'UTC';

CREATE TABLE IF NOT EXISTS public.articles (
    id           BIGSERIAL   PRIMARY KEY,
    title        TEXT        NOT NULL,
    content      TEXT        NOT NULL,
    published_at TIMESTAMPTZ NOT NULL,
    author_id    BIGINT      NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deleted_at   TIMESTAMPTZ NULL
);

-- Standard B-Tree index for incremental & historical extraction on updated_at
CREATE INDEX IF NOT EXISTS idx_articles_updated_at
    ON public.articles (updated_at);

-- Partial B-Tree index for soft-deleted rows (keeps index compact since most rows have deleted_at IS NULL)
CREATE INDEX IF NOT EXISTS idx_articles_deleted_at
    ON public.articles (deleted_at)
    WHERE deleted_at IS NOT NULL;
