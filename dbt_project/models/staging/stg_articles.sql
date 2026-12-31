{{ config(materialized='view') }}

SELECT
    id,
    title,
    content,
    published_at,
    author_id,
    created_at,
    updated_at,
    deleted_at,
    deleted_at IS NOT NULL AS is_deleted,
    version_ts,
    _ingested_at
FROM {{ source('kumparan_raw', 'raw_articles') }} FINAL
