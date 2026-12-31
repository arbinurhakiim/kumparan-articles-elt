{{ config(materialized='view') }}

SELECT
    id,
    title,
    content,
    published_at,
    author_id,
    created_at,
    updated_at,
    version_ts,
    _ingested_at
FROM {{ ref('fct_articles') }}
WHERE deleted_at IS NULL
