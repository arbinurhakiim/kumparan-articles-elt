{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='id',
        engine='MergeTree()',
        order_by='(id)',
        partition_by='toYear(created_at)'
    )
}}

SELECT
    id,
    title,
    content,
    published_at,
    author_id,
    created_at,
    updated_at,
    deleted_at,
    is_deleted,
    version_ts,
    _ingested_at
FROM {{ ref('stg_articles') }}
{% if is_incremental() %}
    {% if var('window_start', none) is not none and var('window_end', none) is not none %}
WHERE version_ts >= parseDateTime64BestEffort('{{ var("window_start") }}', 6, 'UTC')
  AND version_ts < parseDateTime64BestEffort('{{ var("window_end") }}', 6, 'UTC')
    {% else %}
WHERE version_ts >= (
    SELECT subtractMinutes(max(version_ts), 60)
    FROM {{ this }}
)
    {% endif %}
{% endif %}
