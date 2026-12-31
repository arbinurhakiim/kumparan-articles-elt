"""Reusable cursor-based Extract & Load module (PostgreSQL -> ClickHouse `raw_articles`).

Used by both:
- `dags/articles_hourly_elt.py` (`mode="incremental"`, index-friendly OR filter on `updated_at` & `deleted_at`)
- `dags/articles_backfill.py` (`mode="backfill"`, contiguous B-Tree range scan on `updated_at`)
- Standalone CLI execution (`python -m scripts.extract_load --start ... --end ...`)
"""

from __future__ import annotations

import argparse
import logging
import os
import time
import uuid
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

import clickhouse_connect
import psycopg2
import psycopg2.extensions

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("extract_load")

ExtractionMode = Literal["incremental", "backfill"]

TARGET_COLUMNS = [
    "id",
    "title",
    "content",
    "published_at",
    "author_id",
    "created_at",
    "updated_at",
    "deleted_at",
]

INCREMENTAL_SELECT_SQL = """
SELECT
    id,
    title,
    content,
    published_at,
    author_id,
    created_at,
    updated_at,
    deleted_at
FROM public.articles
WHERE (updated_at >= %(window_start)s AND updated_at < %(window_end)s)
   OR (deleted_at IS NOT NULL AND deleted_at >= %(window_start)s AND deleted_at < %(window_end)s)
"""

BACKFILL_SELECT_SQL = """
SELECT
    id,
    title,
    content,
    published_at,
    author_id,
    created_at,
    updated_at,
    deleted_at
FROM public.articles
WHERE updated_at >= %(window_start)s
  AND updated_at < %(window_end)s
"""


def _load_dotenv_if_present(dotenv_path: Path | None = None) -> None:
    """Populate unset environment variables from `.env` when invoked from host CLI."""
    path = dotenv_path or Path(__file__).resolve().parent.parent / ".env"
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip("'\""))


def ensure_utc(dt: datetime) -> datetime:
    """Normalize a datetime object to timezone-aware UTC."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def parse_iso_utc(raw: str) -> datetime:
    """Parse an ISO-8601 timestamp string into timezone-aware UTC datetime."""
    normalized = raw.strip().replace("Z", "+00:00")
    return ensure_utc(datetime.fromisoformat(normalized))


def _get_pg_connection() -> psycopg2.extensions.connection:
    _load_dotenv_if_present()
    host = os.environ.get("SOURCE_PG_HOST", "postgres")
    port = int(
        os.environ.get("SOURCE_PG_PORT", os.environ.get("POSTGRES_PORT", "5432"))
    )
    dbname = os.environ.get(
        "SOURCE_PG_DB", os.environ.get("SOURCE_DB_NAME", "kumparan_source")
    )
    user = os.environ.get("SOURCE_PG_USER", os.environ.get("POSTGRES_USER", "postgres"))
    password = os.environ.get("SOURCE_PG_PASSWORD") or os.environ.get(
        "POSTGRES_PASSWORD"
    )
    if not password:
        raise RuntimeError("Missing PostgreSQL password in environment variables.")
    return psycopg2.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        options="-c timezone=UTC",
    )


def _get_ch_client() -> clickhouse_connect.driver.Client:
    _load_dotenv_if_present()
    host = os.environ.get("CLICKHOUSE_HOST", "clickhouse")
    port = int(
        os.environ.get(
            "CLICKHOUSE_PORT", os.environ.get("CLICKHOUSE_HTTP_PORT", "8123")
        )
    )
    database = os.environ.get("CLICKHOUSE_DB", "kumparan_dw")
    username = os.environ.get("CLICKHOUSE_USER", "elt_user")
    password = os.environ.get("CLICKHOUSE_PASSWORD")
    if not password:
        raise RuntimeError("Missing CLICKHOUSE_PASSWORD in environment variables.")
    return clickhouse_connect.get_client(
        host=host,
        port=port,
        username=username,
        password=password,
        database=database,
    )


def extract_and_load_window(
    window_start: datetime,
    window_end: datetime,
    mode: ExtractionMode = "incremental",
    batch_size: int = 25_000,
    target_table: str = "raw_articles",
) -> int:
    """Stream rows in `[window_start, window_end)` from PostgreSQL to ClickHouse.

    Uses a server-side named PostgreSQL cursor (`itersize = batch_size`) inside a
    `REPEATABLE READ READ ONLY` transaction to guarantee constant low memory usage
    and a consistent point-in-time snapshot across batches.
    """
    start_utc = ensure_utc(window_start)
    end_utc = ensure_utc(window_end)
    if start_utc >= end_utc:
        raise ValueError(
            f"window_start ({start_utc.isoformat()}) must be strictly before "
            f"window_end ({end_utc.isoformat()})"
        )
    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")

    query = INCREMENTAL_SELECT_SQL if mode == "incremental" else BACKFILL_SELECT_SQL
    cursor_name = f"articles_el_{uuid.uuid4().hex[:8]}"

    t0 = time.perf_counter()
    total_loaded = 0
    batch_idx = 0

    logger.info(
        "Starting extract_load | mode=%s | window=[%s, %s) | itersize=%d",
        mode,
        start_utc.isoformat(),
        end_utc.isoformat(),
        batch_size,
    )

    with _get_pg_connection() as pg_conn, closing(_get_ch_client()) as ch_client:
        pg_conn.set_session(
            isolation_level=psycopg2.extensions.ISOLATION_LEVEL_REPEATABLE_READ,
            readonly=True,
            autocommit=False,
        )
        with pg_conn.cursor(name=cursor_name) as cur:
            cur.itersize = batch_size
            cur.execute(
                query,
                {
                    "window_start": start_utc,
                    "window_end": end_utc,
                },
            )

            while True:
                rows = cur.fetchmany(batch_size)
                if not rows:
                    break
                batch_idx += 1
                ch_client.insert(
                    table=target_table,
                    data=rows,
                    column_names=TARGET_COLUMNS,
                )
                total_loaded += len(rows)
                logger.info(
                    "Batch #%d inserted %d rows into ClickHouse %s (cumulative=%d)",
                    batch_idx,
                    len(rows),
                    target_table,
                    total_loaded,
                )

    elapsed = time.perf_counter() - t0
    logger.info(
        "Finished extract_load | mode=%s | rows_loaded=%d | batches=%d | duration=%.2fs",
        mode,
        total_loaded,
        batch_idx,
        elapsed,
    )
    return total_loaded


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stream articles from PostgreSQL to ClickHouse raw_articles for a UTC window."
    )
    parser.add_argument(
        "--start",
        required=True,
        help="Window start (inclusive) in ISO-8601 format, e.g. 2026-12-31T10:00:00Z",
    )
    parser.add_argument(
        "--end",
        required=True,
        help="Window end (exclusive) in ISO-8601 format, e.g. 2026-12-31T11:00:00Z",
    )
    parser.add_argument(
        "--mode",
        choices=("incremental", "backfill"),
        default="incremental",
        help="Query filter mode (default: incremental).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=25_000,
        help="PostgreSQL server-side cursor itersize / ClickHouse insert batch size (default: 25000).",
    )
    return parser.parse_args()


if __name__ == "__main__":
    cli_args = _parse_args()
    extract_and_load_window(
        window_start=parse_iso_utc(cli_args.start),
        window_end=parse_iso_utc(cli_args.end),
        mode=cli_args.mode,
        batch_size=cli_args.batch_size,
    )
