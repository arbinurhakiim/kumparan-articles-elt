"""Chunked historical backfill DAG (`articles_backfill`, 2016 -> present, Bonus 1).

Two-track strategy:
- Runs independently of `articles_hourly_elt` (`schedule=None`, manual trigger, `max_active_runs=1`).
- Slices historical timeline `[start_date, end_date)` into sequential monthly or yearly chunks
  within a single `PythonOperator` task to avoid spawning hundreds of Airflow worker processes
  inside the 6 GB Docker RAM envelope.
- Applies configurable throttling (`sleep_seconds`) between chunks so ClickHouse background merges
  remain well inside `1408m`.
- Executes `dbt run --full-refresh` and `dbt test` ONCE after all chunks finish loading.
"""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from scripts.extract_load import extract_and_load_window, parse_iso_utc

logger = logging.getLogger("articles_backfill")


def log_task_failure(context: dict[str, Any]) -> None:
    """Emit a structured JSON error record to Airflow logs when a backfill task fails."""
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    payload = {
        "event": "airflow_task_failure",
        "dag_id": ti.dag_id if ti else None,
        "task_id": ti.task_id if ti else None,
        "run_id": dag_run.run_id if dag_run else None,
        "try_number": ti.try_number if ti else None,
        "exception": repr(context.get("exception")),
    }
    logger.error("Structured backfill failure alert: %s", json.dumps(payload))


def generate_time_chunks(
    start_dt: datetime,
    end_dt: datetime,
    granularity: str = "month",
) -> list[tuple[datetime, datetime]]:
    """Split `[start_dt, end_dt)` into contiguous monthly or yearly UTC intervals."""
    if start_dt >= end_dt:
        raise ValueError(f"start_dt ({start_dt}) must be before end_dt ({end_dt})")
    if granularity not in ("month", "year"):
        raise ValueError(f"Unsupported chunk_granularity: {granularity}")

    chunks: list[tuple[datetime, datetime]] = []
    cursor = start_dt

    while cursor < end_dt:
        if granularity == "year":
            next_boundary = datetime(cursor.year + 1, 1, 1, tzinfo=timezone.utc)
        else:
            if cursor.month == 12:
                next_boundary = datetime(cursor.year + 1, 1, 1, tzinfo=timezone.utc)
            else:
                next_boundary = datetime(
                    cursor.year, cursor.month + 1, 1, tzinfo=timezone.utc
                )

        if next_boundary <= cursor:
            next_boundary = end_dt

        chunk_end = min(next_boundary, end_dt)
        chunks.append((cursor, chunk_end))
        cursor = chunk_end

    return chunks


def run_chunked_backfill(**context: Any) -> dict[str, Any]:
    """Stream historical data sequentially chunk-by-chunk from 2016 to `end_date`."""
    params: dict[str, Any] = dict(context.get("params") or {})
    dag_run = context.get("dag_run")
    if dag_run and dag_run.conf:
        params.update(dag_run.conf)

    raw_start = str(params.get("start_date") or "2016-01-01T00:00:00+00:00")
    raw_end = str(params.get("end_date") or "").strip()
    granularity = str(params.get("chunk_granularity") or "month")
    batch_size = int(params.get("batch_size") or 25_000)
    sleep_seconds = float(
        params.get("sleep_seconds") if params.get("sleep_seconds") is not None else 0.1
    )

    start_dt = parse_iso_utc(raw_start)
    end_dt = parse_iso_utc(raw_end) if raw_end else datetime.now(timezone.utc)

    chunks = generate_time_chunks(
        start_dt=start_dt, end_dt=end_dt, granularity=granularity
    )
    total_chunks = len(chunks)
    cumulative_rows = 0
    t0 = time.perf_counter()

    logger.info(
        "Starting historical backfill | range=[%s, %s) | granularity=%s | chunks=%d | itersize=%d",
        start_dt.isoformat(),
        end_dt.isoformat(),
        granularity,
        total_chunks,
        batch_size,
    )

    for idx, (chunk_start, chunk_end) in enumerate(chunks, start=1):
        loaded = extract_and_load_window(
            window_start=chunk_start,
            window_end=chunk_end,
            mode="backfill",
            batch_size=batch_size,
        )
        cumulative_rows += loaded
        logger.info(
            "Backfill chunk %d/%d [%s .. %s) loaded %d rows (cumulative=%d)",
            idx,
            total_chunks,
            chunk_start.isoformat(),
            chunk_end.isoformat(),
            loaded,
            cumulative_rows,
        )
        if sleep_seconds > 0 and idx < total_chunks:
            time.sleep(sleep_seconds)

    duration = time.perf_counter() - t0
    logger.info(
        "Completed historical backfill | total_rows=%d | chunks=%d | duration=%.2fs",
        cumulative_rows,
        total_chunks,
        duration,
    )
    return {
        "start_date": start_dt.isoformat(),
        "end_date": end_dt.isoformat(),
        "chunk_granularity": granularity,
        "chunks_processed": total_chunks,
        "total_rows_loaded": cumulative_rows,
        "duration_seconds": round(duration, 2),
    }


default_args: dict[str, Any] = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": log_task_failure,
}

with DAG(
    dag_id="articles_backfill",
    description="Sequential chunked historical backfill since 2016 (manual trigger, single final dbt build)",
    schedule=None,
    start_date=datetime(2016, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "start_date": Param(
            "2016-01-01T00:00:00+00:00",
            type="string",
            description="Historical backfill inclusive UTC start ISO-8601 timestamp.",
        ),
        "end_date": Param(
            "",
            type=["null", "string"],
            description="Optional exclusive UTC end ISO-8601 timestamp (empty = current UTC time).",
        ),
        "chunk_granularity": Param(
            "month",
            enum=["month", "year"],
            description="Sequential slice granularity ('month' or 'year').",
        ),
        "batch_size": Param(
            25000,
            type="integer",
            minimum=1000,
            maximum=100000,
            description="Server-side cursor itersize & ClickHouse batch insert size.",
        ),
        "sleep_seconds": Param(
            0.1,
            type="number",
            minimum=0.0,
            maximum=30.0,
            description="Throttling pause (seconds) between historical chunks.",
        ),
    },
    tags=["elt", "articles", "clickhouse", "dbt", "backfill"],
) as dag:
    backfill_extract_load = PythonOperator(
        task_id="backfill_extract_load",
        python_callable=run_chunked_backfill,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            "dbt run --full-refresh "
            "--project-dir /opt/airflow/dbt_project "
            "--profiles-dir /opt/airflow/dbt_project"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            "dbt test "
            "--project-dir /opt/airflow/dbt_project "
            "--profiles-dir /opt/airflow/dbt_project"
        ),
    )

    backfill_extract_load >> dbt_run >> dbt_test
