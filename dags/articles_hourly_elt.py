"""Hourly incremental ELT DAG (`@hourly`) for Kumparan articles (PostgreSQL -> ClickHouse -> dbt).

Architecture & guarantees:
- Schedule: `@hourly`, `catchup=False`, `max_active_runs=1`.
- 5-minute lookback buffer: `[data_interval_start - 5 minutes, data_interval_end)` to capture
  late-committing OLTP transactions safely. Duplicate fetches across overlapping windows are
  deduplicated deterministically via ClickHouse `ReplacingMergeTree(version_ts)` + `FINAL` in
  `stg_articles`.
- Atomic tasks with automatic retries (`retries=2`, `retry_delay=2m`) and structured failure logs:
  `extract_load >> dbt_run >> dbt_test`.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from scripts.extract_load import ensure_utc, extract_and_load_window, parse_iso_utc

logger = logging.getLogger("articles_hourly_elt")

LOOKBACK_MINUTES = 5
BATCH_SIZE = 25_000


def log_task_failure(context: dict[str, Any]) -> None:
    """Emit a structured JSON error record to Airflow logs when a task fails."""
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    payload = {
        "event": "airflow_task_failure",
        "dag_id": ti.dag_id if ti else None,
        "task_id": ti.task_id if ti else None,
        "run_id": dag_run.run_id if dag_run else None,
        "try_number": ti.try_number if ti else None,
        "data_interval_start": str(context.get("data_interval_start")),
        "data_interval_end": str(context.get("data_interval_end")),
        "exception": repr(context.get("exception")),
    }
    logger.error("Structured failure alert: %s", json.dumps(payload))


def resolve_incremental_window(context: dict[str, Any]) -> tuple[datetime, datetime]:
    """Compute `[effective_start, effective_end)` with a 5-minute lookback buffer.

    Supports three invocation patterns:
    1. Explicit `dag_run.conf` override:
       - `{"window_start": "...", "window_end": "..."}` (exact effective window), or
       - `{"interval_start": "...", "interval_end": "..."}` (applies 5-minute lookback).
    2. Standard scheduled `@hourly` run (`data_interval_end > data_interval_start`):
       `[data_interval_start - 5 minutes, data_interval_end)`.
    3. Manual UI trigger without `conf` (`data_interval_start == data_interval_end`):
       falls back to `[logical_date - 1 hour - 5 minutes, max(logical_date, now_utc))`.
    """
    dag_run = context.get("dag_run")
    conf: dict[str, Any] = (dag_run.conf or {}) if dag_run else {}

    if conf.get("window_start") and conf.get("window_end"):
        return parse_iso_utc(str(conf["window_start"])), parse_iso_utc(
            str(conf["window_end"])
        )

    if conf.get("interval_start") and conf.get("interval_end"):
        start_dt = parse_iso_utc(str(conf["interval_start"])) - timedelta(
            minutes=LOOKBACK_MINUTES
        )
        end_dt = parse_iso_utc(str(conf["interval_end"]))
        return start_dt, end_dt

    interval_start = ensure_utc(context["data_interval_start"])
    interval_end = ensure_utc(context["data_interval_end"])

    if interval_end > interval_start:
        return interval_start - timedelta(minutes=LOOKBACK_MINUTES), interval_end

    # Manual trigger fallback (`data_interval_start == data_interval_end == logical_date`)
    logical_dt = ensure_utc(context.get("logical_date", interval_end))
    now_anchor = datetime.now(timezone.utc) + timedelta(seconds=1)
    effective_start = logical_dt - timedelta(hours=1, minutes=LOOKBACK_MINUTES)
    effective_end = max(logical_dt + timedelta(seconds=1), now_anchor)
    logger.info(
        "Manual trigger detected (zero-length data_interval); resolved fallback window [%s, %s)",
        effective_start.isoformat(),
        effective_end.isoformat(),
    )
    return effective_start, effective_end


def run_hourly_extract_load(**context: Any) -> dict[str, Any]:
    """Execute cursor-based extraction and ClickHouse batch loading for the resolved window."""
    effective_start, effective_end = resolve_incremental_window(context)
    rows_loaded = extract_and_load_window(
        window_start=effective_start,
        window_end=effective_end,
        mode="incremental",
        batch_size=BATCH_SIZE,
    )
    dbt_vars_json = json.dumps(
        {
            "window_start": effective_start.isoformat(),
            "window_end": effective_end.isoformat(),
        }
    )
    return {
        "window_start": effective_start.isoformat(),
        "window_end": effective_end.isoformat(),
        "rows_loaded": rows_loaded,
        "dbt_vars_json": dbt_vars_json,
    }


default_args: dict[str, Any] = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": log_task_failure,
}

with DAG(
    dag_id="articles_hourly_elt",
    description="Hourly incremental ELT pipeline for Kumparan articles (5m lookback + ClickHouse + dbt)",
    schedule="@hourly",
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["elt", "articles", "clickhouse", "dbt", "hourly"],
) as dag:
    extract_load = PythonOperator(
        task_id="extract_load",
        python_callable=run_hourly_extract_load,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            "dbt run "
            "--project-dir /opt/airflow/dbt_project "
            "--profiles-dir /opt/airflow/dbt_project "
            '--vars \'{{ ti.xcom_pull(task_ids="extract_load")["dbt_vars_json"] }}\''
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

    extract_load >> dbt_run >> dbt_test
