FROM apache/airflow:2.10.5-python3.11

COPY requirements.txt /requirements.txt

# 1. Install runtime EL & linting libraries in Airflow's Python without breaking Airflow's protobuf<5 constraint
RUN pip install --no-cache-dir \
        psycopg2-binary==2.9.10 \
        clickhouse-connect==0.8.15 \
        ruff==0.9.10 \
    # 2. Isolate dbt-core & dbt-clickhouse (which require protobuf>=5) in a lightweight venv within the same container
    && python -m venv /home/airflow/dbt_venv \
    && /home/airflow/dbt_venv/bin/pip install --no-cache-dir -r /requirements.txt \
    && ln -sf /home/airflow/dbt_venv/bin/dbt /home/airflow/.local/bin/dbt

ENV PYTHONPATH="/opt/airflow:${PYTHONPATH}"
