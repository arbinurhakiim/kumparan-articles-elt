#!/usr/bin/env bash
set -euo pipefail

SOURCE_DB="${SOURCE_DB_NAME:-kumparan_source}"
AIRFLOW_DB="${AIRFLOW_DB_NAME:-airflow_metadata}"

echo "[init_source.sh] Ensuring logical databases exist: '${SOURCE_DB}' and '${AIRFLOW_DB}'..."

psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "postgres" <<-EOSQL
    SELECT 'CREATE DATABASE ${SOURCE_DB}'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '${SOURCE_DB}')\gexec

    SELECT 'CREATE DATABASE ${AIRFLOW_DB}'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '${AIRFLOW_DB}')\gexec

    GRANT ALL PRIVILEGES ON DATABASE ${SOURCE_DB} TO ${POSTGRES_USER};
    GRANT ALL PRIVILEGES ON DATABASE ${AIRFLOW_DB} TO ${POSTGRES_USER};
EOSQL

echo "[init_source.sh] Applying source DDL (/opt/sql/init_source.sql) to '${SOURCE_DB}'..."
psql -v ON_ERROR_STOP=1 --username "${POSTGRES_USER}" --dbname "${SOURCE_DB}" -f /opt/sql/init_source.sql

echo "[init_source.sh] PostgreSQL initialization completed successfully."
