# AGENTS.md — AI Collaboration & Engineering Rules (`kumparan-articles-elt`)

Dokumen ini adalah **Single Source of Truth** untuk seluruh AI Agent / Model (Planner, Coder, Tester, Reviewer, Documentation Writer) yang berkontribusi pada repositori `kumparan-articles-elt`. Setiap agent **wajib** membaca file ini dan `docs/SPEC.md` sebelum menulis atau memodifikasi kode.

---

## 1. Konteks Proyek & Batasan Hardware (Hard Constraints)

- **Tujuan**: Pipeline ELT `@hourly` 100% open-source & gratis dari PostgreSQL (`articles`, ≥ 1.000.000 baris sejak 2016) ke ClickHouse Data Warehouse, ditransformasi & diuji menggunakan dbt Core (`dbt-clickhouse`), diorkestrasi oleh Apache Airflow.
- **Target Mesin Lokal**:
  - Host: **MacBook Pro M1 Pro (Apple Silicon / `arm64`), 16 GB RAM**.
  - Docker Desktop Allocation: **6 GB RAM, 4 CPU Cores, 2 GB Swap**.
- **Anggaran Memori Container Steady-State (Wajib `< 6 GB`, Target Peak `~4.6 GB`)**:
  - `postgres` (`postgres:16-alpine`): `mem_limit: 1024m` (1 container untuk 2 DB: `kumparan_source` & `airflow_metadata`).
  - `clickhouse` (`clickhouse/clickhouse-server:24.8-alpine`): `mem_limit: 1408m` (`max_server_memory_usage` ~1.1 GB + matikan system log berat).
  - `airflow-webserver` (`apache/airflow:2.10.5-python3.11`): `mem_limit: 896m` (`WEB_SERVER_WORKERS=1`).
  - `airflow-scheduler` (`apache/airflow:2.10.5-python3.11`): `mem_limit: 1280m` (`LocalExecutor`, `PARALLELISM=2`, menjalankan Python EL & `dbt`).
  - `airflow-init`: `mem_limit: 1024m` (*one-shot init container*, berhenti setelah `db migrate` & user setup selesai sehingga tidak membebani RAM steady-state).

---

## 2. Prinsip Anti Over-Engineering

1. **Dilarang menambah komponen di luar stack final**:
   - **JANGAN** menambahkan Redis, Celery, RabbitMQ, Kafka, Debezium, Airflow Triggerer, Airflow Flower, MinIO, atau container khusus dbt terpisah.
2. **Gunakan 1 container PostgreSQL**:
   - Pisahkan secara logis menjadi 2 database (`kumparan_source` dan `airflow_metadata`) saat `initdb`.
3. **Anti-OOM pada Python & SQL**:
   - **DILARANG** menggunakan `cursor.fetchall()` atau memuat 1 juta baris ke memori Python (`list` / `pandas.DataFrame`).
   - Seeding 1.000.000+ baris wajib menggunakan streaming generator + PostgreSQL `COPY ... FROM STDIN`, dan index baru dibuat **setelah** bulk load selesai (+ `ANALYZE`).
   - Ekstraksi wajib menggunakan PostgreSQL **server-side named cursor** dengan `itersize = 25000` (`fetchmany(25000)`) dan batch insert langsung ke ClickHouse.
4. **Anti-Anti-Pattern di ClickHouse**:
   - **DILARANG** menjalankan `OPTIMIZE TABLE ... FINAL` di dalam DAG per jam atau `post-hook` dbt. Deduplikasi baca dilakukan via `FINAL` pada view `stg_articles`.
   - Gunakan `PARTITION BY toYear(created_at)` (bukan `toYYYY` yang tidak valid di ClickHouse, dan bukan `published_at` yang mutable maupun `toYYYYMM` yang membuat ratusan partisi per batch).

---

## 3. Konvensi Penamaan & Standar Kode

### 3.1 Penamaan Objek Data & Orkestrasi
- Airflow DAGs:
  - `articles_hourly_elt` (reguler `@hourly`, `catchup=False`, `max_active_runs=1`)
  - `articles_backfill` (historis sejak 2016, `schedule=None` / manual trigger, `max_active_runs=1`)
- PostgreSQL (`kumparan_source`):
  - Tabel: `public.articles`
  - Indexes: `idx_articles_updated_at`, `idx_articles_deleted_at` (partial index `WHERE deleted_at IS NOT NULL`)
- ClickHouse (`kumparan_dw`):
  - Landing / Raw Table: `raw_articles` (`ReplacingMergeTree(version_ts)`)
  - dbt Staging View: `stg_articles` (`VIEW` dengan `FROM ... FINAL`)
  - dbt Mart Audit Table: `fct_articles` (`MergeTree()`, seluruh status artikel termasuk soft-deleted)
  - dbt Mart Active View: `fct_active_articles` (`VIEW` di atas `fct_articles` dengan `WHERE deleted_at IS NULL`)

### 3.2 Standar Python, SQL & Konfigurasi
- **Python**: Python 3.11+, wajib lolos `ruff check` dan `ruff format --check`. Gunakan type hints, structured logging (`logging`), context managers (`with`) untuk koneksi DB, dan parameterisasi query (`%(param)s`) untuk mencegah SQL injection.
- **Kredensial & Rahasia**: **DILARANG** melakukan hardcode password di kode Python, DAG, atau `dbt_project/profiles.yml`. Seluruh kredensial wajib dibaca dari environment variables (`os.environ` / `env_var(...)`), dan hanya `.env.example` yang boleh di-commit ke Git (`.env` wajib masuk `.gitignore`).
- **Timezone**: Seluruh timestamp disimpan dan diproses dalam **UTC** (`TIMESTAMPTZ` di PostgreSQL, `DateTime64(6, 'UTC')` di ClickHouse).

---

## 4. Pembagian Peran Multi-Agent (SDD Workflow)

1. **Planner / Architect**: Memastikan kesesuaian implementasi terhadap `docs/SPEC.md`, batas memori 6 GB, strategi backfill, dan analisis hard delete.
2. **Coder / Builder**: Mengimplementasikan infrastruktur Docker, DDL SQL, modul Python (`seed_articles.py`, `extract_load.py`), Airflow DAGs, dbt project, dan GitHub Actions CI.
3. **Tester & QA**: Menjalankan simulasi perubahan data (`simulate_changes.sql`), verifikasi row count & anti-duplicate (`verify_pipeline.sql`), serta mengumpulkan bukti nyata di `evidence/`.
4. **Reviewer & Debugger**: Melakukan audit edge cases (timezone UTC, lookback window 5 menit, penggunaan `FINAL`, memory usage container, CI checks) dan mencatat *real AI failure* yang terjadi selama proses engineering.
5. **Documentation Writer**: Menyusun `README.md` komprehensif mencakup arsitektur, versi tools, spesifikasi MacBook Pro M1 Pro, transparansi AI + *real AI failure* dengan log asli, serta analisis Bonus 1 & Bonus 2.

---

## 5. Aturan Git Commit (Wajib Bertahap & Tanpa Squash)

Penilai assessment mengevaluasi histori pengerjaan melalui Git log. Oleh karena itu:
- **DILARANG** melakukan `git merge --squash`, `git rebase -i` untuk menggabungkan seluruh pekerjaan menjadi 1 commit raksasa, atau `git push --force` yang menghapus histori tahapan.
- Gunakan format **Conventional Commits** secara bertahap sesuai fase pengerjaan:
  1. `docs: add AGENTS.md and technical specification SPEC.md`
  2. `chore(infra): setup docker-compose, airflow image, clickhouse memory config, and env template`
  3. `feat(db): add postgresql multi-db init scripts and clickhouse raw_articles DDL`
  4. `feat(el): implement streaming article seeder and reusable cursor-based extract_load module`
  5. `feat(dbt): add clickhouse staging FINAL view, incremental marts, and data quality tests`
  6. `feat(airflow): add articles_hourly_elt and chunked articles_backfill DAGs`
  7. `ci: add github actions workflow for ruff linting, dag validation, and dbt parse`
  8. `test(qa): add change simulation, verification SQL scripts, and real execution evidence`
  9. `docs(readme): complete architecture docs, AI transparency log, and bonus analyses`
  *(Commit perbaikan bug / debugging nyata di tengah pengerjaan sangat dianjurkan tetap tercatat secara organik sebagai bukti proses engineering dan bahan bagian Real AI Failure).*
