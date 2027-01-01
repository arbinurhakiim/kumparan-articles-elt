# Session Plan & Execution Progress — `kumparan-articles-elt`

Dokumen ini merangkum **rencana arsitektur awal, hasil final review, progres implementasi bertahap, temuan bug/failure nyata, serta status verifikasi akhir** dari sesi pengembangan proyek `kumparan-articles-elt` (deadline: 1 Januari 2027 pukul 09.00 WIB).

---

## 1. Rencana & Final Architecture Review (Sebelum Coding)

Sebelum menulis kode implementasi, dilakukan *final technical review* terhadap stack & struktur proyek untuk target mesin **MacBook Pro M1 Pro (16 GB RAM)** dengan alokasi **Docker Desktop 6 GB RAM, 4 CPU Cores, 2 GB Swap**:

1. **Partisi ClickHouse (`toYear`, bukan `toYYYY`)**: Menggunakan `PARTITION BY toYear(created_at)` karena `toYYYY()` tidak valid di ClickHouse dan `published_at` bersifat mutable.
2. **Presisi Timestamp (`DateTime64(6, 'UTC')`)**: Menjaga presisi mikrodetik dari PostgreSQL `TIMESTAMPTZ` agar `version_ts = greatest(updated_at, coalesce(deleted_at, updated_at))` deterministik untuk mutasi beruntun di sub-detik yang sama.
3. **Isolasi PostgreSQL (1 Container, 2 DB) & Fast `COPY`**: Mount `init_source.sh` ke `/docker-entrypoint-initdb.d/01-init-source.sh` dan `init_source.sql` ke `/opt/sql/init_source.sql`. Seeding `1.000.000+` baris menggunakan streaming `COPY ... FROM STDIN` sebelum membangun ulang index + `ANALYZE`.
4. **Filter Incremental Index-Friendly**: Menghindari `WHERE GREATEST(...)` yang memicu *Sequential Scan*; memakai klausa `OR` eksplisit pada `updated_at` dan `deleted_at IS NOT NULL` agar PostgreSQL mengeksekusi `BitmapOr Index Scan`.
5. **Modul Reusable `scripts/extract_load.py` (+ `scripts/__init__.py`)**: Dipakai bersama oleh `articles_hourly_elt.py` dan `articles_backfill.py` tanpa membebani `DagFileProcessor` Airflow.
6. **Layering `dbt-clickhouse` (`sources.yml` + `FINAL` di `stg_articles`)**: Satu titik deduplikasi `FINAL` di `stg_articles` (`view`), diikuti tabel audit fisik `fct_articles` (`MergeTree()`, `delete+insert` by `id`) dan `fct_active_articles` (`view` dengan `WHERE deleted_at IS NULL`).
7. **Anggaran Memori Docker `< 6 GB` & CI**: Steady-state limit `4.50 GiB` (`postgres: 1024m`, `clickhouse: 1408m`, `airflow-webserver: 896m`, `airflow-scheduler: 1280m`), ditambah `airflow-init` (*one-shot*), pinning library di `requirements.txt`, dan GitHub Actions CI.

---

## 2. Progres Implementasi Bertahap (Git Commit Log)

Seluruh pengerjaan dilakukan secara bertahap sesuai prinsip Spec-Driven Development (`AGENTS.md`) tanpa *squash*:

| Tahap | Commit | Ringkasan Pekerjaan & Status |
| :--- | :--- | :--- |
| **Tahap 0: SDD Foundation** | `6465295` | `docs: add AGENTS.md and technical specification SPEC.md` — Kontrak skema, batas memori 6 GB, trade-off lookback 5m, desain backfill, & 3 opsi hard delete. (**Selesai**) |
| **Tahap 1A: Infrastruktur Docker** | `738f2d3` | `chore(infra): setup docker-compose, airflow image, clickhouse memory config, and env template` — Setup `docker-compose.yml`, `Dockerfile` (dengan isolasi `/home/airflow/dbt_venv`), `memory_limits.xml`, `.env.example`, `.gitignore`, dan `requirements.txt`. (**Selesai & Healthy**) |
| **Tahap 1B: Database DDL** | `1b8ec7e` | `feat(db): add postgresql multi-db init scripts and clickhouse raw_articles DDL` — Inisialisasi 2 DB (`kumparan_source`, `airflow_metadata`), tabel `public.articles` + indexes, dan `kumparan_dw.raw_articles`. (**Selesai & Terverifikasi**) |
| **Tahap 2A: Seeder & EL Module** | `01a09c1` | `feat(el): implement streaming article seeder and reusable cursor-based extract_load module` — Seeding `1.000.000` baris (`2016–2026`) dalam `20.96s` (`~56k rows/s`) + verifikasi `EXPLAIN BitmapOr` & streaming cursor `itersize=25000`. (**Selesai & Terverifikasi**) |
| **Tahap 2B: dbt Models & Tests** | `54047c6` | `feat(dbt): add clickhouse staging FINAL view, incremental marts, and data quality tests` — `stg_articles`, `fct_articles`, `fct_active_articles`, `sources.yml`, dan `24` data quality tests (`unique`, `not_null`). (**Selesai & 24/24 PASS**) |
| **Tahap 2C: Airflow DAGs** | `fa4c434` | `feat(airflow): add articles_hourly_elt and chunked articles_backfill DAGs` — `@hourly` DAG dengan lookback 5m, retry 2x, structured failure callback JSON, serta DAG backfill chunked bulanan/tahunan sejak 2016. (**Selesai & DagBag Clean**) |
| **Tahap 2D: GitHub Actions CI** | `1827737` | `ci: add github actions workflow for ruff linting, dag validation, and dbt parse` — Otomatisasi `ruff check/format`, `py_compile`, `docker compose config`, `dbt parse`, dan `DagBag` check. (**Selesai & CI Hijau**) |
| **Bugfix Skala 1M Baris** | `1337e2b` | `fix(dbt): enable per-partition FINAL and cap insert threads for 1M-row ClickHouse memory limit` — Memperbaiki error ClickHouse `Code: 241 (MEMORY_LIMIT_EXCEEDED)` saat `dbt run --full-refresh` 1 juta baris. (**Selesai & Teruji**) |
| **Tahap 3A: QA & Real Evidence** | `3c2561f` | `test(qa): add change simulation, verification SQL scripts, and real execution evidence` — Menjalankan backfill 132 bulan, 2 consecutive hourly runs (`19:00–20:00Z` & `20:00–21:00Z`), simulasi `UPDATE`/`Soft Delete`/`INSERT`, dan idempotent rerun (`attempt=2`). (**Selesai & 0 Duplikat**) |
| **Tahap 3B: Dokumentasi Final** | `83ede32` | `docs(readme): complete architecture docs, AI transparency log, and bonus analyses` — Penyusunan `README.md` komprehensif beserta log asli *Real AI Failure* dan analisis Bonus 1 & Bonus 2. (**Selesai & CI Hijau**) |
| **Tahap 3C: Handover Summary** | `292e5c8` | `docs: add session plan and execution progress summary` — Dokumen handover rencana & progres (`docs/PLAN_AND_PROGRESS.md`). (**Selesai**) |
| **Bugfix Thread Pool ClickHouse** | `e2d31ea` | `fix(clickhouse): cap background thread pools to prevent backfill Code 241 OOM and suppress dbt .user.yml` — Menemukan & memperbaiki overhead idle `background_schedule_pool_size=512` (`690` thread → `135` thread; `jemalloc.allocated` `548 MiB → 242 MiB`) + menekan file `.user.yml` dbt. (**Selesai & CI Hijau**) |
| **Tahap 4: Natural `@hourly` Runs & UI Screenshots** | *(latest)* | Verifikasi 3 natural scheduled runs (`05:00`, `06:00`, `07:00 WIB` / `22:00`, `23:00`, `00:00 UTC`) dengan simulasi OLTP otomatis `05:05 WIB`, capture 5 screenshot Airflow Web UI (`evidence/airflow_01..05*.png`), dan pembaruan final dokumentasi + AI session links. (**Selesai**) |

---

## 3. Catatan Masalah Nyata yang Ditemukan & Diselesaikan

1. **Konflik Dependency `protobuf` (`Dockerfile`)**:
   - `apache/airflow:2.10.5-python3.11` memakai `opentelemetry-proto 1.27.0` (`protobuf<5.0`), sedangkan `dbt-core==1.8.9` membutuhkan `protobuf>=5.0`.
   - **Solusi**: Mengisolasi `dbt-core` + `dbt-clickhouse` di `/home/airflow/dbt_venv` dalam container yang sama (tanpa menambah container baru), sehingga `pip check` bersih 100%.
2. **ClickHouse `Code: 241 (MEMORY_LIMIT_EXCEEDED)` pada 1.000.000 Baris (`profiles.yml`)**:
   - Uji awal pada 9.426 baris berhasil (`0.50s`), tetapi full backfill 1.000.000 baris gagal di `1.29 GiB > 1.07 GiB` karena ClickHouse menggabungkan seluruh 11 partisi tahunan sekaligus saat evaluasi `FINAL`.
   - **Solusi**: Menambahkan `do_not_merge_across_partitions_select_final: 1`, `max_threads: 2`, `max_insert_threads: 1`, dan `max_block_size: 16384` di `dbt_project/profiles.yml`. Full build 1 juta baris selesai dalam **`1.86s`** dan `24/24` tests selesai dalam **`0.90s`**.
3. **Permission Log Volume `airflow-init` (`docker-compose.yml`)**:
   - Mount `./logs:/opt/airflow/logs` menyebabkan `PermissionError` saat `airflow-init` berjalan sebagai UID `50000`.
   - **Solusi**: Mengatur `airflow-init` untuk menyiapkan ownership `/opt/airflow/logs` lalu menjalankan migrasi DB & bootstrap user admin via `/entrypoint`.
4. **ClickHouse 24.8 Idle Thread Overhead (`background_schedule_pool_size = 512`) & Untracked `dbt_project/.user.yml` (`commit e2d31ea`)**:
   - Saat stress-test ulang di MacBook Pro M1 Pro, `dbt_run` Attempt #1 kembali gagal `Code: 241` (`1.10 GiB > 1.07 GiB`). Audit `system.metrics` menemukan `BackgroundSchedulePoolSize = 512` (`690` global threads) yang memakan `548 MiB` `jemalloc.allocated` saat idle.
   - **Solusi**: Membatasi seluruh thread pool background di `config/clickhouse/memory_limits.xml` (`background_schedule_pool_size=16`, `background_pool_size=4`, plus `<merge_tree>` thresholds `= 2`) dan `max_threads: 1` di `dbt_project/profiles.yml` tanpa menaikkan `mem_limit: 1408m`, serta menambahkan `DBT_SEND_ANONYMOUS_USAGE_STATS: "false"` & `dbt_project/.user.yml` ke `.gitignore`. Full 1M backfill kini lulus Attempt #1 dalam `25–29s`.

---

## 4. Ringkasan Hasil Verifikasi Akhir

- **Rekonsiliasi Data**:
  - Backfill 132 chunk bulanan (`2016–2026`): PG `1,000,000` (`970,138` aktif) == ClickHouse `fct_articles` `1,000,000` & `fct_active_articles` `970,138`.
  - Consecutive Hourly Runs (termasuk **3 natural scheduled runs** `05:00`, `06:00`, `07:00 WIB` / `22:00`, `23:00`, `00:00 UTC` + simulasi otomatis `05:05 WIB`): PG `1,000,003` (`970,140` aktif, `29,863` soft-deleted) == ClickHouse `fct_articles` `1,000,003` & `fct_active_articles` `970,140`.
  - Idempotent Rerun (`attempt=2` pada window `20:00–21:00Z`): **`0` duplikat** di seluruh model (`stg_articles`, `fct_articles`, `fct_active_articles`) & **24/24 `dbt test` PASS**.
- **Bukti Visual & Log (`evidence/`)**: 6 berkas log eksekusi verbatim (`01..06*.log`) + 5 screenshot Airflow Web UI (`airflow_01..05*.png`).
- **Pemakaian Memori Aktual Container**: Total steady-state 2+ jam **`~2.03 GiB`** (`postgres: 343.5 MiB`, `clickhouse: 731.3 MiB`, `airflow-webserver: 588.1 MiB`, `airflow-scheduler: 417.4 MiB`) di bawah batas **6 GB**.
- **GitHub Actions CI**: Lulus (`success`) untuk semua checks (`ruff`, `py_compile`, `docker compose config`, `dbt parse`, dan Airflow 2.10.5 `DagBag`).
