# Kumparan Articles ELT Pipeline (`kumparan-articles-elt`)

[![ELT Pipeline CI](https://github.com/arbinurhakiim/kumparan-articles-elt/actions/workflows/ci.yml/badge.svg)](https://github.com/arbinurhakiim/kumparan-articles-elt/actions/workflows/ci.yml)

Pipeline **ELT `@hourly` 100% open-source dan gratis** untuk mereplikasi, mentransformasi, serta menguji kualitas data tabel `articles` (**≥ 1.000.000 baris**, rentang publikasi `2016` s.d. hari ini) dari **PostgreSQL (OLTP)** ke **ClickHouse (OLAP Data Warehouse)** menggunakan **Apache Airflow** dan **dbt Core (`dbt-clickhouse`)**.

Seluruh arsitektur dirancang dengan prinsip **anti over-engineering** agar berjalan stabil dan ringan di mesin lokal **MacBook Pro M1 Pro (16 GB RAM)** dengan alokasi Docker Desktop **6 GB RAM, 4 CPU Cores, dan 2 GB Swap** (pemakaian RAM aktual steady-state terukur hanya **~1.81–2.03 GiB** selama 2+ jam operasi).

---

## Daftar Isi

1. [Arsitektur & Stack Teknologi](#1-arsitektur--stack-teknologi)
2. [Spesifikasi Mesin Target, Versi Tools, & Anggaran Memori](#2-spesifikasi-mesin-target-versi-tools--anggaran-memori)
3. [Struktur Proyek](#3-struktur-proyek)
4. [Keputusan Desain & Penanganan Edge Cases](#4-keputusan-desain--penanganan-edge-cases)
5. [Panduan Menjalankan Proyek (Quickstart)](#5-panduan-menjalankan-proyek-quickstart)
6. [Ringkasan Bukti Eksekusi Nyata (`evidence/`)](#6-ringkasan-bukti-eksekusi-nyata-evidence)
7. [Bonus 1 — Strategi Backfill Data Historis Sejak 2016](#7-bonus-1--strategi-backfill-data-historis-sejak-2016)
8. [Bonus 2 — Analisis Sinkronisasi Hard Delete](#8-bonus-2--analisis-sinkronisasi-hard-delete)
9. [Transparansi Penggunaan AI, *Real AI Failure*, & AI Session Links](#9-transparansi-penggunaan-ai-real-ai-failure--ai-session-links)

---

## 1. Arsitektur & Stack Teknologi

```mermaid
flowchart LR
    subgraph PG["PostgreSQL 16-alpine (mem_limit: 1024m)"]
        SRC[("DB: kumparan_source\npublic.articles (≥1,000,000 rows)\nidx_articles_updated_at +\npartial idx_articles_deleted_at")]
        META[("DB: airflow_metadata")]
    end

    subgraph AF["Apache Airflow 2.10.5 (LocalExecutor)"]
        WEB["airflow-webserver (896m)\nWORKERS=1"]
        SCHED["airflow-scheduler (1280m)\nPython Named Cursor EL +\ndbt-clickhouse (HTTP :8123)"]
    end

    subgraph CH["ClickHouse 24.8-alpine (mem_limit: 1408m)"]
        RAW[("raw_articles\nReplacingMergeTree(version_ts)\nPARTITION BY toYear(created_at)")]
        STG["stg_articles (VIEW)\nFROM raw_articles FINAL"]
        FCT[("fct_articles (MergeTree)\nAudit All Statuses (delete+insert)")]
        ACT["fct_active_articles (VIEW)\nWHERE deleted_at IS NULL"]
    end

    SRC -->|"Server-Side Cursor (itersize=25000)\n[start - 5m, end) BitmapOr Scan"| SCHED
    META <--> SCHED
    META <--> WEB
    SCHED -->|"Batch Insert HTTP :8123"| RAW
    RAW --> STG --> FCT --> ACT
```

### Mengapa Stack Ini Tanpa Over-Engineering?
- **1 Container PostgreSQL untuk 2 Logical Database** (`kumparan_source` & `airflow_metadata`): Menghemat overhead ~300 MB RAM dibanding menjalankan 2 instance PostgreSQL terpisah.
- **Airflow `LocalExecutor` Tanpa Komponen Ekstra**: Tidak menggunakan Redis, Celery, Flower, maupun Triggerer karena pipeline berjalan `@hourly` dengan 3 task sekuensial atomik (`extract_load >> dbt_run >> dbt_test`).
- **In-Container `dbt_venv` di Airflow Scheduler**: Menjalankan `dbt-clickhouse` langsung dari `airflow-scheduler` melalui virtual environment terisolasi dalam image yang sama—tanpa menambah container khusus dbt dan bebas konflik dependency Python.

---

## 2. Spesifikasi Mesin Target, Versi Tools, & Anggaran Memori

### 2.1 Spesifikasi Mesin Pengembangan
- **Perangkat**: Apple MacBook Pro, Chip **Apple M1 Pro (`arm64`)**, **16 GB Unified Memory** (`17,179,869,184` bytes).
- **Sistem Operasi**: **macOS `26.6.2`** (`Build 25G83`).
- **Docker Runtime**: **Docker Desktop `4.103.0`** (**Docker Engine `29.10.2`**, **Docker Compose `v5.8.1`**).
- **Alokasi Resource Docker Desktop**: **6 GB RAM** (`5.78 GiB` Linux VM), **4 CPU Cores**, **2 GB Swap**.

### 2.2 Versi Seluruh Tools & Library (Terverifikasi & Dipin)

| Komponen | Image / Paket | Versi Terverifikasi | Peran |
| :--- | :--- | :--- | :--- |
| **Container Runtime** | Docker Desktop / Engine / Compose | `4.103.0` / `29.10.2` / `v5.8.1` | Orkestrasi stack lokal (`linux/arm64`) |
| **Source DB & Airflow Meta** | `postgres:16-alpine` | PostgreSQL `16.16` | OLTP source `kumparan_source` & `airflow_metadata` |
| **Data Warehouse (OLAP)** | `clickhouse/clickhouse-server:24.8-alpine` | ClickHouse `24.8.14.39` | Columnar analytical warehouse (`kumparan_dw`) |
| **Orchestrator** | `apache/airflow:2.10.5-python3.11` | Apache Airflow `2.10.5` | Penjadwalan `@hourly`, retry, alerting, & backfill |
| **Python Runtime** | Python 3.11 (Debian Bookworm) | Python `3.11.11` | Eksekusi streaming seeder & cursor Extract-Load |
| **Transformation & Testing** | `dbt-core` + `dbt-clickhouse` | `1.8.9` / `1.8.6` | Deduplikasi `FINAL`, incremental marts, & 24 data tests |
| **PostgreSQL Driver** | `psycopg2-binary` | `2.9.10` | `COPY ... FROM STDIN` & server-side named cursor |
| **ClickHouse Driver** | `clickhouse-connect` | `0.8.15` | HTTP `:8123` streaming batch insert |
| **Linter & Formatter** | `ruff` | `0.9.10` | Validasi kualitas & format kode di lokal & GitHub Actions |

### 2.3 Alokasi `mem_limit` vs Pemakaian RAM Aktual (Steady-State 2+ Jam pada > 1.000.000 Baris)

| Container | `mem_limit` | Pemakaian Aktual (`docker stats`, 2h uptime) | Tuning Kunci |
| :--- | :---: | :---: | :--- |
| `kumparan-postgres` | `1024 MiB` | `~343.5 MiB` | `shared_buffers=256MB`, `work_mem=16MB`, `maintenance_work_mem=128MB` |
| `kumparan-clickhouse` | `1408 MiB` | `~731.3 MiB` *(idle awal `~304 MiB`)* | `max_server_memory_usage=1.07 GiB`, `background_schedule_pool_size=16`, `background_pool_size=4`, `mark_cache_size=128MB`, disable log berat |
| `kumparan-airflow-webserver` | `896 MiB` | `~588.1 MiB` | `AIRFLOW__WEBSERVER__WORKERS=1`, `LOAD_EXAMPLES=false` |
| `kumparan-airflow-scheduler` | `1280 MiB` | `~417.4 MiB` | `LocalExecutor`, `PARALLELISM=2`, `PARSING_PROCESSES=1`, `DBT_SEND_ANONYMOUS_USAGE_STATS=false` |
| `kumparan-airflow-init` | `1024 MiB` | `0 MiB` (*exited 0*) | One-shot migration & user bootstrap sebelum service utama nyala |
| **Total Steady-State** | **`4608 MiB` (`4.50 GiB`)** | **`~2080.3 MiB` (`~2.03 GiB`)** | **Sangat aman di bawah batas 6 GB Docker Desktop** |

---

## 3. Struktur Proyek

```text
kumparan-articles-elt/
├── AGENTS.md                       # Aturan engineering AI agent, limit RAM 6 GB, & histori commit bertahap
├── docs/
│   └── SPEC.md                     # Spesifikasi teknis lengkap (kontrak skema, windowing, backfill, CDC)
├── config/
│   └── clickhouse/
│       └── memory_limits.xml       # Cap RAM ClickHouse (~1.07 GiB), cache kecil, & matikan system log berat
├── dags/
│   ├── articles_hourly_elt.py      # DAG reguler @hourly (lookback 5 menit, retry 2x, callback failure JSON)
│   └── articles_backfill.py        # DAG backfill historis chunked sejak 2016 (manual trigger, dbt 1x di akhir)
├── scripts/
│   ├── __init__.py
│   ├── init_source.sh              # Inisialisasi 2 DB (kumparan_source & airflow_metadata) saat initdb
│   ├── init_source.sql             # DDL public.articles + idx_articles_updated_at & partial deleted_at
│   ├── init_clickhouse.sql         # DDL raw_articles (ReplacingMergeTree(version_ts), PARTITION BY toYear)
│   ├── seed_articles.py            # Streaming COPY ≥1.000.000 baris (2016–kini) + build index & ANALYZE
│   ├── extract_load.py             # Modul reusable: named cursor (itersize=25000) -> ClickHouse batch insert
│   ├── simulate_changes.sql        # Skrip simulasi UPDATE, Soft Delete (tanpa ubah updated_at), & INSERT
│   └── verify_pipeline.sql         # Suite verifikasi COUNT(*), cek 0 duplikat, & inspeksi partisi tahunan
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml                # HTTP port 8123 via env_var(...) + per-partition FINAL memory settings
│   └── models/
│       ├── staging/
│       │   ├── sources.yml         # Definisi source kumparan_raw.raw_articles & tests stg_articles
│       │   └── stg_articles.sql    # View deduplikasi tunggal: FROM raw_articles FINAL
│       └── marts/
│           ├── fct_articles.sql        # Incremental MergeTree (delete+insert by id) — seluruh status artikel
│           ├── fct_active_articles.sql # View artikel aktif (WHERE deleted_at IS NULL)
│           └── schema.yml              # 24 data quality tests (unique & not_null)
├── evidence/                       # Bukti log eksekusi nyata (backfill 1M, 2 hourly runs, diff, rerun, RAM)
├── .github/
│   └── workflows/
│       └── ci.yml                  # GitHub Actions CI: Ruff lint/format, Docker config, dbt parse, & DagBag
├── docker-compose.yml
├── Dockerfile
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

---

## 4. Keputusan Desain & Penanganan Edge Cases

### 4.1 Composite Versioning (`version_ts`) untuk Soft Delete
Banyak aplikasi OLTP mengeksekusi soft delete melalui `UPDATE articles SET deleted_at = NOW() WHERE id = ...` **tanpa** memperbarui kolom `updated_at`. Pada `kumparan_dw.raw_articles`, kita menggunakan presisi mikrodetik `DateTime64(6, 'UTC')` dan kolom versi komposit:
```sql
version_ts DateTime64(6, 'UTC') DEFAULT greatest(updated_at, coalesce(deleted_at, updated_at))
```
Dengan `ENGINE = ReplacingMergeTree(version_ts) ORDER BY (id)`, baris yang di-soft-delete dijamin selalu memiliki `version_ts` lebih tinggi daripada versi aktif lamanya dan menang secara deterministik saat deduplikasi.

### 4.2 Partisi Immutable `PARTITION BY toYear(created_at)`
- **Mengapa bukan `published_at`?**: `published_at` bersifat mutable (jadwal tayang artikel dapat digeser lintas tahun). Karena ClickHouse `ReplacingMergeTree` hanya mendeduplikasi di dalam partisi yang sama, partisi pada kolom mutable akan menciptakan duplikat permanen lintas partisi.
- **Mengapa `toYear(created_at)` (bukan `toYYYYMM`)?**: `created_at` bersifat immutable. Partisi tahunan menghasilkan tepat `11` partisi (`2016–2026`), sangat ringan bagi background merge ClickHouse dan aman dari error `Too many partitions for single INSERT block (more than 100)`.

### 4.3 Optimasi Index PostgreSQL & Anti-OOM Python
- **Bulk Seeding (`seed_articles.py`)**: Menghapus secondary index sebelum load pada tabel kosong, men-stream `1.000.000` baris via `COPY ... FROM STDIN` per buffer CSV `50.000` baris (`~20.9 detik`, `< 35 MB` RAM Python), baru membangun `idx_articles_updated_at` + partial index `idx_articles_deleted_at WHERE deleted_at IS NOT NULL` serta menjalankan `ANALYZE`.
- **BitmapOr Index Scan (`extract_load.py`)**: Menghindari fungsi `WHERE GREATEST(...) >= ...` di PostgreSQL karena akan mematikan index (memicu *Sequential Scan* 1 juta baris). Sebagai gantinya digunakan klausa `OR` eksplisit pada `updated_at` dan `deleted_at IS NOT NULL`, yang dieksekusi PostgreSQL melalui `BitmapOr` di atas kedua B-Tree index dalam hitungan milidetik, lalu di-stream menggunakan **server-side named cursor** (`itersize = 25000`, `REPEATABLE READ READ ONLY`).

### 4.4 Lookback Buffer 5 Menit & Trade-off Incremental Window
Setiap run terjadwal `articles_hourly_elt` membaca window `[data_interval_start - 5 minutes, data_interval_end)`.
- **Manfaat**: Menangkap transaksi PostgreSQL yang memulai `NOW()` sesaat sebelum batas jam ditutup namun baru selesai `COMMIT` beberapa detik/menit setelah pergantian jam. Overlap 5 menit ini 100% aman dari duplikat berkat `ReplacingMergeTree(version_ts)` + `FINAL`.
- **Catatan Trade-off Arsitektural**: Pendekatan timestamp window dengan lookback 5 menit **masih memiliki risiko melewatkan transaksi *long-running* ekstrem** yang menahan transaksi terbuka lalu baru melakukan `COMMIT` **lebih dari 5 menit** setelah window ditutup. Untuk menutup celah tersebut secara penuh di sistem skala enterprise, opsinya adalah menambahkan *Daily Rolling Reconciliation Job* (mis. lookback 24 jam setiap malam) atau beralih ke *Log-Based CDC (PostgreSQL WAL)*. Sesuai prinsip anti over-engineering pada batch pipeline ini, lookback 5 menit dipilih sebagai titik keseimbangan terbaik dan risiko residual tersebut didokumentasikan secara transparan di sini.

### 4.5 Layering `dbt-clickhouse` & Penggunaan `FINAL`
- **`stg_articles` (`view`)**: Satu-satunya pintu masuk yang membungkus `FROM {{ source('kumparan_raw', 'raw_articles') }} FINAL` dengan `do_not_merge_across_partitions_select_final = 1`. Tidak ada `OPTIMIZE TABLE ... FINAL` yang dijalankan pada DAG per jam maupun `post-hook` dbt agar tidak memicu I/O rewrite berat.
- **`fct_articles` (`incremental`, `MergeTree()`, `delete+insert` by `id`)**: Menyimpan seluruh populasi artikel (aktif + soft-deleted) untuk keperluan audit. Karena tabel mart fisiknya ber-engine `MergeTree()` murni hasil deduplikasi `stg_articles`, query analitik dan `dbt test` (`unique`, yang tidak memakai keyword `FINAL`) selalu akurat 100% tanpa overhead `FINAL` berulang di hilir.
- **`fct_active_articles` (`view`)**: Memfilter `WHERE deleted_at IS NULL` di atas `fct_articles` untuk konsumsi analitik artikel aktif.

---

## 5. Panduan Menjalankan Proyek (Quickstart)

### 5.1 Menyalakan Seluruh Infrastruktur
```bash
cp .env.example .env
docker compose up -d --build
docker compose ps
```
- **Airflow Web UI**: `http://localhost:8080` (kredensial sesuai `.env`, default dev: `admin` / `kumparan_airflow_dev_pwd`)
- **ClickHouse HTTP**: `http://localhost:8123`
- **PostgreSQL**: `localhost:5432` (`kumparan_source` & `airflow_metadata`)

### 5.2 Seeding ≥ 1.000.000 Artikel Sintetis (2016 – Hari Ini)
Dapat dijalankan langsung melalui container scheduler (tanpa perlu setup Python di host):
```bash
docker exec kumparan-airflow-scheduler python /opt/airflow/scripts/seed_articles.py --count 1000000
```
*(Atau melalui `.venv` lokal di host MacBook: `python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt && python scripts/seed_articles.py --count 1000000`).*

### 5.3 Menjalankan Historical Backfill & Pipeline `@hourly`
1. **Jalankan Backfill Historis (`2016` – sekarang)**:
   ```bash
   docker exec kumparan-airflow-scheduler airflow dags unpause articles_backfill
   docker exec kumparan-airflow-scheduler airflow dags trigger articles_backfill \
     --conf '{"chunk_granularity": "month", "sleep_seconds": 0.05}'
   ```
2. **Aktifkan Pipeline Reguler `@hourly`**:
   ```bash
   docker exec kumparan-airflow-scheduler airflow dags unpause articles_hourly_elt
   ```
3. **Simulasikan Perubahan OLTP (`INSERT`, `UPDATE`, `Soft Delete`) & Verifikasi**:
   ```bash
   docker exec -i kumparan-postgres psql -v ON_ERROR_STOP=1 -U postgres -d kumparan_source < scripts/simulate_changes.sql
   docker exec -i kumparan-clickhouse clickhouse-client --user elt_user --password kumparan_ch_dev_pwd --multiquery < scripts/verify_pipeline.sql
   ```

---

## 6. Ringkasan Bukti Eksekusi Nyata (`evidence/`)

Seluruh bukti eksekusi nyata pada **1.000.000+ baris** tersimpan lengkap di folder [`evidence/`](./evidence/EVIDENCE_SUMMARY.md):

| Tahap Uji | Bukti Log Asli | PG `COUNT(*)` (Total / Aktif) | CH `fct_articles` / `fct_active_articles` | Duplikat ID | `dbt test` |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **1. Backfill 132 Bulan (`2016–2026`)** | [`01_backfill_1m_baseline.log`](./evidence/01_backfill_1m_baseline.log) | `1,000,000` / `970,138` | `1,000,000` / `970,138` | `0` | `24/24 PASS` |
| **2. Hourly Run #1 (`19:00–20:00Z`)** | [`02_hourly_run_1_and_count_parity.log`](./evidence/02_hourly_run_1_and_count_parity.log) | `1,000,000` / `970,138` | `1,000,000` / `970,138` | `0` | `24/24 PASS` |
| **3. Simulasi Mutasi + Hourly Run #2 (`20:00–21:00Z`)** | [`03_simulate_changes_and_hourly_run_2.log`](./evidence/03_simulate_changes_and_hourly_run_2.log) | `1,000,003` / `970,140` | `1,000,003` / `970,140` | `0` | `24/24 PASS` |
| **4. Rerun Window `20:00–21:00Z` (`attempt=2`)** | [`04_idempotent_rerun_zero_duplicates.log`](./evidence/04_idempotent_rerun_zero_duplicates.log) | `1,000,003` / `970,140` | `1,000,003` / `970,140` | `0` | `24/24 PASS` |
| **5. Audit Health & Memori Container** | [`05_container_memory_and_health.log`](./evidence/05_container_memory_and_health.log) | — | Total RAM Steady-State: **`~1.81 GiB / 6 GB`** | — | — |
| **6. 3 Natural `@hourly` Runs (`05:00`, `06:00`, `07:00 WIB`) + Simulasi Otomatis (`05:05 WIB`)** | [`06_natural_3_hourly_runs_and_parity.log`](./evidence/06_natural_3_hourly_runs_and_parity.log) | `1,000,003` / `970,140` | `1,000,003` / `970,140` | `0` | `24/24 PASS` |

Highlights pembuktian pada [`03_simulate_changes_and_hourly_run_2.log`](./evidence/03_simulate_changes_and_hourly_run_2.log), [`04_idempotent_rerun_zero_duplicates.log`](./evidence/04_idempotent_rerun_zero_duplicates.log), dan [`06_natural_3_hourly_runs_and_parity.log`](./evidence/06_natural_3_hourly_runs_and_parity.log):
- **Artikel `id = 1` (`UPDATE`)**: `raw_articles` menyimpan versi lama (2017) sekaligus versi `[UPDATED] ...` (2026); `fct_articles` dan `fct_active_articles` menampilkan tepat 1 baris versi terbaru.
- **Artikel `id = 2` (`Soft Delete` tanpa mengubah `updated_at`)**: `updated_at` tetap `2017-02-16`, `deleted_at` terisi saat simulasi (`2026-12-31 22:05:00.932042`), `version_ts` otomatis naik mengikuti `deleted_at`; di `fct_articles` tercatat `is_deleted = 1`, dan di `fct_active_articles` otomatis **hilang (`0` baris)**.
- **Idempotency Rerun**: Saat window `20:00–21:00Z` di-clear dan dijalankan ulang (`attempt=2`), jumlah baris fisik unmerged di `raw_articles` bertambah menjadi `1,000,033`, namun `raw_articles FINAL`, `stg_articles`, `fct_articles` (`1,000,003`), dan `fct_active_articles` (`970,140`) menghasilkan **0 duplikat**.

### 6.1 Screenshot Bukti Airflow Web UI (`http://localhost:8080`)

#### DAGs Overview (`articles_hourly_elt` & `articles_backfill` — 0 Failed, 0 Import Errors)
![Airflow DAGs Overview](./evidence/airflow_01_dags_overview.png)

#### 3 Consecutive Natural `@hourly` Runs (`05:00`, `06:00`, & `07:00 WIB` / `22:00`, `23:00`, `00:00 UTC`)
Tabel DAG Runs memperlihatkan `Run Type: scheduled` dan `External Trigger: False` pada seluruh run beruntun (termasuk run `06:00 WIB` / `23:00 UTC` yang menangkap 5 mutasi OLTP otomatis dari `05:05 WIB` dan run `07:00 WIB` / `00:00 UTC` lintas pergantian hari UTC `2027-01-01`):
![Airflow Hourly ELT DAG Runs Table](./evidence/airflow_04_hourly_elt_runs_table.png)

#### `articles_hourly_elt` — Grid View & Graph View
![Airflow Hourly ELT Grid View](./evidence/airflow_02_hourly_elt_grid.png)

![Airflow Hourly ELT Graph View](./evidence/airflow_03_hourly_elt_graph.png)

#### `articles_backfill` — Grid View (1.000.000 Baris Historical Backfill, Attempt #1 Success dalam 29s)
![Airflow Historical Backfill Grid View](./evidence/airflow_05_backfill_grid.png)

---

## 7. Bonus 1 — Strategi Backfill Data Historis Sejak 2016

Untuk memigrasikan jutaan artikel historis sejak `2016-01-01` tanpa mengganggu SLA pipeline `@hourly` maupun melampaui batas RAM Docker 6 GB, diterapkan strategi **Two-Track Pipeline**:

1. **Pemisahan Jalur Orkestrasi (`articles_backfill` vs `articles_hourly_elt`)**:
   - `articles_hourly_elt` memiliki `catchup=False` agar Airflow tidak men-spawn ~96.000 DagRun per jam sejak tahun 2016.
   - `articles_backfill` berjalan manual (`schedule=None`, `max_active_runs=1`) memakai fungsi ekstraksi bersama `extract_and_load_window(..., mode="backfill")`.
2. **Sequential Time-Chunking & Throttling di Dalam Satu Task**:
   - Rentang `2016-01-01` s.d. sekarang dipotong secara sekuensial per **bulan** (132 chunk) atau **tahun** (11 chunk) di dalam task `backfill_extract_load` dengan server-side cursor `itersize = 25000` dan jeda throttling `sleep_seconds` antar-chunk.
   - Menghindari pembuatan ratusan task Airflow terpisah yang akan memicu ratusan fork proses Python pada `LocalExecutor` serta memberi ruang bagi ClickHouse untuk menjalankan background merge secara bertahap di bawah limit `1408m`.
3. **Checkpoint Resume & Single Final dbt Build**:
   - Mendukung parameter `start_date` dan `end_date` pada `dag_run.conf` sehingga jika proses terputus di tengah jalan (misal di `2021-06`), eksekusi dapat dilanjutkan dari `2021-06-01` tanpa mengulang dari 2016 (dan kalaupun terjadi irisan ulang, `ReplacingMergeTree(version_ts)` menjamin bebas duplikat).
   - `dbt run --full-refresh` dan `dbt test` hanya dieksekusi **1 kali di akhir seluruh batch** (selesai dalam `~1.86 detik` untuk 1 juta baris), bukan dijalankan berulang 132 kali per bulan.

---

## 8. Bonus 2 — Analisis Sinkronisasi Hard Delete

Ekstraksi incremental berbasis kolom timestamp (`updated_at` / `deleted_at`) memiliki keterbatasan bawaan: perintah `DELETE FROM public.articles WHERE id = ...` (hard delete) menghapus baris fisik dari PostgreSQL sehingga tidak meninggalkan baris apa pun untuk difilter pada jadwal batch berikutnya. Berikut analisis 3 opsi arsitektural beserta trade-off-nya:

| Kriteria | Opsi 1: Log-Based CDC via PostgreSQL WAL (Debezium / PeerDB) | Opsi 2: Audit Trigger / Tombstone Table di PostgreSQL | Opsi 3: Periodic Primary-Key Reconciliation (`LEFT ANTI JOIN` ID) |
| :--- | :--- | :--- | :--- |
| **Cara Kerja** | Membaca logical replication stream (`pgoutput`) dari WAL PostgreSQL, menangkap event `DELETE` beserta `OLD.id`, lalu menyisipkan baris tombstone ke ClickHouse. | Trigger `AFTER DELETE ON public.articles` menyimpan `(article_id, deleted_at)` ke tabel `articles_deleted_log`; DAG `@hourly` membaca log tersebut & mem-flag terhapus di ClickHouse. | Job rekonsiliasi harian (*off-peak*) men-stream hanya kolom `id` (`UInt64`, 1 juta ID ≈ ~8 MB) dari PG ke tabel temp ClickHouse, lalu mencari `id` di DWH yang tidak lagi ada di PG (`LEFT ANTI JOIN`). |
| **Latensi Sinkronisasi** | Near-real-time (detik) | Mengikuti jadwal `@hourly` | Eventual consistency (harian / mingguan) |
| **Dampak ke Source DB** | Sangat rendah pada CPU query, namun memerlukan `wal_level = logical` & monitoring ketat agar replication slot yang macet tidak memenuhi disk WAL PG. | Membutuhkan izin ubah DDL (`CREATE TRIGGER`) di DB produksi dan menambah sedikit write amplification pada operasi `DELETE`. | **Nol perubahan konfigurasi/DDL** di DB sumber (cukup akses `SELECT id` read-only menggunakan index PK). |
| **Kompleksitas & Footprint RAM** | **Tinggi** — butuh Kafka Connect / Debezium / PeerDB tambahan yang dengan mudah melampaui budget lokal Docker 6 GB. | **Sangat Rendah** — nol container tambahan, query sangat ringan. | **Rendah** — nol container tambahan, sangat ringan untuk skala 1–50 juta baris. |
| **Rekomendasi Pemilihan** | Terbaik untuk skala produksi besar dengan kebutuhan real-time CDC & tim platform khusus. | Terbaik bila tim Data diizinkan bekerja sama dengan tim Backend menambahkan trigger ringan di PostgreSQL. | **Terbaik jika source DB bersifat *strictly read-only*** dan infrastruktur dibatasi ketat seperti environment 6 GB RAM ini. |

---

## 9. Transparansi Penggunaan AI, *Real AI Failure*, & AI Session Links

### 9.1 Metodologi Kolaborasi AI (Spec-Driven Development)
Pengembangan repositori ini menggunakan pendekatan **Spec-Driven Development (SDD)** dengan aturan terpusat pada [`AGENTS.md`](./AGENTS.md) dan [`docs/SPEC.md`](./docs/SPEC.md):
- **Peran AI**: Membantu melakukan review konsistensi arsitektur (mengoreksi fungsi ClickHouse `toYYYY` yang tidak valid menjadi `toYear`), men-scaffold konfigurasi Docker Compose hemat memori, menulis generator streaming `COPY`, modul cursor `extract_load.py`, model `dbt-clickhouse`, DAG Airflow, serta workflow GitHub Actions CI.
- **Peran & Verifikasi Engineer (Manusia)**: Menetapkan batasan arsitektur anti over-engineering (`< 6 GB` RAM, 1 container Postgres 2 DB, `LocalExecutor`), memvalidasi kebenaran rencana query (`EXPLAIN` `BitmapOr`), mengaudit isolasi kredensial, serta menjalankan uji beban penuh 1.000.000 baris & 3 jadwal natural `@hourly` di MacBook Pro M1 Pro untuk memvalidasi setiap asumsi yang dihasilkan AI.

### 9.2 AI Session Links

| Sesi | Ruang Lingkup | Tautan Sesi |
| :--- | :--- | :--- |
| **1. Initial Session (Gemini)** | Pengenalan assessment, perencanaan arsitektur `< 6 GB`, & finalisasi spesifikasi `AGENTS.md` / `docs/SPEC.md` | [Initial Session — Gemini](https://share.gemini.google/vfOFgbcttJNz) |
| **2. Antigravity Session** | Implementasi bertahap infrastruktur Docker, DDL, EL streaming, dbt models, Airflow DAGs, & CI | [Antigravity Session Export (Google Docs)](https://docs.google.com/document/d/1f0yNcwTTRssqRSTROLHQYLOpHWbMussT/edit?usp=sharing&ouid=103932541645406930744&rtpof=true&sd=true) |
| **3. Grok Build Session** | Deploy & stress-test lokal di MacBook Pro M1 Pro, debugging ClickHouse `background_schedule_pool_size=512` (`e2d31ea`), 3 natural `@hourly` runs, & capture bukti Airflow Web UI | [Grok Build Session Export (Google Docs)](https://docs.google.com/document/d/1lilYH6u3GKSFd3Qs2Iwe96HtqQ_763Eh/edit?usp=sharing&ouid=103932541645406930744&rtpof=true&sd=true) |

### 9.3 Studi Kasus Nyata *Real AI Failure* (Beserta Prompt, Jawaban AI, Log Error Asli, & Solusi)

Selama pengerjaan proyek ini terdapat **dua kegagalan nyata (non-hipotetis)** dari konfigurasi yang di-generate AI ketika diuji pada skala penuh **1.000.000 baris** di dalam container ClickHouse berbatas `1408m` (`max_server_memory_usage = 1.07 GiB`), tercatat secara organik pada histori Git (`commit 1337e2b` dan `commit e2d31ea`):

#### Kasus #1 (`commit 1337e2b`): ClickHouse `Code: 241 (MEMORY_LIMIT_EXCEEDED)` saat `dbt run --full-refresh` 1.000.000 Baris dengan `FINAL`
- **Prompt (Excerpt)**:
  > *"Implement `dbt_project/profiles.yml` (HTTP port 8123 via `env_var`), `stg_articles` view with `FROM raw_articles FINAL`, and incremental `fct_articles` (`MergeTree()`, `delete+insert`, `PARTITION BY toYear(created_at)`) that fits inside the 1408m ClickHouse memory limit."*
- **Jawaban Awal AI yang Keliru**:
  AI men-generate [`dbt_project/profiles.yml`](./dbt_project/profiles.yml) standar tanpa `custom_settings` apa pun (`do_not_merge_across_partitions_select_final` tetap default `0`, `max_threads` tetap default semua core):
  ```yaml
  outputs:
    prod:
      type: clickhouse
      driver: http
      host: "{{ env_var('CLICKHOUSE_HOST', 'clickhouse') }}"
      port: "{{ env_var('CLICKHOUSE_PORT', '8123') | as_number }}"
      threads: 2
  ```
  Saat diuji pada sampel kecil `9.426` baris, `dbt run` lulus mulus dalam `0.50 detik` sehingga konfigurasi tampak benar.
- **Bukti Nyata Kesalahan (Log Error Asli saat Uji Beban 1.000.000 Baris)**:
  Begitu `articles_backfill` memuat `1.000.000` baris (11 partisi tahunan `2016–2026`), `dbt run --full-refresh` langsung gagal pada detik ke-`1.87`:
  ```text
  20:01:40  2 of 3 START sql incremental model `kumparan_dw`.`fct_articles` ................ [RUN]
  20:01:42  2 of 3 ERROR creating sql incremental model `kumparan_dw`.`fct_articles` ....... [ERROR in 1.87s]
  20:01:42  3 of 3 SKIP relation kumparan_dw.fct_active_articles ........................... [SKIP]
  ...
    Database Error in model fct_articles (models/marts/fct_articles.sql)
    HTTPDriver for http://clickhouse:8123 received ClickHouse error code 241
     Code: 241. DB::Exception: Memory limit (total) exceeded: would use 1.29 GiB (attempt to allocate chunk of 8388608 bytes), maximum: 1.07 GiB. OvercommitTracker decision: Query was selected to stop by OvercommitTracker. (MEMORY_LIMIT_EXCEEDED) (version 24.8.14.39 (official build))
  ```
- **Apa yang Dilakukan Sebagai Gantinya (`commit 1337e2b`)**:
  Karena partisi `toYear(created_at)` bersifat immutable untuk setiap `id`, dua versi dari `id` yang sama tidak mungkin lintas partisi tahunan. Kami menambahkan `custom_settings` di [`dbt_project/profiles.yml`](./dbt_project/profiles.yml) (`do_not_merge_across_partitions_select_final: 1`, `max_insert_threads: 1`, `max_block_size: 16384`) sehingga `FINAL` diproses per partisi tahun (~90k baris/partisi).

#### Kasus #2 (`commit e2d31ea`): Salah Diagnosis Awal & ClickHouse Startup Crash `Code: 36` + Idle `BackgroundSchedulePoolSize = 512` pada Uji Ulang Lokal MacBook Pro M1 Pro
- **Prompt (Excerpt)**:
  > *"Verifikasi kesiapan local environment, deploy project ini di local, testing, lalu lapor dan kita handle bersama error yang muncul. ... OK, apply both fixes. We only have a bit more space on memory limit, so if you need to extend memory allocation for ClickHouse then use it wisely."*
- **Jawaban Awal AI yang Keliru**:
  Saat `articles_backfill` diuji ulang di MacBook Pro M1 Pro, `dbt_run` Attempt #1 kembali gagal dengan `Code: 241 (would use 1.10 GiB, maximum: 1.07 GiB)`. AI awalnya mendiagnosis bahwa penyebab tunggalnya adalah `background_pool_size = 16`, lalu mengusulkan penambahan `<background_pool_size>2</background_pool_size>` dan `<background_merges_mutations_concurrency_ratio>1</background_merges_mutations_concurrency_ratio>` ke [`config/clickhouse/memory_limits.xml`](./config/clickhouse/memory_limits.xml) **tanpa** menyesuaikan parameter `<merge_tree>` dan tanpa memeriksa `BackgroundSchedulePoolSize`.
- **Bukti Nyata Kesalahan (Log Crash & Metrik Internal Asli)**:
  1. **Startup Crash `Code: 36`**: ClickHouse 24.8 langsung *crash-loop* (`unhealthy`) karena `MergeTreeSettings::sanityCheck` menolak `background_pool_size * ratio = 2` di bawah default `number_of_free_entries_in_pool_to_execute_mutation = 20`:
     ```text
     Code: 36. DB::Exception: The value of 'number_of_free_entries_in_pool_to_execute_mutation' setting (20) ... is greater than the value of 'background_pool_size'*'background_merges_mutations_concurrency_ratio' (2) ... (BAD_ARGUMENTS)
     ```
  2. **Akar Masalah Memori yang Terlewat**: Setelah `sanityCheck` diperbaiki, `dbt_run` Attempt #1 dan #2 **masih gagal** `Code: 241 (would use 1.08 GiB > 1.07 GiB)` padahal query `fct_articles` sendiri hanya memakai `264.86 MiB`. Audit `system.metrics` & `system.asynchronous_metrics` pada ClickHouse yang **100% idle** membuktikan ClickHouse 24.8 secara default men-spawn **`690` global threads** (`BackgroundSchedulePoolSize = 512`), yang menyita **`548.14 MiB` `jemalloc.allocated` (`654.51 MiB` RSS)** bahkan sebelum ada satu pun query dijalankan:
     ```text
     BackgroundSchedulePoolSize = 512 | GlobalThread = 690 | MemoryTracking = 805.97 MiB (idle!)
     ```
- **Apa yang Dilakukan Sebagai Gantinya (`commit e2d31ea`)**:
  Alih-alih menaikkan `mem_limit` container (tetap hemat di `1408m`), kami membatasi seluruh thread pool background di [`config/clickhouse/memory_limits.xml`](./config/clickhouse/memory_limits.xml) (`background_schedule_pool_size=16`, `background_pool_size=4`, beserta 3 threshold `<merge_tree>` bernilai `2`) serta `max_threads: 1` di [`dbt_project/profiles.yml`](./dbt_project/profiles.yml). Hasil terukur: `GlobalThread` turun **`690 → 135`**, idle `jemalloc.allocated` turun **`548 MiB → 242 MiB`**, dan full backfill `1.000.000` baris + `dbt run --full-refresh` + `24/24 dbt test` berhasil mulus pada **Attempt #1** dalam **`25–29 detik`** tanpa error `Code: 241` maupun warning cgroup.

*(Catatan tambahan saat build Docker pertama: AI sempat mengasumsikan `dbt-core==1.8.9` dapat di-install di global Python `apache/airflow:2.10.5-python3.11`, memicu konflik `opentelemetry-proto 1.27.0 requires protobuf<5.0,>=3.19, but you have protobuf 5.29.6`; diselesaikan dengan isolasi `/home/airflow/dbt_venv` di [`Dockerfile`](./Dockerfile) hingga `pip check` bersih 100%).*
