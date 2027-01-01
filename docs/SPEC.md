# Technical Specification — `kumparan-articles-elt`

Dokumen ini mendefinisikan spesifikasi teknis final untuk pipeline ELT artikel Kumparan dari PostgreSQL (OLTP) ke ClickHouse (OLAP) menggunakan Apache Airflow dan dbt Core.

---

## 1. Arsitektur End-to-End & Alokasi Resource

```mermaid
flowchart LR
    subgraph Source["PostgreSQL 16-alpine (1024m)"]
        PG_SRC[("DB: kumparan_source\npublic.articles (≥1M rows)")]
        PG_META[("DB: airflow_metadata")]
    end

    subgraph Orchestrator["Airflow 2.10.5 LocalExecutor"]
        AF_WEB["airflow-webserver (896m)"]
        AF_SCHED["airflow-scheduler (1280m)\nPython EL + dbt-clickhouse"]
    end

    subgraph DWH["ClickHouse 24.8-alpine (1408m)"]
        CH_RAW[("raw_articles\nReplacingMergeTree(version_ts)\nPARTITION BY toYear(created_at)")]
        CH_STG["stg_articles (VIEW + FINAL)"]
        CH_FCT[("fct_articles (MergeTree)\nAudit All Statuses")]
        CH_ACT["fct_active_articles (VIEW)\nWHERE deleted_at IS NULL"]
    end

    PG_SRC -->|"Named Cursor (itersize=25000)\n5m Lookback Window"| AF_SCHED
    PG_META <--> AF_SCHED
    PG_META <--> AF_WEB
    AF_SCHED -->|"HTTP :8123 Batch Insert"| CH_RAW
    CH_RAW --> CH_STG --> CH_FCT --> CH_ACT
```

### 1.1 Rincian Alokasi Memori Docker (Batas Host Docker: 6 GB RAM, 4 CPU, 2 GB Swap)

| Service | Image | `mem_limit` | Tuning Utama |
| :--- | :--- | :---: | :--- |
| `postgres` | `postgres:16-alpine` | `1024m` | `shared_buffers=256MB`, `work_mem=16MB`, `maintenance_work_mem=128MB`, `max_connections=100`, 2 DB dalam 1 instance |
| `clickhouse` | `clickhouse/clickhouse-server:24.8-alpine` | `1408m` | `max_server_memory_usage=1153433600` (~1.1 GB), `background_schedule_pool_size=16`, `background_pool_size=4`, `mark_cache_size=134217728` (128 MB), disable `trace_log`/`metric_log`/`asynchronous_metric_log`/`processors_profile_log`, `ulimits.nofile=262144` |
| `airflow-webserver` | Custom `apache/airflow:2.10.5-python3.11` | `896m` | `AIRFLOW__WEBSERVER__WORKERS=1` |
| `airflow-scheduler` | Custom `apache/airflow:2.10.5-python3.11` | `1280m` | `LocalExecutor`, `PARALLELISM=2`, `DAG_CONCURRENCY=1`, `PARSING_PROCESSES=1` |
| `airflow-init` | Custom `apache/airflow:2.10.5-python3.11` | `1024m` | *One-shot container* (exit `0` sebelum webserver & scheduler jalan) |
| **Total Steady-State** | — | **4608 MB (~4.50 GB)** | Headroom ~1.5 GB terhadap batas 6 GB Docker Desktop M1 Pro |

---

## 2. Kontrak Skema Data (Schema Contract)

### 2.1 Source Schema — PostgreSQL (`kumparan_source.public.articles`)

```sql
CREATE TABLE IF NOT EXISTS public.articles (
    id           BIGSERIAL PRIMARY KEY,
    title        TEXT        NOT NULL,
    content      TEXT        NOT NULL,
    published_at TIMESTAMPTZ NOT NULL,
    author_id    BIGINT      NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    deleted_at   TIMESTAMPTZ NULL
);

CREATE INDEX IF NOT EXISTS idx_articles_updated_at
    ON public.articles (updated_at);

CREATE INDEX IF NOT EXISTS idx_articles_deleted_at
    ON public.articles (deleted_at)
    WHERE deleted_at IS NOT NULL;
```

**Aturan Invarian Data Sintetis (`seed_articles.py`)**:
- Volume minimal: **≥ 1.000.000 baris** (default `1_000_000` baris awal + variasi artikel aktif & sebagian kecil soft-deleted).
- Rentang waktu: `created_at` dan `published_at` tersebar merata dari **`2016-01-01 00:00:00+00`** hingga waktu eksekusi hari ini (UTC), dengan invarian `2016-01-01Z <= created_at <= published_at <= updated_at`, serta `deleted_at >= updated_at` jika `deleted_at IS NOT NULL`.
- Strategi Seeding Cepat & Hemat Memori:
  1. `DROP INDEX IF EXISTS idx_articles_updated_at, idx_articles_deleted_at;` (jika tabel kosong / initial seed).
  2. Stream batch per `50.000` baris menggunakan in-memory buffer (`io.StringIO`) ke `cursor.copy_expert("COPY public.articles (...) FROM STDIN WITH (FORMAT CSV)", buf)`.
  3. Buat kembali `idx_articles_updated_at` dan `idx_articles_deleted_at`, lalu jalankan `ANALYZE public.articles;`.

### 2.2 Target Landing Schema — ClickHouse (`kumparan_dw.raw_articles`)

```sql
CREATE DATABASE IF NOT EXISTS kumparan_dw;

CREATE TABLE IF NOT EXISTS kumparan_dw.raw_articles (
    id           UInt64,
    title        String,
    content      String,
    published_at DateTime64(6, 'UTC'),
    author_id    UInt64,
    created_at   DateTime64(6, 'UTC'),
    updated_at   DateTime64(6, 'UTC'),
    deleted_at   Nullable(DateTime64(6, 'UTC')),
    version_ts   DateTime64(6, 'UTC') DEFAULT greatest(updated_at, coalesce(deleted_at, updated_at)),
    _ingested_at DateTime64(6, 'UTC') DEFAULT now64(6, 'UTC')
)
ENGINE = ReplacingMergeTree(version_ts)
PARTITION BY toYear(created_at)
ORDER BY (id);
```

**Rasional Desain ClickHouse**:
1. **Composite Version (`version_ts`)**: Beberapa aplikasi melakukan soft delete (`SET deleted_at = NOW()`) tanpa menyentuh kolom `updated_at`. Dengan `version_ts = greatest(updated_at, coalesce(deleted_at, updated_at))` bertipe non-nullable `DateTime64(6, 'UTC')`, `ReplacingMergeTree(version_ts)` dijamin memilih baris soft-deleted terbaru secara deterministik hingga presisi mikrodetik.
2. **Immutable Partition Key (`toYear(created_at)`)**:
   - Jika dipartisi berdasarkan `published_at` (mutable — misal jadwal tayang berubah tahun), `ReplacingMergeTree` **tidak** mendeduplikasi baris lintas partisi yang berbeda sehingga muncul duplikat permanen untuk `id` yang sama.
   - `created_at` bersifat immutable. Fungsi `toYear(created_at)` hanya menghasilkan ~12 partisi (2016–2027), sehingga aman dari error ClickHouse `Too many partitions for single INSERT block (more than 100)` saat historical load.

---

## 3. Desain Ekstraksi, Incremental Window & Lookback Buffer

### 3.1 Modul Reusable `scripts/extract_load.py`
Logika Extract-Load dipusatkan pada `scripts/extract_load.py` (di-mount ke `/opt/airflow/scripts` dengan `PYTHONPATH=/opt/airflow`) sehingga dipakai bersama oleh `articles_hourly_elt.py` dan `articles_backfill.py` tanpa duplikasi kode, sekaligus dapat dieksekusi mandiri via CLI.

- **Mode Incremental (`mode="incremental"`)** — digunakan oleh `articles_hourly_elt`:
  ```sql
  SELECT id, title, content, published_at, author_id, created_at, updated_at, deleted_at
  FROM public.articles
  WHERE (updated_at >= %(window_start)s AND updated_at < %(window_end)s)
     OR (deleted_at IS NOT NULL AND deleted_at >= %(window_start)s AND deleted_at < %(window_end)s)
  ```
  *Catatan Performa*: Klausa `OR` eksplisit ini memungkinkan query planner PostgreSQL menjalankan **BitmapOr Index Scan** pada `idx_articles_updated_at` dan partial index `idx_articles_deleted_at` (menghindari *Sequential Scan* yang terjadi bila membungkus kolom dengan fungsi `GREATEST(...)` di `WHERE`).

- **Mode Historical Backfill (`mode="backfill"`)** — digunakan oleh `articles_backfill`:
  ```sql
  SELECT id, title, content, published_at, author_id, created_at, updated_at, deleted_at
  FROM public.articles
  WHERE updated_at >= %(chunk_start)s AND updated_at < %(chunk_end)s
  ```
  *Catatan*: Karena `updated_at` bersifat `NOT NULL` pada setiap baris (termasuk baris yang pernah di-soft-delete), partisi rentang waktu `[2016-01-01, cutoff)` secara kontigu pada `updated_at` mengekstrak tepat 100% populasi historis lewat single B-Tree Range Scan tanpa mengekstrak baris soft-delete dua kali di chunk berbeda.

- **Streaming & Batching**:
  - Membuka transaksi PostgreSQL `READ ONLY` (`REPEATABLE READ`) dengan named server-side cursor (`itersize = 25000`).
  - Melakukan loop `fetchmany(25000)` dan mengirim tiap batch langsung via `clickhouse_connect` (`client.insert("raw_articles", batch, column_names=...)`). Penggunaan RAM Python konstan di kisaran `< 50 MB` berapa pun total jutaan baris yang diproses.

### 3.2 Lookback Buffer 5 Menit & Trade-off

Pada DAG `articles_hourly_elt` (`@hourly`, `catchup=False`, `max_active_runs=1`):
- Untuk interval terjadwal `[data_interval_start, data_interval_end)`:
  - `effective_start = data_interval_start - timedelta(minutes=5)`
  - `effective_end   = data_interval_end`
  *(Jika DAG di-trigger manual dari UI di mana `data_interval_start == data_interval_end`, fallback otomatis ke `[logical_date - 1 hour - 5 minutes, logical_date)` atau membaca override eksplisit dari `dag_run.conf`).*
- **Mengapa 5 Menit Aman dari Duplikat?**: Overlap 5 menit antar-run akan mengambil kembali baris di ujung interval sebelumnya, namun ClickHouse `ReplacingMergeTree(version_ts)` + pembacaan `FINAL` di dbt menjamin operasi ini **100% idempoten** (0 duplikat).
- **Trade-off yang Wajib Dicatat**:
  - Jika terdapat *long-running transaction* di PostgreSQL yang mengisi `updated_at = NOW()` di awal transaksi (`transaction_timestamp()`), lalu baru melakukan `COMMIT` **lebih dari 5 menit** setelah batas window ditutup, perubahan tersebut berisiko terlewat oleh window per jam berikutnya.
  - Mitigasi produksi penuh berupa *Daily Rolling Reconciliation Job* (mis. lookback 24–48 jam harian) atau *Log-Based CDC (PostgreSQL WAL)*. Sesuai prinsip anti-overengineering untuk batch assessment ini, lookback 5 menit dipilih sebagai titik keseimbangan optimal dan trade-off tersebut didokumentasikan secara eksplisit di `README.md`.

### 3.3 Failure Handling & Observability Airflow
- Default task args: `retries=2`, `retry_delay=timedelta(minutes=2)`.
- Pemisahan task atomik: `extract_load >> dbt_run >> dbt_test`.
- `on_failure_callback`: fungsi callback terstruktur yang mencatat `dag_id`, `task_id`, `run_id`, `data_interval_start`, `data_interval_end`, dan `exception` ke Airflow task/scheduler log untuk memudahkan alerting & post-mortem.

---

## 4. Desain Transformasi & Data Quality dbt (`dbt-clickhouse`)

Koneksi `dbt_project/profiles.yml` menggunakan protokol HTTP port `8123` dan `env_var(...)` untuk seluruh parameter koneksi (`CLICKHOUSE_HOST`, `CLICKHOUSE_PORT`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_DB`).

### 4.1 Layering Model

1. **`models/staging/stg_articles.sql`** (`materialized='view'`):
   - Membaca `FROM {{ source('kumparan_raw', 'raw_articles') }} FINAL`.
   - Menstandarkan tipe kolom, menghitung flag boolean `is_deleted` (`deleted_at IS NOT NULL`), dan mengekspos `version_ts`.
   - Penggunaan `FINAL` pada satu pintu masuk (`stg_articles`) memastikan seluruh model hilir dan pengujian `dbt test` selalu membaca state yang sudah terdeduplikasi tanpa perlu menjalankan `OPTIMIZE TABLE raw_articles FINAL` di setiap run.

2. **`models/marts/fct_articles.sql`** (`materialized='incremental'`, `incremental_strategy='delete+insert'`, `unique_key='id'`, `engine='MergeTree()'`, `order_by='(id)'`, `partition_by='toYear(created_at)'`):
   - Menyimpan **seluruh artikel** (aktif maupun soft-deleted) untuk kebutuhan audit historis dan pelaporan total populasi.
   - Saat initial run / `--full-refresh` (akhir backfill), tabel dibangun penuh secara bulk ke engine `MergeTree()`.
   - Saat incremental hourly run, Airflow mengirimkan `--vars '{"window_start": "...", "window_end": "..."}'` sehingga dbt hanya mengambil baris dari `stg_articles` yang `version_ts`-nya berada pada window terkait (atau fallback lookback 1 jam terhadap `max(version_ts)` bila dijalankan manual via CLI), lalu melakukan *lightweight delete + insert* berdasarkan `id`.
   - Karena ber-engine `MergeTree()` murni dengan `unique_key='id'`, tabel fisik `fct_articles` selalu memiliki tepat 1 baris per `id` tanpa memerlukan `FINAL` saat di-query oleh BI tools maupun `dbt test`.

3. **`models/marts/fct_active_articles.sql`** (`materialized='view'`):
   - `SELECT id, title, content, published_at, author_id, created_at, updated_at, version_ts FROM {{ ref('fct_articles') }} WHERE deleted_at IS NULL`.
   - Menyajikan artikel aktif siap konsumsi analitik tanpa duplikasi penyimpanan fisik.

### 4.2 Data Quality Tests (`schema.yml` & `sources.yml`)
- `stg_articles`: `unique` & `not_null` pada `id`; `not_null` pada `title`, `published_at`, `author_id`, `created_at`, `updated_at`, `version_ts`.
- `fct_articles`: `unique` & `not_null` pada `id`; `not_null` pada `title`, `published_at`, `author_id`, `created_at`, `updated_at`, `is_deleted`.
- `fct_active_articles`: `unique` & `not_null` pada `id`; memastikan tidak ada baris dengan `deleted_at IS NOT NULL`.

---

## 5. Bonus 1 — Strategi Historical Backfill Sejak 2016 (`articles_backfill`)

1. **Two-Track Pipeline**:
   - Track 1 (`articles_hourly_elt`): Menjaga kesegaran data near-real-time per jam dengan beban ringan.
   - Track 2 (`articles_backfill`): DAG terpisah (`schedule=None`, manual trigger, `max_active_runs=1`) khusus memindahkan data historis `2016-01-01` s.d. sekarang.
2. **Eksekusi Chunked Sekuensial & Hemat Memori**:
   - Terdiri dari 3 task atomik: `backfill_extract_load >> dbt_run_full_refresh >> dbt_test`.
   - Di dalam `backfill_extract_load`, rentang waktu `2016-01-01` hingga `end_date` dipecah menjadi potongan **bulanan** (atau **tahunan**, dapat dikonfigurasi lewat `dag_run.conf`, default: `chunk_granularity="year"` atau `"month"`, `sleep_seconds=0.5`).
   - Setiap chunk diekstrak secara sekuensial memakai `extract_and_load_window(..., mode="backfill")` (`itersize=25000`) dengan jeda throttling (`sleep_seconds`) antar-chunk agar background merge ClickHouse tetap stabil di bawah batas RAM `1408m`.
   - Mendukung parameter `start_date` / `end_date` di `dag_run.conf` untuk *checkpoint resume* bila terjadi gangguan di tengah jalan; karena `raw_articles` memakai `ReplacingMergeTree(version_ts)`, mengulang chunk yang sama dijamin bebas duplikat.
   - Transformasi `dbt run --full-refresh` dan `dbt test` hanya dijalankan **1 kali di akhir seluruh batch** (bukan per bulan/tahun) untuk menghindari ratusan rebuild yang tidak perlu.

---

## 6. Bonus 2 — Analisis Sinkronisasi Hard Delete (`DELETE FROM articles`)

Pipeline batch berbasis kolom timestamp (`updated_at` / `deleted_at`) secara alami tidak dapat mendeteksi `DELETE FROM public.articles WHERE id = ...` (hard delete) karena baris fisik telah hilang dari tabel sumber. Tiga opsi arsitektural beserta trade-off yang didokumentasikan di `README.md`:

| Opsi | Mekanisme | Kelebihan | Kekurangan / Trade-off | Kapan Dipilih |
| :--- | :--- | :--- | :--- | :--- |
| **1. Log-Based CDC (PostgreSQL WAL — Debezium / PeerDB)** | Membaca `pgoutput` logical replication slot dari WAL PostgreSQL dan menangkap event `op="d"` beserta `id` lama, lalu menulis tombstone (`_is_hard_deleted=1`, `version_ts`) ke ClickHouse. | Near-real-time, zero overhead query `SELECT` ke tabel OLTP, menangkap 100% hard delete & late commits. | Butuh `wal_level=logical`, risiko disk penuh di PG jika replication slot macet, serta menambah komponen infra berat (Kafka/Debezium/PeerDB — melebihi budget RAM lokal 6 GB). | Produksi skala menengah–besar dengan SLA ketat & volume transaksi tinggi. |
| **2. Audit Trigger / Tombstone Table di PostgreSQL** | Membuat trigger `AFTER DELETE ON articles` yang mencatat `(article_id, deleted_at)` ke tabel ringan `articles_deleted_log`, lalu DAG per jam membaca tabel tersebut dan menyisipkan baris tombstone ke ClickHouse. | Sangat ringan (tanpa infra tambahan), akurat real-time saat batch jalan, query incremental memakai index timestamp. | Membutuhkan hak `CREATE TRIGGER` di database sumber (sering kali tim Data tidak diizinkan mengubah DDL aplikasi OLTP) dan sedikit menambah write latency pada `DELETE` massal. | Saat tim Data memiliki kolaborasi/kontrol DDL bersama tim Backend pada skala kecil–menengah. |
| **3. Periodic Primary-Key Reconciliation (`LEFT ANTI JOIN` ID)** | Job harian/mingguan (*off-peak*) yang melakukan streaming hanya kolom `id` (`8 byte/row`, 1 juta ID ≈ ~8 MB) dari PG ke tabel staging sementara ClickHouse, lalu mendeteksi `id` di ClickHouse yang sudah tidak ada di PG (`LEFT ANTI JOIN`) untuk ditandai terhapus. | **Zero perubahan pada database sumber** (read-only biasa, tanpa WAL slot maupun trigger) dan sangat cocok untuk budget infra minimalis. | Tidak real-time (eventual consistency harian), dan pada skala ratusan juta baris membutuhkan partisi/hash-bucketing per rentang `id` agar scan tetap ringan. | Saat database sumber bersifat *strictly read-only* bagi tim Data dan volume tabel berada di skala jutaan hingga puluhan juta baris. |

---

## 7. Struktur Direktori Final

```text
kumparan-articles-elt/
├── AGENTS.md                       # Aturan AI agent, konvensi kode, limit Docker 6 GB, & aturan Git commit
├── docs/
│   └── SPEC.md                     # Spesifikasi teknis final (dokumen ini)
├── config/
│   └── clickhouse/
│       └── memory_limits.xml       # Limit RAM ClickHouse (~1.1 GB), listen 0.0.0.0, disable log berat
├── dags/
│   ├── articles_hourly_elt.py      # DAG @hourly (extract_load -> dbt_run -> dbt_test, lookback 5m, retry)
│   └── articles_backfill.py        # DAG backfill chunked sejak 2016 (manual trigger, dbt 1x di akhir)
├── scripts/
│   ├── __init__.py                 # Package marker agar scripts.extract_load dapat di-import oleh DAGs
│   ├── init_source.sh              # Init 2 DB (kumparan_source & airflow_metadata) + jalankan init_source.sql
│   ├── init_source.sql             # DDL tabel public.articles & indexes di PostgreSQL
│   ├── init_clickhouse.sql         # DDL kumparan_dw.raw_articles (ReplacingMergeTree(version_ts), toYear)
│   ├── extract_load.py             # Modul reusable: streaming named cursor (itersize=25000) -> ClickHouse
│   ├── seed_articles.py            # Streaming COPY ≥1.000.000 artikel (2016–kini) + build index & ANALYZE
│   ├── simulate_changes.sql        # Simulasi INSERT, UPDATE, & Soft Delete antar-run
│   └── verify_pipeline.sql         # Validasi COUNT(*), cek update/soft delete, & bukti 0 duplikat (idempotency)
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml                # Koneksi HTTP port 8123 via env_var(...) tanpa hardcode secret
│   └── models/
│       ├── staging/
│       │   ├── sources.yml         # Definisi source kumparan_raw.raw_articles
│       │   └── stg_articles.sql    # View deduplikasi tunggal: FROM raw_articles FINAL
│       └── marts/
│           ├── fct_articles.sql        # Incremental MergeTree (delete+insert by id) — seluruh artikel (audit)
│           ├── fct_active_articles.sql # View artikel aktif (WHERE deleted_at IS NULL)
│           └── schema.yml              # Data quality tests (unique, not_null)
├── evidence/                       # Log & screenshot bukti eksekusi nyata (2 hourly runs, count, diff, rerun)
├── .github/
│   └── workflows/
│       └── ci.yml                  # Ruff lint/format, validasi Airflow DagBag/syntax, & dbt parse
├── docker-compose.yml              # 1 Postgres (2 DB), ClickHouse (-alpine + ulimits), Airflow 2.10.5 + init
├── Dockerfile                      # Custom apache/airflow:2.10.5-python3.11 + requirements.txt + PYTHONPATH
├── .env.example                    # Template environment variables lengkap
├── .gitignore                      # .venv/, .env, logs/, dbt target/ & dbt_packages/
├── requirements.txt                # psycopg2-binary, clickhouse-connect, dbt-clickhouse (~=1.8), ruff
└── README.md                       # Dokumentasi utama, spek mesin, AI transparency + real AI failure, Bonus 1–2
```
