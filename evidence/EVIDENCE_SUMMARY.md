# Real Execution Evidence Summary — `kumparan-articles-elt`

Folder ini berisi **log eksekusi nyata (verbatim, non-mocked)** dari seluruh siklus hidup pipeline ELT `kumparan-articles-elt` pada skala **1.000.000+ baris** menggunakan stack Docker Compose (`PostgreSQL 16`, `ClickHouse 24.8`, `Apache Airflow 2.10.5 LocalExecutor`, dan `dbt-clickhouse 1.8.6`).

---

## Daftar Berkas Bukti Eksekusi

| File | Cakupan Bukti Wajib Assessment | Hasil Utama |
| :--- | :--- | :--- |
| [`01_backfill_1m_baseline.log`](./01_backfill_1m_baseline.log) | **Bonus 1 & Baseline 1M Baris**: Eksekusi DAG `articles_backfill` (132 chunk bulanan `2016-01` s.d. `2026-12` + `dbt run --full-refresh` + 24 `dbt test`). | PG `1,000,000` (`970,138` aktif, `29,862` soft-deleted) == ClickHouse `fct_articles` `1,000,000` & `fct_active_articles` `970,138`. |
| [`02_hourly_run_1_and_count_parity.log`](./02_hourly_run_1_and_count_parity.log) | **Hourly Run #1 Terjadwal**: `scheduled__2026-12-31T19:00:00+00:00` (interval `19:00–20:00 UTC`, lookback 5 menit `18:55–20:00 UTC`) + perbandingan `COUNT(*)` PG vs CH. | `state=success`; 23 baris overlap terambil (`raw_articles` fisik `1,000,023`), namun `fct_articles` tetap presisi `1,000,000` (`0` duplikat). |
| [`03_simulate_changes_and_hourly_run_2.log`](./03_simulate_changes_and_hourly_run_2.log) | **Simulasi Mutasi & Consecutive Hourly Run #2**: `UPDATE` artikel `id=1`, `Soft Delete` artikel `id=2` (*tanpa* mengubah `updated_at`), `INSERT` 3 artikel baru (`id=1000001..1000003`) + run `20:00–21:00 UTC`. | Kedua consecutive hourly runs berstatus `success`; PG `1,000,003` (`970,140` aktif) == CH `fct_articles` `1,000,003` & `fct_active_articles` `970,140`. |
| [`04_idempotent_rerun_zero_duplicates.log`](./04_idempotent_rerun_zero_duplicates.log) | **Idempotency Rerun Proof**: Menjalankan ulang (`airflow tasks clear`, `attempt=2`) pada window `20:00–21:00 UTC` yang sudah pernah sukses. | `raw_articles` fisik naik ke `1,000,033` (belum background merge), namun `raw_articles FINAL`, `stg_articles`, `fct_articles` (`1,000,003`), dan `fct_active_articles` (`970,140`) memiliki **`0` duplikat** & **24/24 `dbt test` PASS**. |
| [`05_container_memory_and_health.log`](./05_container_memory_and_health.log) | **Verifikasi Batas Memori Docker `< 6 GB`**: `docker compose ps`, `docker stats --no-stream`, dan setting memori internal ClickHouse. | Keempat service `(healthy)` dengan total pemakaian RAM aktual **`~1.81 GiB`** (`696 + 327 + 317 + 519 MiB`), jauh di bawah limit `4.50 GiB / 6 GB`. |

---

## Ringkasan Rekonsiliasi `COUNT(*)` Antar-Run

| Tahapan Eksekusi | PostgreSQL `articles` (Total / Aktif / Soft-Del) | CH `raw_articles` (Unmerged Fisik) | CH `fct_articles` (Audit Mart) | CH `fct_active_articles` (Active View) | Duplikat ID (`stg` / `fct` / `active`) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **1. Initial Backfill (`2016–2026`)** | `1,000,000` / `970,138` / `29,862` | `1,000,000` | `1,000,000` | `970,138` | `0 / 0 / 0` |
| **2. Consecutive Hourly Run #1 (`19:00–20:00Z`)** | `1,000,000` / `970,138` / `29,862` | `1,000,023` | `1,000,000` | `970,138` | `0 / 0 / 0` |
| **3. Mutasi OLTP + Hourly Run #2 (`20:00–21:00Z`)** | `1,000,003` / `970,140` / `29,863` | `1,000,028` | `1,000,003` | `970,140` | `0 / 0 / 0` |
| **4. Idempotent Rerun Window `20:00–21:00Z` (`attempt=2`)** | `1,000,003` / `970,140` / `29,863` | `1,000,033` | `1,000,003` | `970,140` | `0 / 0 / 0` |

---

## Bukti Transformasi Artikel `UPDATE` (`id = 1`) & `Soft Delete` (`id = 2`)

1. **Di `kumparan_dw.raw_articles` (Menyimpan Jejak Versi Mentah Sebelum Background Merge)**:
   - `id = 1` memiliki versi asli tahun 2017 (`version_ts = 2017-04-23 14:35:36.563982`) dan versi pembaruan redaksi (`title = '[UPDATED] [Ekonomi] Transformasi Digital UMKM Indonesia di Jakarta #1'`, `version_ts = 2026-12-31 20:18:44.699458`).
   - `id = 2` di-soft-delete **tanpa mengubah `updated_at`** (`updated_at` tetap `2017-02-16 09:05:00.737010`, `deleted_at = 2026-12-31 20:18:44.699458`). Ekspresi `DEFAULT greatest(updated_at, coalesce(deleted_at, updated_at))` secara otomatis menaikkan `version_ts` menjadi `2026-12-31 20:18:44.699458`.
2. **Di `kumparan_dw.fct_articles` (Mart Audit Semua Status)**:
   - `id = 1` tampil tepat 1 baris dengan judul `[UPDATED] ...` dan `is_deleted = 0`.
   - `id = 2` tampil tepat 1 baris dengan `deleted_at = 2026-12-31 20:18:44.699458` dan `is_deleted = 1`.
3. **Di `kumparan_dw.fct_active_articles` (View Artikel Aktif `WHERE deleted_at IS NULL`)**:
   - `id = 1` tampil dengan judul terbaru `[UPDATED] ...`.
   - `id = 2` **otomatis tereliminasi** (`0` baris).
