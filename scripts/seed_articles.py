"""Streaming synthetic data seeder for PostgreSQL `public.articles` (>= 1,000,000 rows).

Design highlights:
- Zero OOM risk: streams generated rows in small CSV chunks (default 50,000 rows) into
  PostgreSQL `COPY ... FROM STDIN` using an in-memory `io.StringIO` buffer (< 35 MB RAM).
- Fast bulk load: drops secondary indexes before `COPY` on an empty table, then rebuilds
  `idx_articles_updated_at` and partial `idx_articles_deleted_at` + runs `ANALYZE`.
- Realistic invariant: timestamps span uniformly from 2016-01-01T00:00:00Z up to current
  UTC time (`created_at <= published_at <= updated_at`, and `deleted_at >= updated_at`
  for ~3% soft-deleted historical rows), never generating future timestamps.
"""

from __future__ import annotations

import argparse
import csv
import io
import logging
import os
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("seed_articles")

CATEGORIES = (
    "Teknologi",
    "Ekonomi",
    "Nasional",
    "Olahraga",
    "Sains",
    "Otomotif",
    "Travel",
    "Kuliner",
    "Pendidikan",
    "Kesehatan",
)

TOPICS = (
    "Transformasi Digital UMKM Indonesia",
    "Perkembangan Kecerdasan Buatan di Asia Tenggara",
    "Pertumbuhan Ekonomi Kreatif Nusantara",
    "Inovasi Energi Terbarukan dan Kendaraan Listrik",
    "Strategi Keamanan Siber Infrastruktur Publik",
    "Modernisasi Transportasi Massal Perkotaan",
    "Peningkatan Literasi Data dan Talenta Cloud",
    "Dinamika Pasar Modal dan Investasi Ritel",
    "Eksplorasi Destinasi Wisata Berkelanjutan",
    "Terobosan Riset Kesehatan dan Bioteknologi",
)

LOCATIONS = (
    "Jakarta",
    "Bandung",
    "Surabaya",
    "Yogyakarta",
    "Medan",
    "Makassar",
    "Semarang",
    "Denpasar",
    "Palembang",
    "Balikpapan",
)

COPY_SQL = """
COPY public.articles (
    title,
    content,
    published_at,
    author_id,
    created_at,
    updated_at,
    deleted_at
)
FROM STDIN WITH (FORMAT CSV, NULL '')
"""


def load_dotenv_if_present(dotenv_path: Path | None = None) -> None:
    """Populate unset environment variables from local `.env` if present."""
    path = dotenv_path or Path(__file__).resolve().parent.parent / ".env"
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip("'\""))


def get_pg_connection() -> psycopg2.extensions.connection:
    """Create a PostgreSQL connection to `kumparan_source` from environment variables."""
    load_dotenv_if_present()
    host = os.environ.get("SOURCE_PG_HOST", "localhost")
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
        raise RuntimeError(
            "Missing PostgreSQL password. Set SOURCE_PG_PASSWORD or POSTGRES_PASSWORD in .env."
        )
    return psycopg2.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        options="-c timezone=UTC",
    )


def _write_chunk_to_buffer(
    buf: io.StringIO,
    start_idx: int,
    chunk_rows: int,
    rng: random.Random,
    epoch_start: float,
    epoch_end: float,
) -> None:
    """Write `chunk_rows` synthetic articles in CSV format into `buf`."""
    buf.seek(0)
    buf.truncate(0)
    writer = csv.writer(buf, lineterminator="\n")

    span_seconds = max(epoch_end - epoch_start, 3600.0)
    for offset in range(chunk_rows):
        seq = start_idx + offset + 1
        category = CATEGORIES[seq % len(CATEGORIES)]
        topic = TOPICS[(seq // 3) % len(TOPICS)]
        location = LOCATIONS[(seq // 7) % len(LOCATIONS)]

        # Spread timestamps across 2016-01-01T00:00:00Z .. now_utc
        created_epoch = epoch_start + rng.random() * (span_seconds - 1800.0)
        pub_delay = rng.uniform(0.0, 1200.0)
        published_epoch = min(created_epoch + pub_delay, epoch_end)

        # ~20% of articles receive an editorial update after publication
        if rng.random() < 0.20:
            upd_delay = rng.uniform(
                1.0, min(86400.0 * 30, max(epoch_end - published_epoch, 1.0))
            )
            updated_epoch = min(published_epoch + upd_delay, epoch_end)
        else:
            updated_epoch = published_epoch

        # ~3% of historical articles are soft-deleted
        if rng.random() < 0.03:
            del_delay = rng.uniform(1.0, max(epoch_end - updated_epoch, 1.0))
            deleted_epoch = min(updated_epoch + del_delay, epoch_end)
            deleted_iso = datetime.fromtimestamp(
                deleted_epoch, tz=timezone.utc
            ).isoformat()
        else:
            deleted_iso = ""

        created_iso = datetime.fromtimestamp(created_epoch, tz=timezone.utc).isoformat()
        published_iso = datetime.fromtimestamp(
            published_epoch, tz=timezone.utc
        ).isoformat()
        updated_iso = datetime.fromtimestamp(updated_epoch, tz=timezone.utc).isoformat()

        author_id = (seq % 5000) + 1
        title = f"[{category}] {topic} di {location} #{seq}"
        content = (
            f"{location} - Laporan mendalam {category.lower()} mengenai {topic.lower()}. "
            f"Artikel #{seq} merangkum data lapangan, analisis dampak industri, serta "
            f"proyeksi kebijakan publik di wilayah {location} dan sekitarnya."
        )

        writer.writerow(
            (
                title,
                content,
                published_iso,
                author_id,
                created_iso,
                updated_iso,
                deleted_iso,
            )
        )
    buf.seek(0)


def seed_articles(
    target_count: int = 1_000_000,
    chunk_size: int = 50_000,
    seed: int = 2026,
    truncate: bool = False,
) -> None:
    """Stream synthetic articles into PostgreSQL via COPY, then build indexes and ANALYZE."""
    if target_count < 1:
        raise ValueError("target_count must be >= 1")

    start_wall = time.perf_counter()
    start_dt = datetime(2016, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    # Keep historical seed slightly behind current instant so future hourly runs remain clean
    end_dt = datetime.now(timezone.utc) - timedelta(seconds=5)

    with get_pg_connection() as conn:
        conn.autocommit = False
        with conn.cursor() as cur:
            if truncate:
                logger.info("Truncating public.articles (--truncate requested)...")
                cur.execute("TRUNCATE TABLE public.articles RESTART IDENTITY;")
                conn.commit()

            cur.execute("SELECT COUNT(*) FROM public.articles;")
            existing_count = int(cur.fetchone()[0])

            if existing_count >= target_count:
                logger.info(
                    "public.articles already contains %d rows (target=%d). Skipping seed.",
                    existing_count,
                    target_count,
                )
                return

            rows_to_insert = target_count - existing_count
            drop_and_rebuild_indexes = existing_count == 0

            if drop_and_rebuild_indexes:
                logger.info(
                    "Dropping secondary indexes prior to bulk COPY for optimal speed..."
                )
                cur.execute("DROP INDEX IF EXISTS public.idx_articles_updated_at;")
                cur.execute("DROP INDEX IF EXISTS public.idx_articles_deleted_at;")
                conn.commit()

            logger.info(
                "Streaming %d synthetic articles (%s .. %s) via COPY in chunks of %d...",
                rows_to_insert,
                start_dt.isoformat(),
                end_dt.isoformat(),
                chunk_size,
            )

            rng = random.Random(seed)
            buf = io.StringIO()
            inserted = 0
            epoch_start = start_dt.timestamp()
            epoch_end = end_dt.timestamp()

            while inserted < rows_to_insert:
                batch_n = min(chunk_size, rows_to_insert - inserted)
                _write_chunk_to_buffer(
                    buf=buf,
                    start_idx=existing_count + inserted,
                    chunk_rows=batch_n,
                    rng=rng,
                    epoch_start=epoch_start,
                    epoch_end=epoch_end,
                )
                cur.copy_expert(COPY_SQL, buf)
                inserted += batch_n

                if inserted % 200_000 == 0 or inserted == rows_to_insert:
                    elapsed = time.perf_counter() - start_wall
                    logger.info(
                        "COPY progress: %d / %d rows (%.1f rows/sec)",
                        inserted,
                        rows_to_insert,
                        inserted / max(elapsed, 0.001),
                    )

            conn.commit()

            if drop_and_rebuild_indexes:
                logger.info(
                    "Rebuilding idx_articles_updated_at and partial idx_articles_deleted_at..."
                )
                cur.execute(
                    "CREATE INDEX IF NOT EXISTS idx_articles_updated_at "
                    "ON public.articles (updated_at);"
                )
                cur.execute(
                    "CREATE INDEX IF NOT EXISTS idx_articles_deleted_at "
                    "ON public.articles (deleted_at) WHERE deleted_at IS NOT NULL;"
                )
                conn.commit()

            logger.info(
                "Running ANALYZE public.articles to update planner statistics..."
            )
            cur.execute("ANALYZE public.articles;")
            conn.commit()

            cur.execute(
                """
                SELECT
                    COUNT(*) AS total_rows,
                    COUNT(*) FILTER (WHERE deleted_at IS NULL) AS active_rows,
                    COUNT(*) FILTER (WHERE deleted_at IS NOT NULL) AS soft_deleted_rows,
                    MIN(published_at) AS min_published_at,
                    MAX(published_at) AS max_published_at
                FROM public.articles;
                """
            )
            total, active, deleted, min_pub, max_pub = cur.fetchone()

    total_elapsed = time.perf_counter() - start_wall
    logger.info(
        "Seeding complete in %.2fs | total=%d | active=%d | soft_deleted=%d | published_at=[%s .. %s]",
        total_elapsed,
        total,
        active,
        deleted,
        min_pub,
        max_pub,
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Seed PostgreSQL public.articles with >= 1,000,000 synthetic articles."
    )
    parser.add_argument(
        "--count",
        type=int,
        default=1_000_000,
        help="Target total number of rows in public.articles (default: 1,000,000).",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=50_000,
        help="Number of rows per COPY streaming buffer (default: 50,000).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=2026,
        help="Deterministic PRNG seed (default: 2026).",
    )
    parser.add_argument(
        "--truncate",
        action="store_true",
        help="Truncate public.articles before seeding.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    seed_articles(
        target_count=args.count,
        chunk_size=args.chunk_size,
        seed=args.seed,
        truncate=args.truncate,
    )
