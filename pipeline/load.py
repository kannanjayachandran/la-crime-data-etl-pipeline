"""
load.py — Load clean Parquet into PostgreSQL via psycopg3 COPY.

Two-tier flow
-------------
  STAGE 1 — COPY  →  stg_la_crime_data
      psycopg3 COPY streams CSV text directly into Postgres, bypassing
      SQLAlchemy row-by-row inserts. For 1M+ rows this is orders-of-magnitude
      faster than .to_sql(). We iterate over the Parquet file in batches via
      PyArrow's iter_batches() so we never materialise the full dataset in memory.

  STAGE 2 — PROMOTE  →  la_crime_data
      A single INSERT ... SELECT moves data from staging to production.
      ON CONFLICT (dr_no) DO NOTHING makes the pipeline idempotent: re-runs
      skip existing rows rather than erroring.

  STAGE 3 — TRUNCATE  →  stg_la_crime_data
      Always runs (even if Stage 2 fails) via try/finally, so staging is
      always clean for the next run.

Why stage at all instead of COPY directly to production?
---------------------------------------------------------
  If COPY fails halfway, the staging table is dirty but production is
  untouched. Once all rows land safely in staging, the promotion is one
  atomic SQL statement. Failures never leave production in a partial state.
"""

import io
import logging
import math
from pathlib import Path

import pandas as pd
import psycopg
import pyarrow.parquet as pq
from tqdm import tqdm

from pipeline.config import (
    COPY_BATCH_SIZE,
    DB_DSN_PSYCOPG,
    PRODUCTION_TABLE,
    STAGING_TABLE,
)

logger = logging.getLogger(__name__)


# ── Internal helpers ──────────────────────────────────────────────────────────


def _df_to_csv_buffer(df: pd.DataFrame) -> io.StringIO:
    """
    Serialise a DataFrame to a CSV StringIO buffer ready for Postgres COPY.
    """
    buf = io.StringIO()
    df.to_csv(
        buf,
        index=False,
        header=False,
        na_rep="\\N",
        date_format="%Y-%m-%d",
    )
    buf.seek(0)
    return buf


def _copy_chunk(cur: psycopg.Cursor, df: pd.DataFrame, table: str) -> None:
    """Stream one DataFrame chunk into `table` via psycopg3 COPY."""
    buf = _df_to_csv_buffer(df)
    cols = ", ".join(f'"{c}"' for c in df.columns)
    sql = f"COPY {table} ({cols}) FROM STDIN WITH (FORMAT CSV, NULL '\\N')"
    with cur.copy(sql) as copy:
        copy.write(buf.read())


def _promote_staging(conn: psycopg.Connection) -> tuple[int, int]:
    """
    INSERT staging rows into production (skipping duplicate dr_no).
    Returns (inserted_count, skipped_count).
    """
    with conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*) FROM {STAGING_TABLE}")
        stg_count: int = cur.fetchone()[0]

        cur.execute(f"SELECT COUNT(*) FROM {PRODUCTION_TABLE}")
        before: int = cur.fetchone()[0]

        cur.execute(f"""
            INSERT INTO {PRODUCTION_TABLE}
            SELECT * FROM {STAGING_TABLE}
            ON CONFLICT (dr_no) DO NOTHING
        """)

        cur.execute(f"SELECT COUNT(*) FROM {PRODUCTION_TABLE}")
        after: int = cur.fetchone()[0]

    inserted = after - before
    skipped = stg_count - inserted
    return inserted, skipped


# ── Public entry point ────────────────────────────────────────────────────────


def load(
    parquet_path: Path,
    dsn: str = DB_DSN_PSYCOPG,
    batch_size: int = COPY_BATCH_SIZE,
) -> None:
    """
    Load a clean Parquet file into Postgres.

    Uses PyArrow's ParquetFile.iter_batches() so memory stays bounded
    regardless of how large the file grows over time.
    """
    pf = pq.ParquetFile(parquet_path)
    total_rows = pf.metadata.num_rows
    total_batches = math.ceil(total_rows / batch_size)

    logger.info(
        "Loading %d rows from %s (%d batches of %d)",
        total_rows,
        parquet_path.name,
        total_batches,
        batch_size,
    )

    with psycopg.connect(dsn) as conn:
        # ── Stage 1: COPY → staging ───────────────────────────────────────────
        with conn.cursor() as cur:
            batches = pf.iter_batches(batch_size=batch_size)
            for batch in tqdm(
                batches, total=total_batches, desc="COPY → staging", unit="batch"
            ):
                df = batch.to_pandas(types_mapper=pd.ArrowDtype)
                _copy_chunk(cur, df, STAGING_TABLE)

        conn.commit()
        logger.info("Stage 1 complete — all rows in staging")

        # ── Stage 2: promote; Stage 3: truncate (always, even on failure) ─────
        try:
            logger.info("Stage 2 — promoting staging → production")
            inserted, skipped = _promote_staging(conn)
            conn.commit()
            logger.info(
                "Stage 2 complete — inserted: %d  |  skipped (duplicate dr_no): %d",
                inserted,
                skipped,
            )
        finally:
            with conn.cursor() as cur:
                cur.execute(f"TRUNCATE TABLE {STAGING_TABLE}")
            conn.commit()
            logger.info("Stage 3 complete — staging truncated")

