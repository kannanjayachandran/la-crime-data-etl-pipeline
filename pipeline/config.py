"""
config.py — Pipeline configurations
"""

import os
from pathlib import Path

# Paths
BASE_DIR = Path(__file__).parent.parent
DATA_DIR = BASE_DIR / "data"

RAW_DIR = DATA_DIR / "raw"  # Raw CSV
PROCESSED_DIR = DATA_DIR / "staging"  # Partitioned parquet files

SQL_DIR = BASE_DIR / "sql"

# Data source
DATA_URL: str = os.getenv(
    "DATA_URL",
    "https://data.lacity.org/api/views/2nrs-mtv8/rows.csv?accessType=DOWNLOAD",
)

# Filenames / Naming
RAW_CSV = "raw_crimes.csv"
PART_PREFIX = "part_"
PART_DIGIT = 4

# Download / chunking
DOWNLOAD_CHUNK = 256 * 1024  # 256 KB per write
CHUNK_SIZE: int = int(os.getenv("CHUNK_SIZE", 200_000))

# Rows per COPY batch when writing to Postgres
COPY_BATCH_SIZE: int = int(os.getenv("COPY_BATCH_SIZE", 100_000))


# Database
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "la_crimes")
DB_USER = os.getenv("DB_USER", "pipeline_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "pipeline_pass")

# psycopg3 libpq-style DSN (used for COPY operations)
DB_DSN_PSYCOPG = (
    f"host={DB_HOST} port={DB_PORT} dbname={DB_NAME} "
    f"user={DB_USER} password={DB_PASSWORD}"
)

# SQLAlchemy URL (used for validation queries)
DB_DSN_SA = (
    f"postgresql+psycopg://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)

# Rows per CSV chunk.  200 000 rows × ~28 cols
CHUNK_SIZE: int = 200_000

# Rows per COPY batch when writing to Postgres.
COPY_BATCH_SIZE: int = 100_000

# Table names
STAGING_TABLE = "stg_la_crime_data"
PRODUCTION_TABLE = "la_crime_data"
