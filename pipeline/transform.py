"""
transform.py — Clean raw Parquet partitions and write a single processed file.

Transformations (in order):
  1. Column rename  →  consistent snake_case (Postgres-safe names)
  2. Date parsing   →  UTF-8 strings → Arrow date32 (ISO YYYY-MM-DD)
  3. vict_age fix   →  0 and negatives → NULL  (LAPD uses 0 for unknown age)
  4. Deduplication  →  keep first occurrence of each dr_no
"""

import logging
from pathlib import Path

import pandas as pd
import pyarrow as pa
from tqdm import tqdm

from pipeline.config import CHUNK_SIZE, PART_PREFIX, PROCESSED_DIR

logger = logging.getLogger(__name__)

# ── Column rename map (CSV header → snake_case) ───────────────────────────────

COLUMN_RENAME: dict[str, str] = {
    "DR_NO": "dr_no",
    "Date Rptd": "date_rptd",
    "DATE OCC": "date_occ",
    "TIME OCC": "time_occ",
    "AREA": "area",
    "AREA NAME": "area_name",
    "Rpt Dist No": "rpt_dist_no",
    "Part 1-2": "part_1_2",
    "Crm Cd": "crm_cd",
    "Crm Cd Desc": "crm_cd_desc",
    "Mocodes": "mocodes",
    "Vict Age": "vict_age",
    "Vict Sex": "vict_sex",
    "Vict Descent": "vict_descent",
    "Premis Cd": "premis_cd",
    "Premis Desc": "premis_desc",
    "Weapon Used Cd": "weapon_used_cd",
    "Weapon Desc": "weapon_desc",
    "Status": "status",
    "Status Desc": "status_desc",
    "Crm Cd 1": "crm_cd_1",
    "Crm Cd 2": "crm_cd_2",
    "Crm Cd 3": "crm_cd_3",
    "Crm Cd 4": "crm_cd_4",
    "LOCATION": "location",
    "Cross Street": "cross_street",
    "LAT": "lat",
    "LON": "lon",
}

# Source CSV date format: "01/01/2020 12:00:00 AM"
_DATE_FMT = "%m/%d/%Y %I:%M:%S %p"


def _parse_date_col(series: pd.Series) -> pd.Series:
    """
    Parse a UTF-8 date column to Arrow date32.
    Unparseable values are coerced to NaT, then carried as null in date32.
    """
    return pd.to_datetime(series, format=_DATE_FMT, errors="coerce").astype(
        pd.ArrowDtype(pa.date32())
    )


def transform(
    raw_dir: Path = PROCESSED_DIR,
    out_dir: Path = PROCESSED_DIR,  # partitions and output coexist safely: glob only matches PART_PREFIX*.parquet
    chunk_size: int = CHUNK_SIZE,
) -> Path:
    """
    Read all Parquet partitions from `raw_dir`, apply transforms, write one
    clean Parquet file to `out_dir`. Returns the output path.
    """
    raw_dir = Path(raw_dir)  # guard against callers passing plain strings
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    pattern = f"{PART_PREFIX}*.parquet"
    raw_files = sorted(raw_dir.glob(pattern))
    if not raw_files:
        raise FileNotFoundError(
            f"No partitions found in {raw_dir} (pattern={pattern!r})"
        )

    logger.info("Transforming %d partitions from %s", len(raw_files), raw_dir)

    frames: list[pd.DataFrame] = []
    for path in tqdm(raw_files, desc="Transforming", unit="file"):
        df = pd.read_parquet(path, engine="pyarrow")

        # 1. Rename to snake_case
        df = df.rename(columns=COLUMN_RENAME)

        # 2. Parse date strings → Arrow date32
        df["date_rptd"] = _parse_date_col(df["date_rptd"])
        df["date_occ"] = _parse_date_col(df["date_occ"])

        # 3. Null out invalid victim ages (0 = LAPD unknown; negatives = bad data)
        df["vict_age"] = df["vict_age"].where(df["vict_age"].gt(0), other=pd.NA)

        frames.append(df)

    combined = pd.concat(frames, ignore_index=True)
    logger.info("Combined %d rows before deduplication", len(combined))

    # 4. Deduplicate on primary key
    before = len(combined)
    combined = combined.drop_duplicates(subset=["dr_no"], keep="first")
    dropped = before - len(combined)
    if dropped:
        logger.warning("Dropped %d duplicate dr_no rows", dropped)
    else:
        logger.info("No duplicate dr_no rows found")

    out_path = out_dir / "crimes_clean.parquet"
    combined.to_parquet(out_path, engine="pyarrow", index=False)

    logger.info("Transform complete — %d rows written to %s", len(combined), out_path)
    return out_path
