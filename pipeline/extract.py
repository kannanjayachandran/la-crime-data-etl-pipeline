"""
extract.py — Download the LA Crime CSV and write raw Parquet partitions.

Steps:
  1. Stream-download the CSV from source URL (skipped if already cached).
  2. Parse it in chunks using explicit PyArrow-backed dtypes.
  3. Write each chunk as a numbered Parquet partition under PROCESSED_DIR.
"""

from pathlib import Path

import pandas as pd
import pyarrow as pa
import requests
from tqdm import tqdm

from .config import (
    CHUNK_SIZE,
    DATA_URL,
    PART_DIGIT,
    PART_PREFIX,
    PROCESSED_DIR,
    RAW_CSV,
    RAW_DIR,
)

# Schema
# ArrowDtype for zero-copy Parquet writes and avoiding object columns
DTYPES: dict[str, pd.ArrowDtype] = {
    # Identification
    "DR_NO": pd.ArrowDtype(pa.int32()),
    # Dates kept as strings here; parsed to timestamps in transform step
    "Date Rptd": pd.ArrowDtype(pa.utf8()),
    "DATE OCC": pd.ArrowDtype(pa.utf8()),
    "TIME OCC": pd.ArrowDtype(pa.int16()),  # 0000–2359
    # Geography
    "AREA": pd.ArrowDtype(pa.uint8()),  # 1–21
    "AREA NAME": pd.ArrowDtype(pa.utf8()),
    "Rpt Dist No": pd.ArrowDtype(pa.int32()),
    # Classification
    "Part 1-2": pd.ArrowDtype(pa.int8()),
    "Crm Cd": pd.ArrowDtype(pa.int16()),
    "Crm Cd Desc": pd.ArrowDtype(pa.utf8()),
    "Mocodes": pd.ArrowDtype(pa.utf8()),
    # Victim
    "Vict Age": pd.ArrowDtype(pa.int8()),  # 0 = unknown; nulled in transform
    "Vict Sex": pd.ArrowDtype(pa.utf8()),
    "Vict Descent": pd.ArrowDtype(pa.utf8()),
    # Premises
    "Premis Cd": pd.ArrowDtype(pa.int16()),
    "Premis Desc": pd.ArrowDtype(pa.utf8()),
    # Weapon (sparse)
    "Weapon Used Cd": pd.ArrowDtype(pa.int16()),
    "Weapon Desc": pd.ArrowDtype(pa.utf8()),
    # Status
    "Status": pd.ArrowDtype(pa.utf8()),
    "Status Desc": pd.ArrowDtype(pa.utf8()),
    # Secondary crime codes (increasingly sparse toward Crm Cd 4)
    "Crm Cd 1": pd.ArrowDtype(pa.int16()),
    "Crm Cd 2": pd.ArrowDtype(pa.int16()),
    "Crm Cd 3": pd.ArrowDtype(pa.int16()),
    "Crm Cd 4": pd.ArrowDtype(pa.int16()),
    # Location
    "LOCATION": pd.ArrowDtype(pa.utf8()),
    "Cross Street": pd.ArrowDtype(pa.utf8()),
    "LAT": pd.ArrowDtype(pa.float32()),
    "LON": pd.ArrowDtype(pa.float32()),
}

_DOWNLOAD_CHUNK = 512 * 1024  # 512 KB per write


def download_csv(
    url: str = DATA_URL,
    out_dir: Path = RAW_DIR,
) -> Path:
    """Stream-download the CSV to `out_dir` and return its path."""
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / RAW_CSV

    with requests.get(url, stream=True, timeout=(120, 300)) as response:
        response.raise_for_status()

        # Content-Length is optional, tqdm shows an unbounded bar if absent
        total_bytes = int(response.headers.get("Content-Length", 0)) or None
        with (
            out_path.open("wb") as f,
            tqdm(
                total=total_bytes,
                unit="B",
                unit_scale=True,
                unit_divisor=1024,
                desc="downlaoding",
            ) as bar,
        ):
            for chunk in response.iter_content(chunk_size=_DOWNLOAD_CHUNK):
                if not chunk:
                    continue
                f.write(chunk)
                bar.update(len(chunk))

    return out_path


def extract(
    url: str = DATA_URL,
    raw_dir: Path = RAW_DIR,
    out_dir: Path = PROCESSED_DIR,
    chunk_size: int = CHUNK_SIZE,
) -> list[Path]:
    """
    Ensure the CSV is on disk, then write each chunk as a Parquet partition.
    Idempotent: skips partitions that already exist on disk.
    Returns a sorted list of Parquet paths that were written (or already existed).
    """
    raw_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)

    csv_path = raw_dir / RAW_CSV

    # Only download if the raw CSV is missing
    if not csv_path.exists():
        csv_path = download_csv(url=url, out_dir=raw_dir)

    reader = pd.read_csv(  # type: ignore[call-overload]
        csv_path,
        dtype=DTYPES,
        dtype_backend="pyarrow",
        engine="c",  # only C engine supports chunk size
        chunksize=chunk_size,
    )

    written: list[Path] = []

    for i, chunk in enumerate(tqdm(reader, desc="Extracting", unit="chunk")):
        if chunk.empty:
            continue
        out_path = out_dir / f"{PART_PREFIX}{i:0{PART_DIGIT}d}.parquet"

        # idempotency: Skip already-written partitions so re-runs are cheap
        if out_path.exists():
            written.append((out_path))
            continue
        chunk.to_parquet(out_path, engine="pyarrow", index=False)
        written.append(out_path)

    return sorted(written)
