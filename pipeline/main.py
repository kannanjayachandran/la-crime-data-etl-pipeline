"""
main.py — Entry point for the LA Crime ETL pipeline.

Run:
    python -m pipeline.main
"""

import logging
import sys
import time

from pipeline.extract import extract
from pipeline.load import load
from pipeline.transform import transform

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


def _hms(seconds: float) -> str:
    """Format elapsed seconds as H:MM:SS."""
    h, rem = divmod(int(seconds), 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}"


def main() -> None:
    pipeline_start = time.monotonic()
    logger.info("━━━ Pipeline start ━━━")

    try:
        # ── Extract ───────────────────────────────────────────────────────────
        t0 = time.monotonic()
        parquet_parts = extract()
        logger.info(
            "Extract done — %d partitions  (%s)",
            len(parquet_parts),
            _hms(time.monotonic() - t0),
        )

        # ── Transform ─────────────────────────────────────────────────────────
        t0 = time.monotonic()
        clean_path = transform()
        logger.info(
            "Transform done — output: %s  (%s)",
            clean_path.name,
            _hms(time.monotonic() - t0),
        )

        # ── Load ──────────────────────────────────────────────────────────────
        t0 = time.monotonic()
        load(parquet_path=clean_path)
        logger.info("Load done  (%s)", _hms(time.monotonic() - t0))

    except FileNotFoundError as e:
        logger.error("Pipeline aborted — file not found: %s", e)
        sys.exit(1)
    except Exception as e:
        logger.exception("Pipeline aborted — unexpected error: %s", e)
        sys.exit(1)

    logger.info(
        "━━━ Pipeline complete — total time: %s ━━━",
        _hms(time.monotonic() - pipeline_start),
    )


if __name__ == "__main__":
    main()
