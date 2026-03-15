# LA Crime Data Pipeline

An ETL pipeline that downloads the [LAPD Crime Data (2020–Present)](https://data.lacity.org/Public-Safety/Crime-Data-from-2020-to-Present/2nrs-mtv8)
dataset (~240 MB, 1M+ rows), converts it to Parquet, cleans it, and loads it into PostgreSQL.

**Key properties**

- Streaming download
- Chunked processing 
- Arrow-native types 
- `psycopg3` `COPY` for bulk loading  
- `staging` → `production` promotion pattern for safe, idempotent re-runs.

---

## Architecture

![Data flow](./Data_Flow.png)

```
[LAPD Open Data API]
        │
        ▼ stream download (512 KB chunks)
  data/raw/la_crime.csv           ← cached; skipped on re-runs
        │
        ▼ pd.read_csv (C engine, chunksize, ArrowDtype)
  data/staging/part_000.parquet
  data/staging/part_001.parquet   ← 6 partitions (~170 K rows each)
         ...
        │
        ▼ rename + date parse + vict_age null + dedup
  data/staging/crimes_clean.parquet   ← 1,004,894 rows
        │
        ▼ PyArrow iter_batches → psycopg3 COPY
  ┌─────────────────────┐
  │  stg_la_crime_data  │  ← no constraints, fast COPY target
  └──────────┬──────────┘
             │  INSERT INTO ... SELECT ... ON CONFLICT (dr_no) DO NOTHING
  ┌──────────▼──────────┐
  │    la_crime_data    │  ← PRIMARY KEY, indexes, query-facing
  └─────────────────────┘
             │
             ▼ TRUNCATE stg_la_crime_data (always, even on failure)
```

---

## Stack

| Tool | Version | Purpose |
|---|---|---|
| Python | 3.13 | Runtime |
| pandas | 3.x | DataFrame processing |
| PyArrow | 23.x | Arrow-native dtypes; Parquet read/write |
| psycopg3 | 3.x | PostgreSQL driver; COPY protocol for bulk load |
| UV | latest | Dependency management and virtual env |
| Docker + Compose | — | Containerised runtime |
| PostgreSQL | 18 | Database |
| pgcli | dev only | Interactive Postgres CLI |

---

## Quick Start

```bash
# 1. Clone and enter the project
git clone <repo-url>
cd la-crime-data-etl-pipeline

# 2. Create host-side data and log directories
mkdir -p data/raw data/processed logs

# 3. Build the pipeline image and start everything
docker compose up --build
```

Postgres starts first, the schema is created automatically from `sql/schema.sql`,
and the pipeline waits for the healthcheck before running.

To run detached and follow only the pipeline logs:

```bash
docker compose up --build -d
docker compose logs -f pipeline
```

---

## Connecting to the Database

The host port is mapped to **5433** to avoid conflicts with any local Postgres instance.

```bash
# From your host machine
pgcli -h localhost -p 5433 -U pipeline_user -d la_crimes

# Or directly inside the Postgres container (no pgcli needed on host)
docker exec -it la_crime_postgres psql -U pipeline_user -d la_crimes
```

Password: `pipeline_pass`

```sql
-- Sanity check
SELECT COUNT(*) FROM la_crime_data;
-- 1004894

SELECT dr_no, date_occ, area_name, crm_cd_desc, vict_age
FROM la_crime_data
LIMIT 10;
```

---

## Re-runs and Idempotency

The pipeline is safe to re-run:

- **Download**: skipped if `data/raw/la_crime.csv` already exists.
- **Extract**: skips partitions that already exist on disk.
- **Load**: `ON CONFLICT (dr_no) DO NOTHING` — existing rows are skipped, not duplicated.
- **Staging**: always truncated after promotion, even if promotion fails.

```bash
# Stop containers, keep Postgres data and host-mounted files
docker compose down

# Full reset — wipes Postgres volume (data/raw CSV and parquets on host are untouched)
docker compose down -v
```

---

## Project Structure

```
la-crime-data-etl-pipeline/
├── docker-compose.yml
├── Dockerfile
├── pyproject.toml
├── README.md
│
├── pipeline/
│   ├── __init__.py
│   ├── config.py       ← paths, DSN, and tunable constants (CHUNK_SIZE, COPY_BATCH_SIZE)
│   ├── extract.py      ← stream download + CSV → Parquet partitions
│   ├── transform.py    ← partitions → single clean Parquet
│   ├── load.py         ← clean Parquet → Postgres via psycopg3 COPY
│   └── main.py         ← orchestrator; timing and error handling
│
├── sql/
│   └── schema.sql      ← DDL for staging + production tables + indexes
│
├── data/
│   ├── raw/            ← la_crime.csv (cached after first download)
│   └── staging/        ← part_000.parquet … part_005.parquet, crimes_clean.parquet
│
└── logs/
    └── pipeline.log
```

---

## Design Decisions

### Why `engine='c'` with `dtype_backend='pyarrow'`?

`pd.read_csv(engine='pyarrow')` uses PyArrow's CSV reader, which does not support
`chunksize` — it reads the entire file into memory. The C engine supports chunked
iteration. `dtype_backend='pyarrow'` is independent of the engine choice: it tells
pandas to use Arrow-backed arrays for every column, which gives zero-copy Parquet
writes downstream.

### Why are date columns read as strings in extract?

`parse_dates` is soft-deprecated in pandas 2.x+ and behaves inconsistently with
the PyArrow backend. Date columns (`Date Rptd`, `DATE OCC`) are read as UTF-8
strings in extract and converted with `pd.to_datetime()` in transform — one
explicit, testable conversion point rather than implicit parser magic.

### Why staging → production instead of direct COPY?

A direct COPY into production holds the table in a partial state if the load
fails halfway. The staging pattern keeps production untouched until all rows
are safely loaded, then promotes in a single atomic `INSERT ... SELECT`.
The staging table is always truncated afterward (in a `finally` block) so the
next run starts clean regardless of whether promotion succeeded or failed.

---

## Sample Pipeline Output

```
2026-03-15 14:32:52  INFO  __main__ — ━━━ Pipeline start ━━━

Downloading: 100%|██████████| 241M/241M [00:14<00:00, 16.9MB/s]
Extracting:  100%|██████████| 6/6 [00:15<00:00, 2.57s/chunk]

2026-03-15 14:33:07  INFO  __main__ — Extract done — 6 partitions  (0:00:15)

Transforming: 100%|██████████| 6/6 [00:00<00:00, 7.31file/s]

2026-03-15 14:33:08  INFO  transform — Combined 1004894 rows before deduplication
2026-03-15 14:33:08  INFO  transform — No duplicate dr_no rows found
2026-03-15 14:33:09  INFO  __main__ — Transform done — output: crimes_clean.parquet  (0:00:01)

COPY → staging: 100%|██████████| 11/11 [00:23<00:00, 2.15s/batch]

2026-03-15 14:33:33  INFO  load — Stage 1 complete — all rows in staging
2026-03-15 14:33:33  INFO  load — Stage 2 — promoting staging → production
2026-03-15 14:34:07  INFO  load — Stage 2 complete — inserted: 1004894  |  skipped: 0
2026-03-15 14:34:07  INFO  load — Stage 3 complete — staging truncated
2026-03-15 14:34:07  INFO  __main__ — Load done  (0:00:57)

2026-03-15 14:34:07  INFO  __main__ — ━━━ Pipeline complete — total time: 0:01:15 ━━━
```