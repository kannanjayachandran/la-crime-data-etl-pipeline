-- =============================================================================
-- LA Crime Data Pipeline — Table Definitions
-- =============================================================================
--
-- Loaded automatically by Postgres on first container start via
-- /docker-entrypoint-initdb.d/  (see docker-compose.yml volume mount).
--
-- Two-tier design:
--   stg_la_crime_data  — no constraints, no indexes.  Fast COPY target.
--   la_crime_data      — primary key, indexes, query-facing table.
--
-- Type rationale:
--   SMALLINT     — maps to pandas int8/int16/uint8 (Postgres has no unsigned).
--   CHAR(1)      — single-character codes (vict_sex, vict_descent).
--   VARCHAR(2)   — two-character codes (status); VARCHAR avoids CHAR padding bugs.
--   TEXT         — free-text descriptions; no length limit needed.
--   DECIMAL(9,6) — lat/lon; 3 integer + 6 decimal digits covers LA bounds exactly.
--                  (Note: source is float32, so effective precision is ~7 sig figs.)
-- =============================================================================


-- -----------------------------------------------------------------------------
-- Staging table
-- No constraints, no indexes — fast COPY target.
-- Truncated by the pipeline after each successful promotion to production.
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS stg_la_crime_data (
    dr_no           INTEGER,
    date_rptd       DATE,
    date_occ        DATE,
    time_occ        SMALLINT,
    area            SMALLINT,
    area_name       VARCHAR(50),
    rpt_dist_no     INTEGER,
    part_1_2        SMALLINT,
    crm_cd          SMALLINT,
    crm_cd_desc     TEXT,
    mocodes         TEXT,
    vict_age        SMALLINT,
    vict_sex        CHAR(1),
    vict_descent    CHAR(1),
    premis_cd       SMALLINT,
    premis_desc     TEXT,
    weapon_used_cd  SMALLINT,
    weapon_desc     TEXT,
    status          VARCHAR(2),     -- FIX: VARCHAR avoids silent space-padding on CHAR(2)
    status_desc     VARCHAR(50),
    crm_cd_1        SMALLINT,
    crm_cd_2        SMALLINT,
    crm_cd_3        SMALLINT,
    crm_cd_4        SMALLINT,
    location        TEXT,
    cross_street    TEXT,
    lat             DECIMAL(9, 6),
    lon             DECIMAL(9, 6)
);


-- -----------------------------------------------------------------------------
-- Production table
-- Primary key on dr_no prevents duplicates on pipeline re-runs.
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS la_crime_data (

    -- Identification
    dr_no           INTEGER         PRIMARY KEY,

    -- Temporal
    date_rptd       DATE,
    date_occ        DATE,
    time_occ        SMALLINT,           -- 0000–2359 (military time)

    -- Geography
    area            SMALLINT,           -- LAPD division code (1–21)
    area_name       VARCHAR(50),
    rpt_dist_no     INTEGER,

    -- Classification
    part_1_2        SMALLINT,
    crm_cd          SMALLINT,
    crm_cd_desc     TEXT,
    mocodes         TEXT,               -- space-separated MO code strings

    -- Victim (NULL = not recorded / unknown)
    vict_age        SMALLINT,
    vict_sex        CHAR(1),            -- M / F / X
    vict_descent    CHAR(1),            -- LAPD single-char descent codes

    -- Premises
    premis_cd       SMALLINT,
    premis_desc     TEXT,

    -- Weapon (NULL = no weapon recorded)
    weapon_used_cd  SMALLINT,
    weapon_desc     TEXT,

    -- Status
    status          VARCHAR(2),         -- FIX: VARCHAR(2) — AA / IC / JA / JO / CC / AO
    status_desc     VARCHAR(50),

    -- Secondary crime codes (increasingly sparse)
    crm_cd_1        SMALLINT,
    crm_cd_2        SMALLINT,
    crm_cd_3        SMALLINT,
    crm_cd_4        SMALLINT,

    -- Location
    location        TEXT,
    cross_street    TEXT,
    lat             DECIMAL(9, 6),
    lon             DECIMAL(9, 6)
);


-- -----------------------------------------------------------------------------
-- Indexes
-- Table is empty at init so these are instant to build.
-- The pipeline promotes via INSERT ... SELECT (not direct COPY), so Postgres
-- maintains these incrementally during promotion — no manual DROP/recreate needed.
-- -----------------------------------------------------------------------------

-- Time-series queries (crime trends, date range filters)
CREATE INDEX IF NOT EXISTS idx_date_occ
    ON la_crime_data (date_occ);

-- Geographic filtering (heatmaps, area aggregations)
CREATE INDEX IF NOT EXISTS idx_area
    ON la_crime_data (area);

-- Crime type lookups
CREATE INDEX IF NOT EXISTS idx_crm_cd
    ON la_crime_data (crm_cd);