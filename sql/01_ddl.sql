-- =============================================================================
-- Deliverable 1: DDL for Raw/Landing, Reference, Quarantine, Staging, & Target
-- Engine: Standard SQL (executed locally in DuckDB; portable to Snowflake or other Cloud Warehouse)
-- =============================================================================
-- -----------------------------------------------------------------------------
-- 1. REFERENCE LAYER
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ref_country_codes (
    raw_code      VARCHAR(10)  PRIMARY KEY,
    iso3_code     CHAR(3)      NOT NULL,
    country_name  VARCHAR(100) NOT NULL,
    target_table  VARCHAR(64)  NOT NULL
);

-- -----------------------------------------------------------------------------
-- 2. RAW / LANDING LAYER (Append-Only — nothing fails at ingestion)
-- -----------------------------------------------------------------------------
-- Stores every line of the daily flat file verbatim with load metadata.

-- Primary key chosen to keep the ingestion idempotent and handle duplicates and errors 
-- without corrupting downstream layers
CREATE TABLE IF NOT EXISTS raw_member_lines (
    feed_date    DATE         NOT NULL,
    source_file  VARCHAR(255) NOT NULL,
    line_number  INTEGER      NOT NULL,
    raw_line     VARCHAR      NOT NULL,
    ingested_at  TIMESTAMP    NOT NULL,
    PRIMARY KEY (feed_date, source_file, line_number)
);
-- Stores one NDJSON redemption payload per row verbatim.
-- Snowflake equivalent: raw_json VARIANT (loaded via COPY INTO) or VARCHAR + TRY_PARSE_JSON.
CREATE TABLE IF NOT EXISTS raw_redemption_payloads (
    feed_date    DATE         NOT NULL,
    source_file  VARCHAR(255) NOT NULL,
    line_number  INTEGER      NOT NULL,
    raw_json     VARCHAR      NOT NULL,
    ingested_at  TIMESTAMP    NOT NULL,
    PRIMARY KEY (feed_date, source_file, line_number)
);


-- -----------------------------------------------------------------------------
-- 3. QUARANTINE LAYER
-- -----------------------------------------------------------------------------

-- VALID ROWS GO INTO STG AND INVALID ROWS GO INTO QUARANTINE WITHOUT FAILING THE RUN
-- WHEN THERE ARE BILLIONS OF ROWS IN PRODUCTION
CREATE TABLE IF NOT EXISTS quarantine_members (
    feed_date       DATE         NOT NULL,
    source_file     VARCHAR(255) NOT NULL,
    line_number     INTEGER      NOT NULL,
    raw_line        VARCHAR      NOT NULL,
    error_reason    VARCHAR      NOT NULL,
    quarantined_at  TIMESTAMP    NOT NULL,
    PRIMARY KEY (feed_date, source_file, line_number)
);

CREATE TABLE IF NOT EXISTS quarantine_redemptions (
    feed_date       DATE         NOT NULL,
    source_file     VARCHAR(255) NOT NULL,
    line_number     INTEGER      NOT NULL,
    member_id       VARCHAR(18),
    txn_id          VARCHAR(64),
    raw_payload     VARCHAR      NOT NULL,
    error_reason    VARCHAR      NOT NULL,
    quarantined_at  TIMESTAMP    NOT NULL
);

-- -----------------------------------------------------------------------------
-- 4. STAGING LAYER (Silver — typed, validated, derived columns, historical)
-- -----------------------------------------------------------------------------
-- Note on key design:
-- The source spec marks Member_Name as Key Column = Y, which breaks when two
-- members share a name (e.g., two "Elena"s) and contradicts the JSON feed join
-- key ("member_id"). We enforce member_id as the primary key.
-- post_code is VARCHAR(10) rather than INT(5) to preserve leading zeros and
-- alphanumeric postal codes (e.g., Canada/UK) once present in the feed.
CREATE TABLE IF NOT EXISTS stg_members (
    member_id         VARCHAR(18)  NOT NULL,
    member_name       VARCHAR(255) NOT NULL,
    enrollment_date   DATE         NOT NULL,
    last_flight_date  DATE,
    tier_code         VARCHAR(5),
    agent_name        VARCHAR(255),
    state             VARCHAR(5),
    raw_country       VARCHAR(5),
    country_code      CHAR(3)      NOT NULL,
    post_code         VARCHAR(10),
    dob               DATE,
    is_active         CHAR(1),
    age               INTEGER,
    stale_member      BOOLEAN,
    warnings          VARCHAR,
    feed_date         DATE         NOT NULL,
    source_file       VARCHAR(255) NOT NULL,
    line_number       INTEGER      NOT NULL,
    ingested_at       TIMESTAMP    NOT NULL,
    PRIMARY KEY (member_id, feed_date)
);
-- Flattened redemption feed: 1 row per (txn_id, feed_date) to preserve status history.
CREATE TABLE IF NOT EXISTS stg_redemptions (
    txn_id          VARCHAR(64)  NOT NULL,
    member_id       VARCHAR(18)  NOT NULL,
    feed_date       DATE         NOT NULL,
    txn_date        DATE         NOT NULL,
    partner         VARCHAR(100) NOT NULL,
    miles_redeemed  INTEGER      NOT NULL,
    status          VARCHAR(20)  NOT NULL,
    source_file     VARCHAR(255) NOT NULL,
    ingested_at     TIMESTAMP    NOT NULL,
    PRIMARY KEY (txn_id, feed_date)
);

-- -----------------------------------------------------------------------------
-- 5. TARGET / GOLD LAYER
-- -----------------------------------------------------------------------------
-- Unified current-state table ("latest record wins" per member_id).
-- Snowflake production equivalent: add CLUSTER BY (country_code, member_id)
-- and expose per-country views over this table to avoid cross-table deletes.
CREATE TABLE IF NOT EXISTS members_current (
    member_id         VARCHAR(18)  PRIMARY KEY,
    member_name       VARCHAR(255) NOT NULL,
    enrollment_date   DATE         NOT NULL,
    last_flight_date  DATE,
    tier_code         VARCHAR(5),
    agent_name        VARCHAR(255),
    state             VARCHAR(5),
    country_code      CHAR(3)      NOT NULL,
    post_code         VARCHAR(10),
    dob               DATE,
    is_active         CHAR(1),
    age               INTEGER,
    stale_member      BOOLEAN,
    last_feed_date    DATE         NOT NULL,
    updated_at        TIMESTAMP    NOT NULL
);
-- Latest state per redemption transaction (handles PENDING -> COMPLETED updates).
CREATE TABLE IF NOT EXISTS redemptions_current (
    txn_id          VARCHAR(64)  PRIMARY KEY,
    member_id       VARCHAR(18)  NOT NULL,
    txn_date        DATE         NOT NULL,
    partner         VARCHAR(100) NOT NULL,
    miles_redeemed  INTEGER      NOT NULL,
    status          VARCHAR(20)  NOT NULL,
    last_feed_date  DATE         NOT NULL,
    updated_at      TIMESTAMP    NOT NULL
);
-- Per-country target tables (matching ref_country_codes.target_table).
-- Synced from members_current so country moves never leave stale copies behind.
CREATE TABLE IF NOT EXISTS table_usa (
    member_id         VARCHAR(18)  PRIMARY KEY,
    member_name       VARCHAR(255) NOT NULL,
    enrollment_date   DATE         NOT NULL,
    last_flight_date  DATE,
    tier_code         VARCHAR(5),
    agent_name        VARCHAR(255),
    state             VARCHAR(5),
    country_code      CHAR(3)      NOT NULL,
    post_code         VARCHAR(10),
    dob               DATE,
    is_active         CHAR(1),
    age               INTEGER,
    stale_member      BOOLEAN,
    last_feed_date    DATE         NOT NULL,
    updated_at        TIMESTAMP    NOT NULL
);
CREATE TABLE IF NOT EXISTS table_india (
    member_id         VARCHAR(18)  PRIMARY KEY,
    member_name       VARCHAR(255) NOT NULL,
    enrollment_date   DATE         NOT NULL,
    last_flight_date  DATE,
    tier_code         VARCHAR(5),
    agent_name        VARCHAR(255),
    state             VARCHAR(5),
    country_code      CHAR(3)      NOT NULL,
    post_code         VARCHAR(10),
    dob               DATE,
    is_active         CHAR(1),
    age               INTEGER,
    stale_member      BOOLEAN,
    last_feed_date    DATE         NOT NULL,
    updated_at        TIMESTAMP    NOT NULL
);
CREATE TABLE IF NOT EXISTS table_australia (
    member_id         VARCHAR(18)  PRIMARY KEY,
    member_name       VARCHAR(255) NOT NULL,
    enrollment_date   DATE         NOT NULL,
    last_flight_date  DATE,
    tier_code         VARCHAR(5),
    agent_name        VARCHAR(255),
    state             VARCHAR(5),
    country_code      CHAR(3)      NOT NULL,
    post_code         VARCHAR(10),
    dob               DATE,
    is_active         CHAR(1),
    age               INTEGER,
    stale_member      BOOLEAN,
    last_feed_date    DATE         NOT NULL,
    updated_at        TIMESTAMP    NOT NULL
);
CREATE TABLE IF NOT EXISTS table_philippines (
    member_id         VARCHAR(18)  PRIMARY KEY,
    member_name       VARCHAR(255) NOT NULL,
    enrollment_date   DATE         NOT NULL,
    last_flight_date  DATE,
    tier_code         VARCHAR(5),
    agent_name        VARCHAR(255),
    state             VARCHAR(5),
    country_code      CHAR(3)      NOT NULL,
    post_code         VARCHAR(10),
    dob               DATE,
    is_active         CHAR(1),
    age               INTEGER,
    stale_member      BOOLEAN,
    last_feed_date    DATE         NOT NULL,
    updated_at        TIMESTAMP    NOT NULL
);
CREATE TABLE IF NOT EXISTS table_canada (
    member_id         VARCHAR(18)  PRIMARY KEY,
    member_name       VARCHAR(255) NOT NULL,
    enrollment_date   DATE         NOT NULL,
    last_flight_date  DATE,
    tier_code         VARCHAR(5),
    agent_name        VARCHAR(255),
    state             VARCHAR(5),
    country_code      CHAR(3)      NOT NULL,
    post_code         VARCHAR(10),
    dob               DATE,
    is_active         CHAR(1),
    age               INTEGER,
    stale_member      BOOLEAN,
    last_feed_date    DATE         NOT NULL,
    updated_at        TIMESTAMP    NOT NULL
);
CREATE TABLE IF NOT EXISTS table_uk (
    member_id         VARCHAR(18)  PRIMARY KEY,
    member_name       VARCHAR(255) NOT NULL,
    enrollment_date   DATE         NOT NULL,
    last_flight_date  DATE,
    tier_code         VARCHAR(5),
    agent_name        VARCHAR(255),
    state             VARCHAR(5),
    country_code      CHAR(3)      NOT NULL,
    post_code         VARCHAR(10),
    dob               DATE,
    is_active         CHAR(1),
    age               INTEGER,
    stale_member      BOOLEAN,
    last_feed_date    DATE         NOT NULL,
    updated_at        TIMESTAMP    NOT NULL
);