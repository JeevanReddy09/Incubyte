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

-- VALID ROWS GO INTO STG AND INVALID ROWS GO INTO QUARITINE WITHOUT FAILING THE RUN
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