-- =============================================================================
-- Deliverable 4: Flatten JSON Redemptions -> Quarantine, Staging, Current, & Joins
-- Expects a 1-row temp table: _run_params(feed_date DATE)
-- Incremental & idempotent per feed_date.
--
-- Cloud translation note (see docs/cloud_translation.md):
--   DuckDB   : CROSS JOIN UNNEST(CAST(json_extract(raw_json, '$.redemptions') AS JSON[]))
--   Snowflake: LATERAL FLATTEN(input => payload:redemptions)
--   BigQuery : CROSS JOIN UNNEST(JSON_QUERY_ARRAY(payload, '$.redemptions'))
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. Evaluate raw JSON lines & unnest each member's redemptions array
-- -----------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _redemption_evaluated AS
WITH raw_batch AS (
    SELECT
        r.feed_date,
        r.source_file,
        r.line_number,
        r.raw_json,
        r.ingested_at,
        json_valid(r.raw_json) AS is_valid_json
    FROM raw_redemption_payloads r
    WHERE r.feed_date = (SELECT feed_date FROM _run_params)
),

-- Branch A: malformed JSON lines or missing/non-array "redemptions" field
bad_payloads AS (
    SELECT
        feed_date,
        source_file,
        line_number,
        CASE
            WHEN is_valid_json THEN NULLIF(trim(json_extract_string(raw_json, '$.member_id')), '')
        END AS member_id,
        CAST(NULL AS VARCHAR) AS txn_id,
        CAST(NULL AS DATE)    AS txn_date,
        CAST(NULL AS VARCHAR) AS partner,
        CAST(NULL AS INTEGER) AS miles_redeemed,
        CAST(NULL AS VARCHAR) AS status,
        raw_json              AS raw_payload,
        ingested_at,
        CASE
            WHEN NOT is_valid_json THEN 'INVALID_JSON_PAYLOAD'
            ELSE 'INVALID_REDEMPTIONS_ARRAY'
        END AS error_reason,
        1 AS exact_dup_rn
    FROM raw_batch
    WHERE NOT is_valid_json
       OR json_type(json_extract(raw_json, '$.redemptions')) IS DISTINCT FROM 'ARRAY'
),

-- Branch B: valid JSON objects with a "redemptions" array (empty arrays yield 0 rows cleanly)
flattened AS (
    SELECT
        b.feed_date,
        b.source_file,
        b.line_number,
        b.ingested_at,
        NULLIF(trim(json_extract_string(b.raw_json, '$.member_id')), '')      AS member_id,
        NULLIF(trim(json_extract_string(u.txn, '$.txn_id')), '')              AS txn_id,
        NULLIF(trim(json_extract_string(u.txn, '$.txn_date')), '')            AS txn_date_str,
        NULLIF(trim(json_extract_string(u.txn, '$.partner')), '')             AS partner,
        NULLIF(trim(json_extract_string(u.txn, '$.miles_redeemed')), '')      AS miles_str,
        NULLIF(upper(trim(json_extract_string(u.txn, '$.status'))), '')       AS status,
        CAST(u.txn AS VARCHAR)                                                AS raw_payload
    FROM raw_batch b
    CROSS JOIN UNNEST(CAST(json_extract(b.raw_json, '$.redemptions') AS JSON[])) AS u(txn)
    WHERE b.is_valid_json
      AND json_type(json_extract(b.raw_json, '$.redemptions')) = 'ARRAY'
),

typed AS (
    SELECT
        f.*,
        CASE WHEN regexp_full_match(f.txn_date_str, '[0-9]{8}')
             THEN CAST(try_strptime(f.txn_date_str, '%Y%m%d') AS DATE) END AS txn_date,
        CASE WHEN regexp_full_match(f.miles_str, '-?[0-9]+')
             THEN TRY_CAST(f.miles_str AS INTEGER) END AS miles_redeemed,
        -- Distinguish exact duplicate resends from conflicting duplicate txn_ids in one batch
        COUNT(DISTINCT f.raw_payload) OVER (PARTITION BY f.txn_id) AS distinct_payloads_per_txn,
        ROW_NUMBER() OVER (
            PARTITION BY f.txn_id, f.raw_payload
            ORDER BY f.line_number
        ) AS exact_dup_rn
    FROM flattened f
),

validated_txns AS (
    SELECT
        t.feed_date,
        t.source_file,
        t.line_number,
        t.member_id,
        t.txn_id,
        t.txn_date,
        t.partner,
        t.miles_redeemed,
        t.status,
        t.raw_payload,
        t.ingested_at,
        NULLIF(
            concat_ws(
                '; ',
                CASE WHEN t.member_id IS NULL THEN 'MISSING_MEMBER_ID' END,
                CASE WHEN length(t.member_id) > 18 THEN 'MEMBER_ID_TOO_LONG' END,
                CASE WHEN t.txn_id IS NULL THEN 'MISSING_TXN_ID' END,
                CASE WHEN length(t.txn_id) > 64 THEN 'TXN_ID_TOO_LONG' END,
                CASE WHEN t.txn_date_str IS NULL THEN 'MISSING_TXN_DATE' END,
                CASE WHEN t.txn_date_str IS NOT NULL AND t.txn_date IS NULL THEN 'INVALID_TXN_DATE' END,
                CASE WHEN t.txn_date > t.feed_date THEN 'TXN_DATE_IN_FUTURE' END,
                CASE WHEN t.partner IS NULL THEN 'MISSING_PARTNER' END,
                CASE WHEN t.miles_redeemed IS NULL OR t.miles_redeemed <= 0 THEN 'INVALID_MILES_REDEEMED' END,
                CASE WHEN t.status IS NULL OR t.status NOT IN ('COMPLETED', 'PENDING', 'CANCELLED') THEN 'INVALID_STATUS' END,
                CASE WHEN t.txn_id IS NOT NULL AND t.distinct_payloads_per_txn > 1 THEN 'DUPLICATE_TXN_ID_IN_BATCH' END
            ),
            ''
        ) AS error_reason,
        t.exact_dup_rn
    FROM typed t
)

SELECT * FROM bad_payloads
UNION ALL
SELECT * FROM validated_txns;

-- -----------------------------------------------------------------------------
-- 2. Idempotent reload into quarantine_redemptions & stg_redemptions for feed_date
-- -----------------------------------------------------------------------------
DELETE FROM quarantine_redemptions
WHERE feed_date = (SELECT feed_date FROM _run_params);

DELETE FROM stg_redemptions
WHERE feed_date = (SELECT feed_date FROM _run_params);

INSERT INTO quarantine_redemptions (
    feed_date,
    source_file,
    line_number,
    member_id,
    txn_id,
    raw_payload,
    error_reason,
    quarantined_at
)
SELECT
    feed_date,
    source_file,
    line_number,
    member_id,
    txn_id,
    raw_payload,
    error_reason,
    CAST(current_timestamp AT TIME ZONE 'UTC' AS TIMESTAMP)
FROM _redemption_evaluated
WHERE error_reason IS NOT NULL;

INSERT INTO stg_redemptions (
    txn_id,
    member_id,
    feed_date,
    txn_date,
    partner,
    miles_redeemed,
    status,
    source_file,
    ingested_at
)
SELECT
    txn_id,
    member_id,
    feed_date,
    txn_date,
    partner,
    miles_redeemed,
    status,
    source_file,
    ingested_at
FROM _redemption_evaluated
WHERE error_reason IS NULL
  AND exact_dup_rn = 1;

DROP TABLE _redemption_evaluated;

-- -----------------------------------------------------------------------------
-- 3. Incremental latest-record-wins upsert into redemptions_current
--    Handles status transitions (e.g., RX10092: PENDING -> COMPLETED) without
--    double-counting miles, and stays safe even on out-of-order reruns.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE TEMP TABLE _redemption_updates AS
WITH batch_txns AS (
    SELECT DISTINCT txn_id
    FROM stg_redemptions
    WHERE feed_date = (SELECT feed_date FROM _run_params)
)
SELECT
    s.txn_id,
    s.member_id,
    s.txn_date,
    s.partner,
    s.miles_redeemed,
    s.status,
    s.feed_date AS last_feed_date,
    CAST(current_timestamp AT TIME ZONE 'UTC' AS TIMESTAMP) AS updated_at
FROM stg_redemptions s
INNER JOIN batch_txns b
  ON s.txn_id = b.txn_id
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY s.txn_id
    ORDER BY s.feed_date DESC, s.ingested_at DESC
) = 1;

DELETE FROM redemptions_current
WHERE txn_id IN (SELECT txn_id FROM _redemption_updates);

INSERT INTO redemptions_current (
    txn_id,
    member_id,
    txn_date,
    partner,
    miles_redeemed,
    status,
    last_feed_date,
    updated_at
)
SELECT
    txn_id,
    member_id,
    txn_date,
    partner,
    miles_redeemed,
    status,
    last_feed_date,
    updated_at
FROM _redemption_updates;

DROP TABLE _redemption_updates;

-- -----------------------------------------------------------------------------
-- 4. Gold Analytical Views: Join Flattened Redemptions Back to Member Profiles
--
-- Join strategy notes (Deliverable 4):
--   1. Join against unified members_current on member_id (not UNION ALL across
--      N per-country tables, and never on member_name).
--   2. Use LEFT JOIN + is_orphan_member flag so valid partner mileage
--      transactions are never silently dropped when a member arrives late or
--      was quarantined (e.g., member_id 999999 and quarantined 223458).
--   3. Current-state vs point-in-time attribution: joining to members_current
--      attributes a moved member's miles to their current country (e.g., Elena
--      223457 -> IND). If historical country attribution is required, join to
--      an SCD Type 2 member history table on txn_date instead.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE VIEW vw_member_redemptions AS
SELECT
    r.txn_id,
    r.member_id,
    r.txn_date,
    r.partner,
    r.miles_redeemed,
    r.status,
    r.last_feed_date,
    m.member_name,
    m.country_code,
    m.tier_code,
    m.is_active,
    m.stale_member,
    (m.member_id IS NULL) AS is_orphan_member
FROM redemptions_current r
LEFT JOIN members_current m
  ON r.member_id = m.member_id;

CREATE OR REPLACE VIEW vw_member_redemption_summary AS
SELECT
    member_id,
    member_name,
    country_code,
    tier_code,
    is_orphan_member,
    COUNT(*)                                                                AS total_txns,
    COALESCE(SUM(miles_redeemed) FILTER (WHERE status = 'COMPLETED'), 0)    AS completed_miles,
    COALESCE(SUM(miles_redeemed) FILTER (WHERE status = 'PENDING'),   0)    AS pending_miles,
    COALESCE(SUM(miles_redeemed) FILTER (WHERE status = 'CANCELLED'), 0)    AS cancelled_miles,
    MAX(txn_date)                                                           AS last_redemption_date
FROM vw_member_redemptions
GROUP BY
    member_id,
    member_name,
    country_code,
    tier_code,
    is_orphan_member;