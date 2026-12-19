-- =============================================================================
-- Deliverable 2 (+ Member Validations): Raw -> Quarantine & Staging (stg_members)
-- Expects a 1-row temp table: _run_params(feed_date DATE)
-- Idempotent per feed_date.
--
-- Validation severity split:
--   - Blocking errors (structure, mandatory fields, key uniqueness, country
--     routing, VARCHAR length bounds) -> quarantine_members.
--   - Non-blocking warnings on optional fields (DOB, Last_Flight_Date,
--     Tier_Code, Is_Active) -> keep the member in stg_members, set only the
--     bad optional field to NULL, and record the code in stg_members.warnings.
-- =============================================================================

CREATE OR REPLACE TEMP TABLE _member_evaluated AS
WITH raw_non_header AS (
    -- Exclude |H| header rows; keep everything else so malformed record types
    -- (e.g. missing leading pipe) are quarantined instead of silently dropped.
    SELECT
        r.feed_date,
        r.source_file,
        r.line_number,
        r.raw_line,
        r.ingested_at,
        starts_with(r.raw_line, '|D|') AS is_detail_record,
        string_split(r.raw_line, '|')  AS parts
    FROM raw_member_lines r
    WHERE r.feed_date = (SELECT feed_date FROM _run_params)
      AND NOT starts_with(r.raw_line, '|H|')
),

parsed AS (
    SELECT
        feed_date,
        source_file,
        line_number,
        raw_line,
        ingested_at,
        is_detail_record,
        len(parts) AS part_count,
        CASE WHEN is_detail_record AND len(parts) = 12 THEN NULLIF(trim(parts[3]),  '') END AS member_name,
        CASE WHEN is_detail_record AND len(parts) = 12 THEN NULLIF(trim(parts[4]),  '') END AS member_id,
        CASE WHEN is_detail_record AND len(parts) = 12 THEN NULLIF(trim(parts[5]),  '') END AS enroll_str,
        CASE WHEN is_detail_record AND len(parts) = 12 THEN NULLIF(trim(parts[6]),  '') END AS flight_str,
        CASE WHEN is_detail_record AND len(parts) = 12 THEN NULLIF(upper(trim(parts[7])),  '') END AS tier_raw,
        CASE WHEN is_detail_record AND len(parts) = 12 THEN NULLIF(trim(parts[8]),  '') END AS agent_name,
        CASE WHEN is_detail_record AND len(parts) = 12 THEN NULLIF(upper(trim(parts[9])),  '') END AS state,
        CASE WHEN is_detail_record AND len(parts) = 12 THEN NULLIF(upper(trim(parts[10])), '') END AS raw_country,
        CASE WHEN is_detail_record AND len(parts) = 12 THEN NULLIF(trim(parts[11]), '') END AS dob_str,
        CASE WHEN is_detail_record AND len(parts) = 12 THEN NULLIF(upper(trim(parts[12])), '') END AS active_raw
    FROM raw_non_header
),

-- Per-column date contract & DOB ambiguity:
-- The spec defines the file timestamp format (YYYYMMDD), not a uniform column format.
-- Enrollment_Date and Last_Flight_Date are YYYYMMDD, while DOB (03051985) is ambiguous
-- between MMDDYYYY and DDMMYYYY. Assumption: enforce per-column formats strictly
-- (Enrollment/Flight = YYYYMMDD, DOB = MMDDYYYY), never auto-guess ambiguous dates,
-- and rely on warning/quarantine-rate alerts to catch upstream format drift.
typed AS (
    SELECT
        p.*,
        CASE WHEN regexp_full_match(p.enroll_str, '[0-9]{8}')
             THEN CAST(try_strptime(p.enroll_str, '%Y%m%d') AS DATE) END AS enrollment_date,
        CASE WHEN regexp_full_match(p.flight_str, '[0-9]{8}')
             THEN CAST(try_strptime(p.flight_str, '%Y%m%d') AS DATE) END AS flight_parsed,
        CASE WHEN regexp_full_match(p.dob_str, '[0-9]{8}')
             THEN CAST(try_strptime(p.dob_str, '%m%d%Y') AS DATE) END AS dob_parsed,
        c.iso3_code AS country_code,
        -- Distinguish exact duplicate resends (same raw_line) from conflicting duplicates
        COUNT(DISTINCT p.raw_line) OVER (PARTITION BY p.member_id) AS distinct_lines_per_id,
        ROW_NUMBER() OVER (PARTITION BY p.member_id, p.raw_line ORDER BY p.line_number) AS exact_dup_rn
    FROM parsed p
    LEFT JOIN ref_country_codes c
      ON p.raw_country = c.raw_code
),

validated AS (
    SELECT
        t.*,
        -- Blocking errors -> quarantine_members
        NULLIF(
            concat_ws(
                '; ',
                CASE WHEN NOT t.is_detail_record THEN 'UNKNOWN_RECORD_TYPE' END,
                CASE WHEN t.is_detail_record AND t.part_count <> 12 THEN 'INVALID_COLUMN_COUNT' END,
                CASE WHEN t.is_detail_record AND t.part_count = 12 AND t.member_name IS NULL THEN 'MISSING_MEMBER_NAME' END,
                CASE WHEN t.is_detail_record AND t.part_count = 12 AND t.member_id IS NULL THEN 'MISSING_MEMBER_ID' END,
                CASE WHEN t.is_detail_record AND t.part_count = 12 AND t.enroll_str IS NULL THEN 'MISSING_ENROLLMENT_DATE' END,
                CASE WHEN t.is_detail_record AND t.part_count = 12 AND t.enroll_str IS NOT NULL AND t.enrollment_date IS NULL THEN 'INVALID_ENROLLMENT_DATE' END,
                CASE WHEN t.is_detail_record AND t.part_count = 12 AND t.enrollment_date > t.feed_date THEN 'ENROLLMENT_DATE_IN_FUTURE' END,
                CASE WHEN t.is_detail_record AND t.part_count = 12 AND length(t.member_id) > 18 THEN 'MEMBER_ID_TOO_LONG' END,
                CASE WHEN t.is_detail_record AND t.part_count = 12 AND length(t.member_name) > 255 THEN 'MEMBER_NAME_TOO_LONG' END,
                CASE WHEN t.is_detail_record AND t.part_count = 12 AND length(t.agent_name) > 255 THEN 'AGENT_NAME_TOO_LONG' END,
                CASE WHEN t.is_detail_record AND t.part_count = 12 AND length(t.state) > 5 THEN 'STATE_TOO_LONG' END,
                CASE WHEN t.is_detail_record AND t.part_count = 12 AND t.country_code IS NULL THEN 'UNKNOWN_COUNTRY_CODE' END,
                CASE WHEN t.is_detail_record AND t.part_count = 12 AND t.member_id IS NOT NULL AND t.distinct_lines_per_id > 1 THEN 'DUPLICATE_MEMBER_ID_IN_BATCH' END
            ),
            ''
        ) AS error_reason,

        -- Non-blocking optional-field warnings -> keep row in stg_members, null the bad field
        CASE
            WHEN t.dob_str IS NULL THEN NULL
            WHEN NOT regexp_full_match(t.dob_str, '[0-9]{8}') THEN 'DOB_INVALID_FORMAT'
            WHEN t.dob_parsed IS NULL THEN 'DOB_INVALID_DATE'
            WHEN t.dob_parsed > t.feed_date THEN 'DOB_IN_FUTURE'
            WHEN t.dob_parsed < DATE '1900-01-01' THEN 'DOB_IMPLAUSIBLE'
            WHEN t.enrollment_date IS NOT NULL AND t.dob_parsed > t.enrollment_date THEN 'DOB_AFTER_ENROLLMENT'
        END AS dob_warning,

        CASE
            WHEN t.flight_str IS NULL THEN NULL
            WHEN NOT regexp_full_match(t.flight_str, '[0-9]{8}') THEN 'FLIGHT_DATE_INVALID_FORMAT'
            WHEN t.flight_parsed IS NULL THEN 'FLIGHT_DATE_INVALID'
            WHEN t.flight_parsed > t.feed_date THEN 'FLIGHT_DATE_IN_FUTURE'
            WHEN t.enrollment_date IS NOT NULL AND t.flight_parsed < t.enrollment_date THEN 'FLIGHT_BEFORE_ENROLLMENT'
        END AS flight_warning,

        CASE
            WHEN t.tier_raw IS NOT NULL AND t.tier_raw NOT IN ('SLV', 'GLD', 'PLT') THEN 'INVALID_TIER_CODE'
        END AS tier_warning,

        CASE
            WHEN t.active_raw IS NOT NULL AND t.active_raw NOT IN ('A', 'I') THEN 'INVALID_ACTIVE_FLAG'
        END AS active_warning
    FROM typed t
)
SELECT
    v.*,
    CASE WHEN v.dob_warning    IS NULL THEN v.dob_parsed    END AS dob,
    CASE WHEN v.flight_warning IS NULL THEN v.flight_parsed END AS last_flight_date,
    CASE WHEN v.tier_warning   IS NULL THEN v.tier_raw      END AS tier_code,
    CASE WHEN v.active_warning IS NULL THEN v.active_raw    END AS is_active,
    NULLIF(
        concat_ws('; ', v.dob_warning, v.flight_warning, v.tier_warning, v.active_warning),
        ''
    ) AS warnings
FROM validated v;

-- Idempotent reload for this feed_date
DELETE FROM quarantine_members
WHERE feed_date = (SELECT feed_date FROM _run_params);

DELETE FROM stg_members
WHERE feed_date = (SELECT feed_date FROM _run_params);

-- 1. Route rows with blocking errors to quarantine_members
INSERT INTO quarantine_members (
    feed_date,
    source_file,
    line_number,
    raw_line,
    error_reason,
    quarantined_at
)
SELECT
    feed_date,
    source_file,
    line_number,
    raw_line,
    error_reason,
    CAST(current_timestamp AT TIME ZONE 'UTC' AS TIMESTAMP)
FROM _member_evaluated
WHERE error_reason IS NOT NULL;

-- 2. Load valid (and warned) rows to stg_members with derived Age and Stale_Member
--    Exact identical duplicate lines in the same batch are deduplicated (exact_dup_rn = 1).
INSERT INTO stg_members (
    member_id,
    member_name,
    enrollment_date,
    last_flight_date,
    tier_code,
    agent_name,
    state,
    raw_country,
    country_code,
    post_code,
    dob,
    is_active,
    age,
    stale_member,
    warnings,
    feed_date,
    source_file,
    line_number,
    ingested_at
)
SELECT
    member_id,
    member_name,
    enrollment_date,
    last_flight_date,
    tier_code,
    agent_name,
    state,
    raw_country,
    country_code,
    NULL AS post_code,
    dob,
    is_active,
    -- Full completed years as of feed_date (avoids DATEDIFF year-boundary bug)
    CASE
        WHEN dob IS NULL THEN NULL
        ELSE
            date_diff('year', dob, feed_date)
            - CASE
                WHEN (extract(month FROM feed_date) < extract(month FROM dob))
                  OR (extract(month FROM feed_date) = extract(month FROM dob)
                      AND extract(day FROM feed_date) < extract(day FROM dob))
                THEN 1
                ELSE 0
              END
    END AS age,
    -- Stale if > 90 days since last_flight_date; NULL when member has no valid flight date
    CASE
        WHEN last_flight_date IS NULL THEN NULL
        ELSE date_diff('day', last_flight_date, feed_date) > 90
    END AS stale_member,
    warnings,
    feed_date,
    source_file,
    line_number,
    ingested_at
FROM _member_evaluated
WHERE error_reason IS NULL
  AND exact_dup_rn = 1;

DROP TABLE _member_evaluated;
