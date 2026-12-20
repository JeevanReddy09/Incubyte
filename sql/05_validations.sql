-- =============================================================================
-- Deliverable 5: Post-Load Data Quality & Reconciliation Audit Checks
-- Engine: DuckDB SQL
--   Snowflake portability: starts_with() -> STARTSWITH(), date_diff() -> DATEDIFF()
--   Production scaling: scope batch checks (1, 2, 3, 4, 12, 13) to the current
--   feed_date / batch_id partition, and generate the per-country UNION ALL in
--   checks 6 & 7 dynamically from ref_country_codes / information_schema
--   (mirroring country_split.py).
--
-- Returns one uniform scorecard table:
--   check_name   : identifier for the assertion
--   severity     : 'ERROR' (hard gate -> PASS/FAIL) or 'WARN' (alert -> PASS/WARN)
--   failed_count : number of violating or flagged rows
--   status       : 'PASS', 'WARN', or 'FAIL'
--   details      : human-readable explanation of what is checked
-- =============================================================================

WITH staged_payloads AS (
    SELECT DISTINCT
        r.feed_date,
        r.raw_line
    FROM raw_member_lines r
    INNER JOIN stg_members s
       ON s.feed_date = r.feed_date
      AND s.source_file = r.source_file
      AND s.line_number = r.line_number
),

checks AS (

    -- -------------------------------------------------------------------------
    -- A. HARD GATES (severity = 'ERROR' -> must be 0)
    -- -------------------------------------------------------------------------

    -- 1. Non-empty load & file framing gate (prevents silent PASS on empty feeds)
    SELECT
        'raw_member_non_empty_load' AS check_name,
        'ERROR'                     AS severity,
        CASE
            WHEN COUNT(*) = 0 THEN 1
            ELSE SUM(CASE WHEN header_cnt = 0 OR detail_cnt = 0 THEN 1 ELSE 0 END)
        END                         AS failed_count,
        'Every loaded member file must contain at least one |H| header and one |D| detail row' AS details
    FROM (
        SELECT
            feed_date,
            source_file,
            SUM(CASE WHEN starts_with(raw_line, '|H|') THEN 1 ELSE 0 END) AS header_cnt,
            SUM(CASE WHEN starts_with(raw_line, '|D|') THEN 1 ELSE 0 END) AS detail_cnt
        FROM raw_member_lines
        GROUP BY feed_date, source_file
    )

    UNION ALL

    -- 2. Header contract check (catches silent upstream schema drift, e.g., Post Code appearing)
    SELECT
        'raw_member_header_contract',
        'ERROR',
        COUNT(*),
        'Every |H| header line must match the expected 10-column sample layout'
    FROM raw_member_lines
    WHERE starts_with(raw_line, '|H|')
      AND raw_line <> '|H|Member_Name|Member_Id|Enrollment_Date|Last_Flight_Date|Tier_Code|Agent_Name|State|Country|DOB|Is_Active'

    UNION ALL

    -- 3. Mandatory field completeness in stg_members
    SELECT
        'stg_members_mandatory_fields',
        'ERROR',
        COUNT(*),
        'member_id, member_name, enrollment_date, and country_code must never be NULL or blank'
    FROM stg_members
    WHERE member_id IS NULL OR trim(member_id) = ''
       OR member_name IS NULL OR trim(member_name) = ''
       OR enrollment_date IS NULL
       OR country_code IS NULL OR trim(country_code) = ''

    UNION ALL

    -- 4. Agent_Name preservation check (catches the blank Agent_Name bug in the spec's sample intermediate table)
    SELECT
        'stg_members_agent_name_preserved',
        'ERROR',
        COUNT(*),
        'Populated Agent_Name values in raw |D| lines must not be silently dropped during staging'
    FROM stg_members s
    INNER JOIN raw_member_lines r
       ON r.feed_date = s.feed_date
      AND r.source_file = s.source_file
      AND r.line_number = s.line_number
    WHERE s.warnings IS NULL
      AND nullif(trim(split_part(r.raw_line, '|', 8)), '') IS NOT NULL
      AND (s.agent_name IS NULL OR trim(s.agent_name) = '')

    UNION ALL

    -- 5. Primary key uniqueness in members_current (critical in Snowflake where PK is unenforced)
    SELECT
        'members_current_pk_uniqueness',
        'ERROR',
        COUNT(*),
        'member_id must be unique in members_current'
    FROM (
        SELECT member_id
        FROM members_current
        GROUP BY member_id
        HAVING COUNT(*) > 1
    )

    UNION ALL

    -- 6. No member exists in more than one physical country table (proves country moves delete stale rows)
    --    Note: static list mirrors active countries in ref_country_codes; generate dynamically from metadata in prod.
    SELECT
        'country_tables_no_cross_country_duplicates',
        'ERROR',
        COUNT(*),
        'A member_id must exist in at most one per-country target table'
    FROM (
        SELECT member_id
        FROM (
            SELECT member_id FROM table_usa
            UNION ALL SELECT member_id FROM table_india
            UNION ALL SELECT member_id FROM table_australia
            UNION ALL SELECT member_id FROM table_philippines
            UNION ALL SELECT member_id FROM table_canada
            UNION ALL SELECT member_id FROM table_uk
        )
        GROUP BY member_id
        HAVING COUNT(*) > 1
    )

    UNION ALL

    -- 7. Row count reconciliation: sum of per-country tables == members_current
    --    Note: static list mirrors active countries in ref_country_codes; generate dynamically from metadata in prod.
    SELECT
        'country_tables_match_members_current_count',
        'ERROR',
        ABS(
            (SELECT COUNT(*) FROM members_current)
            - (
                (SELECT COUNT(*) FROM table_usa)
                + (SELECT COUNT(*) FROM table_india)
                + (SELECT COUNT(*) FROM table_australia)
                + (SELECT COUNT(*) FROM table_philippines)
                + (SELECT COUNT(*) FROM table_canada)
                + (SELECT COUNT(*) FROM table_uk)
            )
        ),
        'Total rows across all per-country target tables must equal members_current'

    UNION ALL

    -- 8. Country code normalization check (no unnormalized codes like AU or PHIL in Gold)
    SELECT
        'members_current_valid_country_codes',
        'ERROR',
        COUNT(*),
        'All country_code values in members_current must be canonical ISO-3 codes from ref_country_codes'
    FROM members_current m
    WHERE NOT EXISTS (
        SELECT 1
        FROM ref_country_codes c
        WHERE c.iso3_code = m.country_code
    )

    UNION ALL

    -- 9. Date integrity & derived column consistency in members_current
    SELECT
        'members_current_valid_dates_and_derived',
        'ERROR',
        COUNT(*),
        'Valid DOB/flight dates, consistent non-negative age when DOB is present, and stale_member matches >90d rule'
    FROM members_current
    WHERE (dob IS NOT NULL AND (dob < DATE '1900-01-01' OR dob > last_feed_date OR dob > enrollment_date))
       OR (last_flight_date IS NOT NULL AND (last_flight_date < enrollment_date OR last_flight_date > last_feed_date))
       OR (dob IS NOT NULL AND (age IS NULL OR age < 0 OR age > 130))
       OR (dob IS NULL AND age IS NOT NULL)
       OR (last_flight_date IS NULL AND stale_member IS NOT NULL)
       OR (last_flight_date IS NOT NULL AND stale_member IS DISTINCT FROM (date_diff('day', last_flight_date, last_feed_date) > 90))

    UNION ALL

    -- 10. Domain enum checks in members_current
    SELECT
        'members_current_valid_enums',
        'ERROR',
        COUNT(*),
        'tier_code must be in (SLV, GLD, PLT) and is_active in (A, I) when present'
    FROM members_current
    WHERE (tier_code IS NOT NULL AND tier_code NOT IN ('SLV', 'GLD', 'PLT'))
       OR (is_active IS NOT NULL AND is_active NOT IN ('A', 'I'))

    UNION ALL

    -- 11. Primary key uniqueness in redemptions_current (no double-counted txns across status updates)
    SELECT
        'redemptions_current_pk_uniqueness',
        'ERROR',
        COUNT(*),
        'txn_id must be unique in redemptions_current'
    FROM (
        SELECT txn_id
        FROM redemptions_current
        GROUP BY txn_id
        HAVING COUNT(*) > 1
    )

    UNION ALL

    -- 12. Redemption field validity in redemptions_current
    SELECT
        'redemptions_current_valid_values',
        'ERROR',
        COUNT(*),
        'Redemptions must have non-null keys, positive miles_redeemed, and valid status'
    FROM redemptions_current
    WHERE txn_id IS NULL OR trim(txn_id) = ''
       OR member_id IS NULL OR trim(member_id) = ''
       OR txn_date IS NULL
       OR partner IS NULL OR trim(partner) = ''
       OR miles_redeemed IS NULL OR miles_redeemed <= 0
       OR status NOT IN ('COMPLETED', 'PENDING', 'CANCELLED')

    UNION ALL

    -- 13. Zero silent drops: every non-header raw member line is staged, quarantined, or an exact same-day duplicate
    SELECT
        'raw_member_row_accounting',
        'ERROR',
        COUNT(*),
        'Every non-header raw member line must be staged, quarantined, or an exact same-day duplicate of a staged line'
    FROM raw_member_lines r
    LEFT JOIN stg_members s
      ON s.feed_date = r.feed_date
     AND s.source_file = r.source_file
     AND s.line_number = r.line_number
    LEFT JOIN quarantine_members q
      ON q.feed_date = r.feed_date
     AND q.source_file = r.source_file
     AND q.line_number = r.line_number
    LEFT JOIN staged_payloads p
      ON p.feed_date = r.feed_date
     AND p.raw_line = r.raw_line
    WHERE NOT starts_with(r.raw_line, '|H|')
      AND s.line_number IS NULL
      AND q.line_number IS NULL
      AND p.raw_line IS NULL

    UNION ALL

    -- -------------------------------------------------------------------------
    -- B. OPERATIONAL ALERTS (severity = 'WARN' -> monitored, non-blocking)
    -- -------------------------------------------------------------------------

    -- 14. Orphan redemptions (valid txns with no matching member in members_current)
    SELECT
        'orphan_redemptions_detected',
        'WARN',
        COUNT(*),
        'Redemptions whose member_id is absent from members_current (late-arriving or quarantined member)'
    FROM vw_member_redemptions
    WHERE is_orphan_member

    UNION ALL

    -- 15. Quarantined member rows count (in prod, promote to ERROR above an SLA threshold e.g. >2% of batch)
    SELECT
        'quarantined_member_rows',
        'WARN',
        COUNT(*),
        'Member rows blocked into quarantine_members for upstream remediation'
    FROM quarantine_members

    UNION ALL

    -- 16. Optional-field warnings count (spikes catch silent format flips such as DOB DDMMYYYY vs MMDDYYYY)
    SELECT
        'warned_member_rows',
        'WARN',
        COUNT(*),
        'Staged member rows with non-blocking optional-field warnings (nulled field preserved in raw)'
    FROM stg_members
    WHERE warnings IS NOT NULL

    UNION ALL

    -- 17. Quarantined redemption rows count
    SELECT
        'quarantined_redemption_rows',
        'WARN',
        COUNT(*),
        'Redemption payloads/transactions blocked into quarantine_redemptions'
    FROM quarantine_redemptions
)

SELECT
    check_name,
    severity,
    failed_count,
    CASE
        WHEN failed_count = 0 THEN 'PASS'
        WHEN severity = 'WARN' THEN 'WARN'
        ELSE 'FAIL'
    END AS status,
    details
FROM checks
ORDER BY
    CASE severity WHEN 'ERROR' THEN 1 ELSE 2 END,
    check_name;