-- =============================================================================
-- Deliverable 3: Latest Record Wins -> members_current & Per-Country Tables
-- Expects a 1-row temp table: _run_params(feed_date DATE)
-- Incremental & idempotent per feed_date.
--
-- Production scale note (see docs/cloud_translation.md):
-- Locally we materialize the 6 physical per-country tables to match the literal
-- assessment deliverable. At billions of rows/day in Snowflake, use a single
-- members_current table with CLUSTER BY (country_code, member_id) and expose
-- table_india, table_usa, etc. as views to avoid cross-table deletes.
-- =============================================================================

CREATE OR REPLACE TEMP TABLE _member_updates AS
WITH batch_ids AS (
    -- Process only members present in this feed_date's staging batch
    SELECT DISTINCT member_id
    FROM stg_members
    WHERE feed_date = (SELECT feed_date FROM _run_params)
),
history AS (
    -- Pull full staging history for affected members so backfills/reruns
    -- never allow an older feed_date to overwrite a newer one.
    SELECT
        s.*,
        ROW_NUMBER() OVER (
            PARTITION BY s.member_id
            ORDER BY s.feed_date DESC, s.ingested_at DESC
        ) AS rn
    FROM stg_members s
    INNER JOIN batch_ids b
      ON s.member_id = b.member_id
),
latest_row AS (
    SELECT * FROM history WHERE rn = 1
),
-- Preserve the most recent valid optional values so a warned/nulled field
-- on a later feed never clobbers good historical data with NULL.
last_valid_dob AS (
    SELECT member_id, dob
    FROM history
    WHERE dob IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY member_id
        ORDER BY feed_date DESC, ingested_at DESC
    ) = 1
),
last_valid_flight AS (
    SELECT member_id, last_flight_date
    FROM history
    WHERE last_flight_date IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY member_id
        ORDER BY feed_date DESC, ingested_at DESC
    ) = 1
),
last_valid_tier AS (
    SELECT member_id, tier_code
    FROM history
    WHERE tier_code IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY member_id
        ORDER BY feed_date DESC, ingested_at DESC
    ) = 1
),
last_valid_active AS (
    SELECT member_id, is_active
    FROM history
    WHERE is_active IS NOT NULL
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY member_id
        ORDER BY feed_date DESC, ingested_at DESC
    ) = 1
),
resolved AS (
    SELECT
        l.member_id,
        l.member_name,
        l.enrollment_date,
        COALESCE(l.last_flight_date, f.last_flight_date) AS last_flight_date,
        COALESCE(l.tier_code,        t.tier_code)        AS tier_code,
        l.agent_name,
        l.state,
        l.country_code,
        l.post_code,
        COALESCE(l.dob,              d.dob)              AS dob,
        COALESCE(l.is_active,        a.is_active)        AS is_active,
        l.feed_date                                      AS last_feed_date,
        CAST(current_timestamp AT TIME ZONE 'UTC' AS TIMESTAMP) AS updated_at,
        prev.country_code                                AS prev_country_code
    FROM latest_row l
    LEFT JOIN last_valid_dob    d    ON l.member_id = d.member_id
    LEFT JOIN last_valid_flight f    ON l.member_id = f.member_id
    LEFT JOIN last_valid_tier   t    ON l.member_id = t.member_id
    LEFT JOIN last_valid_active a    ON l.member_id = a.member_id
    LEFT JOIN members_current   prev ON l.member_id = prev.member_id
)
SELECT
    member_id,
    member_name,
    enrollment_date,
    last_flight_date,
    tier_code,
    agent_name,
    state,
    country_code,
    post_code,
    dob,
    is_active,
    -- Recompute derived fields from the resolved DOB and flight date as of last_feed_date
    CASE
        WHEN dob IS NULL THEN NULL
        ELSE
            date_diff('year', dob, last_feed_date)
            - CASE
                WHEN (extract(month FROM last_feed_date) < extract(month FROM dob))
                  OR (extract(month FROM last_feed_date) = extract(month FROM dob)
                      AND extract(day FROM last_feed_date) < extract(day FROM dob))
                THEN 1
                ELSE 0
              END
    END AS age,
    CASE
        WHEN last_flight_date IS NULL THEN NULL
        ELSE date_diff('day', last_flight_date, last_feed_date) > 90
    END AS stale_member,
    last_feed_date,
    updated_at,
    prev_country_code
FROM resolved;

-- -----------------------------------------------------------------------------
-- 1. Upsert unified members_current table
--    (Snowflake equivalent: MERGE INTO members_current ...)
-- -----------------------------------------------------------------------------
DELETE FROM members_current
WHERE member_id IN (SELECT member_id FROM _member_updates);

INSERT INTO members_current (
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
)
SELECT
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
FROM _member_updates;

/*
-- -----------------------------------------------------------------------------
-- 2. Sync per-country target tables (delete moved-out/updated rows, insert latest)
-- -----------------------------------------------------------------------------

-- USA
DELETE FROM table_usa
WHERE member_id IN (
    SELECT member_id FROM _member_updates
    WHERE prev_country_code = 'USA' OR country_code = 'USA'
);
INSERT INTO table_usa (
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
)
SELECT
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
FROM _member_updates
WHERE country_code = 'USA';

-- India
DELETE FROM table_india
WHERE member_id IN (
    SELECT member_id FROM _member_updates
    WHERE prev_country_code = 'IND' OR country_code = 'IND'
);
INSERT INTO table_india (
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
)
SELECT
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
FROM _member_updates
WHERE country_code = 'IND';

-- Australia
DELETE FROM table_australia
WHERE member_id IN (
    SELECT member_id FROM _member_updates
    WHERE prev_country_code = 'AUS' OR country_code = 'AUS'
);
INSERT INTO table_australia (
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
)
SELECT
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
FROM _member_updates
WHERE country_code = 'AUS';

-- Philippines
DELETE FROM table_philippines
WHERE member_id IN (
    SELECT member_id FROM _member_updates
    WHERE prev_country_code = 'PHL' OR country_code = 'PHL'
);
INSERT INTO table_philippines (
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
)
SELECT
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
FROM _member_updates
WHERE country_code = 'PHL';

-- Canada
DELETE FROM table_canada
WHERE member_id IN (
    SELECT member_id FROM _member_updates
    WHERE prev_country_code = 'CAN' OR country_code = 'CAN'
);
INSERT INTO table_canada (
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
)
SELECT
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
FROM _member_updates
WHERE country_code = 'CAN';

-- United Kingdom
DELETE FROM table_uk
WHERE member_id IN (
    SELECT member_id FROM _member_updates
    WHERE prev_country_code = 'GBR' OR country_code = 'GBR'
);
INSERT INTO table_uk (
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
)
SELECT
    member_id, member_name, enrollment_date, last_flight_date, tier_code,
    agent_name, state, country_code, post_code, dob, is_active,
    age, stale_member, last_feed_date, updated_at
FROM _member_updates
WHERE country_code = 'GBR';

DROP TABLE _member_updates;
*/
