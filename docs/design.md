# SkyPoints ETL — Design Document

This document covers the architecture, data issues found in the assessment spec and sample files, and the engineering decisions behind the pipeline.

For how each piece maps to Snowflake / BigQuery / Spark at billions-of-rows scale, see [cloud_translation.md](cloud_translation.md).

---

## 1. Architecture Overview

The pipeline is split into three layers so bad records never block ingestion and every transformed row can be traced back to its exact source line:

```text
Daily Feeds (members_YYYYMMDD.txt, redemptions_YYYYMMDD.json)
        │
        ▼
┌─────────────────────────────────────────────────────────────┐
│ RAW / LANDING (append-only, zero parsing)                   │
│  raw_member_lines, raw_redemption_payloads,                 │
│  ref_country_codes                                          │
└──────────────────────────┬──────────────────────────────────┘
                           │  SQL validation & parsing
              ┌────────────┴────────────┐
              ▼                         ▼
┌───────────────────────────┐ ┌───────────────────────────────┐
│ QUARANTINE (blocking)     │ │ STAGING / SILVER (historical) │
│  quarantine_members       │ │  stg_members (+ age, stale,   │
│  quarantine_redemptions   │ │               warnings)       │
└───────────────────────────┘ │  stg_redemptions (flattened)  │
                              └───────────────┬───────────────┘
                                              │  latest record wins
                                              ▼
                              ┌───────────────────────────────┐
                              │ TARGET / GOLD (current state) │
                              │  members_current              │
                              │  table_usa, table_india, ...  │
                              │  redemptions_current          │
                              │  vw_member_redemptions        │
                              │  vw_member_redemption_summary │
                              └───────────────┬───────────────┘
                                              │
                                              ▼
                              ┌───────────────────────────────┐
                              │ POST-LOAD AUDIT (17 checks)   │
                              │  13 ERROR gates + 4 WARN      │
                              └───────────────────────────────┘
```

All transformations run as SQL inside DuckDB. Python (`src/skypoints/`) only handles file ingestion, transaction boundaries, and dynamic table sync from `ref_country_codes`—no member or redemption rows are pulled into Python memory during transforms.

---

## 2. Data & Spec Issues Caught Upfront

Before writing the DDL and transforms, a few contradictions and data quality issues stood out across the spec table, sample flat file, sample intermediate table, and companion Excel files:

1. **`Member_Name` marked as `Key Column = Y`:** Two different members can share a name (for example, two `"Elena"` records in Day 1), and the JSON redemption feed joins on `member_id`, not name. `member_id` has to be the real primary key.
2. **Schema mismatch on `Post Code`:** The spec table lists 11 columns including `Post Code (INT, length 5)`, while the sample flat file header and detail rows have 10 columns and omit `Post Code` completely.
3. **Mixed date formats and stripped leading zeros:**
   - `Enrollment_Date` and `Last_Flight_Date` are `YYYYMMDD` (`20101012`), while `DOB` is `03051985` (`MMDDYYYY` or `DDMMYYYY`).
   - In the spec's intermediate table example, `DOB` turned into `3051985` because storing it as an integer dropped the leading zero.
   - Across the reference Excel files (`AUS.xlsx`, `USA.xlsx`, `IND.xlsx`), there were ISO dates, literal `NULL` DOBs, an impossible date (`2021-13-13`), 7-digit integer-stripped dates (`6152022`, `1052022`), and identical member IDs appearing in both USA and IND files (highlighting moved-member / cross-country duplicate conflicts).
4. **Silent data loss in the sample intermediate table:** `Agent_Name` (`Sam`) was populated in all detail rows of the flat file, yet came out blank for 4 out of 5 rows in the example intermediate table.
5. **Non-standard country codes:** The sample file mixes ISO-3 (`USA`, `IND`, `CAN`), ISO-2 (`AU`), and custom codes (`PHIL`).

The mock feeds in `data/incoming/` were built to cover both the clean spec cases and these edge cases across two daily batches (`20240115` and `20240116`).

---

## 3. Key Design Decisions

### Raw Layer: Preserve Everything Verbatim
- `raw_member_lines` and `raw_redemption_payloads` store each line as raw text with primary key `(feed_date, source_file, line_number)` and a UTC `ingested_at` timestamp.
- Nothing is parsed at landing, so a malformed line never fails the whole file load.
- Re-running a `feed_date` deletes and reloads only that `(feed_date, source_file)` slice in one transaction, keeping ingestion idempotent while leaving other days untouched.
- `|H|` header rows are kept in raw instead of dropped so post-load validations can verify the header contract and catch upstream schema drift (e.g., if `Post Code` suddenly appears). Any line that is neither `|H|` nor `|D|` goes to `quarantine_members` as `UNKNOWN_RECORD_TYPE` instead of disappearing silently.

### Schema & Types (`sql/01_ddl.sql`)
- Follows the 10-column sample flat-file layout while keeping `post_code` in staging/target as nullable `VARCHAR(10)` (not `INT(5)`) so leading zeros and alphanumeric postal codes (Canada/UK) won't break if the upstream feed starts sending it later.
- DuckDB does not enforce `VARCHAR(n)` length limits, whereas Snowflake does. Explicit `length(...)` checks are enforced in `sql/02_stg_members.sql` and `sql/04_redemptions.sql` so local runs behave like Snowflake.

### Date Contract & DOB Ambiguity
- The spec defines the file timestamp format (`YYYYMMDD`), not one uniform format for every date column inside the file.
- Rather than trying to auto-guess ambiguous dates like `03051985`, the pipeline enforces a strict per-column contract: `YYYYMMDD` for `Enrollment_Date` and `Last_Flight_Date`, and `MMDDYYYY` for `DOB`.
- If the upstream system ever flips `DOB` to `DDMMYYYY`, `DOB_INVALID_DATE` warnings will spike on the validation scorecard and alert immediately instead of silently inverting months and days.

### Quarantine vs. Optional-Field Warnings (`sql/02_stg_members.sql`)
At billions of rows a day, failing a whole batch on one bad record isn't workable, and dropping a valid member because an optional field is dirty isn't right either:
- **Blocking errors -> `quarantine_members`:** Wrong record type, wrong column count, missing mandatory fields (`member_name`, `member_id`, `enrollment_date`), invalid/future `enrollment_date`, `VARCHAR` length overflow, unknown country code, or conflicting duplicate `member_id` in the same file.
- **Non-blocking warnings -> `stg_members` (with `warnings` column):** Bad optional fields (`dob`, `last_flight_date`, `tier_code`, `is_active`) only null out that specific field, load the member, and record the warning code (e.g., `DOB_INVALID_FORMAT`) along with `line_number` so it can be traced back to raw.
- **Intra-batch duplicates:** Exact identical duplicate lines in the same file are deduplicated (`exact_dup_rn = 1`). Conflicting lines for the same `member_id` in the same batch both go to quarantine (`DUPLICATE_MEMBER_ID_IN_BATCH`) rather than guessing which one is right.

### Derived Columns (`age` and `stale_member`)
- **`age`:** Calculated as full completed years as of `feed_date` by subtracting 1 from `date_diff('year', dob, feed_date)` when the birthday hasn't occurred yet in `feed_date`'s calendar year.
- **`stale_member`:** `TRUE` when `date_diff('day', last_flight_date, feed_date) > 90`, `FALSE` when `<= 90`, and `NULL` when `last_flight_date` is `NULL` (explicitly left unknown instead of assuming stale or active).
- Both are stored as of `feed_date` for auditability; in production, a view or Dynamic Table can expose current-as-of-today values so they don't drift on days a member has no new feed row.

### Country Split & "Latest Record Wins" (`sql/03_country_split.sql`, `src/skypoints/country_split.py`)
- Ordering for "latest record wins" is `feed_date DESC, ingested_at DESC` across `stg_members` for the affected `member_id`s. Pulling staging history for affected IDs guarantees that re-running an older `feed_date` never overwrites newer state.
- **Preserving good optional fields:** If a member had a valid `dob`, `last_flight_date`, `tier_code`, or `is_active` on an earlier day and a later feed has a warned/nulled value for that field, `members_current` keeps the last valid value via `COALESCE` instead of overwriting it with `NULL`, and recomputes `age` / `stale_member` from the resolved dates.
- **Handling country moves:** Moving a member (e.g., Elena `223457` moving `USA -> IND` on Day 2) deletes her from `table_usa` and inserts her into `table_india` inside the same transaction as the `members_current` upsert.
- **Dynamic country sync:** `country_split.py` queries only the countries touched by the current batch (arrivals, updates, or move-outs) from `ref_country_codes`, validates table names against `^table_[a-z][a-z0-9_]*$`, creates the table if it doesn't exist, and syncs it. Adding a new country to `data/reference/country_codes.csv` needs zero SQL edits.
- **Scale tradeoff:** Creating and maintaining 190+ physical country tables doesn't scale well at billions of rows/day (cross-table deletes on moves, small-file fragmentation, and `UNION ALL` joins). Locally we materialize the physical `table_*` tables to match the assessment deliverable; in Snowflake, the recommended production layout is a single `members_current` table clustered by `(country_code, member_id)` with per-country views (`table_india`, `table_usa`, etc.) on top.

### JSON Redemptions & Joining Back to Members (`sql/04_redemptions.sql`)
- Flattens each member's `redemptions` array via `UNNEST` (Snowflake: `LATERAL FLATTEN`). Malformed JSON lines, non-array `redemptions`, negative/zero miles, invalid statuses, future transaction dates, and conflicting duplicate `txn_id`s go to `quarantine_redemptions`. Empty `redemptions: []` arrays are handled cleanly with zero rows.
- `stg_redemptions` keeps full daily history keyed on `(txn_id, feed_date)`.
- `redemptions_current` keeps the latest state per `txn_id` so status transitions (`PENDING -> COMPLETED`, e.g. `RX10092`) update cleanly without double-counting miles.
- **Join strategy:** `vw_member_redemptions` and `vw_member_redemption_summary` join `redemptions_current` to `members_current` on `member_id` using a **`LEFT JOIN`** with an `is_orphan_member` flag:
  - Joins against unified `members_current` instead of a `UNION ALL` across every country table.
  - Never silently drops partner mileage transactions when a member arrives late or was quarantined (`999999`, `223458`).
  - Joining to `members_current` attributes a moved member's miles to their current country; if point-in-time historical country attribution is needed, the same query can join to an SCD Type 2 member history table on `txn_date`.

### Validation Scorecard (`sql/05_validations.sql`, `src/skypoints/pipeline.py`)
After every batch, `run_validations()` runs 17 checks split into two severities:
- **13 `ERROR` hard gates** (fail the run if `failed_count > 0`): non-empty load & framing, header contract, mandatory fields, `Agent_Name` preservation (guards against the spec's blank-agent bug), PK uniqueness on `members_current` and `redemptions_current` (essential in Snowflake where PKs are unenforced), canonical ISO-3 country codes, date/derived-column consistency, valid enums, valid redemption values, zero-silent-drop row accounting (every non-header raw line is staged, quarantined, or an exact duplicate), plus two dynamic country-table reconciliation checks (zero cross-country duplicates and total country-table row count = `members_current`).
- **4 `WARN` operational alerts** (logged without blocking): orphan redemptions, quarantined member rows, warned member rows, and quarantined redemption rows. In production these are monitored against SLA thresholds (e.g. alert/fail if quarantine rate > 2%).

---

## 4. How AI Was Used

AI tooling was used intentionally throughout the build:
- Cross-checking the assessment PDF and companion Excel files (`AUS.xlsx`, `USA.xlsx`, `IND.xlsx`) to surface edge cases like integer-stripped dates, `2021-13-13`, and cross-country duplicate IDs.
- Checking DuckDB vs. Snowflake SQL differences (such as `VARCHAR` length enforcement, `DATEDIFF` year boundaries, and UTC timestamp handling).
- Accelerating SQL, Python runner, and `pytest` boilerplate while reviewing and iterating on each layer via incremental commits.
