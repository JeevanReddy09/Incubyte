# Local to Cloud Translation

The pipeline runs locally on DuckDB with SQL kept as close to standard ANSI SQL as possible. This document lists what changes when moving to Snowflake, and where other cloud platforms differ.

## Component Mapping

| Concern | Local (DuckDB) | Snowflake | Other Cloud (BigQuery / Spark) |
|---|---|---|---|
| File landing | `data/incoming/` | External stage on S3, ADLS, or GCS | Same object storage |
| Raw member load | Each line stored as one string column | `COPY INTO` with `FIELD_DELIMITER = NONE`, or Snowpipe | BigQuery load job, Spark `read.text` |
| Raw JSON load | One JSON object per row (NDJSON) | `COPY INTO` a `VARIANT` column | BigQuery `JSON` column, Spark `read.json` |
| Load metadata | File name and load time added in `ingest.py` | `METADATA$FILENAME`, `METADATA$FILE_ROW_NUMBER` | `_FILE_NAME` (BigQuery), `input_file_name()` (Spark) |
| Orchestration | `python -m skypoints run --feed-date ...` | Snowflake Tasks, or Airflow / dbt calling the same SQL | Airflow, Dataform, Databricks Workflows |
| Incremental processing | Filter on `feed_date` | Same filter, or Streams on raw tables | Partition filters |
| Tests | `pytest` against in-memory DuckDB | Same checks as dbt tests against a dev schema | Same |

## SQL Dialect Differences

| Logic | DuckDB | Snowflake | BigQuery |
|---|---|---|---|
| Safe date parse | `try_strptime(x, '%Y%m%d')` | `TRY_TO_DATE(x, 'YYYYMMDD')` | `SAFE.PARSE_DATE('%Y%m%d', x)` |
| Flatten redemptions | `UNNEST(redemptions)` | `LATERAL FLATTEN(input => payload:redemptions)` | `UNNEST(JSON_QUERY_ARRAY(payload, '$.redemptions'))` |
| JSON field access | `payload->>'member_id'` | `payload:member_id::STRING` | `JSON_VALUE(payload, '$.member_id')` |
| Latest record wins | `ROW_NUMBER() ... QUALIFY rn = 1` | Same | Same |
| Upsert | Delete + Insert in one transaction | `MERGE` | `MERGE` |

Everything else (joins, window functions, `CASE` expressions, validation queries) stays unchanged.

## Behaviour Differences to Watch

1. **Primary keys are not enforced in Snowflake.** `PRIMARY KEY` and `UNIQUE` are informational on standard tables; only `NOT NULL` is enforced. DuckDB enforces them. The uniqueness checks in `sql/05_validations.sql` are therefore the real production guarantee, not the DDL alone.
2. **Age requires full years, not year boundaries.** `DATEDIFF('year', dob, ref_date)` counts calendar year boundaries crossed in both DuckDB and Snowflake, so someone born in December appears one year too old in January. Subtract 1 when the birthday has not yet occurred in `ref_date`'s year.
3. **`Age` and `Stale_Member` drift over time.** Stored values reflect `feed_date` for historical auditability. In production, expose current-as-of-today values via a view or Dynamic Table over staging so metrics stay fresh even on days a member has no new feed record.

## Country Tables at Billions-of-Rows Scale

Locally, per-country targets are derived from `members_current` (and physical country tables can be materialized to match the exact assessment wording).

In Snowflake, the recommended production shape is:
- One `members_current` table with `CLUSTER BY (country_code, member_id)`
- One view per country (`table_india`, `table_usa`, `table_australia`, ...) filtering on `country_code`

**Why:**
- A member moving countries (`USA` -> `IND`) is a single-row `MERGE` update with no cross-table delete.
- Joining `stg_redemptions` back to member profiles is a single `LEFT JOIN` instead of a `UNION ALL` across 190+ tables.
- Small countries do not suffer from micro-partition / small-file fragmentation.

If **physical per-country tables** are strictly required (for example, due to data residency or regulatory isolation), track `(member_id -> current_country_code)` in a lightweight lookup table and wrap the `MERGE` into the new country table + `DELETE` from the previous country table in a single transaction.

BigQuery cannot partition on a string column, so the equivalent there is clustering on `country_code` (or integer-bucketed / Iceberg partitioning on Lakehouse engines).

## Volume & Operational Practices

- Split daily flat files and NDJSON feeds into ~100–250 MB compressed chunks so `COPY INTO` / Spark ingests in parallel.
- Process one `feed_date` per run so reruns are idempotent and never rescan historical partitions.
- Deduplicate within the day's batch before merging into `members_current`, so each `MERGE` touches at most one row per `member_id`.

## Intentionally Out of Scope Locally

- Snowpipe / Streams / Tasks cloud wiring
- Dynamic Data Masking on PII (`member_name`, `dob`) and Row Access Policies per country
- Warehouse auto-scaling, resource monitors, and cost alerting
