# SkyPoints Loyalty ETL Pipeline

Solution for the Incubyte Data Engineer technical assessment.

Built with Standard SQL running locally on **DuckDB**, a thin **Python** runner, and **pytest** for automated tests. The SQL and table design are kept close to ANSI SQL so the same pipeline translates cleanly to Snowflake or other cloud warehouses.

## Quick Start

Requires Python 3.13+ and [`uv`](https://docs.astral.sh/uv/).

```bash
# Install dependencies
uv sync

# Run the end-to-end daily pipeline for both sample days (20240115 -> 20240116)
uv run python -m src.skypoints.pipeline

# Run the test suite (uses in-memory DuckDB, leaves skypoints.duckdb untouched)
uv run pytest -v

# Optional: inspect skypoints.duckdb in DuckDB's local Web UI (http://localhost:4213)
uv run python -m src.skypoints.duckdb_ui
```

## How the Pipeline Works

Each daily batch runs inside explicit transactions across four stages:

1. **Raw / Landing (`src/skypoints/ingest.py`, `sql/01_ddl.sql`)**
   Stores every flat-file line and NDJSON payload verbatim with `(feed_date, source_file, line_number)` and `ingested_at`. Nothing is parsed at landing, so bad records never break ingestion, and re-running a day replaces only that file's slice.
2. **Member Staging & Quarantine (`sql/02_stg_members.sql`)**
   Parses `|D|` detail rows (keeping `|H|` headers in raw for contract checks), normalizes country codes (`AU -> AUS`, `PHIL -> PHL`), enforces mandatory fields and `VARCHAR` lengths, and derives `age` and `stale_member` (`> 90` days since `last_flight_date`).
   - Blocking issues (missing mandatory fields, bad/future enrollment date, unknown country, conflicting duplicate `member_id`) go to `quarantine_members`.
   - Bad optional fields (`dob`, `last_flight_date`, `tier_code`, `is_active`) null only that field, load the member, and log the code in `stg_members.warnings`.
3. **Country Split & Latest Record Wins (`sql/03_country_split.sql`, `src/skypoints/country_split.py`)**
   Upserts `members_current` ordered by `(feed_date DESC, ingested_at DESC)` while preserving the last valid optional field if a later feed has a warning. Syncs affected per-country target tables (`table_usa`, `table_india`, etc.) dynamically from `ref_country_codes` in the same transaction, so moving countries deletes the member from the old table and inserts into the new one atomically.
4. **JSON Redemptions & Gold Views (`sql/04_redemptions.sql`)**
   Flattens the daily NDJSON `redemptions` array into `stg_redemptions`, quarantines malformed payloads/transactions, upserts `redemptions_current` (handling `PENDING -> COMPLETED` updates without double-counting miles), and exposes `vw_member_redemptions` and `vw_member_redemption_summary` via a `LEFT JOIN` to `members_current` (keeping orphan redemptions visible with `is_orphan_member`).
5. **Post-Load Validations (`sql/05_validations.sql`, `src/skypoints/pipeline.py`)**
   Runs 17 scorecard checks (13 hard `ERROR` gates + 4 `WARN` operational alerts), including key uniqueness, header contract, `Agent_Name` preservation, zero-silent-drop row accounting, and cross-country reconciliation.

## Deliverable Mapping

| Assessment Deliverable | Implementation |
|---|---|
| 1. DDL (Raw, Staging, Country Targets) | [`sql/01_ddl.sql`](sql/01_ddl.sql) |
| 2. Staging load + `Age` & `Stale_Member` | [`sql/02_stg_members.sql`](sql/02_stg_members.sql) |
| 3. Country split + latest record wins | [`sql/03_country_split.sql`](sql/03_country_split.sql), [`src/skypoints/country_split.py`](src/skypoints/country_split.py) |
| 4. Flatten JSON redemptions + join strategy | [`sql/04_redemptions.sql`](sql/04_redemptions.sql) |
| 5. Data validations | [`sql/02_stg_members.sql`](sql/02_stg_members.sql), [`sql/05_validations.sql`](sql/05_validations.sql), [`src/skypoints/pipeline.py`](src/skypoints/pipeline.py) |

## Design & Cloud Scale Docs

- [`docs/design.md`](docs/design.md) — Architecture, data issues caught in the spec and sample files, design tradeoffs (key choice, date contract, quarantine vs. warnings, country moves, join strategy), and how AI was used.
- [`docs/cloud_translation.md`](docs/cloud_translation.md) — Component and SQL dialect mapping from DuckDB to Snowflake / BigQuery / Spark, including why production at billions of rows/day should use a single clustered `members_current` table with per-country views instead of 190+ physical tables.
- [`Initial_Thoughts.txt`](Initial_Thoughts.txt) — Raw working notes jotted down while going through the assessment PDF and sample Excel files for the first time, left in the repo in case you want to see how the design evolved from initial instincts to the final pipeline.

## Repository Layout

```text
├── data/
│   ├── incoming/               # Sample Day 1 & Day 2 member flat files and NDJSON redemption feeds
│   └── reference/              # country_codes.csv canonical mapping
├── docs/
│   ├── design.md               # Architecture, data issues found, and design decisions
│   └── cloud_translation.md    # DuckDB -> Snowflake / BigQuery / Spark translation
├── sql/
│   ├── 01_ddl.sql              # Raw, Reference, Quarantine, Staging, and Target DDL
│   ├── 02_stg_members.sql      # Member parsing, quarantine/warnings, Age & Stale_Member
│   ├── 03_country_split.sql    # Latest-record-wins upsert into members_current
│   ├── 04_redemptions.sql      # JSON flattening, redemptions_current, Gold join views
│   └── 05_validations.sql      # Post-load data quality and reconciliation scorecard
├── src/skypoints/
│   ├── ingest.py               # Idempotent verbatim raw-layer ingestion
│   ├── country_split.py        # Dynamic SQL-pushdown sync for per-country tables
│   ├── pipeline.py             # End-to-end daily orchestrator + dynamic country checks
│   └── duckdb_ui.py            # Local DuckDB Web UI launcher
├── tests/
│   ├── conftest.py             # In-memory DuckDB fixture
│   └── test_pipeline.py        # End-to-end, idempotency, country move, and validation tests
├── Initial_Thoughts.txt        # Unedited early notes from reviewing the PDF & Excel files
└── pyproject.toml              # Project metadata & dependencies (managed with uv)
```
