# SkyPoints Loyalty ETL Pipeline

Local-first, production-oriented MVP for the Incubyte Data Engineer technical assessment.
Built on Standard SQL executed in **DuckDB** with a thin **Python** runner and **pytest** test suite, designed to translate cleanly to Snowflake or other cloud data warehouses.

## Repository Structure

```text
├── docs/
│   └── cloud_translation.md    # Local DuckDB -> Snowflake / BigQuery / Spark mapping
├── data/
│   ├── incoming/               # Mock daily member flat files and NDJSON redemption feeds
│   └── reference/              # Canonical country code mapping
├── sql/                        # Standard SQL deliverables (DDL, staging, split, redemptions, validations)
├── src/skypoints/              # Python ingestion and pipeline runner
├── tests/                      # Automated pytest suite
└── Initial_Thoughts.txt        # Working notes and discovered data issues
```

## Architecture Summary

1. **Raw / Landing Layer (Append-Only):** Stores incoming flat-file lines and raw JSON payloads verbatim with load metadata (`feed_date`, `source_file`, `ingested_at`). Nothing fails at ingestion.
2. **Validation & Quarantine:** Enforces schema checks, mandatory fields, date integrity, country normalization, and intra-batch uniqueness. Failing rows are routed to quarantine tables with explicit error reasons instead of failing the batch.
3. **Staging Layer:** Typed, cleaned tables (`stg_members` with `age` and `stale_member`, and `stg_redemptions` flattened to one row per `txn_id`).
4. **Target Layer (Country Split):** Maintains `members_current` using **latest record wins** (ordered by `feed_date` / `ingested_at`), exposing per-country targets (`table_india`, `table_usa`, `table_australia`, etc.) cleanly even when members move countries.

See [`docs/cloud_translation.md`](docs/cloud_translation.md) for how each component and SQL construct translates to Snowflake and other cloud platforms at billions-of-rows scale.
