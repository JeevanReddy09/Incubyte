"""Deliverable 3: Latest-record-wins upsert + dynamic per-country table sync.

SQL pushdown pattern:
- sql/03_country_split.sql resolves _member_updates and upserts members_current
  entirely inside DuckDB (zero member rows are pulled into Python memory).
- Python queries only the affected (iso3_code, target_table) pairs from
  ref_country_codes and executes targeted DELETE + INSERT per country inside
  the same transaction, so country moves (e.g. USA -> IND) are atomic and
  adding a new country to country_codes.csv requires zero SQL changes.
"""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path

import duckdb

from src.skypoints.ingest import normalize_feed_date

# Strict allowlist pattern for dynamically referenced country target tables.
_VALID_TABLE_NAME = re.compile(r"^table_[a-z][a-z0-9_]*$")

_TARGET_COLUMNS = (
    "member_id, member_name, enrollment_date, last_flight_date, tier_code, "
    "agent_name, state, country_code, post_code, dob, is_active, "
    "age, stale_member, last_feed_date, updated_at"
)

_CREATE_COUNTRY_TABLE_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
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
)
"""


def _validate_table_name(table_name: str) -> str:
    """Guard against SQL injection when interpolating target_table identifiers."""
    if not _VALID_TABLE_NAME.fullmatch(table_name):
        raise ValueError(f"Unsafe target table name: {table_name!r}")
    return table_name


def run_country_split(
    conn: duckdb.DuckDBPyConnection,
    feed_date: str | date,
    sql_path: Path = Path("sql/03_country_split.sql"),
) -> dict[str, int]:
    """Update members_current and atomically sync all affected country tables.

    Returns a dict mapping each synced target_table to its post-sync row count.
    """
    dt = normalize_feed_date(feed_date)
    split_sql = sql_path.read_text(encoding="utf-8")

    conn.begin()
    try:
        # 1. Pass batch feed_date and run SQL to build _member_updates + upsert members_current.
        conn.execute("CREATE OR REPLACE TEMP TABLE _run_params (feed_date DATE)")
        conn.execute("INSERT INTO _run_params VALUES (?)", [dt])
        conn.execute(split_sql)

        # 2. Find only countries that had arrivals, updates, or move-outs in this batch.
        affected_countries = conn.execute(
            """
            SELECT DISTINCT c.iso3_code, c.target_table
            FROM ref_country_codes c
            WHERE c.iso3_code IN (
                SELECT country_code FROM _member_updates
                UNION
                SELECT prev_country_code FROM _member_updates
                WHERE prev_country_code IS NOT NULL
            )
            ORDER BY c.iso3_code
            """
        ).fetchall()

        # 3. For each affected country, delete moved-out/updated IDs and insert latest rows.
        synced_counts: dict[str, int] = {}
        for iso3_code, target_table in affected_countries:
            table = _validate_table_name(target_table)
            conn.execute(_CREATE_COUNTRY_TABLE_DDL.format(table=table))

            conn.execute(
                f"""
                DELETE FROM {table}
                WHERE member_id IN (
                    SELECT member_id FROM _member_updates
                    WHERE prev_country_code = ? OR country_code = ?
                )
                """,
                [iso3_code, iso3_code],
            )
            conn.execute(
                f"""
                INSERT INTO {table} ({_TARGET_COLUMNS})
                SELECT {_TARGET_COLUMNS}
                FROM _member_updates
                WHERE country_code = ?
                """,
                [iso3_code],
            )
            synced_counts[table] = conn.execute(
                f"SELECT COUNT(*) FROM {table}"
            ).fetchone()[0]

        conn.execute("DROP TABLE IF EXISTS _member_updates")
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return synced_counts


if __name__ == "__main__":
    # Smoke test: run country split for Day 1 then Day 2 against skypoints.duckdb.
    with duckdb.connect("skypoints.duckdb") as con:
        for day in ("20240115", "20240116"):
            counts = run_country_split(con, day)
            print(f"After {day} split -> synced tables: {counts}")

        print("\nElena (223457) location check:")
        for tbl in ("table_usa", "table_india"):
            rows = con.execute(
                f"SELECT member_id, member_name, country_code, tier_code, stale_member "
                f"FROM {tbl} WHERE member_id = '223457'"
            ).fetchall()
            print(f"  {tbl}: {rows}")