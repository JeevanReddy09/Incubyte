"""End-to-end daily ETL orchestrator for SkyPoints (Raw -> Staging -> Gold).

Runs one feed_date batch cleanly across all layers inside explicit transactions:
  1. Raw ingestion        (ingest.py + sql/01_ddl.sql)
  2. Member staging       (sql/02_stg_members.sql)
  3. Country split        (sql/03_country_split.sql + country_split.py)
  4. JSON redemptions     (sql/04_redemptions.sql + Gold join views)
  5. Post-load validations (sql/05_validations.sql)

Designed so pytest can pass an in-memory DuckDB connection (:memory:) and
custom directories without touching the local skypoints.duckdb file.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import duckdb

from src.skypoints.country_split import _validate_table_name, run_country_split
from src.skypoints.ingest import ingest_feed_date, normalize_feed_date


def run_sql_step(
    conn: duckdb.DuckDBPyConnection,
    sql_path: Path,
    feed_date: str | date,
) -> None:
    """Execute a parameterized SQL transformation file atomically for one feed_date."""
    dt = normalize_feed_date(feed_date)
    script = sql_path.read_text(encoding="utf-8")

    conn.begin()
    try:
        conn.execute("CREATE OR REPLACE TEMP TABLE _run_params (feed_date DATE)")
        conn.execute("INSERT INTO _run_params VALUES (?)", [dt])
        conn.execute(script)
        conn.execute("DROP TABLE IF EXISTS _run_params")
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def run_member_staging(
    conn: duckdb.DuckDBPyConnection,
    feed_date: str | date,
    sql_dir: Path = Path("sql"),
) -> dict[str, int]:
    """Run Deliverable 2 (member parsing, quarantine, warnings, Age, Stale_Member)."""
    dt = normalize_feed_date(feed_date)
    run_sql_step(conn, sql_dir / "02_stg_members.sql", dt)

    staged = conn.execute(
        "SELECT COUNT(*) FROM stg_members WHERE feed_date = ?", [dt]
    ).fetchone()[0]
    warned = conn.execute(
        "SELECT COUNT(*) FROM stg_members WHERE feed_date = ? AND warnings IS NOT NULL",
        [dt],
    ).fetchone()[0]
    quarantined = conn.execute(
        "SELECT COUNT(*) FROM quarantine_members WHERE feed_date = ?", [dt]
    ).fetchone()[0]

    return {
        "stg_members": staged,
        "warned_members": warned,
        "quarantine_members": quarantined,
    }


def run_redemptions(
    conn: duckdb.DuckDBPyConnection,
    feed_date: str | date,
    sql_dir: Path = Path("sql"),
) -> dict[str, int]:
    """Run Deliverable 4 (flatten JSON redemptions, quarantine, upsert current, join views)."""
    dt = normalize_feed_date(feed_date)
    run_sql_step(conn, sql_dir / "04_redemptions.sql", dt)

    staged = conn.execute(
        "SELECT COUNT(*) FROM stg_redemptions WHERE feed_date = ?", [dt]
    ).fetchone()[0]
    quarantined = conn.execute(
        "SELECT COUNT(*) FROM quarantine_redemptions WHERE feed_date = ?", [dt]
    ).fetchone()[0]
    current_total = conn.execute(
        "SELECT COUNT(*) FROM redemptions_current"
    ).fetchone()[0]

    return {
        "stg_redemptions": staged,
        "quarantine_redemptions": quarantined,
        "redemptions_current_total": current_total,
    }


def _scorecard_row(
    check_name: str,
    severity: str,
    failed_count: int,
    details: str,
) -> dict[str, Any]:
    """Build one uniform validation scorecard row."""
    if failed_count == 0:
        status = "PASS"
    elif severity == "WARN":
        status = "WARN"
    else:
        status = "FAIL"
    return {
        "check_name": check_name,
        "severity": severity,
        "failed_count": failed_count,
        "status": status,
        "details": details,
    }


def _country_target_tables(conn: duckdb.DuckDBPyConnection) -> list[str]:
    """Return validated per-country target tables from ref_country_codes."""
    rows = conn.execute(
        """
        SELECT DISTINCT target_table
        FROM ref_country_codes
        ORDER BY target_table
        """
    ).fetchall()
    return [_validate_table_name(row[0]) for row in rows]


def _existing_tables(conn: duckdb.DuckDBPyConnection) -> set[str]:
    """Return physical table names currently present in the connected database."""
    return {row[0] for row in conn.execute("SHOW TABLES").fetchall()}


def run_country_table_checks(conn: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    """Reconcile dynamic per-country tables against members_current.

    country_split.py creates table_* targets from ref_country_codes, so these
    two ERROR checks must discover the same table list instead of hardcoding
    the six sample countries.
    """
    target_tables = _country_target_tables(conn)
    existing = _existing_tables(conn)
    present_tables = [table for table in target_tables if table in existing]

    if present_tables:
        union_sql = " UNION ALL ".join(
            f"SELECT member_id FROM {table}" for table in present_tables
        )
        duplicate_count = conn.execute(
            f"""
            SELECT COUNT(*)
            FROM (
                SELECT member_id
                FROM ({union_sql})
                GROUP BY member_id
                HAVING COUNT(*) > 1
            )
            """
        ).fetchone()[0]
        country_row_count = sum(
            conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in present_tables
        )
    else:
        duplicate_count = 0
        country_row_count = 0

    members_current_count = conn.execute(
        "SELECT COUNT(*) FROM members_current"
    ).fetchone()[0]
    count_mismatch = abs(members_current_count - country_row_count)

    return [
        _scorecard_row(
            "country_tables_no_cross_country_duplicates",
            "ERROR",
            duplicate_count,
            "A member_id must exist in at most one per-country target table",
        ),
        _scorecard_row(
            "country_tables_match_members_current_count",
            "ERROR",
            count_mismatch,
            "Total rows across all per-country target tables must equal members_current",
        ),
    ]


def run_validations(
    conn: duckdb.DuckDBPyConnection,
    sql_dir: Path = Path("sql"),
    fail_on_error: bool = True,
) -> dict[str, Any]:
    """Run Deliverable 5 post-load audit checks and return the scorecard.

    Unlike steps 02-04, this script is a read-only warehouse audit: it does not
    take _run_params and must run after Gold tables and join views exist.
    Country-table checks are generated from ref_country_codes so new countries
    stay aligned with country_split.py.
    WARN checks are expected on dirty sample feeds; any ERROR check fails the batch.
    """
    script = (sql_dir / "05_validations.sql").read_text(encoding="utf-8")
    rows = conn.execute(script).fetchall()

    checks = [
        {
            "check_name": row[0],
            "severity": row[1],
            "failed_count": row[2],
            "status": row[3],
            "details": row[4],
        }
        for row in rows
    ]
    checks.extend(run_country_table_checks(conn))
    checks.sort(key=lambda check: (0 if check["severity"] == "ERROR" else 1, check["check_name"]))

    failed_errors = [check for check in checks if check["status"] == "FAIL"]
    warnings = [check for check in checks if check["status"] == "WARN"]

    summary = {
        "checks": len(checks),
        "passed": sum(1 for check in checks if check["status"] == "PASS"),
        "warnings": len(warnings),
        "failed": len(failed_errors),
        "scorecard": checks,
    }

    if fail_on_error and failed_errors:
        names = ", ".join(check["check_name"] for check in failed_errors)
        raise RuntimeError(f"Validation ERROR checks failed: {names}")

    return summary


def run_daily_pipeline(
    conn: duckdb.DuckDBPyConnection,
    feed_date: str | date,
    data_dir: Path = Path("data"),
    sql_dir: Path = Path("sql"),
) -> dict[str, Any]:
    """Execute the full daily ETL pipeline for a single feed_date."""
    dt = normalize_feed_date(feed_date)

    raw_counts = ingest_feed_date(
        conn=conn,
        feed_date=dt,
        data_dir=data_dir,
        ddl_path=sql_dir / "01_ddl.sql",
    )
    member_counts = run_member_staging(conn=conn, feed_date=dt, sql_dir=sql_dir)
    country_counts = run_country_split(
        conn=conn,
        feed_date=dt,
        sql_path=sql_dir / "03_country_split.sql",
    )
    redemption_counts = run_redemptions(conn=conn, feed_date=dt, sql_dir=sql_dir)
    validation_summary = run_validations(conn=conn, sql_dir=sql_dir)

    return {
        "feed_date": dt.isoformat(),
        "raw": raw_counts,
        "member_staging": member_counts,
        "country_tables": country_counts,
        "redemptions": redemption_counts,
        "validations": validation_summary,
    }


if __name__ == "__main__":
    # Smoke test: run Day 1 -> Day 2 end-to-end on skypoints.duckdb and print a summary.
    with duckdb.connect("skypoints.duckdb") as con:
        for day in ("20240115", "20240116"):
            summary = run_daily_pipeline(con, day)
            print(f"\n=== Feed {day} ===")
            for section, metrics in summary.items():
                if section == "feed_date":
                    continue
                if section == "validations":
                    print(
                        "  validations: "
                        f"checks={metrics['checks']} passed={metrics['passed']} "
                        f"warnings={metrics['warnings']} failed={metrics['failed']}"
                    )
                    for check in metrics["scorecard"]:
                        print(
                            f"    {check['status']:4}  {check['check_name']}: "
                            f"{check['failed_count']}"
                        )
                    continue
                print(f"  {section}: {metrics}")

        print("\n=== Gold: vw_member_redemption_summary ===")
        rows = con.execute(
            """
            SELECT member_id, member_name, country_code, tier_code,
                   is_orphan_member, total_txns, completed_miles, pending_miles
            FROM vw_member_redemption_summary
            ORDER BY member_id
            """
        ).fetchall()
        for row in rows:
            print(" ", row)
