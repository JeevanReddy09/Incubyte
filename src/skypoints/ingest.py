"""Raw-layer ingestion for SkyPoints daily feeds.

Design principles:
- Zero parsing at landing: flat-file lines and NDJSON objects are stored
  verbatim as raw text so malformed rows never break ingestion.
- Full lineage: every row captures (feed_date, source_file, line_number,
  ingested_at) to trace quarantined rows back to the exact source line.
- Idempotent per (feed_date, source_file): re-running a day replaces only
  that file's rows inside a single transaction, leaving other days intact.
"""

from __future__ import annotations

import csv
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb


def normalize_feed_date(feed_date: str | date) -> date:
    """Convert a batch feed date ('YYYYMMDD', 'YYYY-MM-DD', or date) to a date object.

    Used only for file discovery (members_YYYYMMDD.txt) and the feed_date metadata column —
    never for parsing dates inside the source payloads.
    """
    if isinstance(feed_date, date):
        return feed_date
    cleaned = feed_date.replace("-", "")
    return datetime.strptime(cleaned, "%Y%m%d").date()


def init_schema(conn: duckdb.DuckDBPyConnection, ddl_path: Path) -> None:
    """Ensure all Raw, Reference, and Quarantine tables exist before loading."""
    conn.execute(ddl_path.read_text(encoding="utf-8"))


def load_country_codes(conn: duckdb.DuckDBPyConnection, csv_path: Path) -> int:
    """Full-refresh ref_country_codes from the canonical country mapping CSV.

    Small reference table (~12-250 rows), so replacing it atomically keeps
    downstream country normalization in sync whenever new aliases are added.
    """
    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        rows = [
            (
                row["raw_code"].strip().upper(),
                row["iso3_code"].strip().upper(),
                row["country_name"].strip(),
                row["target_table"].strip().lower(),
            )
            for row in csv.DictReader(handle)
        ]

    conn.begin()
    try:
        conn.execute("DELETE FROM ref_country_codes")
        conn.executemany(
            "INSERT INTO ref_country_codes "
            "(raw_code, iso3_code, country_name, target_table) "
            "VALUES (?, ?, ?, ?)",
            rows,
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return len(rows)


def _ingest_raw_lines(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
    payload_col: str,
    file_path: Path,
    feed_date: date,
) -> int:
    """Load a file line-by-line verbatim into a raw landing table.

    - Preserves header lines (e.g., |H|...) so downstream validations can check
      schema headers while filtering |D| detail lines for staging.
    - Wraps DELETE + INSERT in one transaction so reruns are idempotent and
      mid-load failures never leave partial data.
    """
    source_file = file_path.name
    # One UTC batch timestamp for all rows loaded in this file run.
    ingested_at = datetime.now(timezone.utc).replace(tzinfo=None)

    rows: list[tuple[date, str, int, str, datetime]] = []
    with file_path.open("r", encoding="utf-8") as handle:
        # 1-indexed line_number matches editor lines & Snowflake METADATA$FILE_ROW_NUMBER.
        for line_number, line in enumerate(handle, start=1):
            raw_text = line.rstrip("\r\n")
            if raw_text == "":
                continue
            rows.append((feed_date, source_file, line_number, raw_text, ingested_at))

    conn.begin()
    try:
        # Delete only this (feed_date, source_file) slice so other days stay append-only.
        conn.execute(
            f"DELETE FROM {table_name} WHERE feed_date = ? AND source_file = ?",
            [feed_date, source_file],
        )
        conn.executemany(
            f"INSERT INTO {table_name} "
            f"(feed_date, source_file, line_number, {payload_col}, ingested_at) "
            f"VALUES (?, ?, ?, ?, ?)",
            rows,
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    return len(rows)


def ingest_member_file(
    conn: duckdb.DuckDBPyConnection,
    file_path: Path,
    feed_date: str | date,
) -> int:
    """Land a daily pipe-delimited member flat file into raw_member_lines."""
    return _ingest_raw_lines(
        conn=conn,
        table_name="raw_member_lines",
        payload_col="raw_line",
        file_path=file_path,
        feed_date=normalize_feed_date(feed_date),
    )


def ingest_redemption_file(
    conn: duckdb.DuckDBPyConnection,
    file_path: Path,
    feed_date: str | date,
) -> int:
    """Land a daily NDJSON redemption feed into raw_redemption_payloads."""
    return _ingest_raw_lines(
        conn=conn,
        table_name="raw_redemption_payloads",
        payload_col="raw_json",
        file_path=file_path,
        feed_date=normalize_feed_date(feed_date),
    )


def ingest_feed_date(
    conn: duckdb.DuckDBPyConnection,
    feed_date: str | date,
    data_dir: Path = Path("data"),
    ddl_path: Path = Path("sql/01_ddl.sql"),
) -> dict[str, int]:
    """Run full raw-layer ingestion for one daily feed_date.

    Returns row counts inserted per raw/reference table for logging and tests.
    """
    dt = normalize_feed_date(feed_date)
    stamp = dt.strftime("%Y%m%d")

    init_schema(conn, ddl_path)

    return {
        "ref_country_codes": load_country_codes(
            conn, data_dir / "reference" / "country_codes.csv"
        ),
        "raw_member_lines": ingest_member_file(
            conn, data_dir / "incoming" / f"members_{stamp}.txt", dt
        ),
        "raw_redemption_payloads": ingest_redemption_file(
            conn, data_dir / "incoming" / f"redemptions_{stamp}.json", dt
        ),
    }


if __name__ == "__main__":
    # Smoke test: load both sample days into a local DuckDB file and print counts.
    with duckdb.connect("skypoints.duckdb") as con:
        for day in ("20240115", "20240116"):
            loaded = ingest_feed_date(con, day)
            print(f"Feed {day} loaded: {loaded}")

        print("\nTotal rows in raw/reference tables:")
        for tbl in ("ref_country_codes", "raw_member_lines", "raw_redemption_payloads"):
            count = con.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0]
            print(f"  {tbl}: {count}")
