from pathlib import Path

import duckdb
import pytest

from src.skypoints.pipeline import run_daily_pipeline

REPO_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = REPO_ROOT / "data"
SQL_DIR = REPO_ROOT / "sql"


@pytest.fixture
def conn():
    """Fresh in-memory DuckDB for each test."""
    with duckdb.connect(":memory:") as connection:
        yield connection


def run_day(conn, feed_date: str, data_dir: Path = DATA_DIR):
    """Run the full daily pipeline against repo SQL and the given data directory."""
    return run_daily_pipeline(
        conn,
        feed_date,
        data_dir=data_dir,
        sql_dir=SQL_DIR,
    )
