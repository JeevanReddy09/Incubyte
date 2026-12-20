"""Launch DuckDB's local Web UI on http://localhost:4213."""

import sys
import time
from pathlib import Path
import duckdb

DEFAULT_DB = Path(__file__).resolve().parents[2] / "skypoints.duckdb"

# Using sandbox for development testing.
DB_PATH = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_DB

with duckdb.connect(str(DB_PATH)) as con:
    con.execute("CALL start_ui()")
    print(f"DuckDB UI running for {DB_PATH} -> http://localhost:4213 (Ctrl+C to stop)")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopped.")
