import shutil
from datetime import date
from pathlib import Path

from tests.conftest import DATA_DIR, run_day


def test_day1_loads_raw_and_quarantines_bad_members(conn):
    summary = run_day(conn, "20240115")

    assert summary["raw"]["raw_member_lines"] == 14
    assert summary["raw"]["raw_redemption_payloads"] == 5
    assert summary["member_staging"] == {
        "stg_members": 9,
        "warned_members": 1,
        "quarantine_members": 4,
    }

    header = conn.execute(
        "SELECT raw_line FROM raw_member_lines WHERE line_number = 1"
    ).fetchone()[0]
    assert header.startswith("|H|")

    quarantine_reasons = {
        row[0]
        for row in conn.execute(
            "SELECT error_reason FROM quarantine_members WHERE feed_date = DATE '2024-01-15'"
        ).fetchall()
    }
    assert quarantine_reasons == {
        "DUPLICATE_MEMBER_ID_IN_BATCH",
        "MISSING_MEMBER_ID",
        "INVALID_ENROLLMENT_DATE",
    }

    sam = conn.execute(
        """
        SELECT dob, warnings
        FROM stg_members
        WHERE member_id = '223465'
        """
    ).fetchone()
    assert sam == (None, "DOB_INVALID_FORMAT")


def test_day1_derives_age_and_stale_member(conn):
    run_day(conn, "20240115")

    elena = conn.execute(
        """
        SELECT age, stale_member, country_code
        FROM stg_members
        WHERE member_id = '223457'
        """
    ).fetchone()
    # DOB 1985-03-05; birthday has not occurred yet on 2024-01-15.
    assert elena == (38, True, "USA")

    chloe = conn.execute(
        """
        SELECT last_flight_date, stale_member
        FROM stg_members
        WHERE member_id = '223462'
        """
    ).fetchone()
    assert chloe == (None, None)


def test_day2_moves_member_and_updates_redemption_status(conn):
    run_day(conn, "20240115")
    run_day(conn, "20240116")

    assert conn.execute(
        "SELECT COUNT(*) FROM table_usa WHERE member_id = '223457'"
    ).fetchone()[0] == 0
    assert conn.execute(
        """
        SELECT country_code, tier_code, stale_member
        FROM table_india
        WHERE member_id = '223457'
        """
    ).fetchone() == ("IND", "PLT", False)

    assert conn.execute(
        """
        SELECT feed_date, status
        FROM stg_redemptions
        WHERE txn_id = 'RX10092'
        ORDER BY feed_date
        """
    ).fetchall() == [
        (date(2024, 1, 15), "PENDING"),
        (date(2024, 1, 16), "COMPLETED"),
    ]
    assert conn.execute(
        "SELECT status FROM redemptions_current WHERE txn_id = 'RX10092'"
    ).fetchone()[0] == "COMPLETED"


def test_gold_summary_keeps_orphan_redemptions(conn):
    run_day(conn, "20240115")
    run_day(conn, "20240116")

    rows = conn.execute(
        """
        SELECT member_id, member_name, country_code, is_orphan_member,
               total_txns, completed_miles, pending_miles
        FROM vw_member_redemption_summary
        ORDER BY member_id
        """
    ).fetchall()
    assert rows == [
        ("223457", "Elena", "IND", False, 3, 32000, 0),
        ("223458", None, None, True, 1, 8500, 0),
        ("223466", "Vikas", "IND", False, 1, 0, 4000),
        ("999999", None, None, True, 1, 3000, 0),
    ]


def test_rerunning_a_day_is_idempotent(conn):
    run_day(conn, "20240115")
    first_counts = {
        "raw_member_lines": conn.execute("SELECT COUNT(*) FROM raw_member_lines").fetchone()[0],
        "stg_members": conn.execute("SELECT COUNT(*) FROM stg_members").fetchone()[0],
        "members_current": conn.execute("SELECT COUNT(*) FROM members_current").fetchone()[0],
        "redemptions_current": conn.execute("SELECT COUNT(*) FROM redemptions_current").fetchone()[0],
    }

    run_day(conn, "20240115")
    second_counts = {
        "raw_member_lines": conn.execute("SELECT COUNT(*) FROM raw_member_lines").fetchone()[0],
        "stg_members": conn.execute("SELECT COUNT(*) FROM stg_members").fetchone()[0],
        "members_current": conn.execute("SELECT COUNT(*) FROM members_current").fetchone()[0],
        "redemptions_current": conn.execute("SELECT COUNT(*) FROM redemptions_current").fetchone()[0],
    }
    assert second_counts == first_counts


def test_older_rerun_does_not_overwrite_newer_state(conn):
    run_day(conn, "20240115")
    run_day(conn, "20240116")
    run_day(conn, "20240115")

    assert conn.execute(
        "SELECT country_code FROM members_current WHERE member_id = '223457'"
    ).fetchone()[0] == "IND"
    assert conn.execute(
        "SELECT status FROM redemptions_current WHERE txn_id = 'RX10092'"
    ).fetchone()[0] == "COMPLETED"


def test_validations_pass_error_checks_and_warn_on_dirty_sample_data(conn):
    run_day(conn, "20240115")
    summary = run_day(conn, "20240116")
    validations = summary["validations"]

    assert validations["failed"] == 0
    assert validations["checks"] == 17
    assert validations["warnings"] == 4

    warn_names = {
        check["check_name"]
        for check in validations["scorecard"]
        if check["status"] == "WARN"
    }
    assert warn_names == {
        "orphan_redemptions_detected",
        "quarantined_member_rows",
        "quarantined_redemption_rows",
        "warned_member_rows",
    }


def test_new_country_is_synced_and_validated(conn, tmp_path: Path):
    data_dir = tmp_path / "data"
    shutil.copytree(DATA_DIR, data_dir)

    country_csv = data_dir / "reference" / "country_codes.csv"
    country_csv.write_text(
        country_csv.read_text(encoding="utf-8") + "JPN,JPN,Japan,table_japan\n",
        encoding="utf-8",
    )

    members_day2 = data_dir / "incoming" / "members_20240116.txt"
    members_day2.write_text(
        members_day2.read_text(encoding="utf-8")
        + "|D|Yuki|223499|20200101|20240110|GLD|Sam|TK|JPN|01011990|A\n",
        encoding="utf-8",
    )

    run_day(conn, "20240115", data_dir=data_dir)
    summary = run_day(conn, "20240116", data_dir=data_dir)

    assert conn.execute(
        "SELECT country_code FROM table_japan WHERE member_id = '223499'"
    ).fetchone()[0] == "JPN"
    assert summary["validations"]["failed"] == 0
