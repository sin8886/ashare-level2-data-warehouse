from __future__ import annotations

import runpy
import sqlite3
from pathlib import Path

import pytest

from ashare_warehouse.audit.s_order_repository import SOrderRepository
from ashare_warehouse.audit.s_order_scanner import SOrderScanResult

SCHEMA = runpy.run_path("scripts/audit/init_s_order_audit_db.py")["SCHEMA"]


@pytest.fixture
def repository(tmp_path: Path) -> SOrderRepository:
    db_path = tmp_path / "test_audit.sqlite3"

    with sqlite3.connect(db_path) as conn:
        conn.executescript(SCHEMA)

    return SOrderRepository(db_path)


def make_result(
    *,
    file_size_bytes: int = 1024,
    file_mtime_ns: int = 123456789,
    rows_scanned: int = 100,
    s_count: int = 2,
    s_zero_price_qty_count: int = 1,
    s_time_counts: dict[str, int] | None = None,
) -> SOrderScanResult:
    return SOrderScanResult(
        file_path="/tmp/600000.SH.csv",
        file_size_bytes=file_size_bytes,
        file_mtime_ns=file_mtime_ns,
        rows_scanned=rows_scanned,
        s_count=s_count,
        s_zero_price_qty_count=s_zero_price_qty_count,
        s_time_counts=s_time_counts
        if s_time_counts is not None
        else {"92500000": 1, "150000000": 1},
        duration_seconds=0.5,
    )


def save_success(
    repository: SOrderRepository,
    result: SOrderScanResult,
) -> None:
    repository.save_security_result(
        trade_date="20261030",
        security_code="600000.SH",
        market="SH",
        relative_path="600000.SH/逐笔委托.csv",
        result=result,
        status="SUCCESS",
    )


def test_create_run(repository: SOrderRepository) -> None:
    run_id = repository.create_run(
        trade_date="20261030",
        data_root="/tmp/test_data",
        total_securities=1,
    )

    with sqlite3.connect(repository.db_path) as conn:
        row = conn.execute(
            """
            SELECT trade_date, status, total_securities
            FROM scan_runs
            WHERE run_id = ?
            """,
            (run_id,),
        ).fetchone()

    assert row == ("20261030", "RUNNING", 1)


def test_save_result_and_fingerprints(
    repository: SOrderRepository,
) -> None:
    save_success(repository, make_result())

    assert repository.get_successful_fingerprints("20261030") == {
        "600000.SH": (1024, 123456789, "csv-reader-v1")
    }

    with sqlite3.connect(repository.db_path) as conn:
        row = conn.execute(
            """
            SELECT rows_scanned, s_count, s_zero_price_qty_count
            FROM security_scan_results
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchone()

    assert row == (100, 2, 1)


def test_save_result_persists_parser_version(
    repository: SOrderRepository,
) -> None:
    repository.save_security_result(
        trade_date="20261030",
        security_code="600000.SH",
        market="SH",
        relative_path="600000.SH/逐笔委托.csv",
        result=make_result(),
        status="SUCCESS",
        parser_version="csv-reader-v2",
    )

    with sqlite3.connect(repository.db_path) as conn:
        row = conn.execute(
            """
            SELECT parser_version
            FROM security_scan_results
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchone()

    assert row == ("csv-reader-v2",)
    assert repository.get_successful_fingerprints("20261030") == {
        "600000.SH": (1024, 123456789, "csv-reader-v2")
    }


def test_upsert_replaces_old_time_distribution(
    repository: SOrderRepository,
) -> None:
    save_success(repository, make_result())

    updated = make_result(
        file_size_bytes=2048,
        file_mtime_ns=987654321,
        rows_scanned=200,
        s_count=1,
        s_zero_price_qty_count=0,
        s_time_counts={"93000000": 1},
    )
    save_success(repository, updated)

    assert repository.get_successful_fingerprints("20261030") == {
        "600000.SH": (2048, 987654321, "csv-reader-v1")
    }

    with sqlite3.connect(repository.db_path) as conn:
        security_count = conn.execute("SELECT COUNT(*) FROM security_scan_results").fetchone()[0]

        time_rows = conn.execute(
            """
            SELECT raw_time, record_count
            FROM s_time_distribution
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchall()

    assert security_count == 1
    assert time_rows == [("93000000", 1)]


def test_transaction_rolls_back_both_tables(
    repository: SOrderRepository,
) -> None:
    save_success(repository, make_result())

    invalid = make_result(
        file_size_bytes=2048,
        rows_scanned=200,
        s_time_counts={None: 1},  # type: ignore[dict-item]
    )

    with pytest.raises(sqlite3.IntegrityError):
        save_success(repository, invalid)

    with sqlite3.connect(repository.db_path) as conn:
        security = conn.execute(
            """
            SELECT file_size_bytes, rows_scanned
            FROM security_scan_results
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchone()

        times = conn.execute(
            """
            SELECT raw_time, record_count
            FROM s_time_distribution
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchall()

    assert security == (1024, 100)
    assert times == [
        ("150000000", 1),
        ("92500000", 1),
    ]


def test_save_and_query_error_result(
    repository: SOrderRepository,
) -> None:
    repository.save_security_result(
        trade_date="20261030",
        security_code="600036.SH",
        market="SH",
        relative_path="600036.SH/逐笔委托.csv",
        result=None,
        status="ERROR",
        error_type="ValueError",
        error_message="Test parsing error",
    )

    assert repository.get_error_codes("20261030") == ["600036.SH"]


def test_finish_run(repository: SOrderRepository) -> None:
    run_id = repository.create_run(
        trade_date="20261030",
        data_root="/tmp/test_data",
        total_securities=1,
    )

    repository.finish_run(
        run_id=run_id,
        status="SUCCESS",
        success_count=1,
        error_count=0,
        duration_seconds=1.3,
    )

    with sqlite3.connect(repository.db_path) as conn:
        row = conn.execute(
            "SELECT status, success_count, error_count FROM scan_runs WHERE run_id = ?",
            (run_id,),
        ).fetchone()

    assert row == ("SUCCESS", 1, 0)


def test_recover_interrupted_runs(
    repository: SOrderRepository,
) -> None:
    running_id = repository.create_run(
        trade_date="20261030",
        data_root="/tmp/test_data",
        total_securities=1,
    )

    success_id = repository.create_run(
        trade_date="20261030",
        data_root="/tmp/test_data",
        total_securities=1,
    )
    repository.finish_run(
        run_id=success_id,
        status="SUCCESS",
        success_count=1,
        error_count=0,
        duration_seconds=1.0,
    )

    recovered_count = repository.recover_interrupted_runs()

    assert recovered_count == 1

    with sqlite3.connect(repository.db_path) as conn:
        rows = conn.execute(
            """
            SELECT run_id, status, finished_at, notes
            FROM scan_runs
            ORDER BY run_id
            """
        ).fetchall()

    recovered = rows[0]
    completed = rows[1]

    assert recovered[0] == running_id
    assert recovered[1] == "INTERRUPTED"
    assert recovered[2] is not None
    assert "Recovered as interrupted" in recovered[3]

    assert completed[0] == success_id
    assert completed[1] == "SUCCESS"

    # Re-running recovery must not modify already recovered runs.
    assert repository.recover_interrupted_runs() == 0
