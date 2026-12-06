from __future__ import annotations

import csv
import os
import runpy
import sqlite3
from pathlib import Path

import pytest

from ashare_warehouse.audit import s_order_scheduler
from ashare_warehouse.audit.s_order_lock import SOrderScanLock
from ashare_warehouse.audit.s_order_scanner import SOrderScanResult
from ashare_warehouse.audit.s_order_scheduler import SOrderScheduler

SCHEMA = runpy.run_path("scripts/audit/init_s_order_audit_db.py")["SCHEMA"]


@pytest.fixture
def scheduler_environment(tmp_path: Path) -> dict[str, Path]:
    data_root = tmp_path / "data"
    security_dir = data_root / "600000.SH"
    security_dir.mkdir(parents=True)

    order_file = security_dir / "逐笔委托.csv"
    order_file.write_text("test data\n", encoding="utf-8")

    manifest_path = tmp_path / "manifest.csv"

    with manifest_path.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "trade_date",
                "security_code",
                "file_type",
                "relative_path",
                "file_size_bytes",
                "file_exists",
                "scan_timestamp",
            ],
        )
        writer.writeheader()
        writer.writerow(
            {
                "trade_date": "20261030",
                "security_code": "600000.SH",
                "file_type": "逐笔委托",
                "relative_path": "600000.SH/逐笔委托.csv",
                "file_size_bytes": order_file.stat().st_size,
                "file_exists": "True",
                "scan_timestamp": "2026-12-04T00:00:00+00:00",
            }
        )

    db_path = tmp_path / "audit.sqlite3"

    with sqlite3.connect(db_path) as conn:
        conn.executescript(SCHEMA)

    return {
        "data_root": data_root,
        "manifest_path": manifest_path,
        "db_path": db_path,
        "lock_path": db_path.with_name(f"{db_path.name}.lock"),
        "order_file": order_file,
    }


def test_scheduler_scans_one_security_successfully(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment

    def fake_scan(file_path: Path) -> SOrderScanResult:
        stat = file_path.stat()

        return SOrderScanResult(
            file_path=str(file_path),
            file_size_bytes=stat.st_size,
            file_mtime_ns=stat.st_mtime_ns,
            rows_scanned=100,
            s_count=2,
            s_zero_price_qty_count=1,
            s_time_counts={
                "92500000": 1,
                "150000000": 1,
            },
            duration_seconds=0.5,
        )

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        fake_scan,
    )

    scheduler = SOrderScheduler(
        manifest_path=paths["manifest_path"],
        data_root=paths["data_root"],
        trade_date="20261030",
        db_path=paths["db_path"],
    )

    summary = scheduler.run()

    assert summary.total_securities == 1
    assert summary.scanned_count == 1
    assert summary.skipped_count == 0
    assert summary.success_count == 1
    assert summary.error_count == 0
    assert summary.missing_count == 0
    assert summary.status == "SUCCESS"

    with sqlite3.connect(paths["db_path"]) as conn:
        run = conn.execute(
            """
            SELECT status, total_securities, success_count, error_count
            FROM scan_runs
            WHERE run_id = ?
            """,
            (summary.run_id,),
        ).fetchone()

        security = conn.execute(
            """
            SELECT status, rows_scanned, s_count
            FROM security_scan_results
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchone()

        time_rows = conn.execute(
            """
            SELECT raw_time, record_count
            FROM s_time_distribution
            WHERE trade_date = ? AND security_code = ?
            ORDER BY raw_time
            """,
            ("20261030", "600000.SH"),
        ).fetchall()

    assert run == ("SUCCESS", 1, 1, 0)
    assert security == ("SUCCESS", 100, 2)
    assert time_rows == [
        ("150000000", 1),
        ("92500000", 1),
    ]


def test_scheduler_skips_unchanged_successful_security(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment
    scan_calls = 0

    def fake_scan(file_path: Path) -> SOrderScanResult:
        nonlocal scan_calls
        scan_calls += 1
        stat = file_path.stat()

        return SOrderScanResult(
            file_path=str(file_path),
            file_size_bytes=stat.st_size,
            file_mtime_ns=stat.st_mtime_ns,
            rows_scanned=100,
            s_count=2,
            s_zero_price_qty_count=1,
            s_time_counts={"92500000": 1, "150000000": 1},
            duration_seconds=0.5,
        )

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        fake_scan,
    )

    scheduler = SOrderScheduler(
        manifest_path=paths["manifest_path"],
        data_root=paths["data_root"],
        trade_date="20261030",
        db_path=paths["db_path"],
    )

    first = scheduler.run()
    second = scheduler.run()

    assert first.status == "SUCCESS"
    assert first.scanned_count == 1
    assert first.success_count == 1
    assert first.skipped_count == 0

    assert second.status == "SUCCESS"
    assert second.scanned_count == 0
    assert second.success_count == 0
    assert second.skipped_count == 1

    assert scan_calls == 1

    with sqlite3.connect(paths["db_path"]) as conn:
        runs = conn.execute(
            """
            SELECT status, success_count, error_count
            FROM scan_runs
            ORDER BY run_id
            """
        ).fetchall()

        security_count = conn.execute(
            """
            SELECT COUNT(*)
            FROM security_scan_results
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchone()[0]

    assert runs == [
        ("SUCCESS", 1, 0),
        ("SUCCESS", 0, 0),
    ]
    assert security_count == 1


def test_scheduler_records_scan_error_and_finishes_run(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment

    def failing_scan(file_path: Path) -> SOrderScanResult:
        raise ValueError("Simulated CSV parsing failure")

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        failing_scan,
    )

    scheduler = SOrderScheduler(
        manifest_path=paths["manifest_path"],
        data_root=paths["data_root"],
        trade_date="20261030",
        db_path=paths["db_path"],
    )

    summary = scheduler.run()

    assert summary.total_securities == 1
    assert summary.scanned_count == 1
    assert summary.success_count == 0
    assert summary.error_count == 1
    assert summary.status == "FAILED"

    with sqlite3.connect(paths["db_path"]) as conn:
        run = conn.execute(
            """
            SELECT status, success_count, error_count
            FROM scan_runs
            WHERE run_id = ?
            """,
            (summary.run_id,),
        ).fetchone()

        security = conn.execute(
            """
            SELECT status, error_type, error_message
            FROM security_scan_results
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchone()

    assert run == ("FAILED", 0, 1)
    assert security == (
        "ERROR",
        "ValueError",
        "Simulated CSV parsing failure",
    )


def test_scheduler_propagates_database_error_and_marks_run_failed(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment

    def fake_scan(file_path: Path) -> SOrderScanResult:
        stat = file_path.stat()

        return SOrderScanResult(
            file_path=str(file_path),
            file_size_bytes=stat.st_size,
            file_mtime_ns=stat.st_mtime_ns,
            rows_scanned=100,
            s_count=2,
            s_zero_price_qty_count=1,
            s_time_counts={"92500000": 2},
            duration_seconds=0.5,
        )

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        fake_scan,
    )

    scheduler = SOrderScheduler(
        manifest_path=paths["manifest_path"],
        data_root=paths["data_root"],
        trade_date="20261030",
        db_path=paths["db_path"],
    )

    def fail_persistence(*args: object, **kwargs: object) -> None:
        raise sqlite3.OperationalError("Simulated database write failure")

    monkeypatch.setattr(
        scheduler.repository,
        "save_security_result",
        fail_persistence,
    )

    with pytest.raises(
        sqlite3.OperationalError,
        match="Simulated database write failure",
    ):
        scheduler.run()

    # The scheduler must release its lock after an unhandled exception.
    with SOrderScanLock(paths["lock_path"]):
        pass

    with sqlite3.connect(paths["db_path"]) as conn:
        runs = conn.execute(
            """
            SELECT status, success_count, error_count, notes
            FROM scan_runs
            """
        ).fetchall()

        security_count = conn.execute(
            """
            SELECT COUNT(*)
            FROM security_scan_results
            """
        ).fetchone()[0]

    assert len(runs) == 1
    assert runs[0][0:3] == ("FAILED", 0, 1)
    assert "Simulated database write failure" in runs[0][3]
    assert security_count == 0


def test_scheduler_marks_run_interrupted_on_keyboard_interrupt(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment

    def interrupted_scan(file_path: Path) -> SOrderScanResult:
        raise KeyboardInterrupt

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        interrupted_scan,
    )

    scheduler = SOrderScheduler(
        manifest_path=paths["manifest_path"],
        data_root=paths["data_root"],
        trade_date="20261030",
        db_path=paths["db_path"],
    )

    with pytest.raises(KeyboardInterrupt):
        scheduler.run()

    # The scheduler must release its lock after interruption.
    with SOrderScanLock(paths["lock_path"]):
        pass

    with sqlite3.connect(paths["db_path"]) as conn:
        runs = conn.execute(
            """
            SELECT status, success_count, error_count, notes
            FROM scan_runs
            """
        ).fetchall()

        security_count = conn.execute(
            """
            SELECT COUNT(*)
            FROM security_scan_results
            """
        ).fetchone()[0]

    assert len(runs) == 1
    assert runs[0][0:3] == ("INTERRUPTED", 0, 0)
    assert runs[0][3] == "Interrupted by user"
    assert security_count == 0


def test_scheduler_recovers_previous_running_batch(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment

    with sqlite3.connect(paths["db_path"]) as conn:
        conn.execute(
            """
            INSERT INTO scan_runs (
                trade_date,
                data_root,
                parser_name,
                parser_version,
                status,
                started_at,
                total_securities
            )
            VALUES (
                '20261030',
                ?,
                'csv.reader',
                'csv-reader-v1',
                'RUNNING',
                '2026-12-04T00:00:00+00:00',
                1
            )
            """,
            (str(paths["data_root"]),),
        )

    def fake_scan(file_path: Path) -> SOrderScanResult:
        stat = file_path.stat()
        return SOrderScanResult(
            file_path=str(file_path),
            file_size_bytes=stat.st_size,
            file_mtime_ns=stat.st_mtime_ns,
            rows_scanned=100,
            s_count=2,
            s_zero_price_qty_count=1,
            s_time_counts={"92500000": 2},
            duration_seconds=0.5,
        )

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        fake_scan,
    )

    scheduler = SOrderScheduler(
        manifest_path=paths["manifest_path"],
        data_root=paths["data_root"],
        trade_date="20261030",
        db_path=paths["db_path"],
    )

    summary = scheduler.run()

    with sqlite3.connect(paths["db_path"]) as conn:
        runs = conn.execute(
            """
            SELECT status, notes
            FROM scan_runs
            ORDER BY run_id
            """
        ).fetchall()

    assert runs[0][0] == "INTERRUPTED"
    assert "Recovered as interrupted during startup" in runs[0][1]
    assert runs[1][0] == "SUCCESS"
    assert "Recovered runs=1" in runs[1][1]
    assert summary.status == "SUCCESS"
    assert summary.success_count == 1


def test_scheduler_records_missing_file(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment

    paths["order_file"].unlink()

    def unexpected_scan(file_path: Path) -> SOrderScanResult:
        raise AssertionError("Missing file must not be scanned")

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        unexpected_scan,
    )

    scheduler = SOrderScheduler(
        manifest_path=paths["manifest_path"],
        data_root=paths["data_root"],
        trade_date="20261030",
        db_path=paths["db_path"],
    )

    summary = scheduler.run()

    assert summary.scanned_count == 1
    assert summary.missing_count == 1
    assert summary.error_count == 1
    assert summary.success_count == 0
    assert summary.status == "FAILED"

    with sqlite3.connect(paths["db_path"]) as conn:
        security = conn.execute(
            """
            SELECT status, error_type
            FROM security_scan_results
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchone()

        run = conn.execute(
            """
            SELECT status, success_count, error_count
            FROM scan_runs
            WHERE run_id = ?
            """,
            (summary.run_id,),
        ).fetchone()

    assert security == ("MISSING", "FileNotFoundError")
    assert run == ("FAILED", 0, 1)


def test_scheduler_rejects_symlink_file(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment
    original_file = paths["order_file"]
    internal_file = paths["data_root"] / "internal_order.csv"

    internal_file.write_text(
        "委托类型,时间,委托价格,委托数量\\nS,92500000,0,0\\n",
        encoding="utf-8",
    )

    original_file.unlink()
    original_file.symlink_to(internal_file)

    def unexpected_scan(file_path: Path) -> SOrderScanResult:
        raise AssertionError("Symlink files must never be scanned")

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        unexpected_scan,
    )

    scheduler = SOrderScheduler(
        manifest_path=paths["manifest_path"],
        data_root=paths["data_root"],
        trade_date="20261030",
        db_path=paths["db_path"],
    )

    summary = scheduler.run()

    assert summary.scanned_count == 1
    assert summary.error_count == 1
    assert summary.missing_count == 0
    assert summary.status == "FAILED"

    with sqlite3.connect(paths["db_path"]) as conn:
        security = conn.execute(
            """
            SELECT status, error_type
            FROM security_scan_results
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchone()

    assert security == ("ERROR", "SymlinkRejected")


def test_scheduler_rejects_file_changed_during_scanning(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment

    def fake_scan(file_path: Path) -> SOrderScanResult:
        before = file_path.stat()

        # Simulate another process modifying the source during scanning.
        file_path.write_text(
            "modified source data with a different length\n",
            encoding="utf-8",
        )

        return SOrderScanResult(
            file_path=str(file_path),
            file_size_bytes=before.st_size,
            file_mtime_ns=before.st_mtime_ns,
            rows_scanned=100,
            s_count=2,
            s_zero_price_qty_count=1,
            s_time_counts={"92500000": 2},
            duration_seconds=0.5,
        )

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        fake_scan,
    )

    scheduler = SOrderScheduler(
        manifest_path=paths["manifest_path"],
        data_root=paths["data_root"],
        trade_date="20261030",
        db_path=paths["db_path"],
    )

    summary = scheduler.run()

    assert summary.scanned_count == 1
    assert summary.success_count == 0
    assert summary.error_count == 1
    assert summary.status == "FAILED"

    with sqlite3.connect(paths["db_path"]) as conn:
        security = conn.execute(
            """
            SELECT status, error_type, rows_scanned, s_count
            FROM security_scan_results
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchone()

        run = conn.execute(
            """
            SELECT status, success_count, error_count
            FROM scan_runs
            WHERE run_id = ?
            """,
            (summary.run_id,),
        ).fetchone()

    assert security == ("ERROR", "RuntimeError", 0, 0)
    assert run == ("FAILED", 0, 1)


def test_scheduler_does_not_start_when_lock_is_held(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment
    scan_calls = 0

    def unexpected_scan(file_path: Path) -> SOrderScanResult:
        nonlocal scan_calls
        scan_calls += 1
        raise AssertionError("Scanner must not run when lock is held")

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        unexpected_scan,
    )

    scheduler = SOrderScheduler(
        manifest_path=paths["manifest_path"],
        data_root=paths["data_root"],
        trade_date="20261030",
        db_path=paths["db_path"],
    )

    with SOrderScanLock(paths["lock_path"]):
        with pytest.raises(RuntimeError):
            scheduler.run()

    assert scan_calls == 0

    with sqlite3.connect(paths["db_path"]) as conn:
        run_count = conn.execute("SELECT COUNT(*) FROM scan_runs").fetchone()[0]

        security_count = conn.execute("SELECT COUNT(*) FROM security_scan_results").fetchone()[0]

    assert run_count == 0
    assert security_count == 0


def test_scheduler_rescans_when_file_mtime_changes(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment
    scan_calls = 0

    def fake_scan(file_path: Path) -> SOrderScanResult:
        nonlocal scan_calls
        scan_calls += 1
        stat = file_path.stat()

        return SOrderScanResult(
            file_path=str(file_path),
            file_size_bytes=stat.st_size,
            file_mtime_ns=stat.st_mtime_ns,
            rows_scanned=100,
            s_count=2,
            s_zero_price_qty_count=1,
            s_time_counts={"92500000": 2},
            duration_seconds=0.5,
        )

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        fake_scan,
    )

    def make_scheduler() -> SOrderScheduler:
        return SOrderScheduler(
            manifest_path=paths["manifest_path"],
            data_root=paths["data_root"],
            trade_date="20261030",
            db_path=paths["db_path"],
        )

    first = make_scheduler().run()

    original_stat = paths["order_file"].stat()

    os.utime(
        paths["order_file"],
        ns=(
            original_stat.st_atime_ns,
            original_stat.st_mtime_ns + 2_000_000_000,
        ),
    )

    updated_stat = paths["order_file"].stat()

    assert updated_stat.st_size == original_stat.st_size
    assert updated_stat.st_mtime_ns != original_stat.st_mtime_ns

    second = make_scheduler().run()

    assert first.status == "SUCCESS"
    assert second.status == "SUCCESS"
    assert first.scanned_count == 1
    assert second.scanned_count == 1
    assert second.skipped_count == 0
    assert scan_calls == 2

    with sqlite3.connect(paths["db_path"]) as conn:
        runs = conn.execute(
            """
            SELECT status, success_count, error_count
            FROM scan_runs
            ORDER BY run_id
            """
        ).fetchall()

        security_count = conn.execute(
            """
            SELECT COUNT(*)
            FROM security_scan_results
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchone()[0]

    assert runs == [
        ("SUCCESS", 1, 0),
        ("SUCCESS", 1, 0),
    ]
    assert security_count == 1


def test_scheduler_rejects_file_size_changed_since_manifest(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment
    scan_called = False

    def fake_scan(file_path: Path) -> SOrderScanResult:
        nonlocal scan_called
        scan_called = True
        raise AssertionError("Scanner must not run when manifest size is stale")

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        fake_scan,
    )

    original_size = paths["order_file"].stat().st_size

    with paths["order_file"].open("a", encoding="utf-8") as file:
        file.write("x")

    assert paths["order_file"].stat().st_size == original_size + 1

    scheduler = SOrderScheduler(
        manifest_path=paths["manifest_path"],
        data_root=paths["data_root"],
        trade_date="20261030",
        db_path=paths["db_path"],
    )

    summary = scheduler.run()

    assert summary.status == "FAILED"
    assert summary.error_count == 1
    assert summary.success_count == 0
    assert scan_called is False

    with sqlite3.connect(paths["db_path"]) as conn:
        run = conn.execute(
            """
            SELECT status, success_count, error_count
            FROM scan_runs
            WHERE run_id = ?
            """,
            (summary.run_id,),
        ).fetchone()

        security = conn.execute(
            """
            SELECT status, error_type, error_message
            FROM security_scan_results
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchone()

    assert run == ("FAILED", 0, 1)
    assert security[0] == "ERROR"
    assert security[1] == "ValueError"
    assert "File size does not match manifest" in security[2]


def test_scheduler_rescans_after_manifest_is_updated(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment
    scan_calls = 0

    def fake_scan(file_path: Path) -> SOrderScanResult:
        nonlocal scan_calls
        scan_calls += 1
        stat = file_path.stat()

        return SOrderScanResult(
            file_path=str(file_path),
            file_size_bytes=stat.st_size,
            file_mtime_ns=stat.st_mtime_ns,
            rows_scanned=120,
            s_count=3,
            s_zero_price_qty_count=1,
            s_time_counts={"92500000": 3},
            duration_seconds=0.6,
        )

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        fake_scan,
    )

    def make_scheduler() -> SOrderScheduler:
        return SOrderScheduler(
            manifest_path=paths["manifest_path"],
            data_root=paths["data_root"],
            trade_date="20261030",
            db_path=paths["db_path"],
        )

    # 第一次使用旧 Manifest，文件大小变化后应被拒绝。
    with paths["order_file"].open("a", encoding="utf-8") as file:
        file.write("additional data\n")

    first = make_scheduler().run()

    assert first.status == "FAILED"
    assert first.error_count == 1
    assert scan_calls == 0

    # 更新 Manifest 中的文件大小。
    updated_size = paths["order_file"].stat().st_size

    with paths["manifest_path"].open(
        "r",
        encoding="utf-8",
        newline="",
    ) as file:
        reader = csv.DictReader(file)
        rows = list(reader)
        fieldnames = reader.fieldnames

    assert fieldnames is not None
    assert len(rows) == 1

    rows[0]["file_size_bytes"] = str(updated_size)

    with paths["manifest_path"].open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    # 第二次使用更新后的 Manifest，应正常扫描成功。
    second = make_scheduler().run()

    assert second.status == "SUCCESS"
    assert second.scanned_count == 1
    assert second.success_count == 1
    assert second.error_count == 0
    assert scan_calls == 1

    with sqlite3.connect(paths["db_path"]) as conn:
        security = conn.execute(
            """
            SELECT status, file_size_bytes, rows_scanned, s_count
            FROM security_scan_results
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchone()

        runs = conn.execute(
            """
            SELECT status, success_count, error_count
            FROM scan_runs
            ORDER BY run_id
            """
        ).fetchall()

    assert security == ("SUCCESS", updated_size, 120, 3)
    assert runs == [
        ("FAILED", 0, 1),
        ("SUCCESS", 1, 0),
    ]


def test_scheduler_rescans_when_parser_version_changes(
    scheduler_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = scheduler_environment
    scan_calls = 0

    def fake_scan(file_path: Path) -> SOrderScanResult:
        nonlocal scan_calls
        scan_calls += 1
        stat = file_path.stat()

        return SOrderScanResult(
            file_path=str(file_path),
            file_size_bytes=stat.st_size,
            file_mtime_ns=stat.st_mtime_ns,
            rows_scanned=100 + scan_calls,
            s_count=scan_calls,
            s_zero_price_qty_count=1,
            s_time_counts={"92500000": scan_calls},
            duration_seconds=0.5,
        )

    monkeypatch.setattr(
        s_order_scheduler,
        "scan_s_order_file",
        fake_scan,
    )

    def make_scheduler() -> SOrderScheduler:
        return SOrderScheduler(
            manifest_path=paths["manifest_path"],
            data_root=paths["data_root"],
            trade_date="20261030",
            db_path=paths["db_path"],
        )

    original_stat = paths["order_file"].stat()

    # 第一次使用原解析器版本。
    first = make_scheduler().run()

    # 模拟解析器升级，不修改文件本身。
    monkeypatch.setattr(
        s_order_scheduler,
        "PARSER_VERSION",
        "csv-reader-v2",
    )

    updated_stat = paths["order_file"].stat()

    assert updated_stat.st_size == original_stat.st_size
    assert updated_stat.st_mtime_ns == original_stat.st_mtime_ns

    # 第二次运行应因解析器版本变化而重新扫描。
    second = make_scheduler().run()

    assert first.status == "SUCCESS"
    assert first.scanned_count == 1

    assert second.status == "SUCCESS"
    assert second.scanned_count == 1
    assert second.skipped_count == 0
    assert scan_calls == 2

    with sqlite3.connect(paths["db_path"]) as conn:
        security = conn.execute(
            """
            SELECT status, parser_version, rows_scanned, s_count
            FROM security_scan_results
            WHERE trade_date = ? AND security_code = ?
            """,
            ("20261030", "600000.SH"),
        ).fetchone()

        runs = conn.execute(
            """
            SELECT status, parser_version, success_count, error_count
            FROM scan_runs
            ORDER BY run_id
            """
        ).fetchall()

    assert security == ("SUCCESS", "csv-reader-v2", 102, 2)
    assert runs == [
        ("SUCCESS", "csv-reader-v1", 1, 0),
        ("SUCCESS", "csv-reader-v2", 1, 0),
    ]


def test_scheduler_uses_same_lock_path_for_relative_and_absolute_db_paths(
    scheduler_environment: dict[str, Path],
) -> None:
    paths = scheduler_environment

    absolute_db_path = paths["db_path"].resolve()
    relative_db_path = Path(os.path.relpath(absolute_db_path, Path.cwd()))

    absolute_scheduler = SOrderScheduler(
        manifest_path=paths["manifest_path"],
        data_root=paths["data_root"],
        trade_date="20261030",
        db_path=absolute_db_path,
    )

    relative_scheduler = SOrderScheduler(
        manifest_path=paths["manifest_path"],
        data_root=paths["data_root"],
        trade_date="20261030",
        db_path=relative_db_path,
    )

    assert absolute_scheduler.db_path == relative_scheduler.db_path
    assert absolute_scheduler.db_path == absolute_db_path

    assert absolute_scheduler.lock_path == relative_scheduler.lock_path
    assert absolute_scheduler.lock_path == absolute_db_path.with_name(
        f"{absolute_db_path.name}.lock"
    )
