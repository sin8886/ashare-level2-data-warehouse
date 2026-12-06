from __future__ import annotations

import csv
import runpy
import sqlite3
from pathlib import Path

import pytest

SCHEMA = runpy.run_path("scripts/audit/init_s_order_audit_db.py")["SCHEMA"]
CLI_PATH = "scripts/audit/run_s_order_scheduler.py"


@pytest.fixture
def cli_environment(tmp_path: Path) -> dict[str, Path]:
    data_root = tmp_path / "data"
    security_dir = data_root / "600000.SH"
    security_dir.mkdir(parents=True)

    order_file = security_dir / "逐笔委托.csv"
    order_file.write_text("test data\n", encoding="utf-8")

    manifest_path = tmp_path / "manifest.csv"

    with manifest_path.open("w", encoding="utf-8", newline="") as file:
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
    }


@pytest.fixture
def cli_module():
    return runpy.run_path(CLI_PATH)


def set_cli_arguments(
    monkeypatch: pytest.MonkeyPatch,
    paths: dict[str, Path],
) -> None:
    monkeypatch.setattr(
        "sys.argv",
        [
            CLI_PATH,
            "--manifest",
            str(paths["manifest_path"]),
            "--data-root",
            str(paths["data_root"]),
            "--trade-date",
            "20261030",
            "--db-path",
            str(paths["db_path"]),
        ],
    )


def make_summary(status: str):
    from ashare_warehouse.audit.s_order_scheduler import SOrderSchedulerSummary

    return SOrderSchedulerSummary(
        run_id=1,
        total_securities=1,
        scanned_count=1,
        skipped_count=0,
        success_count=1 if status == "SUCCESS" else 0,
        error_count=0 if status == "SUCCESS" else 1,
        missing_count=0,
        duration_seconds=0.5,
        status=status,
    )


def test_validate_database_schema_accepts_valid_database(
    cli_module,
    cli_environment: dict[str, Path],
) -> None:
    cli_module["validate_database_schema"](cli_environment["db_path"])


def test_validate_database_schema_rejects_missing_database(
    cli_module,
    tmp_path: Path,
) -> None:
    with pytest.raises(FileNotFoundError, match="Audit database not found"):
        cli_module["validate_database_schema"](tmp_path / "missing.sqlite3")


def test_validate_database_schema_rejects_missing_table(
    cli_module,
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "invalid.sqlite3"

    with sqlite3.connect(db_path) as conn:
        conn.execute("CREATE TABLE dummy (id INTEGER PRIMARY KEY)")

    with pytest.raises(ValueError, match="missing table: scan_runs"):
        cli_module["validate_database_schema"](db_path)


def test_validate_database_schema_rejects_missing_column(
    cli_module,
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "invalid.sqlite3"

    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            CREATE TABLE scan_runs (
                run_id INTEGER PRIMARY KEY
            )
            """
        )
        conn.executescript(
            """
            CREATE TABLE security_scan_results (
                trade_date TEXT,
                security_code TEXT,
                market TEXT,
                relative_path TEXT,
                file_size_bytes INTEGER,
                file_mtime_ns INTEGER,
                status TEXT,
                rows_scanned INTEGER,
                s_count INTEGER,
                s_zero_price_qty_count INTEGER,
                started_at TEXT,
                finished_at TEXT,
                duration_seconds REAL,
                error_type TEXT,
                error_message TEXT,
                parser_version TEXT,
                updated_at TEXT
            );

            CREATE TABLE s_time_distribution (
                trade_date TEXT,
                security_code TEXT,
                market TEXT,
                raw_time TEXT,
                record_count INTEGER
            );
            """
        )

    with pytest.raises(ValueError, match="missing required columns"):
        cli_module["validate_database_schema"](db_path)


def test_validate_database_schema_rejects_symlink(
    cli_module,
    cli_environment: dict[str, Path],
    tmp_path: Path,
) -> None:
    link_path = tmp_path / "audit_link.sqlite3"
    link_path.symlink_to(cli_environment["db_path"])

    with pytest.raises(ValueError, match="symbolic link"):
        cli_module["validate_database_schema"](link_path)


@pytest.mark.parametrize(
    ("status", "expected_exit_code"),
    [
        ("SUCCESS", 0),
        ("FAILED", 1),
    ],
)
def test_cli_returns_scheduler_status_exit_code(
    cli_module,
    cli_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
    status: str,
    expected_exit_code: int,
) -> None:
    paths = cli_environment
    set_cli_arguments(monkeypatch, paths)

    class FakeScheduler:
        def __init__(self, **kwargs: object) -> None:
            assert kwargs["db_path"] == paths["db_path"].resolve()

        def run(self):
            return make_summary(status)

    monkeypatch.setitem(cli_module["main"].__globals__, "SOrderScheduler", FakeScheduler)

    exit_code = cli_module["main"]()

    assert exit_code == expected_exit_code


def test_cli_returns_130_on_keyboard_interrupt(
    cli_module,
    cli_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    set_cli_arguments(monkeypatch, cli_environment)

    class FakeScheduler:
        def __init__(self, **kwargs: object) -> None:
            pass

        def run(self):
            raise KeyboardInterrupt

    monkeypatch.setitem(cli_module["main"].__globals__, "SOrderScheduler", FakeScheduler)

    assert cli_module["main"]() == 130


def test_cli_returns_1_on_unexpected_scheduler_exception(
    cli_module,
    cli_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    set_cli_arguments(monkeypatch, cli_environment)

    class FakeScheduler:
        def __init__(self, **kwargs: object) -> None:
            pass

        def run(self):
            raise RuntimeError("simulated scheduler failure")

    monkeypatch.setitem(cli_module["main"].__globals__, "SOrderScheduler", FakeScheduler)

    assert cli_module["main"]() == 1


def test_cli_does_not_start_scheduler_when_schema_is_invalid(
    cli_module,
    cli_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    paths = cli_environment
    invalid_db = tmp_path / "invalid.sqlite3"

    with sqlite3.connect(invalid_db) as conn:
        conn.execute("CREATE TABLE dummy (id INTEGER)")

    paths["db_path"] = invalid_db
    set_cli_arguments(monkeypatch, paths)

    scheduler_started = False

    class FakeScheduler:
        def __init__(self, **kwargs: object) -> None:
            nonlocal scheduler_started
            scheduler_started = True

    monkeypatch.setitem(cli_module["main"].__globals__, "SOrderScheduler", FakeScheduler)

    with pytest.raises(SystemExit) as exc_info:
        cli_module["main"]()

    assert exc_info.value.code == 2
    assert scheduler_started is False


def test_cli_rejects_invalid_trade_date_before_scheduler_start(
    cli_module,
    cli_environment: dict[str, Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    set_cli_arguments(monkeypatch, cli_environment)

    monkeypatch.setattr(
        "sys.argv",
        [
            CLI_PATH,
            "--manifest",
            str(cli_environment["manifest_path"]),
            "--data-root",
            str(cli_environment["data_root"]),
            "--trade-date",
            "20261340",
            "--db-path",
            str(cli_environment["db_path"]),
        ],
    )

    scheduler_started = False

    class FakeScheduler:
        def __init__(self, **kwargs: object) -> None:
            nonlocal scheduler_started
            scheduler_started = True

    monkeypatch.setitem(cli_module["main"].__globals__, "SOrderScheduler", FakeScheduler)

    with pytest.raises(SystemExit) as exc_info:
        cli_module["main"]()

    assert exc_info.value.code == 2
    assert scheduler_started is False
