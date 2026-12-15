import hashlib
import json
import sqlite3
import subprocess
import sys
from datetime import UTC, time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ashare_warehouse.query.duckdb_client import DuckDBClient, QueryError

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def batch(tmp_path):
    root = tmp_path / "batch"
    root.mkdir()
    sqlite3.connect(root / ".run_lock.sqlite3").close()
    rows = {
        "000001.SZ": [
            ("000001.SZ", time(9, 29, 59, 999000), "10000"),
            ("000001.SZ", time(9, 30), "115300"),
            ("000001.SZ", time(9, 59, 59, 999000), "2748800"),
            ("000001.SZ", time(10), "0"),
            ("000001.SZ", None, "bad"),
            ("999999.SZ", time(9, 30), "1"),
        ],
        "600000.SH": [
            ("600000.SH", time(9, 30), "2"),
            ("600000.SH", time(10), "3"),
        ],
    }
    with sqlite3.connect(root / "state.sqlite3") as conn:
        conn.execute(
            "CREATE TABLE tasks (task_key TEXT PRIMARY KEY, status TEXT, "
            "dwd_sha256 TEXT, quarantine_sha256 TEXT)"
        )
        for symbol, events in rows.items():
            path = root / "dwd" / "trade_date=20261030" / "tick_trade" / f"{symbol}.parquet"
            quarantine = (
                root / "quarantine" / "trade_date=20261030" / "tick_trade" / f"{symbol}.parquet"
            )
            path.parent.mkdir(parents=True, exist_ok=True)
            quarantine.parent.mkdir(parents=True, exist_ok=True)
            table = pa.table(
                {
                    "symbol": [row[0] for row in events],
                    "event_time": pa.array([row[1] for row in events], type=pa.time64("us")),
                    "trade_price_raw": [row[2] for row in events],
                    "source_record_ordinal": list(range(1, len(events) + 1)),
                    "source_file_id": [f"file-{symbol}"] * len(events),
                    "source_file_path": [f"raw/{symbol}/trades.csv"] * len(events),
                    "source_row_number": [None] * len(events),
                    "ingestion_batch_id": ["batch-1"] * len(events),
                }
            )
            pq.write_table(table, path, row_group_size=2)
            pq.write_table(pa.table({"source_record_ordinal": [1]}), quarantine)
            conn.execute(
                "INSERT INTO tasks VALUES (?, 'SUCCESS', ?, ?)",
                (
                    f"20261030/tick_trade/{symbol}",
                    hashlib.sha256(path.read_bytes()).hexdigest(),
                    hashlib.sha256(quarantine.read_bytes()).hexdigest(),
                ),
            )
        conn.execute(
            "INSERT INTO tasks VALUES (?, 'PREPARED', NULL, NULL)",
            ("20261030/tick_trade/300001.SZ",),
        )
    return root


def test_scans_and_filters_with_explicit_incomplete_coverage(batch):
    with DuckDBClient(batch) as client:
        all_rows = client.profile_scan("tick_trade", "20261030")
        symbol = client.profile_scan("tick_trade", "20261030", symbol="000001.SZ")
        window = client.profile_scan(
            "tick_trade", "20261030", symbol="000001.SZ", start=time(9, 30), end=time(10)
        )
    assert (all_rows["result_rows"], symbol["result_rows"], window["result_rows"]) == (8, 5, 2)
    assert all_rows["selected_file_count"] == 2
    assert symbol["selected_file_count"] == 1
    assert symbol["selected_file_rows"] == 6
    assert all_rows["coverage"]["coverage"] == "INCOMPLETE"
    assert all_rows["coverage"]["excluded_tasks"] == [{"symbol": "300001.SZ", "status": "PREPARED"}]
    for measurement in (all_rows, symbol, window):
        assert "READ_PARQUET" in measurement["explain"].upper().replace(" ", "_")
        assert measurement["duckdb_rows_scanned"] >= 0
        assert measurement["duckdb_bytes_scanned"] >= 0
        assert measurement["duckdb_bytes_read"] >= 0
        assert measurement["elapsed_seconds"] >= 0
        assert (
            measurement["profile"]["query"]["total_rows_scanned"]
            == (measurement["duckdb_rows_scanned"])
        )


def test_fetch_preserves_raw_prices_and_half_open_time_bounds(batch):
    with DuckDBClient(batch) as client:
        result = client.fetch_events(
            "tick_trade",
            "20261030",
            "000001.SZ",
            columns=("source_record_ordinal", "trade_price_raw", "event_time"),
            start=time(9, 30),
            end=time(10),
            limit=100,
        )
        limited = client.fetch_events(
            "tick_trade", "20261030", "000001.SZ", columns=("source_record_ordinal",), limit=1
        )
    assert result.column("source_record_ordinal").to_pylist() == [2, 3]
    assert result.column("trade_price_raw").to_pylist() == ["115300", "2748800"]
    assert result.column("source_file_id").to_pylist() == ["file-000001.SZ"] * 2
    assert result.column("ingestion_batch_id").to_pylist() == ["batch-1"] * 2
    assert limited.column("source_record_ordinal").to_pylist() == [1]


def test_fetch_cursor_preserves_source_order_and_scope(batch):
    with DuckDBClient(batch) as client:
        first = client.fetch_events(
            "tick_trade",
            "20261030",
            "000001.SZ",
            columns=("trade_price_raw",),
            start=time(9, 30),
            end=time(10),
            limit=1,
        )
        second = client.fetch_events(
            "tick_trade",
            "20261030",
            "000001.SZ",
            columns=("trade_price_raw",),
            start=time(9, 30),
            end=time(10),
            limit=1,
            after_ordinal=first.column("source_record_ordinal")[0].as_py(),
        )
        with pytest.raises(QueryError, match="after_ordinal"):
            client.fetch_events(
                "tick_trade", "20261030", "000001.SZ", columns=("symbol",), after_ordinal=-1
            )
    assert first.column("trade_price_raw").to_pylist() == ["115300"]
    assert second.column("trade_price_raw").to_pylist() == ["2748800"]


@pytest.mark.parametrize(
    ("kind", "date", "symbol"),
    [
        ("bad", "20261030", "000001.SZ"),
        ("tick_trade", "20260230", "000001.SZ"),
        ("tick_trade", "2026-10-30", "000001.SZ"),
        ("tick_trade", "20261030", "000001.SZ' OR 1=1--"),
        ("tick_trade", "20261030", "300001.SZ"),
    ],
)
def test_invalid_or_uncommitted_scope_is_rejected(batch, kind, date, symbol):
    with DuckDBClient(batch) as client, pytest.raises(QueryError):
        client.profile_scan(kind, date, symbol=symbol)


@pytest.mark.parametrize(
    ("start", "end"),
    [
        (time(9), None),
        (time(10), time(9)),
        (time(9), time(9)),
        (time(9, tzinfo=UTC), time(10)),
    ],
)
def test_invalid_time_bounds_are_rejected(batch, start, end):
    with DuckDBClient(batch) as client, pytest.raises(QueryError):
        client.fetch_events(
            "tick_trade", "20261030", "000001.SZ", columns=("symbol",), start=start, end=end
        )


@pytest.mark.parametrize("limit", [0, -1, 1001, True])
def test_invalid_limits_are_rejected(batch, limit):
    with DuckDBClient(batch) as client, pytest.raises(QueryError):
        client.fetch_events("tick_trade", "20261030", "000001.SZ", columns=("symbol",), limit=limit)


@pytest.mark.parametrize("columns", [(), ("symbol", "symbol"), ("symbol; DROP TABLE x",)])
def test_invalid_projection_is_rejected(batch, columns):
    with DuckDBClient(batch) as client, pytest.raises(QueryError):
        client.fetch_events("tick_trade", "20261030", "000001.SZ", columns=columns)


@pytest.mark.parametrize("folder", ["dwd", "quarantine"])
def test_changed_committed_file_fails_closed(batch, folder):
    target = batch / folder / "trade_date=20261030" / "tick_trade" / "000001.SZ.parquet"
    target.write_bytes(b"damaged")
    with DuckDBClient(batch) as client, pytest.raises(QueryError, match="changed committed file"):
        client.profile_scan("tick_trade", "20261030", symbol="000001.SZ")


def test_file_changed_during_query_is_rejected(batch, monkeypatch):
    quarantine = batch / "quarantine" / "trade_date=20261030" / "tick_trade" / "000001.SZ.parquet"
    with DuckDBClient(batch) as client:
        original = client._sql_parts

        def mutate_after_verification(*args):
            parts = original(*args)
            quarantine.write_bytes(b"changed")
            return parts

        monkeypatch.setattr(client, "_sql_parts", mutate_after_verification)
        with pytest.raises(QueryError, match="changed committed file"):
            client.fetch_events("tick_trade", "20261030", "000001.SZ", columns=("symbol",))


def test_empty_time_window_reports_zero_rows(batch):
    with DuckDBClient(batch) as client:
        profile = client.profile_scan(
            "tick_trade", "20261030", symbol="000001.SZ", start=time(0), end=time(1)
        )
    assert profile["result_rows"] == 0
    assert profile["duckdb_rows_scanned"] == 0
    assert profile["duckdb_bytes_scanned"] == 0


def test_lock_and_client_lifecycle(batch):
    client = DuckDBClient(batch)
    with pytest.raises(QueryError, match="context manager"):
        client.profile_scan("tick_trade", "20261030")
    with sqlite3.connect(batch / ".run_lock.sqlite3") as lock:
        lock.execute("BEGIN EXCLUSIVE")
        with pytest.raises(QueryError, match="currently running"):
            with client:
                pass
    with client:
        with pytest.raises(QueryError, match="already open"):
            client.__enter__()
    with pytest.raises(QueryError, match="context manager"):
        client.profile_scan("tick_trade", "20261030")


def test_connection_failure_releases_lock_and_client_can_retry(batch, monkeypatch):
    import duckdb

    client = DuckDBClient(batch)

    def fail_connect(*args, **kwargs):
        raise duckdb.IOException("simulated connection failure")

    with monkeypatch.context() as patcher:
        patcher.setattr(duckdb, "connect", fail_connect)
        with pytest.raises(QueryError, match="simulated connection failure"):
            with client:
                pass

    assert client._lock is None
    assert client._connection is None
    with client:
        assert client.profile_scan("tick_trade", "20261030")["result_rows"] == 8


def test_benchmark_cli_records_plan_metrics_and_does_not_overwrite(batch, tmp_path):
    output = tmp_path / "baseline.json"
    command = [
        sys.executable,
        str(ROOT / "scripts" / "benchmark_duckdb.py"),
        "--batch-root",
        str(batch),
        "--trade-date",
        "20261030",
        "--symbol",
        "000001.SZ",
        "--output",
        str(output),
    ]
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    assert result.returncode == 1
    assert "status=INCOMPLETE" in result.stdout
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["status"] == "INCOMPLETE"
    assert report["scenarios"]["scan"]["result_rows"] == 8
    assert report["scenarios"]["symbol_time"]["result_rows"] == 2
    fetch = report["scenarios"]["bounded_fetch"]
    assert fetch["result_rows"] == 2
    assert fetch["truncated"] is False
    assert fetch["elapsed_seconds"] >= 0
    assert fetch["coverage"]["coverage"] == "SUCCESSFUL_TASKS_ONLY"
    assert "source_record_ordinal" in fetch["columns"]
    before = output.read_bytes()
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    assert result.returncode == 1
    assert "already exists" in result.stderr
    assert output.read_bytes() == before


def test_benchmark_cli_reports_truncated_fetch(batch, tmp_path):
    source = batch / "dwd" / "trade_date=20261030" / "tick_trade" / "000001.SZ.parquet"
    row = pq.ParquetFile(source).read().slice(1, 1)
    table = pa.concat_tables([row] * 1001)
    index = table.schema.get_field_index("source_record_ordinal")
    table = table.set_column(index, "source_record_ordinal", pa.array(range(1, 1002)))
    pq.write_table(table, source)
    with sqlite3.connect(batch / "state.sqlite3") as conn:
        conn.execute(
            "UPDATE tasks SET dwd_sha256=? WHERE task_key=?",
            (hashlib.sha256(source.read_bytes()).hexdigest(), "20261030/tick_trade/000001.SZ"),
        )
    output = tmp_path / "baseline.json"
    result = subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts" / "benchmark_duckdb.py"),
            "--batch-root",
            str(batch),
            "--trade-date",
            "20261030",
            "--symbol",
            "000001.SZ",
            "--output",
            str(output),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    report = json.loads(output.read_text(encoding="utf-8"))
    assert report["scenarios"]["symbol_time"]["result_rows"] == 1001
    assert report["scenarios"]["bounded_fetch"]["result_rows"] == 1000
    assert report["scenarios"]["bounded_fetch"]["truncated"] is True
