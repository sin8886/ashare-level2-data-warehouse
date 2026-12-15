"""Bounded DuckDB queries over committed Day 23 DWD Parquet files."""

from __future__ import annotations

import hashlib
import json
import re
import sqlite3
import tempfile
import time as clock
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, time
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

DATA_TYPES = frozenset({"market_snapshot", "tick_trade", "tick_order"})
_SYMBOL = re.compile(r"[0-9]{6}\.[A-Z]{2,8}")
_DATE = re.compile(r"[0-9]{8}")
_LINEAGE_COLUMNS = (
    "source_file_id",
    "source_file_path",
    "source_record_ordinal",
    "source_row_number",
    "ingestion_batch_id",
)


class QueryError(ValueError):
    """A query scope, input, or measurement is invalid."""


@dataclass(frozen=True, slots=True)
class _File:
    symbol: str
    dwd: Path
    quarantine: Path
    dwd_hash: str
    quarantine_hash: str


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _validate_scope(data_type: str, trade_date: str, symbol: str | None) -> None:
    if not isinstance(data_type, str) or data_type not in DATA_TYPES:
        raise QueryError(f"Unknown data type: {data_type!r}")
    if not isinstance(trade_date, str) or not _DATE.fullmatch(trade_date):
        raise QueryError("trade_date must use YYYYMMDD")
    try:
        datetime.strptime(trade_date, "%Y%m%d")
    except ValueError as exc:
        raise QueryError(f"Invalid trade date: {trade_date}") from exc
    if symbol is not None and (not isinstance(symbol, str) or not _SYMBOL.fullmatch(symbol)):
        raise QueryError("symbol must use a six-digit code and uppercase market suffix")


def _validate_times(start: time | None, end: time | None) -> None:
    if start is None and end is None:
        return
    if (
        not isinstance(start, time)
        or not isinstance(end, time)
        or start.tzinfo is not None
        or end.tzinfo is not None
        or start >= end
    ):
        raise QueryError("Time bounds must be naive times with start < end")


class DuckDBClient:
    """Hold the batch lock while reading verified committed files.

    Queries include quarantined DWD rows and do not compute financial indicators.
    """

    def __init__(self, batch_root: str | Path):
        self.root = Path(batch_root).resolve()
        self._lock: sqlite3.Connection | None = None
        self._connection: duckdb.DuckDBPyConnection | None = None
        self._tasks: list[dict[str, Any]] = []

    def __enter__(self) -> DuckDBClient:
        if self._lock is not None:
            raise QueryError("Client is already open")
        lock_path = self.root / ".run_lock.sqlite3"
        state_path = self.root / "state.sqlite3"
        if not lock_path.is_file() or not state_path.is_file():
            raise QueryError("Day 23 state or lock database is missing")
        self._lock = sqlite3.connect(lock_path.resolve().as_uri() + "?mode=rw", uri=True, timeout=0)
        try:
            try:
                self._lock.execute("BEGIN EXCLUSIVE")
            except sqlite3.OperationalError as exc:
                raise QueryError("Day 23 batch is currently running") from exc
            with closing(
                sqlite3.connect(state_path.resolve().as_uri() + "?mode=ro", uri=True)
            ) as state:
                state.row_factory = sqlite3.Row
                self._tasks = [
                    dict(row)
                    for row in state.execute(
                        "SELECT task_key, status, dwd_sha256, quarantine_sha256 FROM tasks"
                    )
                ]
            self._connection = duckdb.connect(
                ":memory:", config={"threads": "1", "memory_limit": "512MB"}
            )
        except QueryError:
            self.close()
            raise
        except (sqlite3.Error, duckdb.Error, OSError) as exc:
            self.close()
            raise QueryError(f"Cannot initialize DuckDB client: {exc}") from exc
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None
        if self._lock is not None:
            self._lock.close()
            self._lock = None
        self._tasks = []

    def _conn(self) -> duckdb.DuckDBPyConnection:
        if self._connection is None:
            raise QueryError("Use DuckDBClient as a context manager")
        return self._connection

    def _scope(
        self, data_type: str, trade_date: str, symbol: str | None
    ) -> tuple[list[_File], dict[str, Any]]:
        self._conn()
        _validate_scope(data_type, trade_date, symbol)
        files = []
        excluded = []
        for task in self._tasks:
            parts = task["task_key"].split("/")
            if len(parts) != 3:
                raise QueryError(f"Invalid task key: {task['task_key']!r}")
            day, kind, task_symbol = parts
            if (
                day != trade_date
                or kind != data_type
                or (symbol is not None and task_symbol != symbol)
            ):
                continue
            _validate_scope(kind, day, task_symbol)
            if task["status"] != "SUCCESS":
                excluded.append({"symbol": task_symbol, "status": task["status"]})
                continue
            relative = Path(f"trade_date={day}") / kind / f"{task_symbol}.parquet"
            files.append(
                _File(
                    symbol=task_symbol,
                    dwd=self.root / "dwd" / relative,
                    quarantine=self.root / "quarantine" / relative,
                    dwd_hash=task["dwd_sha256"],
                    quarantine_hash=task["quarantine_sha256"],
                )
            )
        files.sort(key=lambda item: item.symbol)
        excluded.sort(key=lambda item: item["symbol"])
        if not files:
            raise QueryError(
                f"No successful DWD files for {trade_date}/{data_type}/{symbol or '*'}; "
                f"excluded tasks: {excluded}"
            )
        self._verify(files)
        return files, {
            "trade_date": trade_date,
            "data_type": data_type,
            "symbol_filter": symbol,
            "successful_files": len(files),
            "excluded_tasks": excluded,
            "coverage": "INCOMPLETE" if excluded else "SUCCESSFUL_TASKS_ONLY",
            "note": "Scope is the Day 23 state, not a complete market manifest.",
        }

    def _verify(self, files: list[_File]) -> None:
        for item in files:
            for path, digest in (
                (item.dwd, item.dwd_hash),
                (item.quarantine, item.quarantine_hash),
            ):
                if (
                    path.is_symlink()
                    or not path.resolve().is_relative_to(self.root)
                    or not path.is_file()
                    or not isinstance(digest, str)
                    or _sha256(path) != digest
                ):
                    raise QueryError(f"Missing, unsafe or changed committed file: {path}")

    @staticmethod
    def _sql_parts(
        files: list[_File], symbol: str | None, start: time | None, end: time | None
    ) -> tuple[str, list[Any]]:
        where = []
        parameters: list[Any] = [[str(item.dwd.resolve()) for item in files]]
        if symbol is not None:
            where.append("symbol = ?")
            parameters.append(symbol)
        if start is not None and end is not None:
            where.append("event_time >= ? AND event_time < ?")
            parameters.extend((start, end))
        clause = " WHERE " + " AND ".join(where) if where else ""
        return f" FROM read_parquet(?, hive_partitioning=false){clause}", parameters

    def fetch_events(
        self,
        data_type: str,
        trade_date: str,
        symbol: str,
        *,
        columns: tuple[str, ...],
        start: time | None = None,
        end: time | None = None,
        limit: int = 1000,
        after_ordinal: int | None = None,
    ) -> pa.Table:
        """Return at most 1,000 DWD rows with lineage, in source order."""
        _validate_times(start, end)
        if not isinstance(symbol, str):
            raise QueryError("A single security symbol is required")
        if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 1000:
            raise QueryError("limit must be an integer between 1 and 1000")
        if after_ordinal is not None and (type(after_ordinal) is not int or after_ordinal < 0):
            raise QueryError("after_ordinal must be a non-negative integer")
        if (
            not isinstance(columns, tuple)
            or not columns
            or any(not isinstance(name, str) for name in columns)
            or len(set(columns)) != len(columns)
        ):
            raise QueryError("columns must be a non-empty tuple of unique field names")
        files, _ = self._scope(data_type, trade_date, symbol)
        names = pq.ParquetFile(files[0].dwd).schema_arrow.names
        projection_columns = columns + tuple(
            name for name in _LINEAGE_COLUMNS if name not in columns
        )
        missing = set(projection_columns) - set(names)
        if missing:
            raise QueryError(f"Unknown DWD fields: {sorted(missing)}")
        projection = ", ".join('"' + name.replace('"', '""') + '"' for name in projection_columns)
        sql, params = self._sql_parts(files, symbol, start, end)
        if after_ordinal is not None:
            sql += (
                " AND source_record_ordinal > ?"
                if " WHERE " in sql
                else (" WHERE source_record_ordinal > ?")
            )
            params.append(after_ordinal)
        relation = self._conn().sql(
            f"SELECT {projection}{sql} ORDER BY source_record_ordinal LIMIT ?",
            params=[*params, limit],
        )
        if relation is None:
            raise QueryError("DuckDB did not produce a query result")
        result = relation.to_arrow_table()
        self._verify(files)
        return result

    def profile_scan(
        self,
        data_type: str,
        trade_date: str,
        *,
        symbol: str | None = None,
        start: time | None = None,
        end: time | None = None,
    ) -> dict[str, Any]:
        """Measure a bounded-scope count scan and preserve the DuckDB physical profile."""
        _validate_times(start, end)
        files, coverage = self._scope(data_type, trade_date, symbol)
        fragment, params = self._sql_parts(files, symbol, start, end)
        sql = (
            "SELECT COUNT(*) AS row_count, "
            "SUM(LENGTH(COALESCE(symbol, ''))) AS symbol_characters, "
            "SUM(EXTRACT(HOUR FROM event_time)) AS event_hour_sum" + fragment
        )
        conn = self._conn()
        plan = conn.execute("EXPLAIN " + sql, params).fetchall()
        with tempfile.TemporaryDirectory(prefix="duckdb-profile-") as directory:
            profile_path = Path(directory) / "profile.json"
            conn.execute("SET enable_profiling = 'json'")
            try:
                conn.execute("SET profiling_output = ?", [str(profile_path)])
                started = clock.perf_counter()
                result = conn.execute(sql, params).fetchall()
                elapsed = clock.perf_counter() - started
            finally:
                conn.execute("PRAGMA disable_profiling")
            if not profile_path.is_file():
                raise QueryError("DuckDB did not produce a profiling report")
            profile = json.loads(profile_path.read_text(encoding="utf-8"))
        query_metrics = profile.get("query", {})
        io_metrics = profile.get("io", {})
        required_query = (
            "total_rows_scanned",
            "total_bytes_scanned",
            "total_row_groups_scanned",
            "total_row_groups_to_scan",
            "total_time",
        )
        if not all(isinstance(query_metrics.get(name), (int, float)) for name in required_query):
            raise QueryError("DuckDB profile lacks required scan metrics")
        if not isinstance(io_metrics.get("total_bytes_read"), int):
            raise QueryError("DuckDB profile lacks total_bytes_read")
        self._verify(files)
        return {
            "coverage": coverage,
            "filters": {
                "symbol": symbol,
                "start_inclusive": start.isoformat() if start else None,
                "end_exclusive": end.isoformat() if end else None,
            },
            "selected_file_count": len(files),
            "selected_file_bytes": sum(item.dwd.stat().st_size for item in files),
            "selected_file_rows": sum(pq.ParquetFile(item.dwd).metadata.num_rows for item in files),
            "result_rows": result[0][0],
            "elapsed_seconds": elapsed,
            "duckdb_elapsed_seconds": query_metrics["total_time"],
            "duckdb_rows_scanned": query_metrics["total_rows_scanned"],
            "duckdb_bytes_scanned": query_metrics["total_bytes_scanned"],
            "duckdb_bytes_read": io_metrics["total_bytes_read"],
            "duckdb_row_groups_scanned": query_metrics["total_row_groups_scanned"],
            "duckdb_row_groups_available": query_metrics["total_row_groups_to_scan"],
            "explain": "\n".join(str(row[1]) for row in plan),
            "profile": profile,
        }
