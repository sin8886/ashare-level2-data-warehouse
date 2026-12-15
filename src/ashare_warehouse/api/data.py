"""Read published ADS and bounded committed DWD records."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, time
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from ashare_warehouse.query.duckdb_client import DuckDBClient, QueryError

_SYMBOL = re.compile(r"[0-9]{6}\.[A-Z]{2,8}")
_SHA = re.compile(r"[a-f0-9]{64}")
_DATASETS = frozenset(
    {
        "ads_market_overview",
        "ads_market_minute_timeseries",
        "ads_market_hourly_timeseries",
        "ads_data_quality_overview",
        "ads_security_summary",
        "ads_security_timeseries",
        "ads_orderbook_snapshot_metrics",
        "ads_trade_activity_timeseries",
        "ads_order_flow_summary",
    }
)


class DataError(ValueError):
    """Configured warehouse data is unavailable or inconsistent."""


def parse_date(value: str) -> date:
    if not re.fullmatch(r"[0-9]{8}", value):
        raise ValueError("trade_date must use YYYYMMDD")
    try:
        return datetime.strptime(value, "%Y%m%d").date()
    except ValueError as exc:
        raise ValueError("Invalid trade_date") from exc


def validate_symbol(symbol: str) -> str:
    if not _SYMBOL.fullmatch(symbol):
        raise ValueError("symbol must be a six-digit code with an uppercase market suffix")
    return symbol


def validate_time_range(start: time, end: time) -> None:
    if start.tzinfo is not None or end.tzinfo is not None or start >= end:
        raise ValueError("start and end must be timezone-free times with start < end")


def _read_object(path: Path) -> dict[str, Any]:
    if path.is_symlink() or not path.is_file():
        raise DataError(f"Missing or unsafe metadata: {path}")
    try:
        with path.open(encoding="utf-8") as stream:
            result = json.load(stream)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise DataError(f"Cannot read metadata: {path}") from exc
    if not isinstance(result, dict):
        raise DataError(f"Invalid metadata: {path}")
    return result


def _hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _file_signature(path: Path) -> tuple[int, int, int]:
    if path.is_symlink() or not path.is_file():
        raise DataError(f"Missing or unsafe dataset: {path}")
    stat = path.stat()
    return stat.st_size, stat.st_mtime_ns, stat.st_ino


@dataclass(frozen=True)
class DaySettings:
    ads_dir: Path
    run_root: Path | None = None
    parallel_root: Path | None = None
    legacy_root: Path | None = None


@dataclass(frozen=True)
class Settings:
    ads_dir: Path | None = None
    run_root: Path | None = None
    parallel_root: Path | None = None
    legacy_root: Path | None = None
    days: Mapping[str, DaySettings] | None = None


class Warehouse:
    def __init__(self, settings: Settings):
        self.settings = settings
        self._days = dict(settings.days or {})
        if settings.days is not None and not self._days:
            raise DataError("Multi-date configuration must contain at least one date")
        if self._days and any(
            path is not None
            for path in (settings.ads_dir, settings.run_root, settings.parallel_root)
        ):
            raise DataError("Configure either days or single-date paths, not both")
        for day, config in self._days.items():
            if not isinstance(day, str):
                raise DataError(f"Invalid configured trade date: {day!r}")
            try:
                parse_date(day)
            except ValueError as exc:
                raise DataError(f"Invalid configured trade date: {day!r}") from exc
            if (
                not isinstance(config, DaySettings)
                or not isinstance(config.ads_dir, Path)
                or any(
                    path is not None and not isinstance(path, Path)
                    for path in (config.run_root, config.parallel_root, config.legacy_root)
                )
                or (config.run_root is not None and config.parallel_root is not None)
            ):
                raise DataError(f"Invalid paths for configured trade date: {day}")
        if settings.run_root is not None and settings.parallel_root is not None:
            raise DataError("Configure either a run root or a parallel root, not both")

    def _day_store(self, day: str) -> Warehouse | None:
        config = self._days.get(day)
        if config is None:
            return None
        return Warehouse(
            Settings(
                ads_dir=config.ads_dir,
                run_root=config.run_root,
                parallel_root=config.parallel_root,
                legacy_root=config.legacy_root or self.settings.legacy_root,
            )
        )

    def dates(self) -> list[str]:
        if not self._days:
            return [self.summary()["trade_date"]]
        dates = sorted(self._days, key=parse_date)
        for day in dates:
            summary = self.summary(day)
            if summary["trade_date"] != day:
                raise DataError(f"ADS summary date does not match configured date: {day}")
        return dates

    def summary(self, day: str | None = None) -> dict[str, Any]:
        if self._days:
            if day is None:
                raise DataError("trade_date is required for multi-date ADS configuration")
            store = self._day_store(day)
            if store is None:
                raise DataError(f"No ADS directory is configured for trade_date {day}")
            return store.summary()
        if self.settings.ads_dir is None:
            raise DataError("ASHARE_API_ADS_DIR is not configured")
        path = self.settings.ads_dir / "summary.json"
        summary = _read_object(path)
        if (
            summary.get("version") != "1.0.0"
            or not isinstance(summary.get("trade_date"), str)
            or not isinstance(summary.get("datasets"), dict)
            or not isinstance(summary.get("scope_label"), str)
            or not isinstance(summary.get("scope_interpretation"), str)
        ):
            raise DataError("Invalid ADS completion summary")
        try:
            parse_date(summary["trade_date"])
        except ValueError as exc:
            raise DataError("Invalid ADS trade date") from exc
        return summary

    def scope(self, day: str) -> dict[str, Any]:
        requested = parse_date(day)
        if self._days:
            store = self._day_store(day)
            if store is None:
                return {
                    "trade_date": day,
                    "available": False,
                    "scope_label": "UNAVAILABLE",
                    "scope_interpretation": "TRADE_DATE_NOT_CONFIGURED",
                    "integrity": "ADS_SUMMARY_AND_PARQUET_METADATA_ONLY",
                }
            summary = store.summary()
        else:
            summary = self.summary()
        return {
            "trade_date": day,
            "available": requested == parse_date(summary["trade_date"]),
            "scope_label": summary["scope_label"],
            "scope_interpretation": summary["scope_interpretation"],
            "integrity": "ADS_SUMMARY_AND_PARQUET_METADATA_ONLY",
        }

    def rows(
        self,
        dataset: str,
        *,
        projection: str = "*",
        where: str = "",
        params: tuple[Any, ...] = (),
        group: str = "",
        order: str = "",
        limit: int,
        offset: int = 0,
        trade_date: str | None = None,
    ) -> list[dict[str, Any]]:
        if self._days:
            if trade_date is None:
                raise DataError("trade_date is required for multi-date ADS queries")
            store = self._day_store(trade_date)
            if store is None:
                raise DataError(f"No ADS directory is configured for trade_date {trade_date}")
            return store.rows(
                dataset,
                projection=projection,
                where=where,
                params=params,
                group=group,
                order=order,
                limit=limit,
                offset=offset,
            )
        if dataset not in _DATASETS or self.settings.ads_dir is None:
            raise DataError("Dataset is not configured")
        summary_path = self.settings.ads_dir / "summary.json"
        summary_before = _file_signature(summary_path)
        summary = self.summary()
        path = self.settings.ads_dir / f"{dataset}.parquet"
        expected = summary["datasets"].get(path.name)
        if (
            not isinstance(expected, dict)
            or type(expected.get("rows")) is not int
            or expected["rows"] < 0
            or not isinstance(expected.get("sha256"), str)
            or not _SHA.fullmatch(expected["sha256"])
        ):
            raise DataError(f"Dataset is absent from completion summary: {dataset}")
        before = _file_signature(path)
        try:
            if pq.ParquetFile(path).metadata.num_rows != expected["rows"]:
                raise DataError(f"Dataset row count differs from completion summary: {dataset}")
            with duckdb.connect(":memory:", config={"threads": "1", "memory_limit": "512MB"}) as db:
                sql = f"SELECT {projection} FROM read_parquet(?, hive_partitioning=false)"
                if where:
                    sql += " WHERE " + where
                if group:
                    sql += " GROUP BY " + group
                if order:
                    sql += " ORDER BY " + order
                result = db.execute(sql + " LIMIT ? OFFSET ?", [str(path), *params, limit, offset])
                names = [column[0] for column in result.description]
                rows = [dict(zip(names, row, strict=True)) for row in result.fetchall()]
        except (OSError, duckdb.Error, ValueError) as exc:
            if isinstance(exc, DataError):
                raise
            raise DataError(f"Failed to read dataset: {dataset}") from exc
        if _file_signature(path) != before or _file_signature(summary_path) != summary_before:
            raise DataError(f"Dataset changed during query: {dataset}")
        return rows

    def events(
        self,
        *,
        symbol: str,
        day: str,
        kind: str,
        start: time,
        end: time,
        limit: int,
        after: int,
    ) -> dict[str, Any]:
        if self._days:
            store = self._day_store(day)
            if store is None:
                raise DataError(f"No ADS directory is configured for trade_date {day}")
            return store.events(
                symbol=symbol,
                day=day,
                kind=kind,
                start=start,
                end=end,
                limit=limit,
                after=after,
            )
        if self.settings.ads_dir is None:
            raise DataError("ASHARE_API_ADS_DIR is not configured")
        ads = self.settings.ads_dir.resolve()
        summary = self.summary()
        if self.settings.run_root is not None:
            root = self.settings.run_root.resolve()
            try:
                parts = ads.relative_to(root).parts
            except ValueError as exc:
                raise DataError("ADS directory does not belong to the configured run") from exc
            if (
                len(parts) != 3
                or parts[0] != "runs"
                or parts[2] != "ads"
                or not re.fullmatch(r"[a-f0-9]{32}", parts[1])
            ):
                raise DataError("ADS directory does not belong to the configured run")
            report_path = ads.parent / "run_report.json"
            request_path = root / "run_request.json"
            report_sig = _file_signature(report_path)
            request_sig = _file_signature(request_path)
            report = _read_object(report_path)
            request = _read_object(request_path)
            if (
                report.get("run_id") != parts[1]
                or report.get("status") != "SUCCESS"
                or report.get("trade_date") != day
                or report.get("expected_securities") != summary.get("expected_securities")
                or request.get("trade_date") != day
            ):
                raise DataError("ADS and run metadata do not match")
            pipeline = root
        elif self.settings.parallel_root is not None:
            root = self.settings.parallel_root.resolve()
            try:
                parts = ads.relative_to(root).parts
            except ValueError as exc:
                raise DataError(
                    "ADS directory does not belong to the configured parallel run"
                ) from exc
            if (
                len(parts) != 3
                or parts[0] != "runs"
                or parts[2] != "ads"
                or not re.fullmatch(r"[a-f0-9]{32}", parts[1])
            ):
                raise DataError("ADS directory does not belong to the configured parallel run")
            report_path = ads.parent / "run_report.json"
            request_path = root / "parallel_request.json"
            report_sig = _file_signature(report_path)
            request_sig = _file_signature(request_path)
            report = _read_object(report_path)
            request = _read_object(request_path)
            if (
                report.get("run_id") != parts[1]
                or report.get("status") != "SUCCESS"
                or report.get("trade_date") != day
                or report.get("expected_securities") != summary.get("expected_securities")
            ):
                raise DataError("ADS and parallel run report do not match")
            legacy = request.get("legacy_symbols")
            chunks = request.get("chunks")
            if (
                not isinstance(legacy, list)
                or not isinstance(chunks, list)
                or any(not isinstance(chunk, list) for chunk in chunks)
            ):
                raise DataError("Invalid parallel request")
            symbols = [*legacy, *(value for chunk in chunks for value in chunk)]
            if (
                any(not isinstance(value, str) or not _SYMBOL.fullmatch(value) for value in symbols)
                or len(symbols) != len(set(symbols))
                or len(symbols) != report.get("expected_securities")
                or len(legacy) != report.get("legacy_securities")
                or len(chunks) != report.get("shards")
            ):
                raise DataError("Parallel security scope does not match the run report")
            matches: list[Path] = []
            if symbol in legacy:
                if self.settings.legacy_root is None:
                    raise DataError("ASHARE_API_LEGACY_ROOT is required for this security")
                matches.append(self.settings.legacy_root.resolve())
            for index, chunk in enumerate(chunks):
                if symbol in chunk:
                    matches.append(root / "shards" / f"{index:04d}" / "pipeline")
            if not matches:
                raise DataError("Security is missing from the parallel request")
            if len(matches) != 1:
                raise DataError("Security appears in multiple pipeline shards")
            pipeline = matches[0]
        else:
            raise DataError("No run root is configured for event queries")
        checkpoint_path = pipeline / "checkpoints" / f"{symbol}.json"
        checkpoint_sig = _file_signature(checkpoint_path)
        checkpoint = _read_object(checkpoint_path)
        folder = checkpoint.get("folder")
        artifacts = checkpoint.get("artifacts")
        if (
            checkpoint.get("symbol") != symbol
            or not isinstance(folder, str)
            or not re.fullmatch(rf"attempts/{re.escape(symbol)}/[a-f0-9]{{32}}", folder)
            or not isinstance(artifacts, dict)
        ):
            raise DataError("Invalid security checkpoint")
        batch = pipeline.joinpath(*folder.split("/"), "dwd")
        if not batch.resolve().is_relative_to(pipeline.resolve()):
            raise DataError("Unsafe batch path")
        relative = Path(f"trade_date={day}") / kind / f"{symbol}.parquet"
        keys = [Path(folder) / "dwd" / subdir / relative for subdir in ("dwd", "quarantine")]
        paths = [pipeline / key for key in keys]
        hashes = [artifacts.get(key.as_posix()) for key in keys]
        if any(not isinstance(value, str) or not _SHA.fullmatch(value) for value in hashes):
            raise DataError("Checkpoint does not contain expected event files")
        columns = (
            (
                "symbol",
                "event_time",
                "trade_price_raw",
                "trade_price_unit_status",
                "trade_price_parse_status",
                "trade_quantity_raw",
                "trade_quantity_numeric_unit_status",
                "event_semantics_status",
                "source_sha256",
                "time_parse_status",
                "identity_status",
            )
            if kind == "tick_trade"
            else (
                "symbol",
                "event_time",
                "order_price_raw",
                "order_price_unit_status",
                "order_price_parse_status",
                "order_quantity_raw",
                "order_quantity_numeric_unit_status",
                "event_semantics_status",
                "source_sha256",
                "time_parse_status",
                "identity_status",
            )
        )
        try:
            with DuckDBClient(batch) as client:
                for path, digest in zip(paths, hashes, strict=True):
                    if (
                        path.is_symlink()
                        or not path.resolve().is_relative_to(pipeline.resolve())
                        or not path.is_file()
                        or _hash(path) != digest
                    ):
                        raise DataError("Checkpoint event file is missing or changed")
                table = client.fetch_events(
                    kind,
                    day,
                    symbol,
                    columns=columns,
                    start=start,
                    end=end,
                    limit=limit + 1,
                    after_ordinal=after,
                )
                for path, digest in zip(paths, hashes, strict=True):
                    if _hash(path) != digest:
                        raise DataError("Checkpoint event file changed during query")
            if (
                _file_signature(checkpoint_path) != checkpoint_sig
                or _file_signature(request_path) != request_sig
                or _file_signature(report_path) != report_sig
            ):
                raise DataError("Run metadata changed during query")
        except (OSError, QueryError) as exc:
            raise DataError(f"Cannot read committed event data: {exc}") from exc
        rows = table.to_pylist()
        return {
            "items": rows[:limit],
            "next_cursor": rows[limit - 1]["source_record_ordinal"] if len(rows) > limit else None,
        }
