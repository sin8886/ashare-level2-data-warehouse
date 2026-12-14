"""Verify daily ADS provenance and query market summaries across distinct dates."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

DATASETS = (
    "ads_market_overview",
    "ads_market_minute_timeseries",
    "ads_market_hourly_timeseries",
    "ads_security_summary",
    "ads_security_timeseries",
    "ads_orderbook_snapshot_metrics",
    "ads_trade_activity_timeseries",
    "ads_order_flow_summary",
    "ads_data_quality_overview",
)


class CrossDayAdsError(ValueError):
    """ADS inputs or cross-day query results are inconsistent."""


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _ads_input(root: Path) -> dict[str, Any]:
    root = Path(root)
    summary_path = root / "summary.json"
    if root.is_symlink() or not root.is_dir() or summary_path.is_symlink():
        raise CrossDayAdsError(f"Missing or unsafe ADS directory: {root}")
    try:
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise CrossDayAdsError(f"Cannot read ADS summary: {summary_path}") from exc
    if (
        not isinstance(summary, dict)
        or summary.get("version") != "1.0.0"
        or summary.get("scope_interpretation") != "EXPLICIT_MANIFEST_NOT_FULL_MARKET"
        or not isinstance(summary.get("trade_date"), str)
        or not re.fullmatch(r"[0-9]{8}", summary["trade_date"])
        or not isinstance(summary.get("scope_label"), str)
        or not isinstance(summary.get("datasets"), dict)
        or set(summary["datasets"]) != {f"{name}.parquet" for name in DATASETS}
    ):
        raise CrossDayAdsError(f"Invalid ADS completion summary: {summary_path}")
    try:
        datetime.strptime(summary["trade_date"], "%Y%m%d")
    except ValueError as exc:
        raise CrossDayAdsError(f"Invalid ADS trade_date: {summary['trade_date']}") from exc

    for filename, metadata in summary["datasets"].items():
        if (
            not isinstance(metadata, dict)
            or type(metadata.get("rows")) is not int
            or metadata["rows"] < 0
            or not isinstance(metadata.get("sha256"), str)
            or not re.fullmatch(r"[0-9a-f]{64}", metadata["sha256"])
        ):
            raise CrossDayAdsError(f"Invalid ADS dataset summary entry: {filename}")
        dataset_path = root / filename
        if (
            dataset_path.is_symlink()
            or not dataset_path.is_file()
            or not dataset_path.resolve().is_relative_to(root.resolve())
            or _sha256(dataset_path) != metadata["sha256"]
        ):
            raise CrossDayAdsError(f"Missing, unsafe or changed ADS dataset: {dataset_path}")
        try:
            row_count = pq.ParquetFile(dataset_path).metadata.num_rows
        except Exception as exc:
            raise CrossDayAdsError(f"Unreadable ADS dataset: {dataset_path}") from exc
        if row_count != metadata["rows"]:
            raise CrossDayAdsError(f"ADS row count differs from summary: {dataset_path}")

    return {
        "root": root.resolve(),
        "summary": summary,
        "summary_sha256": _sha256(summary_path),
        "overview_path": (root / "ads_market_overview.parquet").resolve(),
    }


def query_cross_day_ads(ads_dirs: list[Path]) -> dict[str, Any]:
    """Return one market-overview row per date/market without aggregating dates."""
    if not isinstance(ads_dirs, list) or len(ads_dirs) != 2:
        raise CrossDayAdsError("Exactly two ADS directories are required")
    inputs = [_ads_input(path) for path in ads_dirs]
    days = [item["summary"]["trade_date"] for item in inputs]
    if days[0] == days[1]:
        raise CrossDayAdsError("ADS directories must represent different trade dates")
    query = """
        SELECT trade_date, market, scope_label, expected_symbols,
               quote_raw_records, trade_raw_records, order_raw_records,
               unknown_trade_event_records
        FROM read_parquet(?)
        UNION ALL
        SELECT trade_date, market, scope_label, expected_symbols,
               quote_raw_records, trade_raw_records, order_raw_records,
               unknown_trade_event_records
        FROM read_parquet(?)
        ORDER BY trade_date, market
    """
    try:
        with duckdb.connect(
            ":memory:",
            config={"threads": "1", "memory_limit": "512MB"},
        ) as connection:
            raw_rows = connection.execute(
                query,
                [
                    str(inputs[0]["overview_path"]),
                    str(inputs[1]["overview_path"]),
                ],
            ).fetchall()
    except duckdb.Error as exc:
        raise CrossDayAdsError("Cross-day ADS query failed") from exc

    rows = [
        {
            "trade_date": row[0].isoformat(),
            "market": row[1],
            "scope_label": row[2],
            "expected_symbols": row[3],
            "quote_raw_records": row[4],
            "trade_raw_records": row[5],
            "order_raw_records": row[6],
            "unknown_trade_event_records": row[7],
        }
        for row in raw_rows
    ]
    expected_dates = set(days)
    if (
        not rows
        or {row["trade_date"].replace("-", "") for row in rows} != expected_dates
        or len({(row["trade_date"], row["market"]) for row in rows}) != len(rows)
        or any(
            row["scope_label"]
            != inputs[days.index(row["trade_date"].replace("-", ""))]["summary"]["scope_label"]
            for row in rows
        )
    ):
        raise CrossDayAdsError("Cross-day market rows do not reconcile to their daily scopes")

    return {
        "status": "PASS",
        "dataset": "ads_market_overview",
        "trade_dates": sorted(days),
        "daily_inputs": [
            {
                "ads_dir": str(item["root"]),
                "trade_date": item["summary"]["trade_date"],
                "scope_label": item["summary"]["scope_label"],
                "summary_sha256": item["summary_sha256"],
                "overview_sha256": item["summary"]["datasets"][
                    "ads_market_overview.parquet"
                ]["sha256"],
            }
            for item in sorted(inputs, key=lambda value: value["summary"]["trade_date"])
        ],
        "rows": rows,
        "row_count": len(rows),
        "aggregation_policy": "KEEP_DAILY_MARKET_ROWS_SEPARATE; NO_CROSS_DATE_SUM",
    }


def write_cross_day_report(ads_dirs: list[Path], output_path: Path) -> dict[str, Any]:
    output_path = Path(output_path)
    if output_path.exists() or output_path.is_symlink():
        raise FileExistsError(f"Cross-day report already exists: {output_path}")
    report = query_cross_day_ads(ads_dirs)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    return {**report, "report_path": str(output_path.resolve())}
