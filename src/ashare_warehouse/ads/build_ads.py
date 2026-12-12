"""Build application datasets from one explicitly scoped, completed DWS market run."""

from __future__ import annotations

import json
import os
import re
import tempfile
from collections import Counter, defaultdict
from datetime import datetime, time
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ashare_warehouse.dws.market_metrics import (
    _activity_schema,
    _Aggregate,
    _check_metadata,
    _count,
    _minute_row,
    _read_json,
)
from ashare_warehouse.dws.quote_metrics import _METRICS, _SOURCE_FIELDS
from ashare_warehouse.dws.quote_metrics_io import _sha256


class AdsError(ValueError):
    """ADS input, scope, or publication is inconsistent."""


_TOPICS = ("quote", "trade", "order")
_RESULT_FILES = (
    "ads_market_overview.parquet",
    "ads_market_minute_timeseries.parquet",
    "ads_market_hourly_timeseries.parquet",
    "ads_security_summary.parquet",
    "ads_security_timeseries.parquet",
    "ads_orderbook_snapshot_metrics.parquet",
    "ads_trade_activity_timeseries.parquet",
    "ads_order_flow_summary.parquet",
    "ads_data_quality_overview.parquet",
)


def _file(path: Path, expected: Any, checked: list[tuple[Path, str]]) -> None:
    if (
        path.is_symlink()
        or not path.is_file()
        or not isinstance(expected, str)
        or not re.fullmatch(r"[0-9a-f]{64}", expected)
        or _sha256(path) != expected
    ):
        raise AdsError(f"Missing, unsafe or changed DWS input: {path}")
    checked.append((path, expected))


def _schema(fields: list[tuple[str, pa.DataType]]) -> pa.Schema:
    return pa.schema([pa.field(name, dtype) for name, dtype in fields])


_ID = [
    ("scope_label", pa.string()),
    ("market", pa.string()),
    ("symbol", pa.string()),
    ("trade_date", pa.date32()),
]
_TRADE_FIELDS = [
    ("raw_record_count", pa.int64()),
    ("eligible_count", pa.int64()),
    ("quarantined_count", pa.int64()),
    ("invalid_identity_count", pa.int64()),
    ("classified_execution_count", pa.int64()),
    ("classified_non_execution_count", pa.int64()),
    ("unknown_event_count", pa.int64()),
    ("invalid_quantity_count", pa.int64()),
    ("invalid_amount_count", pa.int64()),
    ("trade_count", pa.int64()),
    ("trade_volume", pa.decimal256(76, 18)),
    ("trade_amount", pa.decimal256(76, 18)),
    ("quantity_unit", pa.string()),
    ("amount_unit", pa.string()),
    ("trade_count_status", pa.string()),
    ("trade_volume_status", pa.string()),
    ("trade_amount_status", pa.string()),
]
_ORDER_FIELDS = [
    ("raw_record_count", pa.int64()),
    ("eligible_record_count", pa.int64()),
    ("quarantined_count", pa.int64()),
    ("invalid_identity_count", pa.int64()),
    ("verified_buy_record_count", pa.int64()),
    ("verified_sell_record_count", pa.int64()),
    ("unverified_direction_record_count", pa.int64()),
    ("cancel_count", pa.int64()),
    ("cancel_rate", pa.float64()),
    ("cancel_status", pa.string()),
]
_DAILY_FIELDS = [
    ("trade_count", pa.int64()),
    ("trade_count_status", pa.string()),
    ("trade_volume", pa.decimal256(76, 18)),
    ("trade_volume_status", pa.string()),
    ("quantity_unit", pa.string()),
    ("trade_amount", pa.decimal256(76, 18)),
    ("trade_amount_status", pa.string()),
    ("amount_unit", pa.string()),
]
_TRADE_SCHEMA = _schema(_ID + [("minute_start", pa.time32("ms"))] + _TRADE_FIELDS)
_ORDER_SCHEMA = _schema(_ID + [("minute_start", pa.time32("ms"))] + _ORDER_FIELDS)
_SECURITY_SCHEMA = _schema(
    _ID
    + [
        ("quote_status", pa.string()),
        ("trade_status", pa.string()),
        ("order_status", pa.string()),
        ("quote_raw_records", pa.int64()),
        ("trade_raw_records", pa.int64()),
        ("order_raw_records", pa.int64()),
        ("quote_unbucketed_records", pa.int64()),
        ("trade_unbucketed_records", pa.int64()),
        ("order_unbucketed_records", pa.int64()),
        ("unknown_trade_event_records", pa.int64()),
    ]
    + _DAILY_FIELDS
)
_TIMESERIES_SCHEMA = _schema(
    _ID
    + [
        ("minute_start", pa.time32("ms")),
        ("quote_raw_records", pa.int64()),
        ("trade_raw_records", pa.int64()),
        ("order_raw_records", pa.int64()),
        ("quote_data_status", pa.string()),
        ("trade_data_status", pa.string()),
        ("order_data_status", pa.string()),
        ("unknown_trade_event_records", pa.int64()),
    ]
    + _DAILY_FIELDS
)
_QUALITY_SCHEMA = _schema(
    _ID
    + [
        ("topic", pa.string()),
        ("input_status", pa.string()),
        ("input_rows", pa.int64()),
        ("unbucketed_rows", pa.int64()),
        ("eligible_rows", pa.int64()),
        ("quarantined_rows", pa.int64()),
        ("invalid_identity_rows", pa.int64()),
        ("invalid_time_rows", pa.int64()),
        ("unknown_trade_event_rows", pa.int64()),
        ("status_counts_json", pa.string()),
        ("association_quality_json", pa.string()),
        ("source_path", pa.string()),
        ("source_sha256", pa.string()),
    ]
)
_QUOTE_FIELDS = [
    ("symbol", pa.string()),
    ("market", pa.string()),
    ("trade_date_standard", pa.date32()),
    ("event_time", pa.time32("ms")),
    ("time_parse_status", pa.string()),
    ("identity_status", pa.string()),
    ("source_file_id", pa.string()),
    ("source_file_path", pa.string()),
    ("source_sha256", pa.string()),
    ("source_row_number", pa.int64()),
    ("source_row_number_status", pa.string()),
    ("source_record_ordinal", pa.int64()),
    ("ingestion_batch_id", pa.string()),
    ("price_profile_version", pa.string()),
    ("levels", pa.int8()),
    ("quote_metric_rules_version", pa.string()),
    ("price_unit", pa.string()),
    ("bid_depth_unit", pa.string()),
    ("ask_depth_unit", pa.string()),
    ("book_observation", pa.string()),
] + [
    field
    for name in _METRICS
    for field in (
        (name, pa.decimal256(76, 18)),
        (f"{name}_status", pa.string()),
    )
]
_QUOTE_SCHEMA = _schema([("scope_label", pa.string())] + _QUOTE_FIELDS)


def _require_schema(parquet: pq.ParquetFile, expected: set[str], context: str) -> None:
    names = parquet.schema_arrow.names
    if expected - set(names) or len(names) != len(set(names)):
        raise AdsError(f"Invalid {context} schema")


def _counts(value: Any, total: int, name: str) -> dict[str, int]:
    if (
        not isinstance(value, dict)
        or any(
            not isinstance(key, str) or type(count) is not int or count < 0
            for key, count in value.items()
        )
        or sum(value.values()) != total
    ):
        raise AdsError(f"{name} counts do not reconcile")
    return value


def _output_location(output: Path, inputs: list[Path]) -> None:
    target = output.resolve()
    if output.exists() or output.is_symlink():
        raise AdsError("Output directory already exists")
    if any(path.is_relative_to(target) or target.is_relative_to(path) for path in inputs):
        raise AdsError("Output directory conflicts with DWS inputs")


def build_ads(market_dir: str | Path, output_dir: str | Path) -> dict[str, Any]:
    """Publish scoped ADS Parquet tables; never overwrite inputs or earlier runs."""
    root = Path(market_dir).resolve()
    output = Path(output_dir).absolute()
    if not root.is_dir():
        raise AdsError("DWS market output directory is missing")
    _output_location(output, [root])
    summary_path = root / "summary.json"
    if summary_path.is_symlink() or not summary_path.is_file():
        raise AdsError("DWS market completion summary is missing")
    summary_hash = _sha256(summary_path)
    checked: list[tuple[Path, str]] = [(summary_path, summary_hash)]
    source = _read_json(summary_path)
    raw_day, label = source.get("trade_date"), source.get("scope_label")
    if (
        source.get("version") != "1.0.0"
        or source.get("scope_interpretation") != "EXPLICIT_MANIFEST_NOT_FULL_MARKET"
        or not isinstance(raw_day, str)
        or not re.fullmatch(r"[0-9]{8}", raw_day)
        or not isinstance(label, str)
        or not label.strip()
    ):
        raise AdsError("Invalid DWS market scope or version")
    try:
        day = datetime.strptime(raw_day, "%Y%m%d").date()
    except ValueError as exc:
        raise AdsError("Invalid DWS trade date") from exc
    securities = source.get("securities")
    if (
        not isinstance(securities, list)
        or _count(source.get("expected_securities"), "expected_securities") != len(securities)
        or not securities
    ):
        raise AdsError("DWS security scope is invalid")
    seen_symbols: set[str] = set()
    seen_inputs: set[Path] = set()
    for item in securities:
        if not isinstance(item, dict):
            raise AdsError("Invalid DWS security entry")
        symbol = item.get("symbol")
        if (
            not isinstance(symbol, str)
            or not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol)
            or symbol in seen_symbols
        ):
            raise AdsError("Invalid or duplicate DWS security")
        seen_symbols.add(symbol)
        for topic in _TOPICS:
            data = item.get(topic)
            if not isinstance(data, dict) or data.get("status") not in ("PROVIDED", "NOT_PROVIDED"):
                raise AdsError(f"Invalid {topic} provenance")
            if data["status"] == "NOT_PROVIDED":
                continue
            if not isinstance(data.get("path"), str) or not data["path"]:
                raise AdsError(f"Missing {topic} path")
            path = Path(data["path"])
            if path.is_symlink():
                raise AdsError("DWS input path cannot be a symlink")
            path = path.resolve()
            if path in seen_inputs:
                raise AdsError("DWS inputs must not be repeated")
            seen_inputs.add(path)
    _output_location(output, [root, *seen_inputs])
    market_files = {
        "coverage": ("coverage.parquet", "coverage_sha256"),
        "minute": ("minute_activity.parquet", "minute_activity_sha256"),
        "hour": ("hourly_activity.parquet", "hourly_activity_sha256"),
    }
    tables = {}
    for kind, (filename, hash_key) in market_files.items():
        path = root / filename
        _file(path, source.get(hash_key), checked)
        parquet = pq.ParquetFile(path)
        if kind == "coverage":
            required = {
                "market",
                "trade_date",
                "scope_label",
                "expected_symbols",
                *(f"{topic}_input_symbols" for topic in _TOPICS),
                *(f"{topic}_unbucketed_records" for topic in _TOPICS),
            }
        else:
            required = set(_activity_schema(kind == "hour").names)
        _require_schema(parquet, required, f"market {kind}")
        tables[kind] = parquet.read()
    if tables["minute"].num_rows != _count(source.get("minute_rows"), "minute_rows") or tables[
        "hour"
    ].num_rows != _count(source.get("hour_rows"), "hour_rows"):
        raise AdsError("DWS market time series counts do not reconcile")
    coverage = tables["coverage"].to_pylist()
    market_minutes, market_hours = tables["minute"].to_pylist(), tables["hour"].to_pylist()
    scope_counts: dict[str, Counter[str]] = {}
    for item in securities:
        market = item["symbol"].rsplit(".", 1)[1]
        counts = scope_counts.setdefault(market, Counter())
        counts["expected_symbols"] += 1
        for topic in _TOPICS:
            if item[topic]["status"] == "PROVIDED":
                counts[f"{topic}_input_symbols"] += 1
    if len(coverage) != len(scope_counts):
        raise AdsError("DWS market coverage count does not reconcile")
    seen_markets: set[str] = set()
    for row in coverage:
        market = row.get("market")
        if (
            market not in scope_counts
            or market in seen_markets
            or row.get("scope_label") != label
            or row.get("trade_date") != day
            or any(
                row.get(name) != scope_counts[market][name]
                for name in (
                    "expected_symbols",
                    "quote_input_symbols",
                    "trade_input_symbols",
                    "order_input_symbols",
                )
            )
        ):
            raise AdsError("DWS coverage does not match the security scope")
        seen_markets.add(market)
    for kind, rows, time_name in (
        ("minute", market_minutes, "minute_start"),
        ("hour", market_hours, "hour_start"),
    ):
        seen: set[tuple[str, time]] = set()
        for row in rows:
            market, timestamp = row.get("market"), row.get(time_name)
            if (
                market not in scope_counts
                or row.get("scope_label") != label
                or row.get("trade_date") != day
                or not isinstance(timestamp, time)
                or timestamp.tzinfo is not None
                or timestamp.second
                or timestamp.microsecond
                or (kind == "hour" and timestamp.minute)
                or (market, timestamp) in seen
                or any(
                    row.get(name) != scope_counts[market][name]
                    for name in (
                        "expected_symbols",
                        "quote_input_symbols",
                        "trade_input_symbols",
                        "order_input_symbols",
                    )
                )
            ):
                raise AdsError(f"Invalid DWS market {kind} scope or time")
            seen.add((market, timestamp))
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".ads-", dir=output.parent) as stage:
        stage_path = Path(stage)
        security_rows: list[dict[str, Any]] = []
        quality_rows: list[dict[str, Any]] = []
        observed_minutes: dict[tuple[str, time], _Aggregate] = defaultdict(_Aggregate)
        observed_hours: dict[tuple[str, time], _Aggregate] = defaultdict(_Aggregate)
        with (
            pq.ParquetWriter(
                stage_path / "ads_orderbook_snapshot_metrics.parquet",
                _QUOTE_SCHEMA,
                compression="zstd",
            ) as quote_writer,
            pq.ParquetWriter(
                stage_path / "ads_security_timeseries.parquet",
                _TIMESERIES_SCHEMA,
                compression="zstd",
            ) as time_writer,
            pq.ParquetWriter(
                stage_path / "ads_trade_activity_timeseries.parquet",
                _TRADE_SCHEMA,
                compression="zstd",
            ) as trade_writer,
            pq.ParquetWriter(
                stage_path / "ads_order_flow_summary.parquet",
                _ORDER_SCHEMA,
                compression="zstd",
            ) as order_writer,
        ):
            for item in securities:
                time_rows: list[dict[str, Any]] = []
                trade_rows: list[dict[str, Any]] = []
                order_rows: list[dict[str, Any]] = []
                symbol = item["symbol"]
                market = symbol.rsplit(".", 1)[1]
                identity = {
                    "scope_label": label,
                    "market": market,
                    "symbol": symbol,
                    "trade_date": day,
                }
                security = dict(identity)
                quote_minutes: Counter[time] = Counter()
                topic_minutes: dict[str, dict[time, dict[str, Any]]] = {"trade": {}, "order": {}}
                aggregate = _Aggregate()
                for topic in _TOPICS:
                    info = item[topic]
                    security[f"{topic}_status"] = info["status"]
                    quality: dict[str, Any] = {
                        **identity,
                        "topic": topic,
                        "input_status": info["status"],
                        "input_rows": None,
                        "unbucketed_rows": None,
                        "eligible_rows": None,
                        "quarantined_rows": None,
                        "invalid_identity_rows": None,
                        "invalid_time_rows": None,
                        "unknown_trade_event_rows": None,
                        "status_counts_json": None,
                        "association_quality_json": None,
                        "source_path": None,
                        "source_sha256": None,
                    }
                    if info["status"] == "NOT_PROVIDED":
                        security[f"{topic}_raw_records"] = None
                        security[f"{topic}_unbucketed_records"] = None
                        quality_rows.append(quality)
                        continue
                    path = Path(info["path"]).resolve()
                    expected_rows = _count(info.get("input_rows"), f"{topic}.input_rows")
                    expected_unbucketed = _count(
                        info.get("unbucketed_rows"), f"{topic}.unbucketed_rows"
                    )
                    security[f"{topic}_raw_records"] = expected_rows
                    security[f"{topic}_unbucketed_records"] = expected_unbucketed
                    quality.update(
                        input_rows=expected_rows,
                        unbucketed_rows=expected_unbucketed,
                        source_path=str(path),
                    )
                    if topic == "quote":
                        _file(path, info.get("sha256"), checked)
                        parquet = pq.ParquetFile(path)
                        _check_metadata(
                            parquet, symbol=symbol, raw_day=raw_day, kind="market_snapshot"
                        )
                        _require_schema(
                            parquet,
                            set(_SOURCE_FIELDS) | {name for name, _ in _QUOTE_FIELDS},
                            "quote",
                        )
                        metadata = parquet.schema_arrow.metadata or {}
                        source_id = metadata.get(b"dwd.ods.source_file_id")
                        if not source_id:
                            raise AdsError("Quote source ID is missing")
                        statuses: Counter[str] = Counter()
                        count = unbucketed = 0
                        for batch in parquet.iter_batches(
                            batch_size=4096, columns=[name for name, _ in _QUOTE_FIELDS]
                        ):
                            records = []
                            for row in batch.to_pylist():
                                count += 1
                                if (
                                    row["source_file_id"] != source_id.decode()
                                    or row["source_record_ordinal"] != count
                                ):
                                    raise AdsError("Quote lineage does not reconcile")
                                if row["identity_status"] == "VALID" and (
                                    row["symbol"] != symbol
                                    or row["market"] != market
                                    or row["trade_date_standard"] != day
                                ):
                                    raise AdsError("Quote identity does not match scope")
                                status = row["spread_status"]
                                if not isinstance(status, str) or not status:
                                    raise AdsError("Quote metric status is missing")
                                statuses[status] += 1
                                event_time = row["event_time"]
                                if (
                                    row["time_parse_status"] == "VALID"
                                    and isinstance(event_time, time)
                                    and event_time.tzinfo is None
                                ):
                                    quote_minutes[time(event_time.hour, event_time.minute)] += 1
                                else:
                                    unbucketed += 1
                                records.append({"scope_label": label, **row})
                            quote_writer.write_table(
                                pa.Table.from_pylist(records, schema=_QUOTE_SCHEMA)
                            )
                        if count != expected_rows or unbucketed != expected_unbucketed:
                            raise AdsError("Quote input counts do not reconcile")
                        quality.update(
                            eligible_rows=count
                            - statuses["QUARANTINED"]
                            - statuses["INVALID_IDENTITY"]
                            - statuses["INVALID_TIME"],
                            quarantined_rows=statuses["QUARANTINED"],
                            invalid_identity_rows=statuses["INVALID_IDENTITY"],
                            invalid_time_rows=statuses["INVALID_TIME"],
                            status_counts_json=json.dumps(dict(statuses), sort_keys=True),
                            source_sha256=info["sha256"],
                        )
                    else:
                        summary_file, minute_file = (
                            path / "summary.json",
                            path / "minute_metrics.parquet",
                        )
                        _file(summary_file, info.get("summary_sha256"), checked)
                        _file(minute_file, info.get("minute_metrics_sha256"), checked)
                        detail = _read_json(summary_file)
                        if (
                            detail.get("version") != "1.0.0"
                            or detail.get("symbol") != symbol
                            or detail.get("trade_date") != raw_day
                            or detail.get("minute_metrics_sha256") != info["minute_metrics_sha256"]
                            or detail.get("input_rows") != expected_rows
                            or detail.get("unbucketed_rows") != expected_unbucketed
                        ):
                            raise AdsError(f"{topic} summary does not match DWS market input")
                        source_hash = detail.get(
                            "source_dwd_sha256" if topic == "trade" else "order_dwd_sha256"
                        )
                        if (
                            not isinstance(source_hash, str)
                            or not re.fullmatch(r"[0-9a-f]{64}", source_hash)
                            or source_hash != info.get("source_dwd_sha256")
                        ):
                            raise AdsError(f"{topic} source hash does not match")
                        parquet = pq.ParquetFile(minute_file)
                        _check_metadata(
                            parquet,
                            symbol=symbol,
                            raw_day=raw_day,
                            kind="tick_trade" if topic == "trade" else "tick_order",
                            source_hash=source_hash,
                        )
                        fields = _TRADE_FIELDS if topic == "trade" else _ORDER_FIELDS
                        _require_schema(
                            parquet,
                            {"symbol", "trade_date", "minute_start"} | {n for n, _ in fields},
                            topic,
                        )
                        count = 0
                        for batch in parquet.iter_batches(batch_size=4096):
                            for row in batch.to_pylist():
                                minute, raw = _minute_row(row, symbol, day, topic)
                                if minute in topic_minutes[topic]:
                                    raise AdsError(f"Duplicate {topic} minute")
                                topic_minutes[topic][minute] = row
                                count += raw
                                output_row = {
                                    **identity,
                                    "minute_start": minute,
                                    **{name: row[name] for name, _ in fields},
                                }
                                if topic == "trade":
                                    aggregate.add("trade", raw, row)
                                    trade_rows.append(output_row)
                                else:
                                    if (
                                        row["cancel_count"] is not None
                                        or row["cancel_rate"] is not None
                                        or row["cancel_status"] != "UNCONFIRMED_MARKET_SEMANTICS"
                                    ):
                                        raise AdsError(
                                            "Order cancellation semantics are unconfirmed"
                                        )
                                    order_rows.append(output_row)
                        if count + expected_unbucketed != expected_rows or len(
                            topic_minutes[topic]
                        ) != detail.get("minute_count"):
                            raise AdsError(f"{topic} records do not reconcile")
                        eligible = _counts(
                            detail.get("eligibility_counts"), expected_rows, "eligibility"
                        )
                        quality.update(
                            eligible_rows=eligible.get("ELIGIBLE", 0),
                            quarantined_rows=eligible.get("QUARANTINED", 0),
                            invalid_identity_rows=eligible.get("INVALID_IDENTITY", 0),
                            invalid_time_rows=eligible.get("INVALID_TIME", 0),
                            source_sha256=info["minute_metrics_sha256"],
                        )
                        if topic == "trade":
                            events = _counts(detail.get("event_counts"), expected_rows, "events")
                            quality["unknown_trade_event_rows"] = events.get("UNKNOWN", 0)
                            quality["status_counts_json"] = json.dumps(events, sort_keys=True)
                        else:
                            linked_hash = detail.get("trade_dwd_sha256")
                            if (
                                linked_hash != info.get("associated_trade_dwd_sha256")
                                or not isinstance(linked_hash, str)
                                or not re.fullmatch(r"[0-9a-f]{64}", linked_hash)
                                or (parquet.schema_arrow.metadata or {}).get(
                                    b"dws.trade_dwd_sha256"
                                )
                                != linked_hash.encode()
                                or (
                                    item["trade"]["status"] == "PROVIDED"
                                    and linked_hash != item["trade"].get("source_dwd_sha256")
                                )
                            ):
                                raise AdsError("Order-associated trade source does not match")
                            mappings = detail.get("mapping_status_counts")
                            association = detail.get("association_quality")
                            if not isinstance(mappings, dict) or not isinstance(association, dict):
                                raise AdsError("Order quality or association summary is missing")
                            for name in ("order_type", "order_code"):
                                _counts(mappings.get(name), expected_rows, f"{name} mapping")
                            if (
                                association.get("interpretation") != "CANDIDATE_OBSERVATION_ONLY"
                                or association.get("verified_match_rate") is not None
                                or association.get("verified_direction_consistency") is not None
                            ):
                                raise AdsError("Unverified association must not be promoted")
                            quality["status_counts_json"] = json.dumps(mappings, sort_keys=True)
                            quality["association_quality_json"] = json.dumps(
                                association, ensure_ascii=False, sort_keys=True
                            )
                    source_minutes = (
                        {minute: (count, None) for minute, count in quote_minutes.items()}
                        if topic == "quote"
                        else {
                            minute: (row["raw_record_count"], row if topic == "trade" else None)
                            for minute, row in topic_minutes[topic].items()
                        }
                    )
                    seen_hours: set[time] = set()
                    for minute, (raw, trade) in source_minutes.items():
                        hour = time(minute.hour)
                        observed_minutes[(market, minute)].add(topic, raw, trade)
                        observed_minutes[(market, minute)].active_symbols[topic] += 1
                        observed_hours[(market, hour)].add(topic, raw, trade)
                        seen_hours.add(hour)
                    for hour in seen_hours:
                        observed_hours[(market, hour)].active_symbols[topic] += 1
                    quality_rows.append(quality)
                daily = aggregate.result()
                security["unknown_trade_event_records"] = (
                    daily["unknown_trade_event_records"]
                    if item["trade"]["status"] == "PROVIDED"
                    else None
                )
                for name, _ in _DAILY_FIELDS:
                    security[name] = daily[name]
                if item["trade"]["status"] == "NOT_PROVIDED":
                    for metric in ("trade_count", "trade_volume", "trade_amount"):
                        security[f"{metric}_status"] = "NOT_PROVIDED"
                security_rows.append(security)
                for minute in sorted(
                    set(quote_minutes) | set(topic_minutes["trade"]) | set(topic_minutes["order"])
                ):
                    trade = topic_minutes["trade"].get(minute)
                    order = topic_minutes["order"].get(minute)
                    row = {
                        **identity,
                        "minute_start": minute,
                        "quote_raw_records": quote_minutes.get(minute)
                        if item["quote"]["status"] == "PROVIDED"
                        else None,
                        "trade_raw_records": trade["raw_record_count"] if trade else None,
                        "order_raw_records": order["raw_record_count"] if order else None,
                        "quote_data_status": "OBSERVED"
                        if minute in quote_minutes
                        else (
                            "NOT_PROVIDED"
                            if item["quote"]["status"] == "NOT_PROVIDED"
                            else "NO_OBSERVED_RECORDS"
                        ),
                        "trade_data_status": "OBSERVED"
                        if trade
                        else (
                            "NOT_PROVIDED"
                            if item["trade"]["status"] == "NOT_PROVIDED"
                            else "NO_OBSERVED_RECORDS"
                        ),
                        "order_data_status": "OBSERVED"
                        if order
                        else (
                            "NOT_PROVIDED"
                            if item["order"]["status"] == "NOT_PROVIDED"
                            else "NO_OBSERVED_RECORDS"
                        ),
                        "unknown_trade_event_records": trade["unknown_event_count"]
                        if trade
                        else None,
                    }
                    for name, _ in _DAILY_FIELDS:
                        row[name] = (
                            trade[name]
                            if trade
                            else (row["trade_data_status"] if name.endswith("_status") else None)
                        )
                    time_rows.append(row)
                time_writer.write_table(pa.Table.from_pylist(time_rows, schema=_TIMESERIES_SCHEMA))
                trade_writer.write_table(pa.Table.from_pylist(trade_rows, schema=_TRADE_SCHEMA))
                order_writer.write_table(pa.Table.from_pylist(order_rows, schema=_ORDER_SCHEMA))
        for rows, timestamp, observed in (
            (market_minutes, "minute_start", observed_minutes),
            (market_hours, "hour_start", observed_hours),
        ):
            if {(row["market"], row[timestamp]) for row in rows} != set(observed):
                raise AdsError("Market time buckets differ from security inputs")
            for row in rows:
                computed = observed[(row["market"], row[timestamp])].result()
                if any(row.get(name) != value for name, value in computed.items()):
                    raise AdsError("Market activity does not reconcile with security inputs")
        for row in coverage:
            for topic in _TOPICS:
                actual = sum(
                    item[f"{topic}_unbucketed_records"] or 0
                    for item in security_rows
                    if item["market"] == row["market"]
                )
                if row[f"{topic}_unbucketed_records"] != actual:
                    raise AdsError("Market unbucketed counts do not reconcile")
        daily_by_market: dict[str, _Aggregate] = {market: _Aggregate() for market in scope_counts}
        for row in market_minutes:
            market = row["market"]
            aggregate = daily_by_market[market]
            for topic in _TOPICS:
                raw = _count(row[f"{topic}_raw_records"], f"{topic} market records")
                if raw:
                    trade = None
                    if topic == "trade":
                        trade = {
                            "unknown_event_count": row["unknown_trade_event_records"],
                            **{name: row[name] for name, _ in _DAILY_FIELDS},
                        }
                        for metric in ("trade_count", "trade_volume", "trade_amount"):
                            if trade[f"{metric}_status"] == "OK_OBSERVED":
                                trade[f"{metric}_status"] = "OK"
                    aggregate.add(topic, raw, trade)
        overview = []
        for row in coverage:
            result = daily_by_market[row["market"]].result()
            overview.append(
                {
                    **row,
                    **{f"{topic}_raw_records": result[f"{topic}_raw_records"] for topic in _TOPICS},
                    "unknown_trade_event_records": result["unknown_trade_event_records"],
                    **{name: result[name] for name, _ in _DAILY_FIELDS},
                }
            )
        overview_schema = pa.schema(
            list(tables["coverage"].schema)
            + [pa.field(f"{topic}_raw_records", pa.int64()) for topic in _TOPICS]
            + [pa.field("unknown_trade_event_records", pa.int64())]
            + list(_schema(_DAILY_FIELDS))
        )
        for name, rows, schema in (
            ("ads_market_overview.parquet", overview, overview_schema),
            ("ads_market_minute_timeseries.parquet", market_minutes, tables["minute"].schema),
            ("ads_market_hourly_timeseries.parquet", market_hours, tables["hour"].schema),
            ("ads_security_summary.parquet", security_rows, _SECURITY_SCHEMA),
            ("ads_data_quality_overview.parquet", quality_rows, _QUALITY_SCHEMA),
        ):
            pq.write_table(
                pa.Table.from_pylist(rows, schema=schema), stage_path / name, compression="zstd"
            )
        for path, digest in checked:
            if _sha256(path) != digest:
                raise AdsError(f"DWS input changed while building ADS: {path}")
        result = {
            "version": "1.0.0",
            "scope_label": label,
            "trade_date": raw_day,
            "scope_interpretation": source["scope_interpretation"],
            "market_summary_path": str(summary_path),
            "market_summary_sha256": summary_hash,
            "expected_securities": len(securities),
            "datasets": {
                name: {
                    "rows": pq.ParquetFile(stage_path / name).metadata.num_rows,
                    "sha256": _sha256(stage_path / name),
                }
                for name in _RESULT_FILES
            },
        }
        (stage_path / "summary.json").write_text(
            json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        _output_location(output, [root, *seen_inputs])
        output.mkdir()
        for name in (*_RESULT_FILES, "summary.json"):
            os.link(stage_path / name, output / name)
        return result
