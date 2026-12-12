"""Observed market activity with explicit input-universe and unit boundaries."""

from __future__ import annotations

import json
import os
import re
import tempfile
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import date, datetime, time
from decimal import Decimal, DecimalException, localcontext
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ashare_warehouse.dws.quote_metrics import QuoteMetricError, _rounded
from ashare_warehouse.dws.quote_metrics_io import _sha256


class MarketMetricError(ValueError):
    """A market input, its scope, or its aggregate is inconsistent."""


def _unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise MarketMetricError(f"Duplicate manifest or summary key: {key}")
        result[key] = value
    return result


def _read_json(path: Path) -> dict[str, Any]:
    with path.open(encoding="utf-8") as file:
        value = json.load(file, object_pairs_hook=_unique_pairs)
    if not isinstance(value, dict):
        raise MarketMetricError(f"Expected a JSON object: {path}")
    return value


def _count(value: Any, name: str) -> int:
    if type(value) is not int or value < 0:
        raise MarketMetricError(f"{name} must be a nonnegative integer")
    return value


@dataclass(slots=True)
class _Aggregate:
    records: Counter[str] = field(default_factory=Counter)
    active_symbols: Counter[str] = field(default_factory=Counter)
    symbol_minutes: Counter[str] = field(default_factory=Counter)
    unknown_events: int = 0
    values: dict[str, int | Decimal] = field(
        default_factory=lambda: {
            "trade_count": 0,
            "trade_volume": Decimal(0),
            "trade_amount": Decimal(0),
        }
    )
    units: dict[str, str] = field(default_factory=dict)
    failures: set[str] = field(default_factory=set)

    def add(self, topic: str, raw_count: int, trade: dict[str, Any] | None = None) -> None:
        self.records[topic] += raw_count
        self.symbol_minutes[topic] += 1
        if trade is None:
            return
        self.unknown_events += _count(trade["unknown_event_count"], "unknown_event_count")
        for metric, unit_field in (
            ("trade_count", None),
            ("trade_volume", "quantity_unit"),
            ("trade_amount", "amount_unit"),
        ):
            value = trade[metric]
            if trade[f"{metric}_status"] != "OK":
                self.failures.add(metric)
                continue
            if metric == "trade_count":
                value = _count(value, metric)
            elif not isinstance(value, Decimal) or not value.is_finite() or value < 0:
                raise MarketMetricError(f"Invalid verified {metric}")
            if unit_field is not None:
                unit = trade[unit_field]
                if not isinstance(unit, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,31}", unit):
                    raise MarketMetricError(f"Missing verified {unit_field}")
                if metric in self.units and self.units[metric] != unit:
                    self.failures.add(metric)
                self.units.setdefault(metric, unit)
            try:
                with localcontext() as context:
                    context.prec = 120
                    self.values[metric] += value
            except DecimalException:
                self.failures.add(metric)

    def result(self) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for topic in ("quote", "trade", "order"):
            result[f"{topic}_raw_records"] = self.records[topic]
            result[f"{topic}_active_symbols"] = self.active_symbols[topic]
            result[f"{topic}_symbol_minutes"] = self.symbol_minutes[topic]
        result["unknown_trade_event_records"] = self.unknown_events
        for metric, unit_name in (
            ("trade_count", None),
            ("trade_volume", "quantity_unit"),
            ("trade_amount", "amount_unit"),
        ):
            value: int | Decimal | None = None
            status = "NO_OBSERVED_TRADE_RECORDS"
            if self.symbol_minutes["trade"]:
                status = "INCOMPLETE_OR_INCOMPATIBLE_INPUT"
                if metric not in self.failures:
                    try:
                        value = (
                            self.values[metric]
                            if metric == "trade_count"
                            else _rounded(Decimal(self.values[metric]))
                        )
                        if isinstance(value, int) and value > 2**63 - 1:
                            value = None
                            status = "ARITHMETIC_OVERFLOW"
                        else:
                            status = "OK_OBSERVED"
                    except (DecimalException, QuoteMetricError):
                        status = "ARITHMETIC_OVERFLOW"
            result[metric] = value
            result[f"{metric}_status"] = status
            if unit_name:
                result[unit_name] = self.units.get(metric) if value is not None else None
        return result


def _manifest(path: Path) -> tuple[str, str, date, list[dict[str, Any]]]:
    config = _read_json(path)
    if set(config) != {"scope_label", "trade_date", "securities"}:
        raise MarketMetricError("Manifest must contain scope_label, trade_date and securities")
    label, raw_day, securities = config["scope_label"], config["trade_date"], config["securities"]
    if not isinstance(label, str) or not label.strip() or label != label.strip():
        raise MarketMetricError("scope_label must be nonempty")
    if not isinstance(raw_day, str) or not re.fullmatch(r"[0-9]{8}", raw_day):
        raise MarketMetricError("trade_date must use YYYYMMDD")
    try:
        day = datetime.strptime(raw_day, "%Y%m%d").date()
    except ValueError as exc:
        raise MarketMetricError("Invalid trade date") from exc
    if not isinstance(securities, list) or not securities:
        raise MarketMetricError("Manifest must enumerate at least one security")
    seen_symbols: set[str] = set()
    seen_paths: set[Path] = set()
    normalized = []
    for item in securities:
        if not isinstance(item, dict) or set(item) != {"symbol", "quote", "trade", "order"}:
            raise MarketMetricError("Each security must contain symbol, quote, trade and order")
        symbol = item["symbol"]
        if (
            not isinstance(symbol, str)
            or not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol)
            or symbol in seen_symbols
        ):
            raise MarketMetricError("Invalid or duplicate security")
        seen_symbols.add(symbol)
        resolved: dict[str, Any] = {"symbol": symbol}
        for topic in ("quote", "trade", "order"):
            value = item[topic]
            if value is None:
                resolved[topic] = None
                continue
            if not isinstance(value, str) or not value.strip() or value != value.strip():
                raise MarketMetricError(f"{topic} path must be a nonempty string or null")
            candidate = Path(value)
            candidate = candidate if candidate.is_absolute() else path.parent / candidate
            if candidate.is_symlink():
                raise MarketMetricError("Input paths cannot be symlinks")
            candidate = candidate.resolve()
            if candidate in seen_paths:
                raise MarketMetricError("An input path cannot be reused")
            seen_paths.add(candidate)
            if not (candidate.is_file() if topic == "quote" else candidate.is_dir()):
                raise MarketMetricError(f"Specified {topic} input does not exist: {candidate}")
            resolved[topic] = candidate
        normalized.append(resolved)
    return label, raw_day, day, normalized


def _check_metadata(
    parquet: pq.ParquetFile,
    *,
    symbol: str,
    raw_day: str,
    kind: str,
    source_hash: str | None = None,
) -> None:
    metadata = parquet.schema_arrow.metadata or {}
    expected = {
        b"dwd.ods.security_code": symbol.encode(),
        b"dwd.ods.trade_date": raw_day.encode(),
        b"dwd.ods.data_type": kind.encode(),
        b"dws.metric_version": b"1.0.0",
    }
    if source_hash is not None:
        key = b"dws.source_dwd_sha256" if kind == "tick_trade" else b"dws.order_dwd_sha256"
        expected[key] = source_hash.encode()
    if any(metadata.get(key) != value for key, value in expected.items()):
        raise MarketMetricError(f"Input metadata does not match {symbol}, {raw_day}, {kind}")


def _minute_row(row: dict[str, Any], symbol: str, day: date, topic: str) -> tuple[time, int]:
    minute = row["minute_start"]
    if (
        row["symbol"] != symbol
        or row["trade_date"] != day
        or not isinstance(minute, time)
        or minute.tzinfo is not None
        or minute.second != 0
        or minute.microsecond != 0
    ):
        raise MarketMetricError(f"Invalid {topic} minute scope or timestamp")
    raw = _count(row["raw_record_count"], "raw_record_count")
    eligible = _count(
        row["eligible_count" if topic == "trade" else "eligible_record_count"], "eligible"
    )
    quarantined = _count(row["quarantined_count"], "quarantined")
    identity = _count(row["invalid_identity_count"], "invalid_identity")
    if raw != eligible + quarantined + identity or raw == 0:
        raise MarketMetricError(f"{topic} minute counts do not reconcile")
    if topic == "trade":
        classified = sum(
            _count(row[name], name)
            for name in (
                "classified_execution_count",
                "classified_non_execution_count",
                "unknown_event_count",
            )
        )
        if classified != eligible:
            raise MarketMetricError("Trade event counts do not reconcile")
        for metric in ("trade_count", "trade_volume", "trade_amount"):
            if row[f"{metric}_status"] == "OK" and (
                eligible == 0 or quarantined or identity or row["unknown_event_count"]
            ):
                raise MarketMetricError("Verified trade metric has incomplete input")
        if row["trade_count_status"] == "OK" and (
            row["trade_count"] != row["classified_execution_count"]
        ):
            raise MarketMetricError("Trade count differs from classified executions")
        if row["trade_volume_status"] == "OK" and (
            row["trade_count_status"] != "OK"
            or _count(row["invalid_quantity_count"], "invalid_quantity_count")
        ):
            raise MarketMetricError("Verified volume has incomplete trade input")
        if row["trade_amount_status"] == "OK" and (
            row["trade_volume_status"] != "OK"
            or _count(row["invalid_amount_count"], "invalid_amount_count")
        ):
            raise MarketMetricError("Verified amount has incomplete trade input")
    return minute, raw


def _activity_schema(is_hour: bool) -> pa.Schema:
    fields = [
        pa.field("market", pa.string()),
        pa.field("trade_date", pa.date32()),
        pa.field("scope_label", pa.string()),
        pa.field("hour_start" if is_hour else "minute_start", pa.time32("ms")),
        pa.field("expected_symbols", pa.int64()),
    ]
    for topic in ("quote", "trade", "order"):
        fields.extend(
            pa.field(f"{topic}_{suffix}", pa.int64())
            for suffix in (
                "input_symbols",
                "raw_records",
                "active_symbols",
                "symbol_minutes",
            )
        )
    fields.extend(
        [
            pa.field("unknown_trade_event_records", pa.int64()),
            pa.field("trade_count", pa.int64()),
            pa.field("trade_count_status", pa.string()),
            pa.field("trade_volume", pa.decimal256(76, 18)),
            pa.field("trade_volume_status", pa.string()),
            pa.field("quantity_unit", pa.string()),
            pa.field("trade_amount", pa.decimal256(76, 18)),
            pa.field("trade_amount_status", pa.string()),
            pa.field("amount_unit", pa.string()),
        ]
    )
    return pa.schema(fields)


def write_market_metrics(manifest_path: str | Path, output_dir: str | Path) -> dict[str, Any]:
    """Aggregate only enumerated Day 26–28 inputs, never infer missing securities."""
    manifest = Path(manifest_path).resolve()
    output = Path(output_dir).absolute()
    if output.exists() or output.is_symlink():
        raise MarketMetricError("Output directory already exists")
    manifest_hash = _sha256(manifest)
    label, raw_day, day, securities = _manifest(manifest)
    if _sha256(manifest) != manifest_hash:
        raise MarketMetricError("Manifest changed while loading")
    resolved_output = output.resolve()
    if manifest.is_relative_to(resolved_output):
        raise MarketMetricError("Output conflicts with manifest")
    for item in securities:
        for topic in ("quote", "trade", "order"):
            input_path = item[topic]
            if input_path is not None and (
                input_path.is_relative_to(resolved_output)
                or resolved_output.is_relative_to(input_path)
            ):
                raise MarketMetricError("Output conflicts with an input")
    minutes: dict[tuple[str, time], _Aggregate] = defaultdict(_Aggregate)
    hours: dict[tuple[str, time], _Aggregate] = defaultdict(_Aggregate)
    coverage: dict[str, Counter[str]] = defaultdict(Counter)
    provenance = []
    checked: list[tuple[Path, str]] = [(manifest, manifest_hash)]
    for item in securities:
        symbol = item["symbol"]
        market = symbol.rsplit(".", 1)[1]
        coverage[market]["expected_symbols"] += 1
        security_result: dict[str, Any] = {"symbol": symbol}
        for topic in ("quote", "trade", "order"):
            path = item[topic]
            if path is None:
                security_result[topic] = {"status": "NOT_PROVIDED"}
                continue
            coverage[market][f"{topic}_input_symbols"] += 1
            active_hours: set[time] = set()
            if topic == "quote":
                digest = _sha256(path)
                checked.append((path, digest))
                parquet = pq.ParquetFile(path)
                _check_metadata(parquet, symbol=symbol, raw_day=raw_day, kind="market_snapshot")
                required = {
                    "symbol",
                    "market",
                    "trade_date_standard",
                    "event_time",
                    "time_parse_status",
                    "identity_status",
                    "source_file_id",
                    "source_record_ordinal",
                }
                quote_names = parquet.schema_arrow.names
                if not required.issubset(quote_names) or len(quote_names) != len(set(quote_names)):
                    raise MarketMetricError("Quote metrics schema is missing lineage")
                source_id = (parquet.schema_arrow.metadata or {}).get(b"dwd.ods.source_file_id")
                if not source_id:
                    raise MarketMetricError("Quote source ID is missing")
                per_minute: Counter[time] = Counter()
                count = unbucketed = 0
                for batch in parquet.iter_batches(columns=sorted(required), batch_size=4096):
                    for row in batch.to_pylist():
                        count += 1
                        if (
                            row["source_file_id"] != source_id.decode()
                            or row["source_record_ordinal"] != count
                        ):
                            raise MarketMetricError("Quote source lineage is inconsistent")
                        if row["identity_status"] == "VALID" and (
                            row["symbol"] != symbol
                            or row["market"] != market
                            or row["trade_date_standard"] != day
                        ):
                            raise MarketMetricError("Quote identity does not match scope")
                        value = row["event_time"]
                        if (
                            row["time_parse_status"] != "VALID"
                            or not isinstance(value, time)
                            or value.tzinfo
                        ):
                            unbucketed += 1
                        else:
                            per_minute[time(value.hour, value.minute)] += 1
                if count != parquet.metadata.num_rows:
                    raise MarketMetricError("Quote record count changed")
                for minute, raw in per_minute.items():
                    hour = time(minute.hour)
                    minutes[(market, minute)].add(topic, raw)
                    minutes[(market, minute)].active_symbols[topic] += 1
                    hours[(market, hour)].add(topic, raw)
                    active_hours.add(hour)
                coverage[market]["quote_unbucketed_records"] += unbucketed
                security_result[topic] = {
                    "status": "PROVIDED",
                    "path": str(path),
                    "sha256": digest,
                    "input_rows": count,
                    "unbucketed_rows": unbucketed,
                }
            else:
                summary_path, data_path = path / "summary.json", path / "minute_metrics.parquet"
                if any(p.is_symlink() or not p.is_file() for p in (summary_path, data_path)):
                    raise MarketMetricError(f"Incomplete or unsafe {topic} output")
                summary_hash, digest = _sha256(summary_path), _sha256(data_path)
                summary = _read_json(summary_path)
                if (
                    summary.get("version") != "1.0.0"
                    or summary.get("symbol") != symbol
                    or summary.get("trade_date") != raw_day
                    or summary.get("minute_metrics_sha256") != digest
                ):
                    raise MarketMetricError(f"{topic} summary does not match input")
                source_hash = summary.get(
                    "source_dwd_sha256" if topic == "trade" else "order_dwd_sha256"
                )
                if not isinstance(source_hash, str) or not re.fullmatch(
                    r"[0-9a-f]{64}", source_hash
                ):
                    raise MarketMetricError(f"Invalid {topic} source hash")
                parquet = pq.ParquetFile(data_path)
                _check_metadata(
                    parquet,
                    symbol=symbol,
                    raw_day=raw_day,
                    kind="tick_trade" if topic == "trade" else "tick_order",
                    source_hash=source_hash,
                )
                required = {
                    "symbol",
                    "trade_date",
                    "minute_start",
                    "raw_record_count",
                    "quarantined_count",
                    "invalid_identity_count",
                    "eligible_count" if topic == "trade" else "eligible_record_count",
                }
                if topic == "trade":
                    required.update(
                        {
                            "classified_execution_count",
                            "classified_non_execution_count",
                            "unknown_event_count",
                            "invalid_quantity_count",
                            "invalid_amount_count",
                            "trade_count",
                            "trade_count_status",
                            "trade_volume",
                            "trade_volume_status",
                            "quantity_unit",
                            "trade_amount",
                            "trade_amount_status",
                            "amount_unit",
                        }
                    )
                names = parquet.schema_arrow.names
                if required - set(names) or len(names) != len(set(names)):
                    raise MarketMetricError(f"Invalid {topic} minute schema")
                checked.extend(((summary_path, summary_hash), (data_path, digest)))
                seen: set[time] = set()
                raw_total = 0
                for batch in parquet.iter_batches(batch_size=4096):
                    for row in batch.to_pylist():
                        minute, raw = _minute_row(row, symbol, day, topic)
                        if minute in seen:
                            raise MarketMetricError(f"Duplicate {topic} minute")
                        seen.add(minute)
                        raw_total += raw
                        hour = time(minute.hour)
                        trade_row = row if topic == "trade" else None
                        minutes[(market, minute)].add(topic, raw, trade_row)
                        minutes[(market, minute)].active_symbols[topic] += 1
                        hours[(market, hour)].add(topic, raw, trade_row)
                        active_hours.add(hour)
                unbucketed = _count(summary.get("unbucketed_rows"), "unbucketed_rows")
                if (
                    _count(summary.get("input_rows"), "input_rows") != raw_total + unbucketed
                    or _count(summary.get("minute_count"), "minute_count") != len(seen)
                    or parquet.metadata.num_rows != len(seen)
                ):
                    raise MarketMetricError(f"{topic} input counts do not reconcile")
                coverage[market][f"{topic}_unbucketed_records"] += unbucketed
                security_result[topic] = {
                    "status": "PROVIDED",
                    "path": str(path),
                    "summary_sha256": summary_hash,
                    "minute_metrics_sha256": digest,
                    "source_dwd_sha256": source_hash,
                    "input_rows": raw_total + unbucketed,
                    "unbucketed_rows": unbucketed,
                }
                if topic == "order":
                    trade_hash = summary.get("trade_dwd_sha256")
                    if not isinstance(trade_hash, str) or not re.fullmatch(
                        r"[0-9a-f]{64}", trade_hash
                    ):
                        raise MarketMetricError("Invalid order-associated trade source hash")
                    metadata = parquet.schema_arrow.metadata or {}
                    if metadata.get(b"dws.trade_dwd_sha256") != trade_hash.encode():
                        raise MarketMetricError("Order association trade source hash mismatch")
                    security_result[topic]["associated_trade_dwd_sha256"] = trade_hash
            for hour in active_hours:
                hours[(market, hour)].active_symbols[topic] += 1
        if (
            security_result["trade"]["status"] == "PROVIDED"
            and security_result["order"]["status"] == "PROVIDED"
            and security_result["trade"]["source_dwd_sha256"]
            != security_result["order"]["associated_trade_dwd_sha256"]
        ):
            raise MarketMetricError("Trade and order association use different trade inputs")
        provenance.append(security_result)
    for path, digest in checked:
        if _sha256(path) != digest:
            raise MarketMetricError(f"Input changed during processing: {path}")

    def make_rows(
        aggregates: dict[tuple[str, time], _Aggregate], is_hour: bool
    ) -> list[dict[str, Any]]:
        return [
            {
                "market": market,
                "trade_date": day,
                "scope_label": label,
                "hour_start" if is_hour else "minute_start": timestamp,
                "expected_symbols": coverage[market]["expected_symbols"],
                **{
                    f"{topic}_input_symbols": coverage[market][f"{topic}_input_symbols"]
                    for topic in ("quote", "trade", "order")
                },
                **aggregate.result(),
            }
            for (market, timestamp), aggregate in sorted(aggregates.items())
        ]

    minute_rows, hour_rows = make_rows(minutes, False), make_rows(hours, True)
    coverage_rows = [
        {
            "market": market,
            "trade_date": day,
            "scope_label": label,
            "expected_symbols": counts["expected_symbols"],
            **{
                f"{topic}_input_symbols": counts[f"{topic}_input_symbols"]
                for topic in ("quote", "trade", "order")
            },
            **{
                f"{topic}_unbucketed_records": counts[f"{topic}_unbucketed_records"]
                for topic in ("quote", "trade", "order")
            },
        }
        for market, counts in sorted(coverage.items())
    ]
    coverage_schema = pa.schema(
        [
            pa.field("market", pa.string()),
            pa.field("trade_date", pa.date32()),
            pa.field("scope_label", pa.string()),
            pa.field("expected_symbols", pa.int64()),
            *(
                pa.field(f"{topic}_input_symbols", pa.int64())
                for topic in ("quote", "trade", "order")
            ),
            *(
                pa.field(f"{topic}_unbucketed_records", pa.int64())
                for topic in ("quote", "trade", "order")
            ),
        ]
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".market-metrics-", dir=output.parent) as stage:
        stage_path = Path(stage)
        for name, rows, schema in (
            ("coverage.parquet", coverage_rows, coverage_schema),
            ("minute_activity.parquet", minute_rows, _activity_schema(False)),
            ("hourly_activity.parquet", hour_rows, _activity_schema(True)),
        ):
            pq.write_table(pa.Table.from_pylist(rows, schema=schema), stage_path / name)
        summary = {
            "version": "1.0.0",
            "scope_label": label,
            "trade_date": raw_day,
            "scope_interpretation": "EXPLICIT_MANIFEST_NOT_FULL_MARKET",
            "manifest_path": str(manifest),
            "manifest_sha256": manifest_hash,
            "expected_securities": len(securities),
            "securities": provenance,
            "minute_rows": len(minute_rows),
            "hour_rows": len(hour_rows),
            "coverage_sha256": _sha256(stage_path / "coverage.parquet"),
            "minute_activity_sha256": _sha256(stage_path / "minute_activity.parquet"),
            "hourly_activity_sha256": _sha256(stage_path / "hourly_activity.parquet"),
        }
        (stage_path / "summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        for path, digest in checked:
            if _sha256(path) != digest:
                raise MarketMetricError(f"Input changed before publication: {path}")
        output.mkdir()
        for name in (
            "coverage.parquet",
            "minute_activity.parquet",
            "hourly_activity.parquet",
            "summary.json",
        ):
            os.link(stage_path / name, output / name)
        return summary
