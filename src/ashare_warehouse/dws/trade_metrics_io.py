"""Publish evidence-gated trade minutes and record decisions from one DWD task."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import tempfile
from collections import Counter
from contextlib import closing
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ashare_warehouse.dwd.quotes import load_price_profiles
from ashare_warehouse.dws.quote_metrics_io import _sha256, _verify
from ashare_warehouse.dws.trade_metric_rules import load_trade_metric_rules
from ashare_warehouse.dws.trade_metrics import (
    _REQUIRED,
    _SOURCE_FIELDS,
    MinuteAccumulator,
    TradeMetricCalculator,
    TradeMetricError,
)


def _decision_schema(source: pa.Schema, metadata: dict[bytes, bytes]) -> pa.Schema:
    fields = [source.field(name) for name in _SOURCE_FIELDS]
    fields.extend(
        [
            pa.field("minute_start", pa.time32("ms")),
            pa.field("eligibility_status", pa.string()),
            pa.field("event_class", pa.string()),
            pa.field("event_status", pa.string()),
            pa.field("quantity", pa.decimal256(76, 18)),
            pa.field("quantity_status", pa.string()),
            pa.field("price", pa.decimal256(76, 18)),
            pa.field("price_status", pa.string()),
            pa.field("amount", pa.decimal256(76, 18)),
            pa.field("amount_status", pa.string()),
        ]
    )
    return pa.schema(fields, metadata=metadata)


def _minute_schema(metadata: dict[bytes, bytes]) -> pa.Schema:
    fields = [
        pa.field("symbol", pa.string()),
        pa.field("trade_date", pa.date32()),
        pa.field("minute_start", pa.time32("ms")),
    ]
    fields.extend(
        pa.field(name, pa.int64())
        for name in (
            "raw_record_count", "quarantined_count", "invalid_identity_count", "eligible_count",
            "classified_execution_count", "classified_non_execution_count", "unknown_event_count",
            "invalid_quantity_count", "invalid_amount_count", "trade_count",
        )
    )
    fields.extend(
        [
            pa.field("trade_volume", pa.decimal256(76, 18)),
            pa.field("trade_amount", pa.decimal256(76, 18)),
            pa.field("quantity_unit", pa.string()),
            pa.field("amount_unit", pa.string()),
            pa.field("trade_count_status", pa.string()),
            pa.field("trade_volume_status", pa.string()),
            pa.field("trade_amount_status", pa.string()),
        ]
    )
    return pa.schema(fields, metadata=metadata)


def write_trade_metrics(
    batch_root: str | Path,
    output_dir: str | Path,
    *,
    symbol: str,
    trade_date: str,
    price_profiles_path: str | Path,
    rules_path: str | Path,
    batch_size: int = 4096,
) -> dict[str, Any]:
    """Write a new directory; summary.json is the completion marker."""
    root = Path(batch_root).resolve()
    output = Path(output_dir).absolute()
    resolved_output = output.resolve()
    price_path, rule_path = Path(price_profiles_path).resolve(), Path(rules_path).resolve()
    if not isinstance(symbol, str) or not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol):
        raise TradeMetricError("Invalid security symbol")
    if not isinstance(trade_date, str) or not re.fullmatch(r"[0-9]{8}", trade_date):
        raise TradeMetricError("trade_date must use YYYYMMDD")
    try:
        day = datetime.strptime(trade_date, "%Y%m%d").date()
    except ValueError as exc:
        raise TradeMetricError("Invalid trade date") from exc
    if type(batch_size) is not int or batch_size <= 0:
        raise TradeMetricError("batch_size must be a positive integer")
    if (
        resolved_output.is_relative_to(root)
        or output.exists()
        or output.is_symlink()
        or price_path.is_relative_to(resolved_output)
        or rule_path.is_relative_to(resolved_output)
    ):
        raise TradeMetricError("Output directory exists or conflicts with batch/configuration")
    lock_path, state_path = root / ".run_lock.sqlite3", root / "state.sqlite3"
    if not lock_path.is_file() or not state_path.is_file():
        raise TradeMetricError("Day 23 state or lock database is missing")
    price_hash, rule_hash = _sha256(price_path), _sha256(rule_path)
    profiles = load_price_profiles(price_path)
    rules = load_trade_metric_rules(rule_path)
    if _sha256(price_path) != price_hash or _sha256(rule_path) != rule_hash:
        raise TradeMetricError("Configuration changed while loading")
    calculator = TradeMetricCalculator(
        symbol=symbol, trade_date=day, price_profiles=profiles, rules=rules
    )
    with closing(sqlite3.connect(lock_path.as_uri() + "?mode=rw", uri=True, timeout=0)) as lock:
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            raise TradeMetricError("Day 23 batch is currently running") from exc
        with closing(sqlite3.connect(state_path.as_uri() + "?mode=ro", uri=True)) as state:
            state.row_factory = sqlite3.Row
            task = state.execute(
                "SELECT status, dwd_sha256, quarantine_sha256 FROM tasks WHERE task_key=?",
                (f"{trade_date}/tick_trade/{symbol}",),
            ).fetchone()
        if task is None or task["status"] != "SUCCESS":
            raise TradeMetricError("Trade task is missing or not committed as SUCCESS")
        relative = Path(f"trade_date={trade_date}") / "tick_trade" / f"{symbol}.parquet"
        source, quarantine = root / "dwd" / relative, root / "quarantine" / relative
        _verify(source, task["dwd_sha256"], root)
        _verify(quarantine, task["quarantine_sha256"], root)
        parquet, rejected = pq.ParquetFile(source), pq.ParquetFile(quarantine)
        names = parquet.schema_arrow.names
        missing = _REQUIRED - set(names)
        if missing or len(names) != len(set(names)):
            raise TradeMetricError(f"Invalid DWD schema; missing fields: {sorted(missing)}")
        if not {"source_file_id", "source_record_ordinal", "rule_id"}.issubset(
            rejected.schema_arrow.names
        ):
            raise TradeMetricError("Quarantine schema is missing lineage or rule_id")
        metadata = parquet.schema_arrow.metadata or {}
        for key, value in (
            ("security_code", symbol), ("trade_date", trade_date), ("data_type", "tick_trade"),
        ):
            if metadata.get(f"dwd.ods.{key}".encode()) != value.encode():
                raise TradeMetricError(f"DWD metadata does not match {key}")
        if metadata.get(b"dwd.price_profile_version") != profiles.profile_version.encode():
            raise TradeMetricError("DWD and supplied price profile versions differ")
        source_id = metadata.get(b"dwd.ods.source_file_id")
        if not source_id:
            raise TradeMetricError("DWD source_file_id metadata is missing")
        source_id_text = source_id.decode("utf-8")
        output_metadata = dict(metadata)
        for name, value in (
            ("dws.metric_version", "1.0.0"),
            ("dws.trade_metric_rules_version", rules.rules_version),
            ("dws.trade_metric_rules_sha256", rule_hash),
            ("dws.price_profiles_sha256", price_hash),
            ("dws.source_dwd_sha256", task["dwd_sha256"]),
            ("dws.source_dwd_path", str(source)),
            ("dws.source_quarantine_sha256", task["quarantine_sha256"]),
            ("dws.source_quarantine_path", str(quarantine)),
            ("dws.price_profiles_path", str(price_path)),
            ("dws.trade_metric_rules_path", str(rule_path)),
        ):
            output_metadata[name.encode()] = value.encode()
        decision_schema = _decision_schema(parquet.schema_arrow, output_metadata)
        minute_schema = _minute_schema(output_metadata)
        output.parent.mkdir(parents=True, exist_ok=True)
        with (
            tempfile.TemporaryDirectory(prefix=".trade-metrics-", dir=output.parent) as stage,
            tempfile.TemporaryDirectory(prefix="trade-quarantine-index-") as temp,
            closing(sqlite3.connect(Path(temp) / "quarantine.sqlite3")) as index,
        ):
            index.execute("CREATE TABLE rejected (ordinal INTEGER PRIMARY KEY)")
            for batch in rejected.iter_batches(
                batch_size=batch_size,
                columns=["source_file_id", "source_record_ordinal", "rule_id"],
            ):
                for row in batch.to_pylist():
                    ordinal = row["source_record_ordinal"]
                    if (
                        row["source_file_id"] != source_id_text
                        or type(ordinal) is not int
                        or not 1 <= ordinal <= parquet.metadata.num_rows
                        or not isinstance(row["rule_id"], str)
                        or not row["rule_id"]
                    ):
                        raise TradeMetricError("Invalid quarantine record or lineage")
                    index.execute("INSERT OR IGNORE INTO rejected VALUES (?)", (ordinal,))
            index.commit()
            stage_path = Path(stage)
            decisions_path = stage_path / "record_decisions.parquet"
            minutes_path = stage_path / "minute_metrics.parquet"
            summary_path = stage_path / "summary.json"
            minutes: dict[Any, MinuteAccumulator] = {}
            eligibility: Counter[str] = Counter()
            events: Counter[str] = Counter()
            total = unbucketed = 0
            with pq.ParquetWriter(decisions_path, decision_schema, compression="zstd") as writer:
                for batch in parquet.iter_batches(batch_size=batch_size, columns=sorted(_REQUIRED)):
                    records = []
                    for row in batch.to_pylist():
                        total += 1
                        if (
                            row["source_file_id"] != source_id_text
                            or row["source_record_ordinal"] != total
                        ):
                            raise TradeMetricError(
                                "DWD source ID or record sequence is inconsistent"
                            )
                        quarantined = index.execute(
                            "SELECT 1 FROM rejected WHERE ordinal=?", (total,)
                        ).fetchone() is not None
                        decision = calculator.decide(row, quarantined=quarantined)
                        eligibility[decision["eligibility_status"]] += 1
                        events[decision["event_class"]] += 1
                        minute = decision["minute_start"]
                        if minute is None:
                            unbucketed += 1
                        else:
                            minutes.setdefault(minute, MinuteAccumulator()).add(decision)
                        records.append(decision)
                    writer.write_table(pa.Table.from_pylist(records, schema=decision_schema))
            if total != parquet.metadata.num_rows:
                raise TradeMetricError("DWD row count changed during processing")
            minute_rows = [
                {
                    "symbol": symbol,
                    "trade_date": day,
                    "minute_start": minute,
                    **value.finish(calculator),
                }
                for minute, value in sorted(minutes.items())
            ]
            pq.write_table(pa.Table.from_pylist(minute_rows, schema=minute_schema), minutes_path)
            for path, digest in (
                (source, task["dwd_sha256"]), (quarantine, task["quarantine_sha256"]),
            ):
                _verify(path, digest, root)
            if _sha256(price_path) != price_hash or _sha256(rule_path) != rule_hash:
                raise TradeMetricError("Configuration changed during processing")
            if (
                pq.ParquetFile(decisions_path).metadata.num_rows != total
                or sum(item["raw_record_count"] for item in minute_rows) + unbucketed != total
            ):
                raise TradeMetricError("Output record counts do not reconcile")
            summary: dict[str, Any] = {
                "version": "1.0.0",
                "symbol": symbol,
                "trade_date": trade_date,
                "source_dwd_path": str(source),
                "source_dwd_sha256": task["dwd_sha256"],
                "source_quarantine_path": str(quarantine),
                "source_quarantine_sha256": task["quarantine_sha256"],
                "price_profiles_path": str(price_path),
                "price_profiles_sha256": price_hash,
                "price_profile_version": profiles.profile_version,
                "trade_metric_rules_path": str(rule_path),
                "trade_metric_rules_sha256": rule_hash,
                "trade_metric_rules_version": rules.rules_version,
                "input_rows": total,
                "minute_count": len(minute_rows),
                "unbucketed_rows": unbucketed,
                "eligibility_counts": dict(eligibility),
                "event_counts": dict(events),
                "record_decisions_sha256": _sha256(decisions_path),
                "minute_metrics_sha256": _sha256(minutes_path),
            }
            summary_path.write_text(
                json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
            )
            output.mkdir()
            for name in ("record_decisions.parquet", "minute_metrics.parquet", "summary.json"):
                os.link(stage_path / name, output / name)
            return summary
