"""Publish snapshot metrics from one committed Day 23 file."""

from __future__ import annotations

import hashlib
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
from ashare_warehouse.dws.quote_metric_rules import load_quote_metric_rules
from ashare_warehouse.dws.quote_metrics import (
    _METRICS,
    _SOURCE_FIELDS,
    QuoteMetricCalculator,
    QuoteMetricError,
)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _verify(path: Path, expected: str, root: Path) -> None:
    if (
        path.is_symlink()
        or not path.resolve().is_relative_to(root)
        or not path.is_file()
        or not isinstance(expected, str)
        or _sha256(path) != expected
    ):
        raise QuoteMetricError(f"Missing, unsafe or changed committed file: {path}")


def _required_columns(levels: int) -> set[str]:
    result = set(_SOURCE_FIELDS)
    for side in ("bid", "ask"):
        for level in range(1, levels + 1):
            price, volume = f"{side}_price_{level}", f"{side}_volume_{level}"
            result.update(
                {
                    f"{price}_raw",
                    price,
                    f"{price}_unit_status",
                    f"{price}_parse_status",
                    f"{volume}_raw",
                    f"{volume}_numeric_unscaled",
                    f"{volume}_numeric_parse_status",
                }
            )
    return result


def write_quote_metrics(
    batch_root: str | Path,
    output_path: str | Path,
    *,
    symbol: str,
    trade_date: str,
    price_profiles_path: str | Path,
    rules_path: str | Path,
    levels: int = 1,
    batch_size: int = 4096,
) -> dict[str, Any]:
    """Write one new Parquet file; preserve quarantined rows as ineligible records."""
    root = Path(batch_root).resolve()
    output = Path(output_path).absolute()
    resolved_output = output.resolve()
    price_path, rule_path = Path(price_profiles_path).resolve(), Path(rules_path).resolve()
    if not isinstance(symbol, str) or not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol):
        raise QuoteMetricError("Invalid security symbol")
    if not isinstance(trade_date, str) or not re.fullmatch(r"[0-9]{8}", trade_date):
        raise QuoteMetricError("trade_date must use YYYYMMDD")
    try:
        day = datetime.strptime(trade_date, "%Y%m%d").date()
    except ValueError as exc:
        raise QuoteMetricError("Invalid trade date") from exc
    if type(levels) is not int or not 1 <= levels <= 10:
        raise QuoteMetricError("levels must be an integer from 1 to 10")
    if type(batch_size) is not int or batch_size <= 0:
        raise QuoteMetricError("batch_size must be a positive integer")
    if output.suffix != ".parquet" or resolved_output.is_relative_to(root):
        raise QuoteMetricError("Output must be a Parquet file outside the batch root")
    if output.exists() or output.is_symlink() or resolved_output in (price_path, rule_path):
        raise QuoteMetricError(f"Output already exists or conflicts with configuration: {output}")
    lock_path, state_path = root / ".run_lock.sqlite3", root / "state.sqlite3"
    if not lock_path.is_file() or not state_path.is_file():
        raise QuoteMetricError("Day 23 state or lock database is missing")
    price_hash, rule_hash = _sha256(price_path), _sha256(rule_path)
    profiles = load_price_profiles(price_path)
    rules = load_quote_metric_rules(rule_path)
    if _sha256(price_path) != price_hash or _sha256(rule_path) != rule_hash:
        raise QuoteMetricError("Configuration changed while loading")
    calculator = QuoteMetricCalculator(
        symbol=symbol, trade_date=day, levels=levels, price_profiles=profiles, rules=rules
    )
    with closing(sqlite3.connect(lock_path.as_uri() + "?mode=rw", uri=True, timeout=0)) as lock:
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            raise QuoteMetricError("Day 23 batch is currently running") from exc
        with closing(sqlite3.connect(state_path.as_uri() + "?mode=ro", uri=True)) as state:
            state.row_factory = sqlite3.Row
            task = state.execute(
                "SELECT status, dwd_sha256, quarantine_sha256 FROM tasks WHERE task_key=?",
                (f"{trade_date}/market_snapshot/{symbol}",),
            ).fetchone()
        if task is None or task["status"] != "SUCCESS":
            raise QuoteMetricError("Quote task is missing or not committed as SUCCESS")
        relative = Path(f"trade_date={trade_date}") / "market_snapshot" / f"{symbol}.parquet"
        source, quarantine = root / "dwd" / relative, root / "quarantine" / relative
        _verify(source, task["dwd_sha256"], root)
        _verify(quarantine, task["quarantine_sha256"], root)
        parquet, rejected = pq.ParquetFile(source), pq.ParquetFile(quarantine)
        names = parquet.schema_arrow.names
        missing = _required_columns(levels) - set(names)
        if missing or len(names) != len(set(names)):
            raise QuoteMetricError(f"Invalid DWD schema; missing fields: {sorted(missing)}")
        if not {"source_file_id", "source_record_ordinal", "rule_id"}.issubset(
            rejected.schema_arrow.names
        ):
            raise QuoteMetricError("Quarantine schema is missing lineage or rule_id")
        metadata = parquet.schema_arrow.metadata or {}
        for key, value in (
            ("security_code", symbol),
            ("trade_date", trade_date),
            ("data_type", "market_snapshot"),
        ):
            if metadata.get(f"dwd.ods.{key}".encode()) != value.encode():
                raise QuoteMetricError(f"DWD metadata does not match {key}")
        if metadata.get(b"dwd.price_profile_version") != profiles.profile_version.encode():
            raise QuoteMetricError("DWD and supplied price profile versions differ")
        source_id = metadata.get(b"dwd.ods.source_file_id")
        if source_id is None:
            raise QuoteMetricError("DWD source_file_id metadata is missing")
        source_id_text = source_id.decode("utf-8")
        fields = [parquet.schema_arrow.field(name) for name in _SOURCE_FIELDS]
        fields.extend(
            [
                pa.field("levels", pa.int8()),
                pa.field("quote_metric_rules_version", pa.string()),
                pa.field("price_unit", pa.string()),
                pa.field("bid_depth_unit", pa.string()),
                pa.field("ask_depth_unit", pa.string()),
                pa.field("book_observation", pa.string()),
            ]
        )
        for name in _METRICS:
            fields.extend(
                [pa.field(name, pa.decimal256(76, 18)), pa.field(f"{name}_status", pa.string())]
            )
        output_metadata = dict(metadata)
        for name, value in (
            ("dws.metric_version", "1.0.0"),
            ("dws.quote_metric_rules_version", rules.rules_version),
            ("dws.quote_metric_rules_sha256", rule_hash),
            ("dws.price_profiles_sha256", price_hash),
            ("dws.source_dwd_sha256", task["dwd_sha256"]),
            ("dws.source_dwd_path", str(source)),
            ("dws.source_quarantine_sha256", task["quarantine_sha256"]),
            ("dws.source_quarantine_path", str(quarantine)),
            ("dws.price_profiles_path", str(price_path)),
            ("dws.quote_metric_rules_path", str(rule_path)),
            ("dws.levels", str(levels)),
        ):
            output_metadata[name.encode()] = value.encode()
        schema = pa.schema(fields, metadata=output_metadata)
        output.parent.mkdir(parents=True, exist_ok=True)
        with (
            tempfile.TemporaryDirectory(prefix=".quote-metrics-", dir=output.parent) as stage,
            tempfile.TemporaryDirectory(prefix="quote-quarantine-index-") as temp,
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
                        raise QuoteMetricError("Invalid quarantine record or lineage")
                    index.execute("INSERT OR IGNORE INTO rejected VALUES (?)", (ordinal,))
            index.commit()
            staged = Path(stage) / "data.parquet"
            statuses = {name: Counter() for name in _METRICS}
            total = quarantined = 0
            with pq.ParquetWriter(staged, schema, compression="zstd") as writer:
                for batch in parquet.iter_batches(
                    batch_size=batch_size, columns=sorted(_required_columns(levels))
                ):
                    output_rows = []
                    for row in batch.to_pylist():
                        total += 1
                        if (
                            row["source_file_id"] != source_id_text
                            or row["source_record_ordinal"] != total
                        ):
                            raise QuoteMetricError(
                                "DWD source ID or record sequence is inconsistent"
                            )
                        is_rejected = (
                            index.execute(
                                "SELECT 1 FROM rejected WHERE ordinal=?", (total,)
                            ).fetchone()
                            is not None
                        )
                        quarantined += int(is_rejected)
                        result = calculator.calculate(row, quarantined=is_rejected)
                        for name in _METRICS:
                            statuses[name][result[f"{name}_status"]] += 1
                        output_rows.append(result)
                    writer.write_table(pa.Table.from_pylist(output_rows, schema=schema))
            if total != parquet.metadata.num_rows:
                raise QuoteMetricError("DWD row count changed during processing")
            for path, digest in (
                (source, task["dwd_sha256"]),
                (quarantine, task["quarantine_sha256"]),
            ):
                _verify(path, digest, root)
            if _sha256(price_path) != price_hash or _sha256(rule_path) != rule_hash:
                raise QuoteMetricError("Configuration changed during processing")
            if pq.ParquetFile(staged).metadata.num_rows != total:
                raise QuoteMetricError("Output row count does not match DWD")
            os.link(staged, output)
            return {
                "input_rows": total,
                "output_rows": total,
                "quarantined_rows": quarantined,
                "metric_status_counts": {name: dict(counts) for name, counts in statuses.items()},
            }
