"""Reconcile committed DWD files and report unverified cross-table candidates."""

from __future__ import annotations

import hashlib
import json
import os
import pickle
import sqlite3
import tempfile
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, datetime, time
from decimal import Decimal, InvalidOperation
from itertools import zip_longest
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ashare_warehouse.dwd.quotes import _PRICE_FIELDS
from ashare_warehouse.quality.ods_reconciliation import SourceBaseline, load_source_baseline


class AuditError(ValueError):
    """Audit inputs or published artifacts are inconsistent or inaccessible."""


_PRICE_BY_TYPE = {
    "market_snapshot": _PRICE_FIELDS,
    "tick_trade": frozenset({"trade_price_raw"}),
    "tick_order": frozenset({"order_price_raw"}),
}
_ASSOCIATION_SCHEMA = pa.schema(
    [
        pa.field("trade_date", pa.string()),
        pa.field("symbol", pa.string()),
        pa.field("market", pa.string()),
        pa.field("trade_source_file_id", pa.string()),
        pa.field("trade_source_record_ordinal", pa.int64()),
        pa.field("trade_source_row_number", pa.int64()),
        pa.field("trade_id", pa.string()),
        pa.field("direction", pa.string()),
        pa.field("reference_raw", pa.string()),
        pa.field("match_status", pa.string()),
        pa.field("order_id_candidate_status", pa.string()),
        pa.field("order_id_candidate_count", pa.int64()),
        pa.field("exchange_order_id_candidate_status", pa.string()),
        pa.field("exchange_order_id_candidate_count", pa.int64()),
    ]
)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _rows(
    parquet: pq.ParquetFile, batch_size: int, columns: list[str] | None = None
) -> Iterator[dict[str, Any]]:
    for batch in parquet.iter_batches(batch_size=batch_size, columns=columns):
        yield from batch.to_pylist()


def _require_columns(parquet: pq.ParquetFile, names: set[str], context: str) -> None:
    missing = names - set(parquet.schema_arrow.names)
    if missing:
        raise AuditError(f"{context} missing columns: {sorted(missing)}")
    if len(parquet.schema_arrow.names) != len(set(parquet.schema_arrow.names)):
        raise AuditError(f"{context} has duplicate columns")


def _price_stats(field: str) -> dict[str, Any]:
    return {
        "raw_field": field,
        "raw_numeric_count": 0,
        "raw_empty_count": 0,
        "raw_invalid_count": 0,
        "raw_zero_count": 0,
        "raw_negative_count": 0,
        "raw_min": None,
        "raw_max": None,
        "raw_special_10000_count": 0,
        "raw_special_2748800_count": 0,
        "unit_status_counts": Counter(),
        "parse_status_counts": Counter(),
        "normalized_min": None,
        "normalized_max": None,
        "normalized_nonverified_count": 0,
    }


def _observe_price(stats: dict[str, Any], row: dict[str, Any]) -> None:
    raw_name = stats["raw_field"]
    value = row[raw_name]
    normalized_name = raw_name.removesuffix("_raw")
    status = row[f"{normalized_name}_unit_status"]
    stats["unit_status_counts"][status if status is not None else "<NULL>"] += 1
    parse_status = row[f"{normalized_name}_parse_status"]
    stats["parse_status_counts"][parse_status if parse_status is not None else "<NULL>"] += 1
    normalized = row[normalized_name]
    if normalized is not None:
        if status != "VERIFIED":
            stats["normalized_nonverified_count"] += 1
        else:
            if stats["normalized_min"] is None or normalized < stats["normalized_min"]:
                stats["normalized_min"] = normalized
            if stats["normalized_max"] is None or normalized > stats["normalized_max"]:
                stats["normalized_max"] = normalized
    if value is None or value == "":
        stats["raw_empty_count"] += 1
        return
    if value == "10000":
        stats["raw_special_10000_count"] += 1
    if value == "2748800":
        stats["raw_special_2748800_count"] += 1
    try:
        if not isinstance(value, str) or value != value.strip():
            raise InvalidOperation
        number = Decimal(value)
        if not number.is_finite():
            raise InvalidOperation
    except InvalidOperation:
        stats["raw_invalid_count"] += 1
        return
    stats["raw_numeric_count"] += 1
    stats["raw_zero_count"] += int(number == 0)
    stats["raw_negative_count"] += int(number < 0)
    if stats["raw_min"] is None or number < stats["raw_min"]:
        stats["raw_min"] = number
    if stats["raw_max"] is None or number > stats["raw_max"]:
        stats["raw_max"] = number


def _json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, time):
        return value.isoformat()
    raise TypeError(f"Unsupported JSON value: {type(value).__name__}")


def _load_quarantine(
    db: sqlite3.Connection, quarantine: pq.ParquetFile, dwd_names: list[str], batch_size: int
) -> tuple[int, Counter[str]]:
    _require_columns(
        quarantine,
        set(dwd_names) | {"rule_id", "error_code", "error_message", "batch_id", "detected_at"},
        "quarantine",
    )
    db.execute("DELETE FROM quarantine")
    errors: Counter[str] = Counter()
    violations = 0
    for row in _rows(quarantine, batch_size):
        violations += 1
        ordinal = row["source_record_ordinal"]
        rule_id = row["rule_id"]
        if (
            not isinstance(ordinal, int)
            or ordinal <= 0
            or not isinstance(rule_id, str)
            or not rule_id
        ):
            errors["invalid_locator_or_rule"] += 1
            continue
        if not row["error_code"] or not row["error_message"] or row["detected_at"] is None:
            errors["missing_reason_or_timestamp"] += 1
        if row["batch_id"] != row["ingestion_batch_id"]:
            errors["batch_mismatch"] += 1
        payload = pickle.dumps(tuple(row[name] for name in dwd_names), protocol=4)
        inserted = db.execute(
            "INSERT OR IGNORE INTO quarantine VALUES (?, ?, ?)", (ordinal, rule_id, payload)
        ).rowcount
        if not inserted:
            errors["duplicate_rule_per_row"] += 1
    db.commit()
    return violations, errors


def _audit_file(
    baseline: SourceBaseline,
    task: sqlite3.Row,
    batch_root: Path,
    db: sqlite3.Connection,
    batch_size: int,
) -> dict[str, Any]:
    relative = (
        Path(f"trade_date={baseline.trade_date}")
        / baseline.data_type
        / (f"{baseline.security_code}.parquet")
    )
    source = Path(task["source_path"])
    dwd = batch_root / "dwd" / relative
    quarantine_path = batch_root / "quarantine" / relative
    for path in (dwd, quarantine_path):
        if path.is_symlink() or not path.resolve().is_relative_to(batch_root):
            raise AuditError(f"Unsafe published path: {path}")
    expected_hashes = (task["input_sha256"], task["dwd_sha256"], task["quarantine_sha256"])
    paths = (source, dwd, quarantine_path)
    for path, digest in zip(paths, expected_hashes, strict=True):
        if not path.is_file() or _sha256(path) != digest:
            raise AuditError(f"Missing or changed input: {path}")
    ods, normalized, quarantine = (pq.ParquetFile(path) for path in paths)
    raw_names = ods.schema_arrow.names
    dwd_names = normalized.schema_arrow.names
    required = {
        "source_file_id",
        "source_file_path",
        "source_sha256",
        "source_record_ordinal",
        "source_row_number",
        "ingestion_batch_id",
        "data_type",
        "identity_status",
        "time_parse_status",
        "event_time",
    }
    _require_columns(normalized, set(raw_names) | required, "DWD")
    footer = ods.metadata.metadata or {}
    metadata = normalized.schema_arrow.metadata or {}
    for key, value in (
        ("trade_date", baseline.trade_date),
        ("security_code", baseline.security_code),
        ("data_type", baseline.data_type),
    ):
        if footer.get(f"ods.{key}".encode()) != value.encode():
            raise AuditError(f"ODS {key} does not match baseline")
        if metadata.get(f"dwd.ods.{key}".encode()) != value.encode():
            raise AuditError(f"DWD {key} does not match baseline")
    for key in ("source_file_id", "source_file_path", "source_sha256", "batch_id"):
        if footer.get(f"ods.{key}".encode()) != metadata.get(f"dwd.ods.{key}".encode()):
            raise AuditError(f"DWD lineage differs from ODS: {key}")
        if footer.get(f"ods.{key}".encode()) is None:
            raise AuditError(f"Missing ODS lineage: {key}")
    expected_suffix = baseline.relative_path.replace("\\", "/").lstrip("./")
    original_path = footer[b"ods.source_file_path"].decode("utf-8").replace("\\", "/")
    if original_path != expected_suffix and not original_path.endswith("/" + expected_suffix):
        raise AuditError("ODS source path does not match baseline")
    dwd_file_id = footer[b"ods.source_file_id"].decode("utf-8")
    dwd_source_sha = footer[b"ods.source_sha256"].decode("utf-8")
    dwd_batch = footer[b"ods.batch_id"].decode("utf-8")
    violations, q_errors = _load_quarantine(db, quarantine, dwd_names, batch_size)
    db.execute("DELETE FROM seen")
    empty = {name: {"null": 0, "empty": 0} for name in dwd_names}
    prices = {}
    for field in sorted(_PRICE_BY_TYPE[baseline.data_type]):
        base = field.removesuffix("_raw")
        if (
            field not in dwd_names
            or base not in dwd_names
            or f"{base}_unit_status" not in dwd_names
            or f"{base}_parse_status" not in dwd_names
        ):
            raise AuditError(f"Missing price field or unit state: {field}")
        prices[field] = _price_stats(field)
    status_counts: Counter[str] = Counter()
    identity_counts: Counter[str] = Counter()
    time_min = time_max = None
    rows = raw_mismatch = lineage_mismatch = duplicates = quarantined = q_mismatch = 0
    missing_ods = missing_dwd = 0
    quarantine_cursor = db.execute("SELECT ordinal, payload FROM quarantine ORDER BY ordinal")
    quarantine_entry = quarantine_cursor.fetchone()
    for ods_row, row in zip_longest(_rows(ods, batch_size), _rows(normalized, batch_size)):
        if row is None:
            missing_dwd += 1
            continue
        rows += 1
        raw_values = tuple(row[name] for name in raw_names)
        if ods_row is None:
            missing_ods += 1
        elif raw_values != tuple(ods_row[name] for name in raw_names):
            raw_mismatch += 1
        if (
            row["source_file_id"] != dwd_file_id
            or str(row["source_file_path"]).replace("\\", "/") != original_path
            or row["source_sha256"] != dwd_source_sha
            or row["ingestion_batch_id"] != dwd_batch
            or row["source_record_ordinal"] != rows
            or row["data_type"] != baseline.data_type
        ):
            lineage_mismatch += 1
        for name in dwd_names:
            value = row[name]
            empty[name]["null"] += int(value is None)
            empty[name]["empty"] += int(value == "")
        encoded = pickle.dumps(raw_values, protocol=4)
        if not db.execute("INSERT OR IGNORE INTO seen VALUES (?)", (encoded,)).rowcount:
            duplicates += 1
        if quarantine_entry is not None and quarantine_entry[0] == rows:
            quarantined += 1
            expected = pickle.dumps(tuple(row[name] for name in dwd_names), protocol=4)
            while quarantine_entry is not None and quarantine_entry[0] == rows:
                q_mismatch += int(quarantine_entry[1] != expected)
                quarantine_entry = quarantine_cursor.fetchone()
        status_counts[row["time_parse_status"] or "<NULL>"] += 1
        identity_counts[row["identity_status"] or "<NULL>"] += 1
        event = row["event_time"]
        if event is not None:
            if time_min is None or event < time_min:
                time_min = event
            if time_max is None or event > time_max:
                time_max = event
        for stats in prices.values():
            _observe_price(stats, row)
    quarantine_cursor.close()
    db.commit()
    q_out_of_range = db.execute(
        "SELECT COUNT(*) FROM quarantine WHERE ordinal > ?", (rows,)
    ).fetchone()[0]
    metrics = json.loads(task["metrics_json"])
    expected_metrics = {
        "input_rows": rows,
        "quarantined_rows": quarantined,
        "valid_rows": rows - quarantined,
        "violations": violations,
    }
    metric_differences = {
        name: {"stored": metrics.get(name), "observed": value}
        for name, value in expected_metrics.items()
        if metrics.get(name) != value
    }
    for path, digest in zip(paths, expected_hashes, strict=True):
        if _sha256(path) != digest:
            raise AuditError(f"Input changed during audit: {path}")
    differences = {
        "baseline_vs_ods_rows": ods.metadata.num_rows - baseline.expected_rows,
        "ods_vs_dwd_rows": normalized.metadata.num_rows - ods.metadata.num_rows,
        "rows_missing_from_ods": missing_ods,
        "rows_missing_from_dwd": missing_dwd,
        "raw_field_mismatch_rows": raw_mismatch,
        "lineage_mismatch_rows": lineage_mismatch,
        "quarantine_payload_mismatches": q_mismatch,
        "quarantine_out_of_range_violations": q_out_of_range,
        "quarantine_metadata_errors": dict(q_errors),
        "stored_metrics_mismatches": metric_differences,
        "nonverified_normalized_price_values": sum(
            value["normalized_nonverified_count"] for value in prices.values()
        ),
    }
    has_differences = any(bool(value) for value in differences.values())
    return {
        "trade_date": baseline.trade_date,
        "symbol": baseline.security_code,
        "market": baseline.security_code.rsplit(".", 1)[1],
        "data_type": baseline.data_type,
        "status": "DIFFERENCES" if has_differences else "AUDITED",
        "source_file_id": dwd_file_id,
        "source_path": original_path,
        "ods_path": str(source),
        "dwd_path": str(dwd),
        "quarantine_path": str(quarantine_path),
        "dwd_sha256": task["dwd_sha256"],
        "baseline_rows": baseline.expected_rows,
        "ods_rows": ods.metadata.num_rows,
        "dwd_rows": rows,
        "valid_rows": rows - quarantined,
        "quarantined_rows": quarantined,
        "quarantine_violations": violations,
        "raw_exact_repeat_candidates": duplicates,
        "null_and_empty_by_raw_field": {name: empty[name] for name in raw_names},
        "null_and_empty_by_dwd_field": empty,
        "time": {"parse_status_counts": dict(status_counts), "min": time_min, "max": time_max},
        "identity_status_counts": dict(identity_counts),
        "prices": prices,
        "differences": differences,
    }


def _association_candidates(
    trade: dict[str, Any],
    order: dict[str, Any] | None,
    writer: pq.ParquetWriter,
    db: sqlite3.Connection,
    batch_size: int,
) -> dict[str, Any]:
    db.execute("DELETE FROM order_ids")
    invalid_orders = 0
    if _sha256(Path(trade["dwd_path"])) != trade["dwd_sha256"]:
        raise AuditError("Trade DWD changed before association")
    if order is not None:
        if _sha256(Path(order["dwd_path"])) != order["dwd_sha256"]:
            raise AuditError("Order DWD changed before association")
        order_file = pq.ParquetFile(order["dwd_path"])
        order_columns = ["order_id", "exchange_order_id", "identity_status"]
        _require_columns(order_file, set(order_columns), "orders")
        for row in _rows(order_file, batch_size, columns=order_columns):
            if row["identity_status"] != "VALID":
                invalid_orders += 1
                continue
            for namespace in ("order_id", "exchange_order_id"):
                value = row[namespace]
                if value is not None and value != "" and value != "0":
                    db.execute(
                        """INSERT INTO order_ids VALUES (?, ?, 1)
                           ON CONFLICT(namespace, value) DO UPDATE SET n=n+1""",
                        (namespace, value),
                    )
        db.commit()
    trade_file = pq.ParquetFile(trade["dwd_path"])
    trade_columns = [
        "ask_order_ref",
        "bid_order_ref",
        "trade_id",
        "identity_status",
        "source_file_id",
        "source_record_ordinal",
        "source_row_number",
    ]
    _require_columns(trade_file, set(trade_columns), "trades")
    counts = {
        side: {"match_status": Counter(), "order_id": Counter(), "exchange_order_id": Counter()}
        for side in ("ASK", "BID")
    }
    output = []
    for row in _rows(trade_file, batch_size, columns=trade_columns):
        for side, field in (("ASK", "ask_order_ref"), ("BID", "bid_order_ref")):
            ref = row[field]
            candidate_counts: list[int | None] = [None, None]
            candidate_status = ["NOT_EVALUATED", "NOT_EVALUATED"]
            if ref is None or ref == "":
                status = "EMPTY_REFERENCE"
            elif ref == "0":
                status = "ZERO_REFERENCE"
            elif row["identity_status"] != "VALID":
                status = "INVALID_IDENTITY"
            elif trade["status"] != "AUDITED":
                status = "TRADE_AUDIT_DIFFERENCES"
            elif order is None:
                status = "ORDER_DATA_UNAVAILABLE"
            else:
                status = "UNKNOWN_ID_NAMESPACE"
                for index, namespace in enumerate(("order_id", "exchange_order_id")):
                    found = db.execute(
                        "SELECT n FROM order_ids WHERE namespace=? AND value=?", (namespace, ref)
                    ).fetchone()
                    amount = found[0] if found else 0
                    candidate_counts[index] = amount
                    candidate_status[index] = (
                        "NO_CANDIDATE"
                        if amount == 0
                        else "SINGLE_CANDIDATE"
                        if amount == 1
                        else "AMBIGUOUS_CANDIDATE"
                    )
            counts[side]["match_status"][status] += 1
            for namespace, candidate in zip(
                ("order_id", "exchange_order_id"), candidate_status, strict=True
            ):
                counts[side][namespace][candidate] += 1
            output.append(
                {
                    "trade_date": trade["trade_date"],
                    "symbol": trade["symbol"],
                    "market": trade["market"],
                    "trade_source_file_id": row["source_file_id"],
                    "trade_source_record_ordinal": row["source_record_ordinal"],
                    "trade_source_row_number": row["source_row_number"],
                    "trade_id": row["trade_id"],
                    "direction": side,
                    "reference_raw": ref,
                    "match_status": status,
                    "order_id_candidate_status": candidate_status[0],
                    "order_id_candidate_count": candidate_counts[0],
                    "exchange_order_id_candidate_status": candidate_status[1],
                    "exchange_order_id_candidate_count": candidate_counts[1],
                }
            )
            if len(output) >= batch_size:
                writer.write_table(pa.Table.from_pylist(output, schema=_ASSOCIATION_SCHEMA))
                output.clear()
    if output:
        writer.write_table(pa.Table.from_pylist(output, schema=_ASSOCIATION_SCHEMA))
    for item in (trade, order):
        if item is not None and _sha256(Path(item["dwd_path"])) != item["dwd_sha256"]:
            raise AuditError("DWD changed during association")
    return {
        "trade_date": trade["trade_date"],
        "symbol": trade["symbol"],
        "market": trade["market"],
        "order_data_available": order is not None,
        "invalid_order_identity_rows": invalid_orders,
        "directions": counts,
    }


def run_dwd_audit(
    batch_root: str | Path,
    baseline_path: str | Path,
    output_dir: str | Path,
    *,
    limit_securities: int | None = None,
    batch_size: int = 4096,
) -> dict[str, Any]:
    """Audit completed tasks; association results never assert an unverified namespace."""
    root = Path(batch_root).resolve()
    baseline_path = Path(baseline_path).resolve()
    output_dir = Path(output_dir).resolve()
    if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
        raise AuditError("batch_size must be positive")
    if limit_securities is not None and (
        not isinstance(limit_securities, int)
        or isinstance(limit_securities, bool)
        or limit_securities <= 0
    ):
        raise AuditError("limit_securities must be positive")
    if output_dir == root or output_dir.is_relative_to(root) or root.is_relative_to(output_dir):
        raise AuditError("Report directory must be separate from the DWD batch root")
    if baseline_path.is_relative_to(output_dir):
        raise AuditError("Report directory must not contain the source baseline")
    if output_dir.exists() or output_dir.is_symlink():
        raise AuditError(f"Report directory already exists: {output_dir}")
    state_path = root / "state.sqlite3"
    lock_path = root / ".run_lock.sqlite3"
    if not state_path.is_file() or not lock_path.is_file():
        raise AuditError("Day 23 state or lock database is missing")
    baseline_hash = _sha256(baseline_path)
    baselines = load_source_baseline(baseline_path)
    if _sha256(baseline_path) != baseline_hash:
        raise AuditError("Source baseline changed during loading")
    selected: set[str] = set()
    filtered = []
    for baseline in baselines:
        if baseline.security_code not in selected:
            if limit_securities is not None and len(selected) >= limit_securities:
                continue
            selected.add(baseline.security_code)
        filtered.append(baseline)
    if not filtered or (limit_securities is not None and len(selected) < limit_securities):
        raise AuditError("Source baseline does not contain requested securities")
    lock = sqlite3.connect(lock_path.resolve().as_uri() + "?mode=rw", uri=True, timeout=0)
    state = None
    try:
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            raise AuditError("Day 23 batch is currently running") from exc
        state = sqlite3.connect(state_path.resolve().as_uri() + "?mode=ro", uri=True)
        state.row_factory = sqlite3.Row
        tasks = {row["task_key"]: row for row in state.execute("SELECT * FROM tasks")}
        output_dir.parent.mkdir(parents=True, exist_ok=True)
        with (
            tempfile.TemporaryDirectory(prefix=".dwd-audit-", dir=output_dir.parent) as temp,
            tempfile.TemporaryDirectory(prefix="dwd-audit-index-") as index_temp,
        ):
            temp_root = Path(temp)
            db = sqlite3.connect(Path(index_temp) / "audit.sqlite3")
            try:
                db.executescript(
                    """CREATE TABLE seen (value BLOB PRIMARY KEY) WITHOUT ROWID;
                       CREATE TABLE quarantine (ordinal INTEGER, rule_id TEXT, payload BLOB,
                           PRIMARY KEY(ordinal, rule_id)) WITHOUT ROWID;
                       CREATE TABLE order_ids (namespace TEXT, value TEXT, n INTEGER,
                           PRIMARY KEY(namespace, value)) WITHOUT ROWID;"""
                )
                files = []
                audited = {}
                expected_keys = set()
                for baseline in filtered:
                    key = f"{baseline.trade_date}/{baseline.data_type}/{baseline.security_code}"
                    expected_keys.add(key)
                    task = tasks.get(key)
                    item = {
                        "trade_date": baseline.trade_date,
                        "symbol": baseline.security_code,
                        "market": baseline.security_code.rsplit(".", 1)[-1],
                        "data_type": baseline.data_type,
                        "baseline_rows": baseline.expected_rows,
                    }
                    if baseline.source_status != "SUCCESS":
                        item.update(status="SOURCE_BASELINE_FAILED", error=baseline.source_status)
                    elif task is None:
                        item.update(status="NOT_PROCESSED", error="No Day 23 task state")
                    elif task["status"] != "SUCCESS":
                        item.update(status="TASK_NOT_SUCCESS", error=task["status"])
                    else:
                        try:
                            item = _audit_file(baseline, task, root, db, batch_size)
                            audited[
                                (baseline.trade_date, baseline.security_code, baseline.data_type)
                            ] = item
                        except (
                            AuditError,
                            OSError,
                            ValueError,
                            TypeError,
                            KeyError,
                            sqlite3.Error,
                            pa.ArrowException,
                        ) as exc:
                            item.update(status="AUDIT_FAILED", error=f"{type(exc).__name__}: {exc}")
                    files.append(item)
                days_and_symbols = {(entry.trade_date, entry.security_code) for entry in filtered}
                for day, symbol in sorted(days_and_symbols):
                    for kind in sorted(_PRICE_BY_TYPE):
                        if f"{day}/{kind}/{symbol}" not in expected_keys:
                            files.append(
                                {
                                    "trade_date": day,
                                    "symbol": symbol,
                                    "market": symbol.rsplit(".", 1)[-1],
                                    "data_type": kind,
                                    "status": "BASELINE_MISSING_DATASET",
                                    "error": "Source row-count baseline has no entry",
                                }
                            )
                unexpected_tasks = []
                for key, task in tasks.items():
                    parts = key.split("/")
                    if (
                        len(parts) == 3
                        and (parts[0], parts[2]) in days_and_symbols
                        and key not in expected_keys
                    ):
                        unexpected_tasks.append({"task_key": key, "status": task["status"]})
                associations = []
                association_path = temp_root / "association_candidates.parquet"
                with pq.ParquetWriter(
                    association_path, _ASSOCIATION_SCHEMA, compression="zstd"
                ) as writer:
                    for (day, symbol, kind), trade in sorted(audited.items()):
                        if kind != "tick_trade":
                            continue
                        order = audited.get((day, symbol, "tick_order"))
                        if order is not None and order["status"] != "AUDITED":
                            order = None
                        associations.append(
                            _association_candidates(trade, order, writer, db, batch_size)
                        )
                status_counts = Counter(item["status"] for item in files)
                if _sha256(baseline_path) != baseline_hash:
                    raise AuditError("Source baseline changed during audit")
                report = {
                    "report_version": "1.0.0",
                    "created_at": datetime.now(UTC).isoformat(),
                    "scope": "sample" if limit_securities is not None else "baseline",
                    "batch_root": str(root),
                    "baseline_path": str(baseline_path),
                    "baseline_sha256": baseline_hash,
                    "security_count": len(selected),
                    "expected_files": len(files),
                    "file_status_counts": dict(status_counts),
                    "status": "SUCCESS"
                    if set(status_counts) == {"AUDITED"} and not unexpected_tasks
                    else "INCOMPLETE_OR_DIFFERENCES",
                    "files": files,
                    "unexpected_tasks": unexpected_tasks,
                    "associations": associations,
                    "association_rows": pq.ParquetFile(association_path).metadata.num_rows,
                    "audited_totals": {
                        name: sum(item.get(name, 0) for item in files)
                        for name in (
                            "ods_rows",
                            "dwd_rows",
                            "valid_rows",
                            "quarantined_rows",
                            "quarantine_violations",
                            "raw_exact_repeat_candidates",
                        )
                    },
                }
                report_path = temp_root / "dwd_quality_report.json"
                with report_path.open("w", encoding="utf-8", newline="\n") as stream:
                    json.dump(report, stream, ensure_ascii=False, indent=2, default=_json_value)
                    stream.write("\n")
                output_dir.mkdir()
                published = []
                try:
                    for path in (association_path, report_path):
                        target = output_dir / path.name
                        os.link(path, target)
                        published.append(target)
                except OSError:
                    for target in published:
                        target.unlink()
                    output_dir.rmdir()
                    raise
                return report
            finally:
                db.close()
    finally:
        if state is not None:
            state.close()
        lock.close()
