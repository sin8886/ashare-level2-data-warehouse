"""Order-record distributions and previously audited association quality."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import tempfile
from collections import Counter
from contextlib import closing
from datetime import datetime, time
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ashare_warehouse.dwd.orders import OrderEnumMappings, load_order_enum_mappings
from ashare_warehouse.dws.quote_metrics_io import _sha256, _verify


class OrderMetricError(ValueError):
    """Order metric input, provenance, or output is inconsistent."""


_RAW_FIELDS = ("order_type", "order_code", "order_price_raw", "order_quantity_raw")
_REQUIRED = {
    *_RAW_FIELDS,
    "symbol",
    "market",
    "trade_date_standard",
    "event_time",
    "time_parse_status",
    "identity_status",
    "source_file_id",
    "source_record_ordinal",
    "order_type_standard",
    "order_type_status",
    "order_direction",
    "order_direction_status",
    "order_enum_mapping_version",
}
_DERIVED = (
    "minute_start",
    "eligibility_status",
    "verified_order_type",
    "verified_order_type_status",
    "verified_order_direction",
    "verified_order_direction_status",
)


def _association(
    report: Any,
    *,
    symbol: str,
    day: str,
    market: str,
    hashes: dict[str, str],
    counts: dict[str, int],
) -> dict[str, Any]:
    if not isinstance(report, dict) or not isinstance(report.get("files"), list):
        raise OrderMetricError("Invalid Day 24 audit report")
    for kind in ("tick_order", "tick_trade"):
        entries = [
            item
            for item in report["files"]
            if isinstance(item, dict)
            and item.get("symbol") == symbol
            and item.get("trade_date") == day
            and item.get("data_type") == kind
        ]
        if (
            len(entries) != 1
            or entries[0].get("status") != "AUDITED"
            or entries[0].get("market") != market
            or entries[0].get("dwd_sha256") != hashes[kind]
            or entries[0].get("dwd_rows") != counts[kind]
        ):
            raise OrderMetricError(f"Audit report does not match committed {kind} input")
    associations = report.get("associations")
    if not isinstance(associations, list):
        raise OrderMetricError("Audit association summary is missing")
    selected = [
        item
        for item in associations
        if isinstance(item, dict)
        and item.get("symbol") == symbol
        and item.get("trade_date") == day
        and item.get("market") == market
    ]
    if len(selected) != 1 or selected[0].get("order_data_available") is not True:
        raise OrderMetricError("Audit association scope is missing or ambiguous")
    result = selected[0]
    invalid = result.get("invalid_order_identity_rows")
    if type(invalid) is not int or not 0 <= invalid <= counts["tick_order"]:
        raise OrderMetricError("Invalid audit order identity count")
    directions = result.get("directions")
    if not isinstance(directions, dict) or set(directions) != {"ASK", "BID"}:
        raise OrderMetricError("Invalid audit reference directions")
    allowed = {
        "match_status": {
            "EMPTY_REFERENCE",
            "ZERO_REFERENCE",
            "INVALID_IDENTITY",
            "TRADE_AUDIT_DIFFERENCES",
            "ORDER_DATA_UNAVAILABLE",
            "UNKNOWN_ID_NAMESPACE",
        },
        "order_id": {
            "NOT_EVALUATED",
            "NO_CANDIDATE",
            "SINGLE_CANDIDATE",
            "AMBIGUOUS_CANDIDATE",
        },
        "exchange_order_id": {
            "NOT_EVALUATED",
            "NO_CANDIDATE",
            "SINGLE_CANDIDATE",
            "AMBIGUOUS_CANDIDATE",
        },
    }
    for direction in directions.values():
        if not isinstance(direction, dict) or set(direction) != set(allowed):
            raise OrderMetricError("Invalid audit association categories")
        for name, valid in allowed.items():
            values = direction[name]
            if (
                not isinstance(values, dict)
                or not set(values).issubset(valid)
                or any(type(value) is not int or value < 0 for value in values.values())
                or sum(values.values()) != counts["tick_trade"]
            ):
                raise OrderMetricError("Audit association counts do not reconcile")
        unknown = direction["match_status"].get("UNKNOWN_ID_NAMESPACE", 0)
        for name in ("order_id", "exchange_order_id"):
            if direction[name].get("NOT_EVALUATED", 0) != counts["tick_trade"] - unknown:
                raise OrderMetricError("Audit candidate and reference counts disagree")
    return {
        **result,
        "interpretation": "CANDIDATE_OBSERVATION_ONLY",
        "verified_match_rate": None,
        "verified_direction_consistency": None,
    }


def _mapped(
    mappings: OrderEnumMappings,
    row: dict[str, Any],
    *,
    symbol: str,
    day: str,
    field: str,
) -> tuple[str | None, str]:
    value, status = mappings.match(
        market=symbol.rsplit(".", 1)[1],
        symbol=symbol,
        field_name=field,
        raw_value=row[field],
        trade_date=day,
    )
    dwd_value = row["order_type_standard" if field == "order_type" else "order_direction"]
    dwd_status = row["order_type_status" if field == "order_type" else "order_direction_status"]
    if row["order_enum_mapping_version"] != mappings.mapping_version:
        return None, "MAPPING_VERSION_MISMATCH"
    if dwd_status != status or dwd_value != value:
        return None, "DWD_MAPPING_MISMATCH"
    return (value if status == "VERIFIED" else None), status


def write_order_metrics(
    batch_root: str | Path,
    output_dir: str | Path,
    *,
    symbol: str,
    trade_date: str,
    audit_report_path: str | Path,
    mappings_path: str | Path,
    batch_size: int = 4096,
) -> dict[str, Any]:
    """Produce one security/day of raw distributions and audited candidate observations."""
    root = Path(batch_root).resolve()
    output = Path(output_dir).absolute()
    resolved_output = output.resolve()
    audit_path, mapping_path = Path(audit_report_path).resolve(), Path(mappings_path).resolve()
    if not isinstance(symbol, str) or not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol):
        raise OrderMetricError("Invalid symbol")
    if not isinstance(trade_date, str) or not re.fullmatch(r"[0-9]{8}", trade_date):
        raise OrderMetricError("trade_date must use YYYYMMDD")
    try:
        day = datetime.strptime(trade_date, "%Y%m%d").date()
    except ValueError as exc:
        raise OrderMetricError("Invalid trade date") from exc
    if type(batch_size) is not int or batch_size <= 0:
        raise OrderMetricError("batch_size must be positive")
    if (
        output.exists()
        or output.is_symlink()
        or resolved_output.is_relative_to(root)
        or audit_path.is_relative_to(resolved_output)
        or mapping_path.is_relative_to(resolved_output)
    ):
        raise OrderMetricError("Output exists or conflicts with batch or inputs")
    lock_path, state_path = root / ".run_lock.sqlite3", root / "state.sqlite3"
    if not lock_path.is_file() or not state_path.is_file():
        raise OrderMetricError("Day 23 state or lock database is missing")
    audit_hash, mapping_hash = _sha256(audit_path), _sha256(mapping_path)
    with audit_path.open(encoding="utf-8") as file:
        report = json.load(file)
    mappings = load_order_enum_mappings(mapping_path)
    if _sha256(audit_path) != audit_hash or _sha256(mapping_path) != mapping_hash:
        raise OrderMetricError("Audit or mapping changed while loading")
    market = symbol.rsplit(".", 1)[1]
    with closing(sqlite3.connect(lock_path.as_uri() + "?mode=rw", uri=True, timeout=0)) as lock:
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            raise OrderMetricError("Day 23 batch is currently running") from exc
        tasks = {}
        with closing(sqlite3.connect(state_path.as_uri() + "?mode=ro", uri=True)) as state:
            state.row_factory = sqlite3.Row
            for kind in ("tick_order", "tick_trade"):
                task = state.execute(
                    "SELECT status, dwd_sha256, quarantine_sha256 FROM tasks WHERE task_key=?",
                    (f"{trade_date}/{kind}/{symbol}",),
                ).fetchone()
                if task is None or task["status"] != "SUCCESS":
                    raise OrderMetricError(f"{kind} task is missing or not committed")
                tasks[kind] = dict(task)
        sources = {}
        quarantines = {}
        for kind in tasks:
            relative = Path(f"trade_date={trade_date}") / kind / f"{symbol}.parquet"
            sources[kind], quarantines[kind] = (
                root / "dwd" / relative,
                root / "quarantine" / relative,
            )
            _verify(sources[kind], tasks[kind]["dwd_sha256"], root)
            _verify(quarantines[kind], tasks[kind]["quarantine_sha256"], root)
        order = pq.ParquetFile(sources["tick_order"])
        rejected = pq.ParquetFile(quarantines["tick_order"])
        trade = pq.ParquetFile(sources["tick_trade"])
        names = order.schema_arrow.names
        if _REQUIRED - set(names) or len(names) != len(set(names)) or set(names) & set(_DERIVED):
            raise OrderMetricError("Invalid order DWD schema")
        if not {"source_file_id", "source_record_ordinal", "rule_id"}.issubset(
            rejected.schema_arrow.names
        ):
            raise OrderMetricError("Invalid order quarantine schema")
        for kind, file in (("tick_order", order), ("tick_trade", trade)):
            metadata = file.schema_arrow.metadata or {}
            for key, value in (
                ("security_code", symbol),
                ("trade_date", trade_date),
                ("data_type", kind),
            ):
                if metadata.get(f"dwd.ods.{key}".encode()) != value.encode():
                    raise OrderMetricError(f"{kind} metadata mismatch: {key}")
        metadata = order.schema_arrow.metadata or {}
        if metadata.get(b"dwd.order_enum_mapping_version") != mappings.mapping_version.encode():
            raise OrderMetricError("DWD and supplied order mapping versions differ")
        source_id = metadata.get(b"dwd.ods.source_file_id")
        if not source_id:
            raise OrderMetricError("Missing order source ID")
        source_id_text = source_id.decode("utf-8")
        association = _association(
            report,
            symbol=symbol,
            day=trade_date,
            market=market,
            hashes={kind: tasks[kind]["dwd_sha256"] for kind in tasks},
            counts={"tick_order": order.metadata.num_rows, "tick_trade": trade.metadata.num_rows},
        )
        output_metadata = dict(metadata)
        output_metadata.update(
            {
                b"dws.metric_version": b"1.0.0",
                b"dws.audit_report_sha256": audit_hash.encode(),
                b"dws.mapping_sha256": mapping_hash.encode(),
                b"dws.order_dwd_sha256": tasks["tick_order"]["dwd_sha256"].encode(),
                b"dws.trade_dwd_sha256": tasks["tick_trade"]["dwd_sha256"].encode(),
            }
        )
        decision_schema = pa.schema(
            list(order.schema_arrow)
            + [
                pa.field("minute_start", pa.time32("ms")),
                *(pa.field(name, pa.string()) for name in _DERIVED[1:]),
            ],
            metadata=output_metadata,
        )
        minute_schema = pa.schema(
            [
                pa.field("symbol", pa.string()),
                pa.field("trade_date", pa.date32()),
                pa.field("minute_start", pa.time32("ms")),
                *(
                    pa.field(name, pa.int64())
                    for name in (
                        "raw_record_count",
                        "eligible_record_count",
                        "quarantined_count",
                        "invalid_identity_count",
                        "verified_buy_record_count",
                        "verified_sell_record_count",
                        "unverified_direction_record_count",
                        "cancel_count",
                    )
                ),
                pa.field("cancel_rate", pa.float64()),
                pa.field("cancel_status", pa.string()),
            ],
            metadata=output_metadata,
        )
        distribution_schema = pa.schema(
            [
                pa.field("minute_start", pa.time32("ms")),
                pa.field("eligibility_status", pa.string()),
                pa.field("field_name", pa.string()),
                pa.field("raw_value", pa.string()),
                pa.field("record_count", pa.int64()),
            ],
            metadata=output_metadata,
        )
        output.parent.mkdir(parents=True, exist_ok=True)
        with (
            tempfile.TemporaryDirectory(prefix=".order-metrics-", dir=output.parent) as stage,
            tempfile.TemporaryDirectory(prefix="order-metrics-index-") as temp,
            closing(sqlite3.connect(Path(temp) / "index.sqlite3")) as index,
        ):
            index.execute("CREATE TABLE rejected (ordinal INTEGER PRIMARY KEY)")
            index.execute(
                "CREATE TABLE distributions (minute INTEGER, eligibility TEXT, field TEXT, "
                "is_null INTEGER, value TEXT, n INTEGER, "
                "PRIMARY KEY (minute, eligibility, field, is_null, value)) WITHOUT ROWID"
            )
            for batch in rejected.iter_batches(
                batch_size=batch_size,
                columns=["source_file_id", "source_record_ordinal", "rule_id"],
            ):
                for item in batch.to_pylist():
                    ordinal = item["source_record_ordinal"]
                    if (
                        item["source_file_id"] != source_id_text
                        or type(ordinal) is not int
                        or not 1 <= ordinal <= order.metadata.num_rows
                        or not isinstance(item["rule_id"], str)
                        or not item["rule_id"]
                    ):
                        raise OrderMetricError("Invalid quarantine record")
                    index.execute("INSERT OR IGNORE INTO rejected VALUES (?)", (ordinal,))
            index.commit()
            stage_path = Path(stage)
            decision_path = stage_path / "record_decisions.parquet"
            minute_path = stage_path / "minute_metrics.parquet"
            distribution_path = stage_path / "raw_distributions.parquet"
            summary_path = stage_path / "summary.json"
            minutes: dict[time, Counter[str]] = {}
            eligibility: Counter[str] = Counter()
            mapping_statuses: dict[str, Counter[str]] = {
                "order_type": Counter(),
                "order_code": Counter(),
            }
            cache: dict[tuple[str, str | None, str, str | None, str], tuple[str | None, str]] = {}
            total = unbucketed = 0
            with pq.ParquetWriter(decision_path, decision_schema, compression="zstd") as writer:
                for batch in order.iter_batches(batch_size=batch_size):
                    decisions = []
                    for row in batch.to_pylist():
                        total += 1
                        if (
                            row["source_file_id"] != source_id_text
                            or row["source_record_ordinal"] != total
                        ):
                            raise OrderMetricError(
                                "Order source ID or record sequence is inconsistent"
                            )
                        event_time = row["event_time"]
                        valid_time = (
                            row["time_parse_status"] == "VALID"
                            and isinstance(event_time, time)
                            and event_time.tzinfo is None
                        )
                        minute = time(event_time.hour, event_time.minute) if valid_time else None
                        quarantined = (
                            index.execute(
                                "SELECT 1 FROM rejected WHERE ordinal=?", (total,)
                            ).fetchone()
                            is not None
                        )
                        if quarantined:
                            status = "QUARANTINED"
                        elif row["identity_status"] != "VALID":
                            status = "INVALID_IDENTITY"
                        elif (
                            row["symbol"] != symbol
                            or row["market"] != market
                            or row["trade_date_standard"] != day
                        ):
                            raise OrderMetricError("Valid order identity does not match scope")
                        elif not valid_time:
                            status = "INVALID_TIME"
                        else:
                            status = "ELIGIBLE"
                        eligibility[status] += 1
                        if minute is None:
                            unbucketed += 1
                        else:
                            minutes.setdefault(minute, Counter())[status] += 1
                        result: dict[str, Any] = {
                            "minute_start": minute,
                            "eligibility_status": status,
                        }
                        for field, target in (
                            ("order_type", "verified_order_type"),
                            ("order_code", "verified_order_direction"),
                        ):
                            if status != "ELIGIBLE":
                                value, mapped_status = None, "NOT_EVALUATED"
                            else:
                                dwd_field = (
                                    "order_type" if field == "order_type" else "order_direction"
                                )
                                original = row[field]
                                if original is not None and not isinstance(original, str):
                                    raise OrderMetricError("Invalid raw order enum")
                                key = (
                                    field,
                                    original,
                                    row[f"{dwd_field}_status"],
                                    row[
                                        "order_type_standard"
                                        if field == "order_type"
                                        else dwd_field
                                    ],
                                    row["order_enum_mapping_version"],
                                )
                                if key not in cache:
                                    if len(cache) >= 4096:
                                        cache.clear()
                                    cache[key] = _mapped(
                                        mappings, row, symbol=symbol, day=trade_date, field=field
                                    )
                                value, mapped_status = cache[key]
                            result[target], result[f"{target}_status"] = value, mapped_status
                            mapping_statuses[field][mapped_status] += 1
                        if minute is not None and status == "ELIGIBLE":
                            direction = result["verified_order_direction"]
                            direction_status = result["verified_order_direction_status"]
                            key = (
                                f"VERIFIED_{direction}"
                                if direction_status == "VERIFIED"
                                else "DIRECTION_UNVERIFIED"
                            )
                            minutes[minute][key] += 1
                        minute_number = (
                            minute.hour * 60 + minute.minute if minute is not None else -1
                        )
                        for field in _RAW_FIELDS:
                            value = row[field]
                            if value is not None and not isinstance(value, str):
                                raise OrderMetricError("Invalid raw distribution value")
                            index.execute(
                                "INSERT INTO distributions VALUES (?, ?, ?, ?, ?, 1) "
                                "ON CONFLICT DO UPDATE SET n=n+1",
                                (minute_number, status, field, int(value is None), value or ""),
                            )
                        decisions.append({**row, **result})
                    writer.write_table(pa.Table.from_pylist(decisions, schema=decision_schema))
                    index.commit()
            minute_rows = [
                {
                    "symbol": symbol,
                    "trade_date": day,
                    "minute_start": minute,
                    "raw_record_count": (
                        counts["ELIGIBLE"] + counts["QUARANTINED"] + counts["INVALID_IDENTITY"]
                    ),
                    "eligible_record_count": counts["ELIGIBLE"],
                    "quarantined_count": counts["QUARANTINED"],
                    "invalid_identity_count": counts["INVALID_IDENTITY"],
                    "verified_buy_record_count": counts["VERIFIED_BUY"],
                    "verified_sell_record_count": counts["VERIFIED_SELL"],
                    "unverified_direction_record_count": counts["DIRECTION_UNVERIFIED"],
                    "cancel_count": None,
                    "cancel_rate": None,
                    "cancel_status": "UNCONFIRMED_MARKET_SEMANTICS",
                }
                for minute, counts in sorted(minutes.items())
            ]
            pq.write_table(pa.Table.from_pylist(minute_rows, schema=minute_schema), minute_path)
            with pq.ParquetWriter(
                distribution_path, distribution_schema, compression="zstd"
            ) as writer:
                cursor = index.execute(
                    "SELECT minute, eligibility, field, is_null, value, n FROM distributions "
                    "ORDER BY minute, eligibility, field, is_null, value"
                )
                while values := cursor.fetchmany(batch_size):
                    rows = [
                        {
                            "minute_start": time(minute // 60, minute % 60)
                            if minute >= 0
                            else None,
                            "eligibility_status": status,
                            "field_name": field,
                            "raw_value": None if is_null else value,
                            "record_count": count,
                        }
                        for minute, status, field, is_null, value, count in values
                    ]
                    writer.write_table(pa.Table.from_pylist(rows, schema=distribution_schema))
            if (
                total != order.metadata.num_rows
                or pq.ParquetFile(decision_path).metadata.num_rows != total
                or sum(row["raw_record_count"] for row in minute_rows) + unbucketed != total
            ):
                raise OrderMetricError("Order record counts do not reconcile")
            for kind in tasks:
                _verify(sources[kind], tasks[kind]["dwd_sha256"], root)
                _verify(quarantines[kind], tasks[kind]["quarantine_sha256"], root)
            if _sha256(audit_path) != audit_hash or _sha256(mapping_path) != mapping_hash:
                raise OrderMetricError("Audit or mapping changed during processing")
            summary = {
                "version": "1.0.0",
                "symbol": symbol,
                "trade_date": trade_date,
                "order_dwd_path": str(sources["tick_order"]),
                "order_dwd_sha256": tasks["tick_order"]["dwd_sha256"],
                "order_quarantine_sha256": tasks["tick_order"]["quarantine_sha256"],
                "trade_dwd_path": str(sources["tick_trade"]),
                "trade_dwd_sha256": tasks["tick_trade"]["dwd_sha256"],
                "audit_report_path": str(audit_path),
                "audit_report_sha256": audit_hash,
                "mapping_path": str(mapping_path),
                "mapping_sha256": mapping_hash,
                "mapping_version": mappings.mapping_version,
                "input_rows": total,
                "minute_count": len(minute_rows),
                "unbucketed_rows": unbucketed,
                "eligibility_counts": dict(eligibility),
                "mapping_status_counts": {
                    key: dict(value) for key, value in mapping_statuses.items()
                },
                "association_quality": association,
                "record_decisions_sha256": _sha256(decision_path),
                "minute_metrics_sha256": _sha256(minute_path),
                "raw_distributions_sha256": _sha256(distribution_path),
            }
            summary_path.write_text(
                json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
            )
            output.mkdir()
            for name in (
                "record_decisions.parquet",
                "minute_metrics.parquet",
                "raw_distributions.parquet",
                "summary.json",
            ):
                os.link(stage_path / name, output / name)
            return summary
