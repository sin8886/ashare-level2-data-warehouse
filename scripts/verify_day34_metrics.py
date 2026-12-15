"""Recompute sampled DWS counts from DWD under the historical empty-rule configuration."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sqlite3
import sys
from collections import Counter
from collections.abc import Iterator
from contextlib import closing
from datetime import datetime, time
from itertools import zip_longest
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import yaml


class VerificationError(ValueError):
    """Historical scope, provenance, or independent metric comparison failed."""


def _hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _rows(path: Path, columns: list[str] | None = None) -> Iterator[dict[str, Any]]:
    for batch in pq.ParquetFile(path).iter_batches(batch_size=8192, columns=columns):
        yield from batch.to_pylist()


def _recompute_minutes(
    rows: Iterator[dict[str, Any]], rejected: set[int], symbol: str, day: str, source_id: str
) -> dict[time, Counter[str]]:
    expected_date = datetime.strptime(day, "%Y%m%d").date()
    result: dict[time, Counter[str]] = {}
    seen = 0
    for ordinal, row in enumerate(rows, 1):
        seen = ordinal
        if row["source_record_ordinal"] != ordinal or row["source_file_id"] != source_id:
            raise VerificationError(f"DWD lineage differs at record {ordinal}")
        event_time = row["event_time"]
        valid_time = (
            row["time_parse_status"] == "VALID"
            and isinstance(event_time, time)
            and event_time.tzinfo is None
        )
        if ordinal in rejected:
            status = "quarantined"
        elif row["identity_status"] != "VALID":
            status = "invalid_identity"
        elif (
            row["symbol"] != symbol
            or row["market"] != symbol.rsplit(".", 1)[1]
            or row["trade_date_standard"] != expected_date
        ):
            raise VerificationError(f"DWD identity differs at record {ordinal}")
        elif not valid_time:
            status = "invalid_time"
        else:
            status = "eligible"
        if valid_time:
            minute = time(event_time.hour, event_time.minute)
            result.setdefault(minute, Counter())[status] += 1
    if any(ordinal < 1 or ordinal > seen for ordinal in rejected):
        raise VerificationError("Quarantine ordinal is outside DWD")
    return result


def _verify_minutes(
    counts: dict[time, Counter[str]],
    metrics: Iterator[dict[str, Any]],
    kind: str,
    symbol: str,
    day: str,
) -> int:
    seen: set[time] = set()
    expected_date = datetime.strptime(day, "%Y%m%d").date()
    for row in metrics:
        minute = row["minute_start"]
        if (
            minute in seen
            or minute not in counts
            or row["symbol"] != symbol
            or row["trade_date"] != expected_date
        ):
            raise VerificationError(f"Unexpected or duplicate {kind} minute: {minute}")
        seen.add(minute)
        value = counts[minute]
        eligible, quarantined, invalid = (
            value["eligible"],
            value["quarantined"],
            value["invalid_identity"],
        )
        expected: dict[str, Any] = {
            "raw_record_count": eligible + quarantined + invalid,
            "quarantined_count": quarantined,
            "invalid_identity_count": invalid,
        }
        if kind == "tick_trade":
            reason = "UNKNOWN_EVENT_SEMANTICS" if eligible else "NO_ELIGIBLE_RECORDS"
            expected.update(
                eligible_count=eligible,
                classified_execution_count=0,
                classified_non_execution_count=0,
                unknown_event_count=eligible,
                invalid_quantity_count=0,
                invalid_amount_count=0,
                trade_count=None,
                trade_volume=None,
                trade_amount=None,
                quantity_unit=None,
                amount_unit=None,
                trade_count_status=reason,
                trade_volume_status=reason,
                trade_amount_status=reason,
            )
        else:
            expected.update(
                eligible_record_count=eligible,
                verified_buy_record_count=0,
                verified_sell_record_count=0,
                unverified_direction_record_count=eligible,
                cancel_count=None,
                cancel_rate=None,
                cancel_status="UNCONFIRMED_MARKET_SEMANTICS",
            )
        for field, value_expected in expected.items():
            if field not in row or row[field] != value_expected:
                raise VerificationError(f"{kind} minute {minute}: {field} differs")
    if seen != set(counts):
        raise VerificationError(f"{kind} minute coverage differs")
    return len(seen)


def _verify_quotes(
    dwd_rows: Iterator[dict[str, Any]],
    metric_rows: Iterator[dict[str, Any]],
    rejected: set[int],
    symbol: str,
    day: str,
    source_id: str,
    profile_version: str,
) -> int:
    expected_date = datetime.strptime(day, "%Y%m%d").date()
    lineage = (
        "symbol",
        "market",
        "trade_date_standard",
        "event_time",
        "time_parse_status",
        "identity_status",
        "source_file_id",
        "source_file_path",
        "source_sha256",
        "source_row_number",
        "source_row_number_status",
        "source_record_ordinal",
        "ingestion_batch_id",
        "price_profile_version",
    )
    metrics = (
        "best_bid",
        "best_ask",
        "spread",
        "mid_price",
        "relative_spread",
        "bid_depth",
        "ask_depth",
        "depth_imbalance",
    )
    required = (
        set(lineage)
        | set(metrics)
        | {f"{name}_status" for name in metrics}
        | {"price_unit", "bid_depth_unit", "ask_depth_unit", "book_observation"}
    )
    count = 0
    for ordinal, (dwd, output) in enumerate(zip_longest(dwd_rows, metric_rows), 1):
        count = ordinal
        if dwd is None or output is None:
            raise VerificationError("Quote DWD and DWS row counts differ")
        if dwd["source_record_ordinal"] != ordinal or dwd["source_file_id"] != source_id:
            raise VerificationError(f"Quote DWD lineage differs at record {ordinal}")
        if not required.issubset(output):
            raise VerificationError("Quote DWS fields are missing")
        if any(output.get(name) != dwd[name] for name in lineage):
            raise VerificationError(f"Quote DWS lineage differs at record {ordinal}")
        if ordinal in rejected:
            blocked = "QUARANTINED"
        elif dwd["identity_status"] != "VALID":
            blocked = "INVALID_IDENTITY"
        elif (
            dwd["symbol"] != symbol
            or dwd["market"] != symbol.rsplit(".", 1)[1]
            or dwd["trade_date_standard"] != expected_date
        ):
            raise VerificationError(f"Quote DWD identity differs at record {ordinal}")
        elif (
            dwd["time_parse_status"] != "VALID"
            or not isinstance(dwd["event_time"], time)
            or dwd["event_time"].tzinfo is not None
        ):
            blocked = "INVALID_TIME"
        elif dwd["price_profile_version"] != profile_version:
            blocked = "PRICE_PROFILE_VERSION_MISMATCH"
        else:
            blocked = ""
        if (
            output.get("price_unit") is not None
            or output.get("bid_depth_unit") is not None
            or output.get("ask_depth_unit") is not None
            or output.get("book_observation") != "NOT_EVALUATED"
        ):
            raise VerificationError(f"Quote units or book status differ at record {ordinal}")
        for name in metrics:
            expected_status = blocked or (
                "BOOK_NO_MATCH"
                if name in {"best_bid", "best_ask", "bid_depth", "ask_depth"}
                else "BID_BOOK_NO_MATCH"
            )
            if output.get(name) is not None or output.get(f"{name}_status") != expected_status:
                raise VerificationError(f"Quote {name} differs at record {ordinal}")
    if any(ordinal < 1 or ordinal > count for ordinal in rejected):
        raise VerificationError("Quote quarantine ordinal is outside DWD")
    return count


def _verify_metrics_locked(
    pipeline_root: Path, config_root: Path, symbol: str, day: str
) -> dict[str, Any]:
    if not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol) or not re.fullmatch(r"[0-9]{8}", day):
        raise VerificationError("Invalid security or date")
    try:
        datetime.strptime(day, "%Y%m%d")
    except ValueError as exc:
        raise VerificationError("Invalid date") from exc
    root = pipeline_root.resolve()
    checkpoint_path = root / "checkpoints" / f"{symbol}.json"
    versions_path = root / "input_versions.json"
    checkpoint_hash, versions_hash = _hash(checkpoint_path), _hash(versions_path)
    checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    versions = json.loads(versions_path.read_text(encoding="utf-8"))
    if not isinstance(checkpoint, dict) or checkpoint.get("symbol") != symbol:
        raise VerificationError("Invalid checkpoint")
    folder_name = checkpoint.get("folder")
    if not isinstance(folder_name, str):
        raise VerificationError("Checkpoint folder is missing")
    folder = Path(folder_name)
    if (
        len(folder.parts) != 3
        or folder.parts[:2] != ("attempts", symbol)
        or not re.fullmatch(r"[a-f0-9]{32}", folder.parts[2])
    ):
        raise VerificationError("Invalid checkpoint folder")
    if not isinstance(versions, dict) or not isinstance(checkpoint.get("artifacts"), dict):
        raise VerificationError("Invalid historical input versions or checkpoint artifacts")
    tracked: dict[Path, str] = {checkpoint_path: checkpoint_hash, versions_path: versions_hash}
    configurations = {}
    for name, empty_keys in (
        ("trade_metric_rules.yaml", ("event_rules", "quantity_rules", "amount_rules")),
        ("order_enum_mappings.yaml", ("rules",)),
        ("quote_metric_rules.yaml", ("book_rules", "volume_rules")),
        ("price_profiles.yaml", ("profiles",)),
    ):
        relative = f"configs/schema/{name}"
        path = config_root / name
        expected = versions.get(relative)
        if not isinstance(expected, str) or not path.is_file() or _hash(path) != expected:
            raise VerificationError(f"Historical configuration differs: {name}")
        config = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(config, dict) or any(config.get(key) != [] for key in empty_keys):
            raise VerificationError(f"Unsupported nonempty or invalid rule configuration: {name}")
        tracked[path] = expected
        configurations[name] = config
    profile_version = configurations["price_profiles.yaml"].get("profile_version")
    if not isinstance(profile_version, str) or not profile_version:
        raise VerificationError("Historical price profile version is missing")

    def artifact(relative: Path) -> Path:
        key = (folder / relative).as_posix()
        path = root / folder / relative
        expected = checkpoint["artifacts"].get(key)
        if (
            not isinstance(expected, str)
            or path.is_symlink()
            or not path.resolve().is_relative_to(root)
            or not path.is_file()
            or _hash(path) != expected
        ):
            raise VerificationError(f"Missing, unsafe or changed artifact: {path}")
        tracked[path] = expected
        return path

    def rejected_rows(path: Path, source_id: bytes, kind: str) -> set[int]:
        rejected = set()
        for row in _rows(path, ["source_file_id", "source_record_ordinal", "rule_id"]):
            if (
                row["source_file_id"] != source_id.decode()
                or type(row["source_record_ordinal"]) is not int
                or not isinstance(row["rule_id"], str)
                or not row["rule_id"]
            ):
                raise VerificationError(f"Invalid {kind} quarantine lineage")
            rejected.add(row["source_record_ordinal"])
        return rejected

    summary = {}
    kind = "market_snapshot"
    relative = Path(f"trade_date={day}") / kind / f"{symbol}.parquet"
    dwd = artifact(Path("dwd") / "dwd" / relative)
    quarantine = artifact(Path("dwd") / "quarantine" / relative)
    metrics = artifact(Path("quote.parquet"))
    dwd_schema = pq.ParquetFile(dwd).schema_arrow
    metadata = dwd_schema.metadata or {}
    source_id = metadata.get(b"dwd.ods.source_file_id")
    if (
        not source_id
        or metadata.get(b"dwd.ods.security_code") != symbol.encode()
        or metadata.get(b"dwd.ods.data_type") != kind.encode()
        or metadata.get(b"dwd.ods.trade_date") != day.encode()
    ):
        raise VerificationError("Quote DWD metadata differs")
    metric_metadata = pq.ParquetFile(metrics).schema_arrow.metadata or {}
    quote_metadata = {
        b"dws.source_dwd_sha256": tracked[dwd].encode(),
        b"dws.source_quarantine_sha256": tracked[quarantine].encode(),
        b"dws.quote_metric_rules_sha256": versions[
            "configs/schema/quote_metric_rules.yaml"
        ].encode(),
        b"dws.price_profiles_sha256": versions["configs/schema/price_profiles.yaml"].encode(),
    }
    if any(metric_metadata.get(key) != value for key, value in quote_metadata.items()):
        raise VerificationError("Quote DWS provenance differs")
    rejected = rejected_rows(quarantine, source_id, kind)
    columns = [
        "symbol",
        "market",
        "trade_date_standard",
        "event_time",
        "time_parse_status",
        "identity_status",
        "source_file_id",
        "source_file_path",
        "source_sha256",
        "source_row_number",
        "source_row_number_status",
        "source_record_ordinal",
        "ingestion_batch_id",
        "price_profile_version",
    ]
    if not set(columns).issubset(dwd_schema.names):
        raise VerificationError("Quote DWD fields are missing")
    count = _verify_quotes(
        _rows(dwd, columns),
        _rows(metrics),
        rejected,
        symbol,
        day,
        source_id.decode(),
        profile_version,
    )
    summary[kind] = {
        "dwd_sha256": tracked[dwd],
        "quarantine_sha256": tracked[quarantine],
        "metrics_sha256": tracked[metrics],
        "checked_snapshots": count,
        "quarantined_records": len(rejected),
    }
    for kind, output_dir in (("tick_trade", "trade"), ("tick_order", "order")):
        relative = Path(f"trade_date={day}") / kind / f"{symbol}.parquet"
        dwd = artifact(Path("dwd") / "dwd" / relative)
        quarantine = artifact(Path("dwd") / "quarantine" / relative)
        metrics = artifact(Path(output_dir) / "minute_metrics.parquet")
        dwd_schema = pq.ParquetFile(dwd).schema_arrow
        metadata = dwd_schema.metadata or {}
        source_id = metadata.get(b"dwd.ods.source_file_id")
        if (
            not source_id
            or metadata.get(b"dwd.ods.security_code") != symbol.encode()
            or metadata.get(b"dwd.ods.data_type") != kind.encode()
            or metadata.get(b"dwd.ods.trade_date") != day.encode()
        ):
            raise VerificationError(f"{kind} DWD metadata differs")
        metrics_metadata = pq.ParquetFile(metrics).schema_arrow.metadata or {}
        if kind == "tick_trade":
            expected_metadata = {
                b"dws.source_dwd_sha256": tracked[dwd].encode(),
                b"dws.source_quarantine_sha256": tracked[quarantine].encode(),
                b"dws.trade_metric_rules_sha256": versions[
                    "configs/schema/trade_metric_rules.yaml"
                ].encode(),
            }
        else:
            expected_metadata = {
                b"dws.order_dwd_sha256": tracked[dwd].encode(),
                b"dws.mapping_sha256": versions["configs/schema/order_enum_mappings.yaml"].encode(),
            }
        if any(metrics_metadata.get(key) != value for key, value in expected_metadata.items()):
            raise VerificationError(f"{kind} metric provenance differs")
        rejected = rejected_rows(quarantine, source_id, kind)
        columns = [
            "source_record_ordinal",
            "source_file_id",
            "symbol",
            "market",
            "trade_date_standard",
            "event_time",
            "time_parse_status",
            "identity_status",
        ]
        if not set(columns).issubset(dwd_schema.names):
            raise VerificationError(f"{kind} DWD fields are missing")
        counts = _recompute_minutes(_rows(dwd, columns), rejected, symbol, day, source_id.decode())
        checked = _verify_minutes(counts, _rows(metrics), kind, symbol, day)
        summary[kind] = {
            "dwd_sha256": tracked[dwd],
            "quarantine_sha256": tracked[quarantine],
            "metrics_sha256": tracked[metrics],
            "dwd_rows": pq.ParquetFile(dwd).metadata.num_rows,
            "quarantined_records": len(rejected),
            "checked_minutes": checked,
        }
    for path, digest in tracked.items():
        if not path.is_file() or _hash(path) != digest:
            raise VerificationError(f"Input changed during verification: {path}")
    return {
        "status": "MATCHED",
        "symbol": symbol,
        "trade_date": day,
        "checkpoint_path": str(checkpoint_path),
        "checkpoint_sha256": checkpoint_hash,
        "input_versions_path": str(versions_path),
        "input_versions_sha256": versions_hash,
        "config_sha256": {
            name: versions[f"configs/schema/{name}"] for name in sorted(configurations)
        },
        "checked": summary,
        "limitations": [
            "Trade count, volume and amount are unavailable under empty event rules.",
            "Order cancellation semantics are unconfirmed.",
            "Quote financial metrics are unavailable under empty book and price rules.",
            "Market aggregates are not checked by this command.",
        ],
    }


def verify_metrics(pipeline_root: Path, config_root: Path, symbol: str, day: str) -> dict[str, Any]:
    if not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol):
        raise VerificationError("Invalid security symbol")
    root = pipeline_root.resolve()
    checkpoint_path = root / "checkpoints" / f"{symbol}.json"
    checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    folder_name = checkpoint.get("folder") if isinstance(checkpoint, dict) else None
    if not isinstance(folder_name, str):
        raise VerificationError("Checkpoint folder is missing")
    folder = Path(folder_name)
    if (
        len(folder.parts) != 3
        or folder.parts[:2] != ("attempts", symbol)
        or not re.fullmatch(r"[a-f0-9]{32}", folder.parts[2])
    ):
        raise VerificationError("Invalid checkpoint folder")
    lock_path = root / folder / "dwd" / ".run_lock.sqlite3"
    if (
        lock_path.is_symlink()
        or not lock_path.is_file()
        or not lock_path.resolve().is_relative_to(root)
    ):
        raise VerificationError("Historical DWD lock is missing or unsafe")
    with closing(
        sqlite3.connect(lock_path.resolve().as_uri() + "?mode=rw", uri=True, timeout=0)
    ) as lock:
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            raise VerificationError("Historical DWD batch is currently locked") from exc
        if json.loads(checkpoint_path.read_text(encoding="utf-8")).get("folder") != folder_name:
            raise VerificationError("Checkpoint changed while acquiring the DWD lock")
        return _verify_metrics_locked(pipeline_root, config_root, symbol, day)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pipeline-root", type=Path, required=True)
    parser.add_argument("--config-root", type=Path, required=True)
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--trade-date", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        output = args.output.resolve()
        if output.is_relative_to(args.pipeline_root.resolve()) or output.is_relative_to(
            args.config_root.resolve()
        ):
            raise VerificationError("Output must be outside historical run and config roots")
        result = verify_metrics(args.pipeline_root, args.config_root, args.symbol, args.trade_date)
        with args.output.open("x", encoding="utf-8", newline="\n") as stream:
            json.dump(result, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        print(f"status=MATCHED symbol={args.symbol} output={args.output}")
        return 0
    except (VerificationError, OSError, sqlite3.Error, json.JSONDecodeError, yaml.YAMLError) as exc:
        print(f"Verification failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
