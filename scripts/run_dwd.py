"""Sequential, manifest-driven DWD conversion with durable file-level recovery."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import shutil
import sqlite3
import sys
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow
import pyarrow.parquet as pq
import yaml

import ashare_warehouse.dwd.orders as order_module
import ashare_warehouse.dwd.quotes as quote_module
import ashare_warehouse.dwd.trades as trade_module
import ashare_warehouse.ods.reader as reader_module
import ashare_warehouse.ods.schema as schema_module
import ashare_warehouse.quality.rules as quality_module
from ashare_warehouse.dwd.orders import (
    OrderEnumMappings,
    load_order_enum_mappings,
    write_standardized_orders,
)
from ashare_warehouse.dwd.quotes import (
    PriceProfiles,
    load_price_profiles,
    write_standardized_quotes,
)
from ashare_warehouse.dwd.trades import write_standardized_trades
from ashare_warehouse.ods.schema import OdsSchema, load_ods_schema
from ashare_warehouse.quality.rules import QualityRules, load_quality_rules, write_quarantine

ROOT = Path(__file__).resolve().parents[1]
DATASETS = {"行情": "market_snapshot", "逐笔成交": "tick_trade", "逐笔委托": "tick_order"}

try:
    import resource
except ImportError:
    resource = None


class BatchError(ValueError):
    """Unsafe batch configuration, conflict, or invalid manifest."""


@dataclass(frozen=True, slots=True)
class Task:
    symbol: str
    data_type: str
    source_available: bool


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _now() -> str:
    return datetime.now(UTC).isoformat()


def _manifest(path: Path, trade_date: str, limit: int | None) -> list[Task]:
    if limit is not None and limit <= 0:
        raise BatchError("limit-securities must be positive")
    tasks: list[Task] = []
    selected: set[str] = set()
    seen: set[tuple[str, str]] = set()
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        required = {"trade_date", "security_code", "file_type", "file_exists"}
        if not required.issubset(reader.fieldnames or ()):
            raise BatchError("Manifest is missing required columns")
        for row in reader:
            if row["trade_date"] != trade_date:
                raise BatchError(f"Manifest trade date mismatch: {row['trade_date']!r}")
            symbol = row["security_code"]
            if not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol):
                raise BatchError(f"Invalid security code: {symbol!r}")
            file_type = row["file_type"]
            if file_type not in DATASETS:
                raise BatchError(f"Unknown manifest file type: {file_type!r}")
            exists = row["file_exists"].lower()
            if exists not in ("true", "false"):
                raise BatchError(f"Invalid file_exists for {symbol}/{file_type}")
            if symbol not in selected:
                if limit is not None and len(selected) >= limit:
                    continue
                selected.add(symbol)
            data_type = DATASETS[file_type]
            key = (symbol, data_type)
            if key in seen:
                raise BatchError(f"Duplicate manifest entry: {symbol}/{data_type}")
            seen.add(key)
            tasks.append(Task(symbol, data_type, exists == "true"))
    if not tasks:
        raise BatchError("Manifest selected no tasks")
    if limit is not None and len(selected) < limit:
        raise BatchError(f"Manifest contains only {len(selected)} securities")
    missing = [
        (symbol, kind)
        for symbol in selected
        for kind in DATASETS.values()
        if (symbol, kind) not in seen
    ]
    if missing:
        raise BatchError(f"Manifest missing entries: {missing[:5]}")
    return tasks


def _snapshot(paths: tuple[Path, ...], schema_version: str) -> str:
    digest = hashlib.sha256()
    for path in paths:
        digest.update(str(path.resolve()).encode("utf-8"))
        digest.update(bytes.fromhex(_sha256(path)))
    digest.update(
        f"{sys.version_info[:3]}|{pyarrow.__version__}|{yaml.__version__}|{schema_version}".encode()
    )
    return digest.hexdigest()


def _initialize(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS tasks (
            task_key TEXT PRIMARY KEY, source_path TEXT NOT NULL, fingerprint TEXT NOT NULL,
            input_sha256 TEXT NOT NULL, stage_dir TEXT NOT NULL, status TEXT NOT NULL,
            dwd_sha256 TEXT, quarantine_sha256 TEXT, metrics_json TEXT, error TEXT,
            started_at TEXT NOT NULL, ended_at TEXT, elapsed_seconds REAL,
            CHECK(status IN ('RUNNING','PREPARED','SUCCESS','FAILED'))
        );
        CREATE TABLE IF NOT EXISTS runs (
            run_id TEXT PRIMARY KEY, started_at TEXT NOT NULL, ended_at TEXT,
            snapshot TEXT NOT NULL, summary_json TEXT
        );
        CREATE TABLE IF NOT EXISTS attempts (
            stage_dir TEXT PRIMARY KEY, task_key TEXT NOT NULL, run_id TEXT NOT NULL,
            fingerprint TEXT NOT NULL, status TEXT NOT NULL, started_at TEXT NOT NULL,
            ended_at TEXT, metrics_json TEXT, error TEXT,
            CHECK(status IN ('RUNNING','PREPARED','SUCCESS','FAILED','INTERRUPTED'))
        );
        """
    )
    conn.commit()


def _paths(output_root: Path, trade_date: str, task: Task) -> tuple[Path, Path]:
    relative = Path(f"trade_date={trade_date}") / task.data_type / f"{task.symbol}.parquet"
    dwd = output_root / "dwd" / relative
    quarantine = output_root / "quarantine" / relative
    for target in (dwd, quarantine):
        if not target.resolve().is_relative_to(output_root):
            raise BatchError(f"Output path escapes output root: {target}")
    return dwd, quarantine


def _publish(source: Path, target: Path, expected_hash: str) -> None:
    if not source.is_file() or _sha256(source) != expected_hash:
        raise BatchError(f"Missing or changed prepared artifact: {source}")
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.link(source, target)
    except FileExistsError as exc:
        if target.is_symlink() or not target.is_file() or _sha256(target) != expected_hash:
            raise BatchError(f"Existing output conflicts with prepared artifact: {target}") from exc


def _remove_stage(stage: Path) -> None:
    for folder, name in (("dwd", "data.parquet"), ("quarantine", "data.parquet")):
        (stage / folder / name).unlink(missing_ok=True)
        directory = stage / folder
        if directory.exists():
            directory.rmdir()
    stage.rmdir()


def _writer(
    task: Task,
    source: Path,
    target: Path,
    *,
    ods_schema: OdsSchema,
    profiles: PriceProfiles,
    enums: OrderEnumMappings,
    batch_size: int,
) -> int:
    if task.data_type == "market_snapshot":
        return write_standardized_quotes(
            source, target, ods_schema=ods_schema, price_profiles=profiles, batch_size=batch_size
        )
    if task.data_type == "tick_trade":
        return write_standardized_trades(
            source, target, ods_schema=ods_schema, price_profiles=profiles, batch_size=batch_size
        )
    return write_standardized_orders(
        source,
        target,
        ods_schema=ods_schema,
        price_profiles=profiles,
        enum_mappings=enums,
        batch_size=batch_size,
    )


def _run_task(
    conn: sqlite3.Connection,
    task: Task,
    source: Path,
    output_root: Path,
    trade_date: str,
    snapshot: str,
    snapshot_paths: tuple[Path, ...],
    *,
    run_id: str,
    ods_schema: OdsSchema,
    profiles: PriceProfiles,
    enums: OrderEnumMappings,
    rules: QualityRules,
    batch_size: int,
) -> tuple[str, dict[str, Any]]:
    started = time.monotonic()
    key = f"{trade_date}/{task.data_type}/{task.symbol}"
    if not source.is_file():
        raise BatchError(f"Missing ODS file: {source}")
    if not source.resolve().is_relative_to(source.parent.parent.parent.resolve()):
        raise BatchError(f"ODS file escapes its root: {source}")
    input_hash = _sha256(source)
    fingerprint = hashlib.sha256(f"{snapshot}\\0{input_hash}".encode()).hexdigest()
    dwd, quarantine = _paths(output_root, trade_date, task)
    row = conn.execute("SELECT * FROM tasks WHERE task_key=?", (key,)).fetchone()
    if row and row["status"] in ("SUCCESS", "PREPARED"):
        if row["fingerprint"] != fingerprint or row["source_path"] != str(source.resolve()):
            raise BatchError(f"Input or configuration changed for {key}; use a new output root")
    footer = pq.ParquetFile(source).metadata.metadata or {}
    for name, value in (
        ("security_code", task.symbol),
        ("data_type", task.data_type),
        ("trade_date", trade_date),
    ):
        if footer.get(f"ods.{name}".encode()) != value.encode():
            raise BatchError(f"ODS {name} does not match manifest task: {source}")
    if row and row["status"] in ("SUCCESS", "PREPARED"):
        metrics = json.loads(row["metrics_json"])
        if row["status"] == "SUCCESS":
            for path, digest in ((dwd, row["dwd_sha256"]), (quarantine, row["quarantine_sha256"])):
                if path.is_symlink() or not path.is_file() or _sha256(path) != digest:
                    raise BatchError(f"Published output is missing or changed: {path}")
            if (
                _sha256(source) != input_hash
                or _snapshot(snapshot_paths, ods_schema.schema_version) != snapshot
            ):
                raise BatchError(f"Input or configuration changed while verifying {key}")
            return "SKIPPED", metrics
        stage = Path(row["stage_dir"])
        if not stage.resolve().is_relative_to(output_root / ".staging"):
            raise BatchError("Unsafe prepared stage path")
        if (
            _sha256(source) != input_hash
            or _snapshot(snapshot_paths, ods_schema.schema_version) != snapshot
        ):
            raise BatchError(f"Input or configuration changed while recovering {key}")
        _publish(stage / "dwd" / "data.parquet", dwd, row["dwd_sha256"])
        _publish(stage / "quarantine" / "data.parquet", quarantine, row["quarantine_sha256"])
        conn.execute(
            "UPDATE tasks SET status='SUCCESS', ended_at=?, error=NULL WHERE task_key=?",
            (_now(), key),
        )
        conn.execute(
            "UPDATE attempts SET status='SUCCESS', ended_at=?, error=NULL WHERE stage_dir=?",
            (_now(), str(stage)),
        )
        conn.commit()
        try:
            _remove_stage(stage)
        except OSError as exc:
            print(f"WARNING: committed staging cleanup failed: {stage}: {exc}", file=sys.stderr)
        return "RECOVERED", metrics
    if dwd.exists() or dwd.is_symlink() or quarantine.exists() or quarantine.is_symlink():
        raise BatchError(f"Unmanaged output already exists for {key}")
    stage = output_root / ".staging" / uuid.uuid4().hex
    stage_dwd = stage / "dwd" / "data.parquet"
    stage_quarantine = stage / "quarantine" / "data.parquet"
    start_time = _now()
    if row and row["status"] == "RUNNING":
        conn.execute(
            "UPDATE attempts SET status='INTERRUPTED', ended_at=? WHERE stage_dir=?",
            (start_time, row["stage_dir"]),
        )
    conn.execute(
        """INSERT OR REPLACE INTO tasks
           (task_key, source_path, fingerprint, input_sha256, stage_dir, status, started_at)
           VALUES (?, ?, ?, ?, ?, 'RUNNING', ?)""",
        (key, str(source.resolve()), fingerprint, input_hash, str(stage), start_time),
    )
    conn.execute(
        """INSERT INTO attempts (stage_dir, task_key, run_id, fingerprint, status, started_at)
           VALUES (?, ?, ?, ?, 'RUNNING', ?)""",
        (str(stage), key, run_id, fingerprint, start_time),
    )
    conn.commit()
    try:
        rows = _writer(
            task,
            source,
            stage_dwd,
            ods_schema=ods_schema,
            profiles=profiles,
            enums=enums,
            batch_size=batch_size,
        )
        quality = write_quarantine(stage_dwd, stage_quarantine, rules=rules, batch_size=batch_size)
        if quality.input_rows != rows or rows != pq.ParquetFile(source).metadata.num_rows:
            raise BatchError(f"Row reconciliation failed for {key}")
        if (
            _sha256(source) != input_hash
            or _snapshot(snapshot_paths, ods_schema.schema_version) != snapshot
        ):
            raise BatchError(f"Input or configuration changed during processing: {key}")
        dwd_hash, quarantine_hash = _sha256(stage_dwd), _sha256(stage_quarantine)
        metrics = {
            **asdict(quality),
            "input_bytes": source.stat().st_size,
            "dwd_bytes": stage_dwd.stat().st_size,
            "quarantine_bytes": stage_quarantine.stat().st_size,
            "elapsed_seconds": round(time.monotonic() - started, 6),
        }
        conn.execute(
            """UPDATE tasks SET status='PREPARED', dwd_sha256=?, quarantine_sha256=?,
               metrics_json=?, elapsed_seconds=? WHERE task_key=?""",
            (dwd_hash, quarantine_hash, json.dumps(metrics), metrics["elapsed_seconds"], key),
        )
        conn.execute(
            "UPDATE attempts SET status='PREPARED', metrics_json=? WHERE stage_dir=?",
            (json.dumps(metrics), str(stage)),
        )
        conn.commit()
        _publish(stage_dwd, dwd, dwd_hash)
        _publish(stage_quarantine, quarantine, quarantine_hash)
        conn.execute(
            "UPDATE tasks SET status='SUCCESS', ended_at=? WHERE task_key=?", (_now(), key)
        )
        conn.execute(
            "UPDATE attempts SET status='SUCCESS', ended_at=? WHERE stage_dir=?",
            (_now(), str(stage)),
        )
        conn.commit()
        try:
            _remove_stage(stage)
        except OSError as exc:
            print(f"WARNING: committed staging cleanup failed: {stage}: {exc}", file=sys.stderr)
        return "SUCCESS", metrics
    except Exception as exc:
        conn.execute(
            """UPDATE tasks SET status=CASE WHEN status='PREPARED' THEN status ELSE 'FAILED' END,
               error=?, ended_at=?, elapsed_seconds=? WHERE task_key=?""",
            (f"{type(exc).__name__}: {exc}", _now(), time.monotonic() - started, key),
        )
        conn.execute(
            """UPDATE attempts SET status=CASE WHEN status='PREPARED' THEN status ELSE 'FAILED' END,
               error=?, ended_at=? WHERE stage_dir=?""",
            (f"{type(exc).__name__}: {exc}", _now(), str(stage)),
        )
        conn.commit()
        raise


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Convert manifest-listed ODS to DWD sequentially.")
    parser.add_argument(
        "--manifest", type=Path, default=ROOT / "reports" / "manifest" / "file_manifest.csv"
    )
    parser.add_argument("--ods-root", type=Path, required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument(
        "--mapping", type=Path, default=ROOT / "configs" / "schema" / "field_mapping.yaml"
    )
    parser.add_argument(
        "--profiles", type=Path, default=ROOT / "configs" / "schema" / "price_profiles.yaml"
    )
    parser.add_argument(
        "--enums", type=Path, default=ROOT / "configs" / "schema" / "order_enum_mappings.yaml"
    )
    parser.add_argument(
        "--rules", type=Path, default=ROOT / "configs" / "quality" / "dwd_rules.yaml"
    )
    parser.add_argument(
        "--trade-date",
        help="Override the mapping file's default date with this YYYYMMDD trading date.",
    )
    parser.add_argument("--schema-version", default="1.0.0")
    parser.add_argument("--limit-securities", type=int)
    parser.add_argument("--batch-size", type=int, default=8192)
    return parser


def run_batch(args: argparse.Namespace) -> int:
    if args.batch_size <= 0:
        raise BatchError("batch-size must be positive")
    ods_root = args.ods_root.resolve()
    output_root = args.output_root.resolve()
    if not ods_root.is_dir():
        raise BatchError("ODS root does not exist")
    if (
        output_root == ods_root
        or output_root.is_relative_to(ods_root)
        or ods_root.is_relative_to(output_root)
    ):
        raise BatchError("ODS and output roots must be separate")
    config_paths = tuple(
        Path(p).resolve() for p in (args.mapping, args.profiles, args.enums, args.rules)
    )
    for path in config_paths:
        if path.is_relative_to(output_root):
            raise BatchError("Configuration must be outside output root")
    code = tuple(
        Path(module.__file__).resolve()
        for module in (
            quote_module,
            trade_module,
            order_module,
            quality_module,
            reader_module,
            schema_module,
        )
    )
    snapshot_paths = config_paths + (Path(__file__).resolve(),) + code
    snapshot = _snapshot(snapshot_paths, args.schema_version)
    ods_schema = load_ods_schema(
        config_paths[0],
        schema_version=args.schema_version,
        trade_date=args.trade_date,
    )
    profiles = load_price_profiles(config_paths[1])
    enums = load_order_enum_mappings(config_paths[2])
    rules = load_quality_rules(config_paths[3])
    if _snapshot(snapshot_paths, ods_schema.schema_version) != snapshot:
        raise BatchError("Configuration or implementation changed while loading")
    manifest_hash = _sha256(args.manifest)
    tasks = _manifest(args.manifest, ods_schema.trade_date, args.limit_securities)
    if _sha256(args.manifest) != manifest_hash:
        raise BatchError("Manifest changed while loading")
    output_root.mkdir(parents=True, exist_ok=True)
    if not (output_root / ".staging").resolve().is_relative_to(output_root):
        raise BatchError("Staging directory escapes output root")
    lock = sqlite3.connect(output_root / ".run_lock.sqlite3", timeout=0)
    conn = None
    try:
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            raise BatchError("Another batch is using this output root") from exc
        conn = sqlite3.connect(output_root / "state.sqlite3")
        conn.row_factory = sqlite3.Row
        _initialize(conn)
        run_id = uuid.uuid4().hex
        start = time.monotonic()
        started_at = _now()
        conn.execute(
            "INSERT INTO runs (run_id, started_at, snapshot) VALUES (?, ?, ?)",
            (run_id, started_at, snapshot),
        )
        conn.commit()
        summary: dict[str, Any] = {
            "run_id": run_id,
            "started_at": started_at,
            "manifest_sha256": manifest_hash,
            "scope": "sample" if args.limit_securities else "manifest",
            "trade_date": ods_schema.trade_date,
            "expected_files": len(tasks),
            "success": 0,
            "skipped": 0,
            "recovered": 0,
            "failed": 0,
            "unavailable_source": 0,
            "input_rows": 0,
            "valid_rows": 0,
            "quarantined_rows": 0,
            "violations": 0,
            "input_bytes": 0,
            "dwd_bytes": 0,
            "quarantine_bytes": 0,
            "batch_size": args.batch_size,
            "workers": 1,
            "newly_processed_rows": 0,
            "failures": [],
            "output_disk_free_bytes_at_start": shutil.disk_usage(output_root).free,
        }
        for task in tasks:
            if not task.source_available:
                summary["unavailable_source"] += 1
                summary["failures"].append(
                    {
                        "symbol": task.symbol,
                        "data_type": task.data_type,
                        "error": "Source manifest marks file unavailable",
                    }
                )
                print(f"UNAVAILABLE_SOURCE {task.symbol} {task.data_type}", file=sys.stderr)
                continue
            source = (
                ods_root
                / f"trade_date={ods_schema.trade_date}"
                / task.data_type
                / f"{task.symbol}.parquet"
            )
            try:
                status, metrics = _run_task(
                    conn,
                    task,
                    source,
                    output_root,
                    ods_schema.trade_date,
                    snapshot,
                    snapshot_paths,
                    run_id=run_id,
                    ods_schema=ods_schema,
                    profiles=profiles,
                    enums=enums,
                    rules=rules,
                    batch_size=args.batch_size,
                )
                summary[status.lower()] += 1
                if status == "SUCCESS":
                    summary["newly_processed_rows"] += metrics["input_rows"]
                for name in (
                    "input_rows",
                    "valid_rows",
                    "quarantined_rows",
                    "violations",
                    "input_bytes",
                    "dwd_bytes",
                    "quarantine_bytes",
                ):
                    summary[name] += metrics[name]
                print(
                    f"{status} {task.symbol} {task.data_type} rows={metrics['input_rows']}",
                    flush=True,
                )
            except Exception as exc:
                summary["failed"] += 1
                summary["failures"].append(
                    {
                        "symbol": task.symbol,
                        "data_type": task.data_type,
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                )
                print(
                    f"FAILED {task.symbol} {task.data_type}: {type(exc).__name__}: {exc}",
                    file=sys.stderr,
                    flush=True,
                )
        summary["elapsed_seconds"] = round(time.monotonic() - start, 3)
        summary["new_rows_per_second"] = (
            round(summary["newly_processed_rows"] / summary["elapsed_seconds"], 2)
            if summary["elapsed_seconds"]
            else None
        )
        if resource is not None and sys.platform.startswith("linux"):
            summary["peak_rss_mib"] = round(
                resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 2
            )
            summary["peak_rss_status"] = "PROCESS_LIFETIME_LINUX"
        else:
            summary["peak_rss_mib"] = None
            summary["peak_rss_status"] = "UNAVAILABLE"
        summary["status"] = (
            "PARTIAL_FAILURE" if (summary["failed"] or summary["unavailable_source"]) else "SUCCESS"
        )
        summary["ended_at"] = _now()
        conn.execute(
            "UPDATE runs SET ended_at=?, summary_json=? WHERE run_id=?",
            (summary["ended_at"], json.dumps(summary, ensure_ascii=False), run_id),
        )
        conn.commit()
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return 1 if summary["status"] != "SUCCESS" else 0
    finally:
        if conn is not None:
            conn.close()
        lock.close()


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return run_batch(args)
    except (OSError, ValueError, sqlite3.Error) as exc:
        print(f"PRECHECK ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
