"""Build a row-count audit baseline from a completed ODS ingestion state."""

from __future__ import annotations

import csv
import hashlib
import json
import os
import re
import shutil
import sqlite3
import tempfile
import uuid
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any

import pyarrow.parquet as pq

from ashare_warehouse.ods.schema import OdsSchema

FILE_TYPE_TO_DATASET = {
    "行情": "market_snapshot",
    "逐笔成交": "tick_trade",
    "逐笔委托": "tick_order",
}
BASELINE_FIELDS = [
    "trade_date",
    "security_code",
    "file_type",
    "relative_path",
    "data_rows",
    "status",
]


class OdsBaselineError(ValueError):
    """ODS state or manifest cannot produce a complete, consistent row baseline."""


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _source_records(
    manifest_path: Path,
    data_root: Path,
    schema: OdsSchema,
) -> list[dict[str, Any]]:
    data_root = data_root.resolve(strict=True)
    required = {
        "trade_date",
        "security_code",
        "file_type",
        "relative_path",
        "file_size_bytes",
        "file_exists",
    }
    records: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    try:
        with manifest_path.open("r", encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            missing = required - set(reader.fieldnames or [])
            if missing:
                raise OdsBaselineError(f"Manifest is missing columns: {sorted(missing)}")
            for line, row in enumerate(reader, start=2):
                day = (row.get("trade_date") or "").strip()
                symbol = (row.get("security_code") or "").strip()
                file_type = (row.get("file_type") or "").strip()
                dataset = FILE_TYPE_TO_DATASET.get(file_type)
                relative_text = (row.get("relative_path") or "").strip()
                posix_relative = PurePosixPath(relative_text)
                windows_relative = PureWindowsPath(relative_text)
                parts = tuple(
                    part for part in relative_text.replace("\\", "/").split("/") if part
                )
                if (
                    day != schema.trade_date
                    or not symbol
                    or dataset not in schema.datasets
                    or posix_relative.is_absolute()
                    or windows_relative.is_absolute()
                    or windows_relative.drive
                    or ".." in posix_relative.parts
                    or ".." in windows_relative.parts
                    or parts != (symbol, schema.datasets[dataset].source_file)
                ):
                    raise OdsBaselineError(f"Invalid manifest identity or path at line {line}")
                if (symbol, dataset) in seen:
                    raise OdsBaselineError(f"Duplicate manifest entry: {symbol}/{dataset}")
                seen.add((symbol, dataset))
                if (row.get("file_exists") or "").strip().lower() != "true":
                    raise OdsBaselineError(f"Manifest source is unavailable at line {line}")
                try:
                    expected_size = int((row.get("file_size_bytes") or "").strip())
                except ValueError as exc:
                    raise OdsBaselineError(f"Invalid file size at line {line}") from exc
                source = data_root.joinpath(*parts)
                if source.is_symlink() or source.parent.is_symlink() or not source.is_file():
                    raise OdsBaselineError(f"Missing, unsafe or unavailable source: {source}")
                source = source.resolve(strict=True)
                if not source.is_relative_to(data_root) or source.stat().st_size != expected_size:
                    raise OdsBaselineError(f"Source differs from manifest: {source}")
                records.append(
                    {
                        "trade_date": day,
                        "security_code": symbol,
                        "file_type": file_type,
                        "data_type": dataset,
                        "relative_path": "/".join(parts),
                        "source_path": source,
                        "source_size_bytes": expected_size,
                    }
                )
    except OSError as exc:
        raise OdsBaselineError(f"Cannot read manifest or source files: {exc}") from exc

    symbols = {row["security_code"] for row in records}
    expected = {(symbol, dataset) for symbol in symbols for dataset in schema.datasets}
    if not records or seen != expected:
        raise OdsBaselineError("Manifest must contain all configured datasets per security")
    return records


def _state_by_source(state_db: Path) -> dict[str, dict[str, Any]]:
    if state_db.is_symlink() or not state_db.is_file():
        raise OdsBaselineError(f"ODS ingestion state database is missing: {state_db}")
    try:
        with sqlite3.connect(state_db.resolve().as_uri() + "?mode=ro", uri=True) as db:
            db.row_factory = sqlite3.Row
            rows = db.execute(
                """
                SELECT source_path, source_size_bytes, source_mtime_ns, schema_version,
                       status, source_file_id, source_sha256, output_path, row_count
                FROM ingestion_file_states
                """
            ).fetchall()
    except sqlite3.Error as exc:
        raise OdsBaselineError(f"Cannot read ODS ingestion state: {exc}") from exc
    result = {}
    for row in rows:
        source_path = str(Path(row["source_path"]).resolve())
        if source_path in result:
            raise OdsBaselineError(f"Duplicate ODS state for source: {source_path}")
        result[source_path] = dict(row)
    return result


def _validate_ods_record(
    record: dict[str, Any],
    state: dict[str, Any],
    *,
    ods_root: Path,
    schema: OdsSchema,
) -> int:
    source = record["source_path"]
    symbol = record["security_code"]
    dataset_name = record["data_type"]
    expected_output = (
        ods_root
        / f"trade_date={schema.trade_date}"
        / dataset_name
        / f"{symbol}.parquet"
    ).resolve()
    if (
        state["status"] != "SUCCESS"
        or state["source_path"] != str(source)
        or state["source_size_bytes"] != record["source_size_bytes"]
        or state["schema_version"] != schema.schema_version
        or not isinstance(state["source_sha256"], str)
        or not re.fullmatch(r"[0-9a-f]{64}", state["source_sha256"])
        or not isinstance(state["source_file_id"], str)
        or not isinstance(state["row_count"], int)
        or state["row_count"] < 0
        or Path(str(state["output_path"])).resolve() != expected_output
    ):
        raise OdsBaselineError(f"ODS state is incomplete or inconsistent: {source}")

    stat = source.stat()
    if (
        stat.st_size != state["source_size_bytes"]
        or stat.st_mtime_ns != state["source_mtime_ns"]
    ):
        raise OdsBaselineError(f"Source changed after ODS ingestion: {source}")
    output = Path(str(state["output_path"]))
    if output.is_symlink() or not output.is_file() or not output.resolve().is_relative_to(ods_root):
        raise OdsBaselineError(f"ODS output is missing or unsafe: {output}")

    try:
        parquet = pq.ParquetFile(output)
    except Exception as exc:
        raise OdsBaselineError(f"ODS output is unreadable: {output}") from exc
    metadata = parquet.metadata.metadata or {}
    dataset = schema.datasets[dataset_name]
    expected_metadata = {
        "source_file_path": source.as_posix(),
        "source_file_size_bytes": str(state["source_size_bytes"]),
        "source_sha256": state["source_sha256"],
        "source_file_id": state["source_file_id"],
        "security_code": symbol,
        "data_type": dataset_name,
        "row_count": str(state["row_count"]),
        "column_count": str(dataset.expected_column_count),
        "schema_version": schema.schema_version,
        "trade_date": schema.trade_date,
    }
    for name, value in expected_metadata.items():
        if metadata.get(f"ods.{name}".encode()) != value.encode():
            raise OdsBaselineError(f"ODS metadata mismatch for {name}: {output}")
    if (
        parquet.metadata.num_rows != state["row_count"]
        or parquet.metadata.num_columns != dataset.expected_column_count
    ):
        raise OdsBaselineError(f"ODS physical counts mismatch: {output}")
    identity = (
        f"{source.as_posix()}\0{state['source_sha256']}\0{schema.schema_version}"
    )
    if hashlib.sha256(identity.encode("utf-8")).hexdigest() != state["source_file_id"]:
        raise OdsBaselineError(f"ODS source_file_id is invalid: {output}")
    return state["row_count"]


def build_ods_baseline(
    *,
    manifest_path: Path,
    data_root: Path,
    ods_root: Path,
    output_dir: Path,
    schema: OdsSchema,
) -> dict[str, Any]:
    """Publish a row-count baseline derived from the completed ODS state and metadata."""
    manifest_path = Path(manifest_path).resolve(strict=True)
    data_root = Path(data_root).resolve(strict=True)
    ods_root = Path(ods_root).resolve(strict=True)
    output_dir = Path(output_dir)
    if output_dir.exists() or output_dir.is_symlink():
        raise FileExistsError(f"Baseline output directory already exists: {output_dir}")
    if (
        output_dir.resolve().is_relative_to(data_root)
        or output_dir.resolve().is_relative_to(ods_root)
        or data_root.is_relative_to(output_dir.resolve())
        or ods_root.is_relative_to(output_dir.resolve())
    ):
        raise OdsBaselineError("Baseline output must be separate from source and ODS roots")

    records = _source_records(manifest_path, data_root, schema)
    states = _state_by_source(ods_root / "state" / "ingestion_state.sqlite3")
    if len(states) != len(records):
        raise OdsBaselineError(
            f"ODS state task count mismatch: expected {len(records)}, got {len(states)}"
        )

    rows = []
    totals: dict[str, int] = defaultdict(int)
    for record in records:
        source_key = str(record["source_path"])
        state = states.get(source_key)
        if state is None:
            raise OdsBaselineError(f"ODS state is missing source: {source_key}")
        row_count = _validate_ods_record(record, state, ods_root=ods_root, schema=schema)
        rows.append(
            {
                "trade_date": record["trade_date"],
                "security_code": record["security_code"],
                "file_type": record["file_type"],
                "relative_path": record["relative_path"],
                "data_rows": row_count,
                "status": "SUCCESS",
            }
        )
        totals[record["file_type"]] += row_count

    output_dir.parent.mkdir(parents=True, exist_ok=True)
    stage = Path(
        tempfile.mkdtemp(prefix=f".{output_dir.name}.{uuid.uuid4().hex}.", dir=output_dir.parent)
    )
    try:
        baseline_path = stage / "source_row_count.csv"
        with baseline_path.open("x", encoding="utf-8-sig", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=BASELINE_FIELDS)
            writer.writeheader()
            writer.writerows(rows)
        summary = {
            "trade_date": schema.trade_date,
            "baseline_origin": "ODS_INGESTION_STATE_AND_PARQUET_METADATA",
            "manifest_sha256": _sha256(manifest_path),
            "source_state_sha256": _sha256(ods_root / "state" / "ingestion_state.sqlite3"),
            "ods_file_count": len(rows),
            "security_count": len({row["security_code"] for row in rows}),
            "rows_by_file_type": dict(sorted(totals.items())),
            "baseline_sha256": _sha256(baseline_path),
            "created_at": datetime.now(UTC).isoformat(),
        }
        (stage / "summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        if output_dir.exists() or output_dir.is_symlink():
            raise FileExistsError(f"Baseline output directory already exists: {output_dir}")
        os.replace(stage, output_dir)
        return {**summary, "output_dir": str(output_dir.resolve())}
    finally:
        if stage.exists():
            shutil.rmtree(stage)
