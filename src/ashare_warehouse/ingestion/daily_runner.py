"""Safe, resumable ODS ingestion for one complete trading-day manifest."""

from __future__ import annotations

import csv
import hashlib
import json
import os
import sqlite3
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any

from ashare_warehouse.audit.source_headers import audit_source_headers
from ashare_warehouse.ingestion.service import OdsIngestionService
from ashare_warehouse.ingestion.state import IngestionStateError, IngestionStateStore
from ashare_warehouse.metadata.models import FileStatus
from ashare_warehouse.ods.runtime import load_runtime_config
from ashare_warehouse.ods.schema import OdsSchema, load_ods_schema

FILE_TYPE_TO_DATASET = {
    "行情": "market_snapshot",
    "逐笔成交": "tick_trade",
    "逐笔委托": "tick_order",
}
REQUIRED_MANIFEST_COLUMNS = {
    "trade_date",
    "security_code",
    "file_type",
    "relative_path",
    "file_size_bytes",
    "file_exists",
}
RUNNER_VERSION = "daily-ods-v1"


class DailyOdsRunError(RuntimeError):
    """Raised when a daily ODS run cannot safely start or resume."""


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _read_tasks(
    *,
    manifest_path: Path,
    data_root: Path,
    schema: OdsSchema,
) -> list[tuple[str, str, Path, int]]:
    root = data_root.resolve(strict=True)
    tasks: list[tuple[str, str, Path, int]] = []
    seen: set[tuple[str, str]] = set()
    try:
        with manifest_path.open("r", encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            missing = REQUIRED_MANIFEST_COLUMNS - set(reader.fieldnames or [])
            if missing:
                raise DailyOdsRunError(
                    f"Manifest is missing required columns: {sorted(missing)}"
                )
            for row_number, row in enumerate(reader, start=2):
                security = (row.get("security_code") or "").strip()
                dataset = FILE_TYPE_TO_DATASET.get((row.get("file_type") or "").strip())
                if (row.get("trade_date") or "").strip() != schema.trade_date:
                    raise DailyOdsRunError(f"Manifest trade_date mismatch at row {row_number}")
                if not security or dataset not in schema.datasets:
                    raise DailyOdsRunError(f"Invalid security or dataset at row {row_number}")
                key = (security, dataset)
                if key in seen:
                    raise DailyOdsRunError(f"Duplicate manifest entry: {security}/{dataset}")
                seen.add(key)

                relative_text = (row.get("relative_path") or "").strip()
                posix_path = PurePosixPath(relative_text)
                windows_path = PureWindowsPath(relative_text)
                parts = tuple(
                    part for part in relative_text.replace("\\", "/").split("/") if part
                )
                if (
                    not relative_text
                    or posix_path.is_absolute()
                    or windows_path.is_absolute()
                    or windows_path.drive
                    or ".." in posix_path.parts
                    or ".." in windows_path.parts
                    or parts != (security, schema.datasets[dataset].source_file)
                ):
                    raise DailyOdsRunError(f"Unsafe manifest path at row {row_number}")
                if (row.get("file_exists") or "").strip().lower() != "true":
                    raise DailyOdsRunError(f"Manifest source is unavailable at row {row_number}")
                try:
                    manifest_size = int((row.get("file_size_bytes") or "").strip())
                except ValueError as exc:
                    raise DailyOdsRunError(
                        f"Invalid file size at manifest row {row_number}"
                    ) from exc
                source_path = root.joinpath(*parts)
                if source_path.parent.is_symlink() or source_path.is_symlink():
                    raise DailyOdsRunError(f"Source path contains a symlink: {source_path}")
                resolved = source_path.resolve(strict=True)
                if not resolved.is_relative_to(root) or not resolved.is_file():
                    raise DailyOdsRunError(f"Invalid source path: {resolved}")
                if manifest_size < 0 or resolved.stat().st_size != manifest_size:
                    raise DailyOdsRunError(f"Source size differs from manifest: {resolved}")
                tasks.append((security, dataset, resolved, manifest_size))
    except OSError as exc:
        raise DailyOdsRunError(f"Cannot read manifest or source files: {exc}") from exc

    expected_count = len({security for security, _, _, _ in tasks}) * len(schema.datasets)
    if not tasks or len(tasks) != expected_count:
        raise DailyOdsRunError(
            f"Manifest must contain all {len(schema.datasets)} datasets per security"
        )
    tasks.sort(key=lambda task: (task[0], task[1]))
    return tasks


def _build_request(
    *,
    data_root: Path,
    manifest_path: Path,
    mapping_path: Path,
    runtime_config_path: Path,
    schema: OdsSchema,
    batch_id: str,
    task_count: int,
    manifest_sha256: str,
) -> dict[str, Any]:
    return {
        "runner_version": RUNNER_VERSION,
        "trade_date": schema.trade_date,
        "data_root": str(data_root.resolve(strict=True)),
        "manifest_path": str(manifest_path.resolve(strict=True)),
        "manifest_sha256": manifest_sha256,
        "mapping_sha256": _sha256_file(mapping_path),
        "runtime_config_sha256": _sha256_file(runtime_config_path),
        "schema_version": schema.schema_version,
        "batch_id": batch_id,
        "task_count": task_count,
    }


def _write_json_exclusive(path: Path, payload: dict[str, Any]) -> None:
    with path.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(payload, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())


def _write_run_report(output_root: Path, report: dict[str, Any]) -> Path:
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%S_%fZ") + "_" + uuid.uuid4().hex[:8]
    run_dir = output_root / "runs" / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    report_path = run_dir / "run_report.json"
    temporary_path = run_dir / ".run_report.json.tmp"
    report["report_path"] = str(report_path)
    with temporary_path.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    temporary_path.replace(report_path)
    return report_path


def _output_for_interrupted_task(
    record: dict[str, object],
    *,
    output_root: Path,
    schema: OdsSchema,
) -> Path:
    source_path = Path(str(record["source_path"]))
    data_type = next(
        (
            name
            for name, dataset in schema.datasets.items()
            if dataset.source_file == source_path.name
        ),
        None,
    )
    if data_type is None:
        raise DailyOdsRunError(f"Cannot identify interrupted source dataset: {source_path}")
    return (
        output_root
        / f"trade_date={schema.trade_date}"
        / data_type
        / f"{source_path.parent.name}.parquet"
    )


def run_daily_ods(
    *,
    data_root: Path,
    manifest_path: Path,
    output_root: Path,
    mapping_path: Path,
    runtime_config_path: Path,
    batch_id: str,
    schema_version: str = "1.0.0",
    resume: bool = False,
    recover_interrupted: bool = False,
    progress: Callable[[str], None] | None = print,
) -> dict[str, Any]:
    """Audit and ingest one complete date into a new, resumable ODS output root."""
    data_root = Path(data_root)
    manifest_path = Path(manifest_path)
    output_root = Path(output_root)
    mapping_path = Path(mapping_path)
    runtime_config_path = Path(runtime_config_path)
    if not batch_id.strip():
        raise DailyOdsRunError("batch_id must not be empty")
    if data_root.is_symlink() or not data_root.is_dir():
        raise DailyOdsRunError(f"Data root is not a regular directory: {data_root}")
    data_root = data_root.resolve(strict=True)
    if output_root.is_symlink():
        raise DailyOdsRunError(f"Output root must not be a symlink: {output_root}")
    output_resolved = output_root.resolve()
    if (
        output_resolved == data_root
        or output_resolved.is_relative_to(data_root)
        or data_root.is_relative_to(output_resolved)
    ):
        raise DailyOdsRunError("ODS output root and source data root must be separate")
    if output_root.exists() and not resume:
        raise FileExistsError(
            f"Output root exists; use --resume only for the original request: {output_root}"
        )
    if not output_root.exists() and resume:
        raise DailyOdsRunError("--resume requires an existing output root")

    runtime = load_runtime_config(runtime_config_path)
    schema = load_ods_schema(
        mapping_path,
        schema_version=schema_version,
        trade_date=data_root.name,
    )
    header_report = audit_source_headers(
        data_root=data_root,
        manifest_path=manifest_path,
        schema=schema,
        encoding=runtime.encoding,
    )
    if header_report["status"] != "PASS":
        raise DailyOdsRunError(
            f"Source header audit failed with {header_report['mismatch_count']} mismatches"
        )
    tasks = _read_tasks(
        manifest_path=manifest_path,
        data_root=data_root,
        schema=schema,
    )
    request = _build_request(
        data_root=data_root,
        manifest_path=manifest_path,
        mapping_path=mapping_path,
        runtime_config_path=runtime_config_path,
        schema=schema,
        batch_id=batch_id,
        task_count=len(tasks),
        manifest_sha256=header_report["manifest_sha256"],
    )

    output_root.parent.mkdir(parents=True, exist_ok=True)
    if not output_root.exists():
        output_root.mkdir(parents=False, exist_ok=False)
    lock_path = output_root / ".runner_lock.sqlite3"
    if lock_path.is_symlink():
        raise DailyOdsRunError(f"Runner lock must not be a symlink: {lock_path}")
    lock_connection = sqlite3.connect(lock_path, timeout=0, isolation_level=None)
    try:
        try:
            lock_connection.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            raise DailyOdsRunError("Another process holds the daily ODS run lock") from exc

        request_path = output_root / "request.json"
        if resume:
            try:
                existing_request = json.loads(request_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError) as exc:
                raise DailyOdsRunError("Cannot load the original ODS run request") from exc
            if existing_request != request:
                raise DailyOdsRunError("Resume request differs from the original ODS run")
        else:
            _write_json_exclusive(request_path, request)

        state_store = IngestionStateStore(output_root / "state" / "ingestion_state.sqlite3")
        interrupted = state_store.get_interrupted_tasks()
        if interrupted and not recover_interrupted:
            raise IngestionStateError(
                f"{len(interrupted)} tasks are PROCESSING; resume with explicit recovery consent"
            )
        if interrupted:
            outputs = [
                _output_for_interrupted_task(record, output_root=output_root, schema=schema)
                for record in interrupted
            ]
            published_outputs = [str(path) for path in outputs if path.exists()]
            if published_outputs:
                raise IngestionStateError(
                    "Interrupted task has a published output requiring manual inspection: "
                    + ", ".join(published_outputs[:10])
                )
            for record in interrupted:
                state_store.recover_interrupted_tasks(str(record["task_key"]))

        service = OdsIngestionService(state_store)
        succeeded = 0
        skipped = 0
        failures: list[dict[str, str]] = []
        for index, (security, dataset, source_path, _) in enumerate(tasks, start=1):
            output_path = (
                output_root
                / f"trade_date={schema.trade_date}"
                / dataset
                / f"{security}.parquet"
            )
            try:
                metadata = service.ingest(
                    source_path=source_path,
                    output_path=output_path,
                    ods_schema=schema,
                    data_type=dataset,
                    batch_id=batch_id,
                    config=runtime,
                )
                if metadata.status == FileStatus.SKIPPED:
                    skipped += 1
                else:
                    succeeded += 1
            except Exception as exc:
                failures.append(
                    {
                        "security_code": security,
                        "dataset": dataset,
                        "error": str(exc) or type(exc).__name__,
                    }
                )
            if progress and (index == len(tasks) or index % 100 == 0):
                progress(
                    f"ODS {schema.trade_date}: {index}/{len(tasks)} tasks; "
                    f"{succeeded} converted, {skipped} skipped, {len(failures)} failed"
                )

        report = {
            "status": "PASS" if not failures else "FAIL",
            "trade_date": schema.trade_date,
            "batch_id": batch_id,
            "manifest_sha256": request["manifest_sha256"],
            "security_count": len({security for security, _, _, _ in tasks}),
            "task_count": len(tasks),
            "converted_count": succeeded,
            "skipped_count": skipped,
            "failed_count": len(failures),
            "failure_samples": failures[:100],
            "header_audit": {
                "status": header_report["status"],
                "source_file_count": header_report["source_file_count"],
                "mismatch_count": header_report["mismatch_count"],
            },
            "output_root": str(output_root.resolve()),
            "created_at": datetime.now(UTC).isoformat(),
        }
        _write_run_report(output_root, report)
        return report
    finally:
        if lock_connection.in_transaction:
            lock_connection.rollback()
        lock_connection.close()
