"""Audit source CSV headers without reading or converting full datasets."""

from __future__ import annotations

import csv
import hashlib
import json
import re
from collections import Counter
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any

from ashare_warehouse.ods.schema import OdsSchema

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
_SECURITY_CODE = re.compile(r"^[0-9]{6}\.[A-Z]{2,8}$")
_MAX_ISSUES = 50


class SourceHeaderAuditError(ValueError):
    """Raised when the manifest or its declared source files are invalid."""


def _read_manifest(
    manifest_path: Path,
    data_root: Path,
    trade_date: str,
    schema: OdsSchema,
) -> tuple[list[tuple[str, str, Path, int]], set[str]]:
    entries: list[tuple[str, str, Path, int]] = []
    seen: set[tuple[str, str]] = set()
    securities: set[str] = set()
    root = data_root.resolve(strict=True)

    try:
        with manifest_path.open("r", encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            missing = REQUIRED_MANIFEST_COLUMNS - set(reader.fieldnames or [])
            if missing:
                raise SourceHeaderAuditError(
                    f"Manifest is missing required columns: {sorted(missing)}"
                )

            for row_number, row in enumerate(reader, start=2):
                row_date = (row.get("trade_date") or "").strip()
                if row_date != trade_date:
                    raise SourceHeaderAuditError(
                        f"Manifest row {row_number} has trade_date {row_date!r}; "
                        f"expected {trade_date!r}"
                    )

                security = (row.get("security_code") or "").strip()
                if not _SECURITY_CODE.fullmatch(security):
                    raise SourceHeaderAuditError(
                        f"Manifest row {row_number} has invalid security_code {security!r}"
                    )
                file_type = (row.get("file_type") or "").strip()
                dataset_name = FILE_TYPE_TO_DATASET.get(file_type)
                if dataset_name not in schema.datasets:
                    raise SourceHeaderAuditError(
                        f"Manifest row {row_number} has unsupported file_type {file_type!r}"
                    )

                key = (security, dataset_name)
                if key in seen:
                    raise SourceHeaderAuditError(
                        f"Duplicate manifest entry for {security}/{dataset_name}"
                    )
                seen.add(key)
                securities.add(security)

                relative_text = (row.get("relative_path") or "").strip()
                posix_relative = PurePosixPath(relative_text)
                windows_relative = PureWindowsPath(relative_text)
                if (
                    not relative_text
                    or posix_relative.is_absolute()
                    or windows_relative.is_absolute()
                    or windows_relative.drive
                    or ".." in posix_relative.parts
                    or ".." in windows_relative.parts
                    or "\x00" in relative_text
                ):
                    raise SourceHeaderAuditError(
                        f"Manifest row {row_number} has unsafe relative_path {relative_text!r}"
                    )
                relative_parts = tuple(
                    part for part in relative_text.replace("\\", "/").split("/") if part
                )
                if relative_parts != (security, schema.datasets[dataset_name].source_file):
                    raise SourceHeaderAuditError(
                        f"Manifest row {row_number} path does not match its security and dataset"
                    )
                if (row.get("file_exists") or "").strip().lower() != "true":
                    raise SourceHeaderAuditError(
                        f"Manifest marks source unavailable: {relative_text}"
                    )
                try:
                    expected_size = int((row.get("file_size_bytes") or "").strip())
                except ValueError as exc:
                    raise SourceHeaderAuditError(
                        f"Manifest row {row_number} has invalid file_size_bytes"
                    ) from exc
                if expected_size < 0:
                    raise SourceHeaderAuditError(
                        f"Manifest row {row_number} has negative file_size_bytes"
                    )

                candidate = root.joinpath(*relative_parts)
                if candidate.parent.is_symlink() or candidate.is_symlink():
                    raise SourceHeaderAuditError(f"Source file is a symlink: {candidate}")
                source_path = candidate.resolve(strict=True)
                if not source_path.is_relative_to(root) or not source_path.is_file():
                    raise SourceHeaderAuditError(f"Source path is invalid: {source_path}")
                if source_path.stat().st_size != expected_size:
                    raise SourceHeaderAuditError(
                        f"Source size differs from manifest: {relative_text}"
                    )
                entries.append((security, dataset_name, source_path, expected_size))
    except OSError as exc:
        raise SourceHeaderAuditError(f"Cannot read manifest or source files: {exc}") from exc

    expected_pairs = {
        (security, dataset_name)
        for security in securities
        for dataset_name in schema.datasets
    }
    if seen != expected_pairs:
        missing_entries = sorted(expected_pairs - seen)[:_MAX_ISSUES]
        raise SourceHeaderAuditError(f"Manifest is missing security datasets: {missing_entries}")
    if not entries:
        raise SourceHeaderAuditError("Manifest contains no source files")
    _validate_manifest_companions(
        manifest_path=manifest_path,
        trade_date=trade_date,
        file_count=len(entries),
        security_count=len(securities),
        total_size=sum(entry[3] for entry in entries),
    )
    return entries, securities


def _validate_manifest_companions(
    *,
    manifest_path: Path,
    trade_date: str,
    file_count: int,
    security_count: int,
    total_size: int,
) -> None:
    summary_path = manifest_path.with_name("manifest_summary.json")
    exceptions_path = manifest_path.with_name("manifest_exceptions.csv")
    try:
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        with exceptions_path.open("r", encoding="utf-8-sig", newline="") as stream:
            exceptions = list(csv.DictReader(stream))
    except (OSError, json.JSONDecodeError) as exc:
        raise SourceHeaderAuditError("Manifest summary or exceptions file is unavailable") from exc

    if not isinstance(summary, dict) or summary.get("trade_date") != trade_date:
        raise SourceHeaderAuditError("Manifest summary trade_date does not match the ODS schema")
    expected_values = {
        "security_directory_count": security_count,
        "expected_file_count": file_count,
        "present_file_count": file_count,
        "missing_file_count": 0,
        "unexpected_file_count": 0,
        "unexpected_root_entry_count": 0,
        "unexpected_directory_count": 0,
        "symlink_entry_count": 0,
        "special_entry_count": 0,
        "total_file_size_bytes": total_size,
    }
    for key, expected in expected_values.items():
        if summary.get(key) != expected:
            raise SourceHeaderAuditError(
                f"Manifest summary {key} mismatch: expected {expected!r}, "
                f"got {summary.get(key)!r}"
            )
    if exceptions:
        raise SourceHeaderAuditError("Manifest exceptions file is not empty")


def audit_source_headers(
    *,
    data_root: Path,
    manifest_path: Path,
    schema: OdsSchema,
    encoding: str,
) -> dict[str, Any]:
    """Read each manifest source's first CSV record and compare it with the mapping."""
    data_root = Path(data_root)
    manifest_path = Path(manifest_path)
    if data_root.is_symlink() or not data_root.is_dir():
        raise SourceHeaderAuditError(f"Data root is not a regular directory: {data_root}")
    if not isinstance(encoding, str) or not encoding.strip():
        raise SourceHeaderAuditError("encoding must be a non-empty string")

    entries, securities = _read_manifest(
        manifest_path,
        data_root,
        schema.trade_date,
        schema,
    )
    manifest_digest = hashlib.sha256()
    with manifest_path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            manifest_digest.update(chunk)
    expected_headers = {
        name: [field.source_name for field in dataset.fields]
        for name, dataset in schema.datasets.items()
    }
    variants: dict[str, Counter[str]] = {
        name: Counter() for name in schema.datasets
    }
    variant_headers: dict[str, dict[str, list[str]]] = {
        name: {} for name in schema.datasets
    }
    issue_samples: list[dict[str, Any]] = []
    mismatch_count = 0

    for security, dataset_name, source_path, manifest_size in entries:
        before = source_path.stat()
        try:
            with source_path.open("r", encoding=encoding, newline="") as stream:
                actual_header = next(csv.reader(stream), None)
            if actual_header is None:
                actual_header = []
        except (OSError, UnicodeError, csv.Error) as exc:
            mismatch_count += 1
            if len(issue_samples) < _MAX_ISSUES:
                issue_samples.append(
                    {"security_code": security, "dataset": dataset_name, "error": str(exc)}
                )
            continue

        after = source_path.stat()
        if (
            before.st_size != after.st_size
            or before.st_mtime_ns != after.st_mtime_ns
            or before.st_ino != after.st_ino
            or after.st_size != manifest_size
        ):
            raise SourceHeaderAuditError(f"Source changed while reading its header: {source_path}")

        header_bytes = json.dumps(
            actual_header,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
        header_hash = hashlib.sha256(header_bytes).hexdigest()
        variants[dataset_name][header_hash] += 1
        variant_headers[dataset_name][header_hash] = actual_header
        if actual_header != expected_headers[dataset_name]:
            mismatch_count += 1
            if len(issue_samples) < _MAX_ISSUES:
                issue_samples.append(
                    {
                        "security_code": security,
                        "dataset": dataset_name,
                        "expected_column_count": len(expected_headers[dataset_name]),
                        "actual_column_count": len(actual_header),
                        "expected_header_sha256": hashlib.sha256(
                            json.dumps(
                                expected_headers[dataset_name],
                                ensure_ascii=False,
                                separators=(",", ":"),
                            ).encode("utf-8")
                        ).hexdigest(),
                        "actual_header_sha256": header_hash,
                    }
                )

    return {
        "trade_date": schema.trade_date,
        "manifest_sha256": manifest_digest.hexdigest(),
        "security_count": len(securities),
        "source_file_count": len(entries),
        "headers_read": sum(sum(counts.values()) for counts in variants.values()),
        "encoding": encoding,
        "full_file_contents_read": False,
        "conversion_performed": False,
        "datasets": {
            name: {
                "expected_column_count": len(expected_headers[name]),
                "header_variants": {
                    digest: {
                        "count": variants[name][digest],
                        "header": variant_headers[name][digest],
                    }
                    for digest in sorted(variants[name])
                },
                "files_checked": sum(variants[name].values()),
            }
            for name in schema.datasets
        },
        "mismatch_count": mismatch_count,
        "issue_samples": issue_samples,
        "status": "PASS" if mismatch_count == 0 else "FAIL",
    }
