"""File-level ODS reconciliation against the source row-count baseline."""

from __future__ import annotations

import csv
import json
import re
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq

from ashare_warehouse.ods.schema import OdsSchema

SOURCE_TYPE_MAPPING = {
    "行情": "market_snapshot",
    "逐笔成交": "tick_trade",
    "逐笔委托": "tick_order",
}

RECONCILIATION_STATUSES = {
    "SUCCESS",
    "SOURCE_FAILED",
    "MISSING_ODS",
    "ROW_COUNT_MISMATCH",
    "METADATA_MISMATCH",
    "ODS_READ_ERROR",
    "ODS_ORPHAN",
}


@dataclass(frozen=True, slots=True)
class SourceBaseline:
    """Expected information for one source CSV."""

    trade_date: str
    security_code: str
    data_type: str
    relative_path: str
    expected_rows: int
    source_status: str


@dataclass(frozen=True, slots=True)
class ReconciliationResult:
    """Reconciliation result for one source or ODS file."""

    trade_date: str
    security_code: str
    data_type: str
    source_path: str
    ods_path: str
    expected_rows: int | None
    actual_rows: int | None
    status: str
    error: str


@dataclass(frozen=True, slots=True)
class ReconciliationSummary:
    """Aggregate reconciliation statistics."""

    generated_at: str
    source_file_count: int
    ods_file_count: int
    result_count: int
    status_counts: dict[str, int]


class ReconciliationError(ValueError):
    """Raised when reconciliation inputs are invalid."""


def load_source_baseline(report_path: str | Path) -> list[SourceBaseline]:
    """Load source row counts without opening the original CSV files."""
    path = Path(report_path)
    if not path.is_file():
        raise ReconciliationError(f"Source report does not exist: {path}")

    records: list[SourceBaseline] = []
    seen: set[tuple[str, str]] = set()

    with path.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        required = {
            "trade_date",
            "security_code",
            "file_type",
            "relative_path",
            "data_rows",
            "status",
        }
        if not reader.fieldnames or not required.issubset(reader.fieldnames):
            raise ReconciliationError(
                f"Source report is missing required columns: {sorted(required)}"
            )

        for line_number, row in enumerate(reader, start=2):
            data_type = SOURCE_TYPE_MAPPING.get(row["file_type"])
            if data_type is None:
                raise ReconciliationError(
                    f"Unsupported file_type at line {line_number}: {row['file_type']!r}"
                )

            try:
                expected_rows = int(row["data_rows"])
            except (TypeError, ValueError) as exc:
                raise ReconciliationError(f"Invalid data_rows at line {line_number}") from exc

            if expected_rows < 0:
                raise ReconciliationError(f"Negative data_rows at line {line_number}")

            key = (row["security_code"], data_type)
            if key in seen:
                raise ReconciliationError(
                    f"Duplicate source baseline entry at line {line_number}: {key}"
                )
            seen.add(key)

            records.append(
                SourceBaseline(
                    trade_date=row["trade_date"],
                    security_code=row["security_code"],
                    data_type=data_type,
                    relative_path=row["relative_path"],
                    expected_rows=expected_rows,
                    source_status=row["status"],
                )
            )

    return records


def _metadata_value(metadata: dict[bytes, bytes], key: str) -> str | None:
    value = metadata.get(f"ods.{key}".encode("ascii"))
    return value.decode("utf-8") if value is not None else None


def _is_valid_sha256(value: str | None) -> bool:
    return value is not None and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _inspect_ods_file(
    path: Path,
    baseline: SourceBaseline,
    schema: OdsSchema,
) -> ReconciliationResult:
    """Inspect Parquet metadata and compare it with the source baseline."""
    dataset = schema.datasets[baseline.data_type]

    try:
        parquet = pq.ParquetFile(path)
        parquet_metadata = parquet.metadata
        actual_rows = parquet_metadata.num_rows
        actual_columns = parquet_metadata.num_columns
        metadata = parquet_metadata.metadata or {}
    except Exception as exc:
        return ReconciliationResult(
            trade_date=baseline.trade_date,
            security_code=baseline.security_code,
            data_type=baseline.data_type,
            source_path=baseline.relative_path,
            ods_path=str(path),
            expected_rows=baseline.expected_rows,
            actual_rows=None,
            status="ODS_READ_ERROR",
            error=f"{type(exc).__name__}: {exc}",
        )

    expected_metadata = {
        "source_file_path": None,
        "security_code": baseline.security_code,
        "data_type": baseline.data_type,
        "row_count": str(actual_rows),
        "trade_date": schema.trade_date,
        "schema_version": schema.schema_version,
        "column_count": str(dataset.expected_column_count),
    }

    mismatches = []
    for key, expected_value in expected_metadata.items():
        actual_value = _metadata_value(metadata, key)
        if key == "source_file_path":
            if not actual_value:
                mismatches.append(f"{key}: missing")
            else:
                actual_path = actual_value.replace("\\", "/").rstrip("/")
                expected_path = baseline.relative_path.replace("\\", "/").lstrip("./")
                if not actual_path.endswith(f"/{expected_path}") and actual_path != expected_path:
                    mismatches.append(
                        f"{key}: expected suffix={expected_path!r}, actual={actual_value!r}"
                    )
        elif actual_value != expected_value:
            mismatches.append(f"{key}: expected={expected_value!r}, actual={actual_value!r}")

    source_file_id = _metadata_value(metadata, "source_file_id")
    source_sha256 = _metadata_value(metadata, "source_sha256")

    if not source_file_id:
        mismatches.append("source_file_id: missing")
    if not _is_valid_sha256(source_sha256):
        mismatches.append("source_sha256: missing or invalid format")

    if actual_columns != dataset.expected_column_count:
        mismatches.append(
            f"physical_columns: expected={dataset.expected_column_count}, actual={actual_columns}"
        )

    if actual_rows != baseline.expected_rows:
        row_count_error = (
            f"row_count: expected={baseline.expected_rows}, "
            f"actual={actual_rows}"
        )
        errors = [row_count_error, *mismatches]

        return ReconciliationResult(
            trade_date=baseline.trade_date,
            security_code=baseline.security_code,
            data_type=baseline.data_type,
            source_path=baseline.relative_path,
            ods_path=str(path),
            expected_rows=baseline.expected_rows,
            actual_rows=actual_rows,
            status="ROW_COUNT_MISMATCH",
            error="; ".join(errors),
        )

    if mismatches:
        return ReconciliationResult(
            trade_date=baseline.trade_date,
            security_code=baseline.security_code,
            data_type=baseline.data_type,
            source_path=baseline.relative_path,
            ods_path=str(path),
            expected_rows=baseline.expected_rows,
            actual_rows=actual_rows,
            status="METADATA_MISMATCH",
            error="; ".join(mismatches),
        )

    return ReconciliationResult(
        trade_date=baseline.trade_date,
        security_code=baseline.security_code,
        data_type=baseline.data_type,
        source_path=baseline.relative_path,
        ods_path=str(path),
        expected_rows=baseline.expected_rows,
        actual_rows=actual_rows,
        status="SUCCESS",
        error="",
    )


def reconcile_ods(
    source_report: str | Path,
    ods_root: str | Path,
    schema: OdsSchema,
) -> tuple[list[ReconciliationResult], ReconciliationSummary]:
    """Reconcile all discovered ODS files against the source baseline."""
    baseline_records = load_source_baseline(source_report)

    if not baseline_records:
        raise ReconciliationError("Source baseline report contains no records")

    baseline_trade_dates = {record.trade_date for record in baseline_records}
    if baseline_trade_dates != {schema.trade_date}:
        raise ReconciliationError(
            "Source baseline trade dates do not match ODS schema: "
            f"baseline={sorted(baseline_trade_dates)}, "
            f"schema={schema.trade_date!r}"
        )

    root = Path(ods_root)

    if not root.is_dir():
        raise ReconciliationError(f"ODS root does not exist: {root}")

    ods_by_key: dict[tuple[str, str], Path] = {}
    orphan_ods: list[tuple[str, str, str, Path]] = []
    discovered_ods = sorted(root.rglob("*.parquet"))
    discovered_ods_count = len(discovered_ods)

    for ods_path in discovered_ods:
        relative_parts = ods_path.relative_to(root).parts

        if len(relative_parts) != 3:
            orphan_ods.append((schema.trade_date, ods_path.parent.name, ods_path.stem, ods_path))
            continue

        partition_name, data_type, _filename = relative_parts

        if not partition_name.startswith("trade_date="):
            orphan_ods.append((schema.trade_date, data_type, ods_path.stem, ods_path))
            continue

        file_trade_date = partition_name.removeprefix("trade_date=")

        if file_trade_date != schema.trade_date or data_type not in schema.datasets:
            orphan_ods.append((file_trade_date, data_type, ods_path.stem, ods_path))
            continue

        key = (ods_path.stem, data_type)
        if key in ods_by_key:
            raise ReconciliationError(f"Duplicate ODS file for key: {key}")
        ods_by_key[key] = ods_path

    results: list[ReconciliationResult] = []

    for baseline in baseline_records:
        key = (baseline.security_code, baseline.data_type)
        ods_path = ods_by_key.pop(key, None)

        if baseline.source_status != "SUCCESS":
            results.append(
                ReconciliationResult(
                    trade_date=baseline.trade_date,
                    security_code=baseline.security_code,
                    data_type=baseline.data_type,
                    source_path=baseline.relative_path,
                    ods_path=str(ods_path) if ods_path else "",
                    expected_rows=baseline.expected_rows,
                    actual_rows=None,
                    status="SOURCE_FAILED",
                    error=f"Source baseline status: {baseline.source_status}",
                )
            )
        elif ods_path is None:
            results.append(
                ReconciliationResult(
                    trade_date=baseline.trade_date,
                    security_code=baseline.security_code,
                    data_type=baseline.data_type,
                    source_path=baseline.relative_path,
                    ods_path="",
                    expected_rows=baseline.expected_rows,
                    actual_rows=None,
                    status="MISSING_ODS",
                    error="No matching ODS Parquet file",
                )
            )
        else:
            results.append(_inspect_ods_file(ods_path, baseline, schema))

    for trade_date, data_type, security_code, path in orphan_ods:
        results.append(
            ReconciliationResult(
                trade_date=trade_date,
                security_code=security_code,
                data_type=data_type,
                source_path="",
                ods_path=str(path),
                expected_rows=None,
                actual_rows=None,
                status="ODS_ORPHAN",
                error="ODS file has an unexpected partition or directory layout",
            )
        )

    for (security_code, data_type), path in sorted(ods_by_key.items()):
        results.append(
            ReconciliationResult(
                trade_date=schema.trade_date,
                security_code=security_code,
                data_type=data_type,
                source_path="",
                ods_path=str(path),
                expected_rows=None,
                actual_rows=None,
                status="ODS_ORPHAN",
                error="ODS file has no matching source baseline",
            )
        )

    counts = Counter(result.status for result in results)
    summary = ReconciliationSummary(
        generated_at=datetime.now(UTC).isoformat(),
        source_file_count=len(baseline_records),
        ods_file_count=discovered_ods_count,
        result_count=len(results),
        status_counts=dict(sorted(counts.items())),
    )

    return results, summary


def write_reconciliation_reports(
    results: list[ReconciliationResult],
    summary: ReconciliationSummary,
    output_dir: str | Path,
) -> tuple[Path, Path]:
    """Write detailed CSV and aggregate JSON reports."""
    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)

    csv_path = directory / "ods_reconciliation.csv"
    json_path = directory / "ods_reconciliation_summary.json"

    fields = list(ReconciliationResult.__dataclass_fields__)

    with csv_path.open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        writer.writerows(asdict(result) for result in results)

    json_path.write_text(
        json.dumps(asdict(summary), ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )

    return csv_path, json_path
