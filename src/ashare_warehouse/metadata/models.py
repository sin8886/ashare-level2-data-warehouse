"""Immutable metadata models for ODS ingestion batches and source files."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime
from enum import StrEnum

_SHA256_PATTERN = re.compile(r"^[0-9a-fA-F]{64}$")
_SCHEMA_VERSION_PATTERN = re.compile(r"^\d+\.\d+\.\d+$")

_ALLOWED_DATA_TYPES = {
    "market_snapshot",
    "tick_trade",
    "tick_order",
}


class MetadataError(ValueError):
    """Raised when ODS ingestion metadata is invalid."""


class BatchStatus(StrEnum):
    """Lifecycle states of an ODS ingestion batch."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    PARTIAL_SUCCESS = "PARTIAL_SUCCESS"
    FAILED = "FAILED"


class FileStatus(StrEnum):
    """Lifecycle states of an individual source file."""

    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


def _require_non_empty_string(value: str, field_name: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise MetadataError(f"{field_name} must be a non-empty string")


def _require_non_negative_integer(value: int, field_name: str) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise MetadataError(f"{field_name} must be a non-negative integer")


def _require_aware_datetime(
    value: datetime | None,
    field_name: str,
    *,
    optional: bool = False,
) -> None:
    if value is None and optional:
        return

    if not isinstance(value, datetime):
        raise MetadataError(f"{field_name} must be a datetime")

    if value.tzinfo is None or value.utcoffset() is None:
        raise MetadataError(f"{field_name} must be timezone-aware")


def _require_trade_date(value: str) -> None:
    _require_non_empty_string(value, "trade_date")

    if not re.fullmatch(r"\d{8}", value):
        raise MetadataError("trade_date must use YYYYMMDD format")

    try:
        date.fromisoformat(f"{value[:4]}-{value[4:6]}-{value[6:]}")
    except ValueError as exc:
        raise MetadataError("trade_date must be a valid calendar date") from exc


@dataclass(frozen=True, slots=True)
class BatchMetadata:
    """Immutable metadata describing one ODS ingestion batch."""

    batch_id: str
    start_time: datetime
    end_time: datetime | None
    status: BatchStatus
    total_files: int
    successful_files: int
    failed_files: int
    total_rows: int
    error_summary: str | None = None

    def __post_init__(self) -> None:
        _require_non_empty_string(self.batch_id, "batch_id")
        _require_aware_datetime(self.start_time, "start_time")
        _require_aware_datetime(self.end_time, "end_time", optional=True)

        if not isinstance(self.status, BatchStatus):
            raise MetadataError("status must be a BatchStatus")

        for field_name in (
            "total_files",
            "successful_files",
            "failed_files",
            "total_rows",
        ):
            _require_non_negative_integer(
                getattr(self, field_name),
                field_name,
            )

        if self.successful_files + self.failed_files > self.total_files:
            raise MetadataError(
                "successful_files + failed_files cannot exceed total_files"
            )

        if self.end_time is not None and self.end_time < self.start_time:
            raise MetadataError("end_time cannot be earlier than start_time")

        if self.status == BatchStatus.PENDING:
            if self.end_time is not None:
                raise MetadataError("PENDING batch cannot have end_time")
            if self.successful_files or self.failed_files or self.total_rows:
                raise MetadataError("PENDING batch cannot contain processing results")

        if self.status == BatchStatus.RUNNING and self.end_time is not None:
            raise MetadataError("RUNNING batch cannot have end_time")

        if self.status == BatchStatus.SUCCESS:
            if self.end_time is None:
                raise MetadataError("SUCCESS batch must have end_time")
            if self.successful_files != self.total_files or self.failed_files != 0:
                raise MetadataError(
                    "SUCCESS batch requires all files to succeed"
                )

        if self.status == BatchStatus.PARTIAL_SUCCESS:
            if self.end_time is None:
                raise MetadataError("PARTIAL_SUCCESS batch must have end_time")
            if not self.successful_files or not self.failed_files:
                raise MetadataError(
                    "PARTIAL_SUCCESS batch requires both successful and failed files"
                )
            if self.successful_files + self.failed_files != self.total_files:
                raise MetadataError(
                    "PARTIAL_SUCCESS batch requires all files to be accounted for"
                )

        if self.status == BatchStatus.FAILED:
            if self.end_time is None:
                raise MetadataError("FAILED batch must have end_time")
            if self.successful_files != 0:
                raise MetadataError("FAILED batch cannot contain successful files")
            if self.total_files > 0 and self.failed_files != self.total_files:
                raise MetadataError("FAILED batch requires all files to have failed")


@dataclass(frozen=True, slots=True)
class FileMetadata:
    """Immutable metadata describing one source CSV and its ODS output."""

    source_file_id: str
    batch_id: str
    source_file_path: str
    source_file_size_bytes: int
    source_sha256: str | None
    trade_date: str
    security_code: str
    data_type: str
    ods_file_path: str | None
    row_count: int | None
    column_count: int
    schema_version: str
    status: FileStatus
    error_message: str | None = None
    ingestion_timestamp: datetime | None = None

    def __post_init__(self) -> None:
        for field_name in (
            "source_file_id",
            "batch_id",
            "source_file_path",
            "security_code",
            "schema_version",
        ):
            _require_non_empty_string(
                getattr(self, field_name),
                field_name,
            )

        _require_trade_date(self.trade_date)

        if self.data_type not in _ALLOWED_DATA_TYPES:
            raise MetadataError(
                f"data_type must be one of {sorted(_ALLOWED_DATA_TYPES)}"
            )

        _require_non_negative_integer(
            self.source_file_size_bytes,
            "source_file_size_bytes",
        )
        _require_non_negative_integer(self.column_count, "column_count")

        if self.column_count == 0:
            raise MetadataError("column_count must be greater than zero")

        if self.row_count is not None:
            _require_non_negative_integer(self.row_count, "row_count")

        if self.source_sha256 is not None:
            if (
                not isinstance(self.source_sha256, str)
                or not _SHA256_PATTERN.fullmatch(self.source_sha256)
            ):
                raise MetadataError(
                    "source_sha256 must be a 64-character hexadecimal string"
                )

        if not _SCHEMA_VERSION_PATTERN.fullmatch(self.schema_version):
            raise MetadataError(
                "schema_version must use MAJOR.MINOR.PATCH format"
            )

        if not isinstance(self.status, FileStatus):
            raise MetadataError("status must be a FileStatus")

        _require_aware_datetime(
            self.ingestion_timestamp,
            "ingestion_timestamp",
            optional=True,
        )

        if self.ods_file_path is not None:
            _require_non_empty_string(self.ods_file_path, "ods_file_path")

        if self.error_message is not None:
            _require_non_empty_string(self.error_message, "error_message")

        if self.status == FileStatus.SUCCESS:
            required_success_fields = {
                "source_sha256": self.source_sha256,
                "ods_file_path": self.ods_file_path,
                "row_count": self.row_count,
                "ingestion_timestamp": self.ingestion_timestamp,
            }
            missing = [
                field_name
                for field_name, value in required_success_fields.items()
                if value is None
            ]
            if missing:
                raise MetadataError(
                    f"SUCCESS file is missing required fields: {missing}"
                )

        if self.status == FileStatus.FAILED and self.error_message is None:
            raise MetadataError("FAILED file must have error_message")
