from dataclasses import FrozenInstanceError
from datetime import UTC, datetime, timedelta

import pytest

from ashare_warehouse.metadata.models import (
    BatchMetadata,
    BatchStatus,
    FileMetadata,
    FileStatus,
    MetadataError,
)

UTC = UTC
START_TIME = datetime(2026, 10, 30, 1, 0, tzinfo=UTC)
END_TIME = START_TIME + timedelta(minutes=10)


def make_batch(**overrides):
    values = {
        "batch_id": "batch-001",
        "start_time": START_TIME,
        "end_time": None,
        "status": BatchStatus.PENDING,
        "total_files": 3,
        "successful_files": 0,
        "failed_files": 0,
        "total_rows": 0,
        "error_summary": None,
    }
    values.update(overrides)
    return BatchMetadata(**values)


def make_file(**overrides):
    values = {
        "source_file_id": "source-001",
        "batch_id": "batch-001",
        "source_file_path": "raw/20261030/600000/行情.csv",
        "source_file_size_bytes": 1024,
        "source_sha256": None,
        "trade_date": "20261030",
        "security_code": "SH.600000",
        "data_type": "market_snapshot",
        "ods_file_path": None,
        "row_count": None,
        "column_count": 67,
        "schema_version": "1.0.0",
        "status": FileStatus.PENDING,
        "error_message": None,
        "ingestion_timestamp": None,
    }
    values.update(overrides)
    return FileMetadata(**values)


def test_status_enums_are_string_enums():
    assert BatchStatus.SUCCESS == "SUCCESS"
    assert FileStatus.SUCCESS == "SUCCESS"


def test_valid_pending_batch():
    batch = make_batch()

    assert batch.status == BatchStatus.PENDING
    assert batch.end_time is None
    assert batch.total_files == 3


def test_valid_success_batch():
    batch = make_batch(
        end_time=END_TIME,
        status=BatchStatus.SUCCESS,
        successful_files=3,
        total_rows=1000,
    )

    assert batch.successful_files == 3
    assert batch.total_rows == 1000


def test_valid_partial_success_batch():
    batch = make_batch(
        end_time=END_TIME,
        status=BatchStatus.PARTIAL_SUCCESS,
        successful_files=2,
        failed_files=1,
        total_rows=800,
        error_summary="One source file failed",
    )

    assert batch.status == BatchStatus.PARTIAL_SUCCESS
    assert batch.successful_files + batch.failed_files == batch.total_files


def test_valid_failed_batch():
    batch = make_batch(
        end_time=END_TIME,
        status=BatchStatus.FAILED,
        failed_files=3,
        error_summary="All source files failed",
    )

    assert batch.status == BatchStatus.FAILED
    assert batch.failed_files == 3


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"batch_id": ""}, "batch_id"),
        ({"total_files": -1}, "total_files"),
        ({"successful_files": -1}, "successful_files"),
        ({"failed_files": -1}, "failed_files"),
        ({"total_rows": -1}, "total_rows"),
        ({"total_rows": True}, "total_rows"),
        (
            {"successful_files": 2, "failed_files": 2},
            "cannot exceed total_files",
        ),
        (
            {"start_time": datetime(2026, 10, 30, 1, 0)},
            "timezone-aware",
        ),
        (
            {"end_time": datetime(2026, 10, 30, 2, 0)},
            "timezone-aware",
        ),
        (
            {"end_time": START_TIME - timedelta(seconds=1)},
            "earlier than start_time",
        ),
        (
            {"end_time": END_TIME},
            "PENDING batch cannot have end_time",
        ),
        (
            {"total_rows": 1},
            "PENDING batch cannot contain processing results",
        ),
        (
            {"status": BatchStatus.RUNNING, "end_time": END_TIME},
            "RUNNING batch cannot have end_time",
        ),
        (
            {
                "status": BatchStatus.SUCCESS,
                "end_time": END_TIME,
                "successful_files": 2,
                "failed_files": 1,
            },
            "SUCCESS batch requires all files to succeed",
        ),
        (
            {
                "status": BatchStatus.PARTIAL_SUCCESS,
                "end_time": END_TIME,
                "successful_files": 3,
            },
            "PARTIAL_SUCCESS batch requires both",
        ),
        (
            {
                "status": BatchStatus.FAILED,
                "end_time": END_TIME,
                "failed_files": 2,
            },
            "FAILED batch requires all files",
        ),
    ],
)
def test_invalid_batch_metadata_is_rejected(overrides, message):
    with pytest.raises(MetadataError, match=message):
        make_batch(**overrides)


def test_valid_pending_file():
    file_metadata = make_file()

    assert file_metadata.status == FileStatus.PENDING
    assert file_metadata.source_sha256 is None
    assert file_metadata.row_count is None


def test_valid_success_file():
    file_metadata = make_file(
        source_sha256="a" * 64,
        ods_file_path="data/ods/trade_date=20261030/market_snapshot/SH.600000.parquet",
        row_count=50000,
        status=FileStatus.SUCCESS,
        ingestion_timestamp=END_TIME,
    )

    assert file_metadata.status == FileStatus.SUCCESS
    assert file_metadata.row_count == 50000
    assert len(file_metadata.source_sha256) == 64


def test_valid_failed_file():
    file_metadata = make_file(
        status=FileStatus.FAILED,
        error_message="Invalid CSV encoding",
    )

    assert file_metadata.status == FileStatus.FAILED
    assert file_metadata.error_message == "Invalid CSV encoding"


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"source_file_id": ""}, "source_file_id"),
        ({"batch_id": ""}, "batch_id"),
        ({"source_file_path": ""}, "source_file_path"),
        ({"source_file_size_bytes": -1}, "source_file_size_bytes"),
        ({"source_file_size_bytes": True}, "source_file_size_bytes"),
        ({"column_count": -1}, "column_count"),
        ({"column_count": 0}, "column_count"),
        ({"row_count": -1}, "row_count"),
        ({"trade_date": "20261301"}, "valid calendar date"),
        ({"trade_date": "2026-10-30"}, "YYYYMMDD"),
        ({"data_type": "unknown"}, "data_type"),
        ({"schema_version": "1.0"}, "schema_version"),
        ({"source_sha256": "abc123"}, "source_sha256"),
        ({"source_sha256": "g" * 64}, "source_sha256"),
        (
            {"ingestion_timestamp": datetime(2026, 10, 30, 1, 0)},
            "timezone-aware",
        ),
        (
            {
                "status": FileStatus.SUCCESS,
                "source_sha256": "a" * 64,
                "ods_file_path": "data/output.parquet",
                "row_count": 100,
            },
            "ingestion_timestamp",
        ),
        (
            {"status": FileStatus.FAILED},
            "error_message",
        ),
    ],
)
def test_invalid_file_metadata_is_rejected(overrides, message):
    with pytest.raises(MetadataError, match=message):
        make_file(**overrides)


def test_metadata_models_are_immutable():
    batch = make_batch()
    file_metadata = make_file()

    with pytest.raises(FrozenInstanceError):
        batch.batch_id = "modified"

    with pytest.raises(FrozenInstanceError):
        file_metadata.security_code = "SH.600001"
