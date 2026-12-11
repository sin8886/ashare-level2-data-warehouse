from datetime import UTC, datetime
from pathlib import Path

import pytest

from ashare_warehouse.ingestion.state import (
    IngestionStateError,
    IngestionStateStore,
)
from ashare_warehouse.metadata.models import FileMetadata, FileStatus


def test_state_store_initializes_database(tmp_path: Path):
    db_path = tmp_path / "state" / "ingestion.sqlite3"

    store = IngestionStateStore(db_path)

    assert db_path.exists()
    assert store.get("task-001") is None


def test_register_creates_pending_task(tmp_path: Path):
    store = IngestionStateStore(tmp_path / "ingestion.sqlite3")
    source_path = tmp_path / "source.csv"

    store.register(
        task_key="task-001",
        source_path=source_path,
        source_size_bytes=1024,
        source_mtime_ns=123456,
        schema_version="1.0.0",
    )

    task = store.get("task-001")

    assert task is not None
    assert task["status"] == FileStatus.PENDING.value
    assert task["source_path"] == str(source_path.resolve())
    assert task["source_size_bytes"] == 1024
    assert task["source_mtime_ns"] == 123456
    assert task["schema_version"] == "1.0.0"


def test_register_same_fingerprint_preserves_existing_state(tmp_path: Path):
    store = IngestionStateStore(tmp_path / "ingestion.sqlite3")
    source_path = tmp_path / "source.csv"

    register_args = {
        "task_key": "task-001",
        "source_path": source_path,
        "source_size_bytes": 1024,
        "source_mtime_ns": 123456,
        "schema_version": "1.0.0",
    }

    store.register(**register_args)
    store.mark_processing("task-001")
    store.register(**register_args)

    task = store.get("task-001")

    assert task is not None
    assert task["status"] == FileStatus.PROCESSING.value


def test_register_changed_fingerprint_resets_task(tmp_path: Path):
    store = IngestionStateStore(tmp_path / "state.sqlite3")
    source = tmp_path / "source.csv"
    store.register(
        task_key="task-001",
        source_path=source,
        source_size_bytes=1024,
        source_mtime_ns=123,
        schema_version="1.0.0",
    )
    store.mark_processing("task-001")
    store.mark_failed("task-001", "Temporary failure")
    store.register(
        task_key="task-001",
        source_path=source,
        source_size_bytes=2048,
        source_mtime_ns=123,
        schema_version="1.0.0",
    )

    task = store.get("task-001")
    assert task is not None
    assert task["status"] == FileStatus.PENDING.value
    assert task["source_size_bytes"] == 2048
    assert task["error_message"] is None


def test_register_changed_fingerprint_rejects_processing_task(tmp_path: Path):
    store = IngestionStateStore(tmp_path / "state.sqlite3")
    source = tmp_path / "source.csv"

    store.register(
        task_key="task-001",
        source_path=source,
        source_size_bytes=1024,
        source_mtime_ns=123,
        schema_version="1.0.0",
    )
    store.mark_processing("task-001")

    with pytest.raises(IngestionStateError, match="PROCESSING"):
        store.register(
            task_key="task-001",
            source_path=source,
            source_size_bytes=2048,
            source_mtime_ns=123,
            schema_version="1.0.0",
        )

    task = store.get("task-001")
    assert task is not None
    assert task["status"] == FileStatus.PROCESSING.value
    assert task["source_size_bytes"] == 1024


def test_mark_processing_transitions_pending_to_processing(tmp_path: Path):
    store = IngestionStateStore(tmp_path / "state.sqlite3")
    source = tmp_path / "source.csv"

    store.register(
        task_key="task-001",
        source_path=source,
        source_size_bytes=1024,
        source_mtime_ns=123,
        schema_version="1.0.0",
    )

    store.mark_processing("task-001")

    task = store.get("task-001")
    assert task is not None
    assert task["status"] == FileStatus.PROCESSING.value


def test_mark_processing_rejects_invalid_transition(tmp_path: Path):
    store = IngestionStateStore(tmp_path / "state.sqlite3")
    source = tmp_path / "source.csv"

    store.register(
        task_key="task-001",
        source_path=source,
        source_size_bytes=1024,
        source_mtime_ns=123,
        schema_version="1.0.0",
    )
    store.mark_processing("task-001")

    with pytest.raises(IngestionStateError):
        store.mark_processing("task-001")

    task = store.get("task-001")
    assert task is not None
    assert task["status"] == FileStatus.PROCESSING.value


def test_failed_task_can_be_retried(tmp_path: Path):
    store = IngestionStateStore(tmp_path / "state.sqlite3")
    source = tmp_path / "source.csv"

    store.register(
        task_key="task-001",
        source_path=source,
        source_size_bytes=1024,
        source_mtime_ns=123,
        schema_version="1.0.0",
    )
    store.mark_processing("task-001")
    store.mark_failed("task-001", "Temporary failure")

    failed_task = store.get("task-001")
    assert failed_task is not None
    assert failed_task["status"] == FileStatus.FAILED.value
    assert failed_task["error_message"] == "Temporary failure"

    store.mark_processing("task-001")

    retried_task = store.get("task-001")
    assert retried_task is not None
    assert retried_task["status"] == FileStatus.PROCESSING.value


def test_mark_success_persists_metadata(tmp_path: Path):
    store = IngestionStateStore(tmp_path / "state.sqlite3")
    source = tmp_path / "source.csv"
    output = tmp_path / "output.parquet"

    store.register(
        task_key="task-001",
        source_path=source,
        source_size_bytes=1024,
        source_mtime_ns=123,
        schema_version="1.0.0",
    )
    store.mark_processing("task-001")

    metadata = FileMetadata(
        source_file_id="a" * 64,
        batch_id="batch-001",
        source_file_path=str(source.resolve()),
        source_file_size_bytes=1024,
        source_sha256="b" * 64,
        trade_date="20261030",
        security_code="000001.SZ",
        data_type="market_snapshot",
        ods_file_path=str(output),
        row_count=100,
        column_count=67,
        schema_version="1.0.0",
        status=FileStatus.SUCCESS,
        ingestion_timestamp=datetime.now(UTC),
    )

    store.mark_success("task-001", metadata)

    task = store.get("task-001")
    assert task is not None
    assert task["status"] == FileStatus.SUCCESS.value
    assert task["source_file_id"] == "a" * 64
    assert task["source_sha256"] == "b" * 64
    assert task["output_path"] == str(output)
    assert task["row_count"] == 100
    assert task["error_message"] is None


def test_mark_success_rejects_mismatched_source_path(tmp_path: Path):
    store = IngestionStateStore(tmp_path / "state.sqlite3")
    source = tmp_path / "source.csv"
    other_source = tmp_path / "other.csv"

    store.register(
        task_key="task-001",
        source_path=source,
        source_size_bytes=1024,
        source_mtime_ns=123,
        schema_version="1.0.0",
    )
    store.mark_processing("task-001")

    metadata = FileMetadata(
        source_file_id="a" * 64,
        batch_id="batch-001",
        source_file_path=str(other_source.resolve()),
        source_file_size_bytes=1024,
        source_sha256="b" * 64,
        trade_date="20261030",
        security_code="000001.SZ",
        data_type="market_snapshot",
        ods_file_path=str(tmp_path / "output.parquet"),
        row_count=100,
        column_count=67,
        schema_version="1.0.0",
        status=FileStatus.SUCCESS,
        ingestion_timestamp=datetime.now(UTC),
    )

    with pytest.raises(IngestionStateError, match="source_file_path"):
        store.mark_success("task-001", metadata)

    task = store.get("task-001")
    assert task is not None
    assert task["status"] == FileStatus.PROCESSING.value


def test_mark_success_rejects_mismatched_schema_version(tmp_path: Path):
    store = IngestionStateStore(tmp_path / "state.sqlite3")
    source = tmp_path / "source.csv"

    store.register(
        task_key="task-001",
        source_path=source,
        source_size_bytes=1024,
        source_mtime_ns=123,
        schema_version="1.0.0",
    )
    store.mark_processing("task-001")

    metadata = FileMetadata(
        source_file_id="a" * 64,
        batch_id="batch-001",
        source_file_path=str(source.resolve()),
        source_file_size_bytes=1024,
        source_sha256="b" * 64,
        trade_date="20261030",
        security_code="000001.SZ",
        data_type="market_snapshot",
        ods_file_path=str(tmp_path / "output.parquet"),
        row_count=100,
        column_count=67,
        schema_version="2.0.0",
        status=FileStatus.SUCCESS,
        ingestion_timestamp=datetime.now(UTC),
    )

    with pytest.raises(IngestionStateError, match="schema_version"):
        store.mark_success("task-001", metadata)

    task = store.get("task-001")
    assert task is not None
    assert task["status"] == FileStatus.PROCESSING.value


def test_mark_success_rejects_unknown_task(tmp_path: Path):
    store = IngestionStateStore(tmp_path / "state.sqlite3")
    source = tmp_path / "source.csv"

    metadata = FileMetadata(
        source_file_id="a" * 64,
        batch_id="batch-001",
        source_file_path=str(source.resolve()),
        source_file_size_bytes=1024,
        source_sha256="b" * 64,
        trade_date="20261030",
        security_code="000001.SZ",
        data_type="market_snapshot",
        ods_file_path=str(tmp_path / "output.parquet"),
        row_count=100,
        column_count=67,
        schema_version="1.0.0",
        status=FileStatus.SUCCESS,
        ingestion_timestamp=datetime.now(UTC),
    )

    with pytest.raises(IngestionStateError, match="does not exist"):
        store.mark_success("unknown-task", metadata)

    assert store.get("unknown-task") is None


def test_recover_interrupted_task_marks_only_selected_task_failed(
    tmp_path: Path,
):
    store = IngestionStateStore(tmp_path / "state.sqlite3")

    for task_key in ("task-001", "task-002"):
        store.register(
            task_key=task_key,
            source_path=tmp_path / f"{task_key}.csv",
            source_size_bytes=1024,
            source_mtime_ns=123,
            schema_version="1.0.0",
        )
        store.mark_processing(task_key)

    store.recover_interrupted_tasks("task-001")

    recovered = store.get("task-001")
    untouched = store.get("task-002")

    assert recovered is not None
    assert recovered["status"] == FileStatus.FAILED.value
    assert "Interrupted" in recovered["error_message"]

    assert untouched is not None
    assert untouched["status"] == FileStatus.PROCESSING.value


def test_recover_interrupted_task_rejects_pending_task(
    tmp_path: Path,
):
    store = IngestionStateStore(tmp_path / "state.sqlite3")
    store.register(
        task_key="task-001",
        source_path=tmp_path / "source.csv",
        source_size_bytes=1024,
        source_mtime_ns=123,
        schema_version="1.0.0",
    )

    with pytest.raises(IngestionStateError, match="not PROCESSING"):
        store.recover_interrupted_tasks("task-001")

    task = store.get("task-001")
    assert task is not None
    assert task["status"] == FileStatus.PENDING.value


def test_recover_interrupted_task_rejects_unknown_task(
    tmp_path: Path,
):
    store = IngestionStateStore(tmp_path / "state.sqlite3")

    with pytest.raises(IngestionStateError, match="does not exist"):
        store.recover_interrupted_tasks("unknown-task")

    assert store.get("unknown-task") is None


@pytest.mark.parametrize("error_message", [None, "", "   ", 123])
def test_mark_failed_rejects_invalid_error_message(
    tmp_path: Path,
    error_message: object,
):
    store = IngestionStateStore(tmp_path / "state.sqlite3")

    with pytest.raises(ValueError, match="non-empty string"):
        store.mark_failed("task-001", error_message)


def test_mark_failed_rejects_already_failed_task(tmp_path: Path):
    store = IngestionStateStore(tmp_path / "state.sqlite3")
    source = tmp_path / "source.csv"
    store.register(
        task_key="task-001",
        source_path=source,
        source_size_bytes=1024,
        source_mtime_ns=123,
        schema_version="1.0.0",
    )
    store.mark_processing("task-001")
    store.mark_failed("task-001", "First failure")
    with pytest.raises(IngestionStateError, match="Invalid state transition"):
        store.mark_failed("task-001", "Second failure")
    task = store.get("task-001")
    assert task is not None
    assert task["status"] == FileStatus.FAILED.value
    assert task["error_message"] == "First failure"


def test_mark_success_rejects_mismatched_source_file_size(
    tmp_path: Path,
):
    store = IngestionStateStore(tmp_path / "state.sqlite3")
    source = tmp_path / "source.csv"

    store.register(
        task_key="task-001",
        source_path=source,
        source_size_bytes=1024,
        source_mtime_ns=123,
        schema_version="1.0.0",
    )
    store.mark_processing("task-001")

    metadata = FileMetadata(
        source_file_id="a" * 64,
        batch_id="batch-001",
        source_file_path=str(source.resolve()),
        source_file_size_bytes=2048,
        source_sha256="b" * 64,
        trade_date="20261030",
        security_code="000001.SZ",
        data_type="market_snapshot",
        ods_file_path=str(tmp_path / "output.parquet"),
        row_count=100,
        column_count=67,
        schema_version="1.0.0",
        status=FileStatus.SUCCESS,
        ingestion_timestamp=datetime.now(UTC),
    )

    with pytest.raises(IngestionStateError, match="source_file_size_bytes"):
        store.mark_success("task-001", metadata)

    task = store.get("task-001")
    assert task is not None
    assert task["status"] == FileStatus.PROCESSING.value
