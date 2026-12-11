import csv
from pathlib import Path

import pytest

from ashare_warehouse.ingestion.service import OdsIngestionService
from ashare_warehouse.ingestion.state import IngestionStateStore
from ashare_warehouse.metadata.models import FileStatus
from ashare_warehouse.ods.schema import load_ods_schema

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MAPPING_PATH = PROJECT_ROOT / "configs" / "schema" / "field_mapping.yaml"


@pytest.fixture
def ods_schema():
    return load_ods_schema(MAPPING_PATH)


def create_source_csv(tmp_path: Path, dataset) -> Path:
    security_dir = tmp_path / "000001.SZ"
    security_dir.mkdir(parents=True, exist_ok=True)
    source_path = security_dir / dataset.source_file
    header = [field.source_name for field in dataset.fields]
    rows = [
        [f"row1_{index}" for index in range(dataset.expected_column_count)],
        [f"row2_{index}" for index in range(dataset.expected_column_count)],
    ]

    with source_path.open("w", encoding="gb18030", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(header)
        writer.writerows(rows)

    return source_path


def test_build_task_key_is_stable_and_schema_specific(tmp_path: Path):
    source_path = tmp_path / "source.csv"

    first = OdsIngestionService.build_task_key(source_path, "1.0.0")
    second = OdsIngestionService.build_task_key(source_path, "1.0.0")
    different_schema = OdsIngestionService.build_task_key(
        source_path,
        "2.0.0",
    )

    assert first == second
    assert first != different_schema
    assert len(first) == 64


def test_register_source_creates_pending_task(tmp_path: Path):
    source_path = tmp_path / "source.csv"
    source_path.write_text("id,value\n1,test\n", encoding="utf-8")

    store = IngestionStateStore(tmp_path / "state.sqlite3")
    service = OdsIngestionService(store)

    task_key, record = service.register_source(
        source_path,
        "1.0.0",
    )

    source_stat = source_path.stat()

    assert record["status"] == FileStatus.PENDING.value
    assert record["source_path"] == str(source_path.resolve())
    assert record["source_size_bytes"] == source_stat.st_size
    assert record["source_mtime_ns"] == source_stat.st_mtime_ns
    assert record["schema_version"] == "1.0.0"
    assert store.get(task_key) == record


def test_ingest_success_records_state_and_publishes_parquet(
    tmp_path: Path,
    ods_schema,
):
    from ashare_warehouse.ods.config import OdsConversionConfig

    dataset = ods_schema.datasets["tick_trade"]
    source_path = create_source_csv(tmp_path, dataset)
    output_path = (
        tmp_path
        / "ods"
        / f"trade_date={ods_schema.trade_date}"
        / "tick_trade"
        / "000001.SZ.parquet"
    )

    store = IngestionStateStore(tmp_path / "state.sqlite3")
    service = OdsIngestionService(store)

    metadata = service.ingest(
        source_path=source_path,
        output_path=output_path,
        ods_schema=ods_schema,
        data_type="tick_trade",
        batch_id="service-test-batch",
        config=OdsConversionConfig(),
    )

    task_key = service.build_task_key(
        source_path,
        ods_schema.schema_version,
    )
    record = store.get(task_key)

    assert metadata.status == FileStatus.SUCCESS
    assert output_path.is_file()
    assert record["status"] == FileStatus.SUCCESS.value
    assert record["source_file_id"] == metadata.source_file_id
    assert record["source_sha256"] == metadata.source_sha256
    assert record["output_path"] == str(output_path)
    assert record["row_count"] == metadata.row_count


def test_ingest_failure_records_failed_state(
    tmp_path: Path,
    ods_schema,
    monkeypatch,
):
    import ashare_warehouse.ods.converter as converter_module

    dataset = ods_schema.datasets["tick_trade"]
    source_path = create_source_csv(tmp_path, dataset)
    output_path = tmp_path / "ods" / "000001.SZ.parquet"

    store = IngestionStateStore(tmp_path / "state.sqlite3")
    service = OdsIngestionService(store)

    def fail_conversion(*args, **kwargs):
        raise RuntimeError("simulated conversion failure")

    monkeypatch.setattr(
        converter_module,
        "convert_csv_to_parquet",
        fail_conversion,
    )

    with pytest.raises(RuntimeError, match="simulated conversion failure"):
        service.ingest(
            source_path=source_path,
            output_path=output_path,
            ods_schema=ods_schema,
            data_type="tick_trade",
            batch_id="service-failure-test",
            config=__import__(
                "ashare_warehouse.ods.config",
                fromlist=["OdsConversionConfig"],
            ).OdsConversionConfig(),
        )

    task_key = service.build_task_key(
        source_path,
        ods_schema.schema_version,
    )
    record = store.get(task_key)

    assert record["status"] == FileStatus.FAILED.value
    assert record["error_message"] == "simulated conversion failure"
    assert not output_path.exists()


def test_ingest_retries_failed_task_successfully(
    tmp_path: Path,
    ods_schema,
    monkeypatch,
):
    import ashare_warehouse.ods.converter as converter_module
    from ashare_warehouse.ods.config import OdsConversionConfig

    dataset = ods_schema.datasets["tick_trade"]
    source_path = create_source_csv(tmp_path, dataset)
    output_path = tmp_path / "ods" / "000001.SZ.parquet"

    store = IngestionStateStore(tmp_path / "state.sqlite3")
    service = OdsIngestionService(store)
    original_converter = converter_module.convert_csv_to_parquet

    def fail_conversion(*args, **kwargs):
        raise RuntimeError("first attempt failed")

    monkeypatch.setattr(
        converter_module,
        "convert_csv_to_parquet",
        fail_conversion,
    )

    arguments = {
        "source_path": source_path,
        "output_path": output_path,
        "ods_schema": ods_schema,
        "data_type": "tick_trade",
        "batch_id": "service-retry-test",
        "config": OdsConversionConfig(),
    }

    with pytest.raises(RuntimeError, match="first attempt failed"):
        service.ingest(**arguments)

    task_key = service.build_task_key(
        source_path,
        ods_schema.schema_version,
    )
    assert store.get(task_key)["status"] == FileStatus.FAILED.value

    monkeypatch.setattr(
        converter_module,
        "convert_csv_to_parquet",
        original_converter,
    )

    metadata = service.ingest(**arguments)
    record = store.get(task_key)

    assert metadata.status == FileStatus.SUCCESS
    assert output_path.is_file()
    assert record["status"] == FileStatus.SUCCESS.value
    assert record["source_file_id"] == metadata.source_file_id
    assert record["source_sha256"] == metadata.source_sha256
    assert record["row_count"] == metadata.row_count


def test_recovered_interrupted_task_can_be_retried(
    tmp_path: Path,
    ods_schema,
):
    from ashare_warehouse.ods.config import OdsConversionConfig

    dataset = ods_schema.datasets["tick_trade"]
    source_path = create_source_csv(tmp_path, dataset)
    output_path = tmp_path / "ods" / "000001.SZ.parquet"

    store = IngestionStateStore(tmp_path / "state.sqlite3")
    service = OdsIngestionService(store)

    task_key, _ = service.register_source(
        source_path,
        ods_schema.schema_version,
    )

    store.mark_processing(task_key)
    store.recover_interrupted_tasks(task_key)

    assert store.get(task_key)["status"] == FileStatus.FAILED.value

    metadata = service.ingest(
        source_path=source_path,
        output_path=output_path,
        ods_schema=ods_schema,
        data_type="tick_trade",
        batch_id="recovery-retry-test",
        config=OdsConversionConfig(),
    )

    record = store.get(task_key)

    assert metadata.status == FileStatus.SUCCESS
    assert output_path.is_file()
    assert record["status"] == FileStatus.SUCCESS.value
    assert record["source_file_id"] == metadata.source_file_id


def test_ingest_skips_valid_successful_output(
    tmp_path: Path,
    ods_schema,
    monkeypatch,
):
    import ashare_warehouse.ods.converter as converter_module
    from ashare_warehouse.ods.config import OdsConversionConfig

    dataset = ods_schema.datasets["tick_trade"]
    source_path = create_source_csv(tmp_path, dataset)
    output_path = tmp_path / "ods" / "000001.SZ.parquet"

    store = IngestionStateStore(tmp_path / "state.sqlite3")
    service = OdsIngestionService(store)

    arguments = {
        "source_path": source_path,
        "output_path": output_path,
        "ods_schema": ods_schema,
        "data_type": "tick_trade",
        "batch_id": "idempotency-test-batch",
        "config": OdsConversionConfig(),
    }

    first_metadata = service.ingest(**arguments)

    assert first_metadata.status == FileStatus.SUCCESS
    assert output_path.is_file()

    def unexpected_conversion(*args, **kwargs):
        raise AssertionError("Converter must not run for a valid SUCCESS task")

    monkeypatch.setattr(
        converter_module,
        "convert_csv_to_parquet",
        unexpected_conversion,
    )

    second_metadata = service.ingest(**arguments)

    task_key = service.build_task_key(
        source_path,
        ods_schema.schema_version,
    )
    record = store.get(task_key)

    assert second_metadata.status == FileStatus.SKIPPED
    assert second_metadata.source_file_id == first_metadata.source_file_id
    assert second_metadata.source_sha256 == first_metadata.source_sha256
    assert second_metadata.row_count == first_metadata.row_count
    assert record["status"] == FileStatus.SUCCESS.value
    assert output_path.is_file()


def test_ingest_rejects_corrupted_successful_output(
    tmp_path: Path,
    ods_schema,
    monkeypatch,
):
    import ashare_warehouse.ods.converter as converter_module
    from ashare_warehouse.ingestion.state import IngestionStateError
    from ashare_warehouse.ods.config import OdsConversionConfig

    dataset = ods_schema.datasets["tick_trade"]
    source_path = create_source_csv(tmp_path, dataset)
    output_path = tmp_path / "ods" / "000001.SZ.parquet"

    store = IngestionStateStore(tmp_path / "state.sqlite3")
    service = OdsIngestionService(store)

    arguments = {
        "source_path": source_path,
        "output_path": output_path,
        "ods_schema": ods_schema,
        "data_type": "tick_trade",
        "batch_id": "corrupted-output-test",
        "config": OdsConversionConfig(),
    }

    first_metadata = service.ingest(**arguments)
    assert first_metadata.status == FileStatus.SUCCESS

    corrupted_content = b"corrupted parquet content"
    output_path.write_bytes(corrupted_content)

    def unexpected_conversion(*args, **kwargs):
        raise AssertionError("Converter must not overwrite an existing output")

    monkeypatch.setattr(
        converter_module,
        "convert_csv_to_parquet",
        unexpected_conversion,
    )

    with pytest.raises(IngestionStateError):
        service.ingest(**arguments)

    task_key = service.build_task_key(
        source_path,
        ods_schema.schema_version,
    )
    record = store.get(task_key)

    assert record["status"] == FileStatus.SUCCESS.value
    assert output_path.read_bytes() == corrupted_content
