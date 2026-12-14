from dataclasses import FrozenInstanceError, replace
from pathlib import Path

import pytest
import yaml

from ashare_warehouse.metadata.models import FileMetadata, FileStatus
from ashare_warehouse.ods.schema import (
    SchemaError,
    load_ods_schema,
    to_pyarrow_schema,
)
from ashare_warehouse.ods.validation import (
    validate_file_metadata_against_schema,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MAPPING_PATH = PROJECT_ROOT / "configs" / "schema" / "field_mapping.yaml"


def test_load_real_field_mapping():
    schema = load_ods_schema(MAPPING_PATH)

    assert schema.schema_version == "1.0.0"
    assert schema.trade_date == "20261030"
    assert set(schema.datasets) == {
        "market_snapshot",
        "tick_trade",
        "tick_order",
    }


def test_all_ods_physical_types_are_strings():
    schema = load_ods_schema(MAPPING_PATH)

    fields = [field for dataset in schema.datasets.values() for field in dataset.fields]

    assert len(fields) == 91
    assert all(field.physical_type == "string" for field in fields)


def test_source_decimal_type_is_preserved():
    schema = load_ods_schema(MAPPING_PATH)

    field = schema.datasets["market_snapshot"].fields[4]

    assert field.source_name == "成交价"
    assert field.target_name == "last_price_raw"
    assert field.source_type == "DECIMAL"
    assert field.physical_type == "string"
    assert field.semantic_status == "UNIT_UNCONFIRMED"


@pytest.mark.parametrize(
    ("dataset_name", "expected_count"),
    [
        ("market_snapshot", 67),
        ("tick_trade", 13),
        ("tick_order", 11),
    ],
)
def test_field_indexes_and_trailing_empty_field(
    dataset_name,
    expected_count,
):
    schema = load_ods_schema(MAPPING_PATH)
    dataset = schema.datasets[dataset_name]

    assert len(dataset.fields) == expected_count
    assert [field.source_index for field in dataset.fields] == list(range(expected_count))

    trailing_field = dataset.fields[-1]
    assert trailing_field.source_name == ""
    assert trailing_field.target_name == "trailing_empty_field"
    assert trailing_field.physical_type == "string"


def test_schema_models_are_immutable():
    schema = load_ods_schema(MAPPING_PATH)
    field = schema.datasets["tick_trade"].fields[0]

    with pytest.raises(FrozenInstanceError):
        field.target_name = "modified"


@pytest.mark.parametrize(
    "version",
    ["1.0", "v1.0.0", "1.0.0.0", "", "invalid"],
)
def test_invalid_schema_version(version):
    with pytest.raises(SchemaError):
        load_ods_schema(MAPPING_PATH, schema_version=version)


def test_load_mapping_versions():
    schema = load_ods_schema(MAPPING_PATH)

    assert schema.mapping_version == "1.0"
    assert schema.schema_version == "1.0.0"


@pytest.mark.parametrize(
    "version",
    [None, "", "1", "1.0.0", "v1.0", "invalid"],
)
def test_invalid_mapping_version_is_rejected(tmp_path, version):
    path = _write_mapping(
        tmp_path,
        lambda config: config.update(version=version),
    )

    with pytest.raises(SchemaError, match="mapping version"):
        load_ods_schema(path)


def test_missing_mapping_version_is_rejected(tmp_path):
    def mutate(config):
        config.pop("version")

    path = _write_mapping(tmp_path, mutate)

    with pytest.raises(SchemaError, match="mapping version"):
        load_ods_schema(path)


def _write_mapping(tmp_path, mutate):
    with MAPPING_PATH.open("r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    mutate(config)

    path = tmp_path / "field_mapping.yaml"
    path.write_text(
        yaml.safe_dump(config, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
    return path


def test_duplicate_target_is_rejected(tmp_path):
    def mutate(config):
        fields = config["datasets"]["tick_trade"]["fields"]
        fields[1]["target"] = fields[0]["target"]

    path = _write_mapping(tmp_path, mutate)

    with pytest.raises(SchemaError, match="duplicate target"):
        load_ods_schema(path)


def test_unsupported_source_type_is_rejected(tmp_path):
    def mutate(config):
        config["datasets"]["tick_trade"]["fields"][0]["type"] = "INTEGER"

    path = _write_mapping(tmp_path, mutate)

    with pytest.raises(SchemaError, match="unsupported value"):
        load_ods_schema(path)


def test_non_contiguous_source_index_is_rejected(tmp_path):
    def mutate(config):
        config["datasets"]["tick_trade"]["fields"][0]["source_index"] = 5

    path = _write_mapping(tmp_path, mutate)

    with pytest.raises(SchemaError, match="source_index"):
        load_ods_schema(path)


def test_field_count_mismatch_is_rejected(tmp_path):
    def mutate(config):
        config["datasets"]["tick_trade"]["expected_column_count"] = 99

    path = _write_mapping(tmp_path, mutate)

    with pytest.raises(SchemaError, match="expected 99 fields"):
        load_ods_schema(path)


def test_missing_mapping_file_is_rejected(tmp_path):
    path = tmp_path / "missing.yaml"

    with pytest.raises(SchemaError, match="Unable to load"):
        load_ods_schema(path)


def test_pyarrow_schema_field_names_and_order():
    schema = load_ods_schema(MAPPING_PATH)
    dataset = schema.datasets["market_snapshot"]

    arrow_schema = to_pyarrow_schema(
        dataset,
        schema_version=schema.schema_version,
        trade_date=schema.trade_date,
    )

    assert arrow_schema.names == [field.target_name for field in dataset.fields]
    assert len(arrow_schema) == dataset.expected_column_count


def test_pyarrow_schema_all_physical_types_are_strings():
    schema = load_ods_schema(MAPPING_PATH)

    for dataset in schema.datasets.values():
        arrow_schema = to_pyarrow_schema(
            dataset,
            schema_version=schema.schema_version,
            trade_date=schema.trade_date,
        )

        assert all(field.type == "string" for field in arrow_schema)


def test_pyarrow_schema_level_metadata():
    schema = load_ods_schema(MAPPING_PATH)
    dataset = schema.datasets["tick_trade"]

    arrow_schema = to_pyarrow_schema(
        dataset,
        schema_version=schema.schema_version,
        trade_date=schema.trade_date,
    )

    metadata = arrow_schema.metadata

    assert metadata[b"ods.schema_version"] == b"1.0.0"
    assert metadata[b"ods.trade_date"] == b"20261030"
    assert metadata[b"ods.dataset_name"] == b"tick_trade"
    assert metadata[b"ods.source_file"] == dataset.source_file.encode("utf-8")
    assert metadata[b"ods.expected_column_count"] == b"13"


def test_pyarrow_field_metadata_preserves_source_information():
    schema = load_ods_schema(MAPPING_PATH)
    dataset = schema.datasets["market_snapshot"]

    arrow_schema = to_pyarrow_schema(
        dataset,
        schema_version=schema.schema_version,
        trade_date=schema.trade_date,
    )

    field = arrow_schema.field("last_price_raw")
    metadata = field.metadata

    assert metadata[b"source_name"] == "成交价".encode()
    assert metadata[b"source_type"] == b"DECIMAL"
    assert metadata[b"semantic_status"] == b"UNIT_UNCONFIRMED"
    assert metadata[b"source_index"] == b"4"


def test_pyarrow_trailing_empty_field_preserves_empty_source_name():
    schema = load_ods_schema(MAPPING_PATH)
    dataset = schema.datasets["market_snapshot"]

    arrow_schema = to_pyarrow_schema(
        dataset,
        schema_version=schema.schema_version,
        trade_date=schema.trade_date,
    )

    field = arrow_schema.field("trailing_empty_field")

    assert field.type == "string"
    assert field.metadata[b"source_name"] == b""
    assert field.metadata[b"source_index"] == b"66"


@pytest.mark.parametrize("version", ["1.0", "v1.0.0", "", "invalid"])
def test_pyarrow_schema_rejects_invalid_version(version):
    schema = load_ods_schema(MAPPING_PATH)
    dataset = schema.datasets["tick_trade"]

    with pytest.raises(SchemaError, match="schema_version"):
        to_pyarrow_schema(
            dataset,
            schema_version=version,
            trade_date=schema.trade_date,
        )


def test_pyarrow_schema_rejects_invalid_dataset():
    with pytest.raises(SchemaError, match="DatasetSchema"):
        to_pyarrow_schema(
            object(),
            schema_version="1.0.0",
            trade_date="20261030",
        )


@pytest.mark.parametrize(
    ("trade_date", "message"),
    [
        ("2026-10-30", "YYYYMMDD"),
        ("20261301", "valid calendar date"),
        ("20260230", "valid calendar date"),
        ("", "non-empty string"),
        (True, "non-empty string"),
    ],
)
def test_invalid_trade_date_is_rejected(tmp_path, trade_date, message):
    path = _write_mapping(
        tmp_path,
        lambda config: config.update({"trade_date": trade_date}),
    )

    with pytest.raises(SchemaError, match=message):
        load_ods_schema(path)


def test_integer_trade_date_is_normalized():
    schema = load_ods_schema(MAPPING_PATH)

    assert schema.trade_date == "20261030"


def test_trade_date_can_be_overridden_without_changing_mapping(tmp_path):
    schema = load_ods_schema(MAPPING_PATH, trade_date="20261029")

    assert schema.trade_date == "20261029"
    assert load_ods_schema(MAPPING_PATH).trade_date == "20261030"


@pytest.mark.parametrize("trade_date", ["2026-10-29", "20261301", "20260230", True])
def test_invalid_trade_date_override_is_rejected(trade_date):
    with pytest.raises(SchemaError):
        load_ods_schema(MAPPING_PATH, trade_date=trade_date)


def _make_file_metadata(**overrides):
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


@pytest.mark.parametrize(
    ("data_type", "column_count"),
    [
        ("market_snapshot", 67),
        ("tick_trade", 13),
        ("tick_order", 11),
    ],
)
def test_file_metadata_matches_all_dataset_schemas(data_type, column_count):
    schema = load_ods_schema(MAPPING_PATH)
    metadata = _make_file_metadata(
        data_type=data_type,
        column_count=column_count,
    )

    validate_file_metadata_against_schema(metadata, schema)


def test_validation_rejects_unknown_dataset():
    schema = load_ods_schema(MAPPING_PATH)
    metadata = _make_file_metadata()
    schema_without_dataset = replace(
        schema,
        datasets={
            key: value for key, value in schema.datasets.items() if key != metadata.data_type
        },
    )

    with pytest.raises(SchemaError, match="not defined"):
        validate_file_metadata_against_schema(
            metadata,
            schema_without_dataset,
        )


def test_validation_rejects_trade_date_mismatch():
    schema = load_ods_schema(MAPPING_PATH)
    metadata = _make_file_metadata(trade_date="20261029")

    with pytest.raises(SchemaError, match="Trade date mismatch"):
        validate_file_metadata_against_schema(metadata, schema)


def test_validation_rejects_schema_version_mismatch():
    schema = load_ods_schema(MAPPING_PATH)
    metadata = _make_file_metadata(schema_version="2.0.0")

    with pytest.raises(SchemaError, match="Schema version mismatch"):
        validate_file_metadata_against_schema(metadata, schema)


def test_validation_rejects_column_count_mismatch():
    schema = load_ods_schema(MAPPING_PATH)
    metadata = _make_file_metadata(column_count=66)

    with pytest.raises(SchemaError, match="Column count mismatch"):
        validate_file_metadata_against_schema(metadata, schema)


@pytest.mark.parametrize(
    ("metadata", "schema"),
    [
        (object(), None),
        (None, object()),
        (object(), object()),
    ],
)
def test_validation_rejects_invalid_argument_types(metadata, schema):
    valid_schema = load_ods_schema(MAPPING_PATH)
    valid_metadata = _make_file_metadata()

    if metadata is None:
        metadata = valid_metadata
    if schema is None:
        schema = valid_schema

    with pytest.raises(SchemaError):
        validate_file_metadata_against_schema(metadata, schema)
