import pyarrow as pa
import pytest

from ashare_warehouse.ods.batches import (
    OdsBatchError,
    build_record_batch,
)


@pytest.fixture
def schema():
    return pa.schema(
        [
            pa.field("code", pa.string()),
            pa.field("price", pa.string()),
            pa.field("trailing_empty_field", pa.string()),
        ],
        metadata={b"ods.schema_version": b"1.0.0"},
    )


def test_build_record_batch_preserves_values_and_metadata(schema):
    rows = [
        ["000001.SZ", "12.50", ""],
        ["000002.SZ", "13.20", ""],
    ]

    batch = build_record_batch(rows, schema)

    assert batch.num_rows == 2
    assert batch.num_columns == 3
    assert batch.schema.equals(schema, check_metadata=True)
    assert batch.column(0).to_pylist() == ["000001.SZ", "000002.SZ"]
    assert batch.column(1).to_pylist() == ["12.50", "13.20"]
    assert batch.column(2).to_pylist() == ["", ""]


def test_build_record_batch_rejects_wrong_column_count(schema):
    with pytest.raises(OdsBatchError, match="expected 3"):
        build_record_batch([["000001.SZ", "12.50"]], schema)


def test_build_record_batch_rejects_non_string_values(schema):
    with pytest.raises(OdsBatchError, match="must be a string"):
        build_record_batch([["000001.SZ", 12.50, ""]], schema)


def test_build_record_batch_rejects_empty_rows(schema):
    with pytest.raises(OdsBatchError, match="must not be empty"):
        build_record_batch([], schema)


def test_build_record_batch_rejects_invalid_schema():
    with pytest.raises(OdsBatchError, match="PyArrow Schema"):
        build_record_batch([["value"]], "not-a-schema")
