import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ashare_warehouse.ods.writer import (
    OdsWriterError,
    validate_parquet_file,
    write_record_batches,
)


@pytest.fixture
def schema():
    return pa.schema(
        [
            pa.field("code", pa.string()),
            pa.field("price", pa.string()),
            pa.field("trailing_empty_field", pa.string()),
        ],
        metadata={
            b"ods.schema_version": b"1.0.0",
            b"ods.trade_date": b"20261030",
        },
    )


@pytest.fixture
def batches(schema):
    first = pa.RecordBatch.from_arrays(
        [
            pa.array(["000001.SZ", "000002.SZ"], type=pa.string()),
            pa.array(["12.50", "13.20"], type=pa.string()),
            pa.array(["", ""], type=pa.string()),
        ],
        schema=schema,
    )

    second = pa.RecordBatch.from_arrays(
        [
            pa.array(["000003.SZ"], type=pa.string()),
            pa.array(["14.10"], type=pa.string()),
            pa.array([""], type=pa.string()),
        ],
        schema=schema,
    )

    return [first, second]


def test_write_record_batches_preserves_data_and_metadata(
    tmp_path, schema, batches
):
    output = tmp_path / "sample.parquet"

    rows = write_record_batches(
        output,
        schema=schema,
        batches=batches,
    )

    assert rows == 3

    table = pq.read_table(output)
    assert table.num_rows == 3
    assert table.column("code").to_pylist() == [
        "000001.SZ",
        "000002.SZ",
        "000003.SZ",
    ]
    assert table.column("trailing_empty_field").to_pylist() == ["", "", ""]
    assert table.schema.equals(schema, check_metadata=True)

    metadata = pq.ParquetFile(output).metadata
    assert metadata.num_row_groups == 2
    assert metadata.row_group(0).total_byte_size > 0


def test_write_record_batches_supports_empty_file(tmp_path, schema):
    output = tmp_path / "empty.parquet"

    rows = write_record_batches(
        output,
        schema=schema,
        batches=[],
    )

    assert rows == 0

    parquet_file = pq.ParquetFile(output)
    assert parquet_file.metadata.num_rows == 0
    assert parquet_file.metadata.num_row_groups == 0
    assert parquet_file.schema_arrow.equals(schema, check_metadata=True)


def test_write_record_batches_rejects_invalid_schema(tmp_path):
    with pytest.raises(OdsWriterError, match="PyArrow Schema"):
        write_record_batches(
            tmp_path / "invalid.parquet",
            schema="invalid",
            batches=[],
        )


def test_write_record_batches_rejects_invalid_row_group_size(
    tmp_path, schema
):
    with pytest.raises(OdsWriterError, match="row_group_size"):
        write_record_batches(
            tmp_path / "invalid.parquet",
            schema=schema,
            batches=[],
            row_group_size=0,
        )


def test_write_record_batches_rejects_wrong_batch_schema(
    tmp_path, schema
):
    wrong_schema = pa.schema(
        [pa.field("other", pa.string())]
    )
    wrong_batch = pa.RecordBatch.from_arrays(
        [pa.array(["value"])],
        schema=wrong_schema,
    )

    with pytest.raises(OdsWriterError, match="schema does not match"):
        write_record_batches(
            tmp_path / "invalid.parquet",
            schema=schema,
            batches=[wrong_batch],
        )


def test_validate_parquet_file_rejects_wrong_row_count(
    tmp_path, schema, batches
):
    output = tmp_path / "sample.parquet"

    write_record_batches(
        output,
        schema=schema,
        batches=batches,
    )

    with pytest.raises(OdsWriterError, match="row count mismatch"):
        validate_parquet_file(
            output,
            expected_schema=schema,
            expected_rows=999,
        )
