import csv
import hashlib
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ashare_warehouse.metadata.models import FileStatus
from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.converter import (
    OdsConversionError,
    convert_csv_to_parquet,
)
from ashare_warehouse.ods.schema import load_ods_schema

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MAPPING_PATH = PROJECT_ROOT / "configs" / "schema" / "field_mapping.yaml"


@pytest.fixture
def ods_schema():
    return load_ods_schema(MAPPING_PATH)


@pytest.fixture
def conversion_config():
    return OdsConversionConfig(batch_size_rows=2)


def create_source_csv(
    tmp_path,
    dataset,
    *,
    rows=None,
    header=None,
    filename=None,
):
    security_dir = tmp_path / "000001.SZ"
    security_dir.mkdir(parents=True, exist_ok=True)

    source_path = security_dir / (filename or dataset.source_file)

    csv_header = header if header is not None else [field.source_name for field in dataset.fields]

    with source_path.open(
        "w",
        encoding="gb18030",
        newline="",
    ) as file:
        writer = csv.writer(file)
        writer.writerow(csv_header)

        for row in rows or []:
            writer.writerow(row)

    return source_path


def create_output_path(tmp_path, data_type):
    return tmp_path / "output" / "trade_date=20261030" / data_type / "000001.SZ.parquet"


def make_row(column_count, prefix="value"):
    return [f"{prefix}_{index}" for index in range(column_count)]


def test_convert_csv_to_parquet_success(
    tmp_path,
    ods_schema,
    conversion_config,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    rows = [
        make_row(dataset.expected_column_count, "row1"),
        make_row(dataset.expected_column_count, "row2"),
        make_row(dataset.expected_column_count, "row3"),
    ]

    source_path = create_source_csv(
        tmp_path,
        dataset,
        rows=rows,
    )
    output_path = create_output_path(tmp_path, data_type)

    expected_hash = hashlib.sha256(source_path.read_bytes()).hexdigest()

    metadata = convert_csv_to_parquet(
        source_path,
        output_path,
        ods_schema=ods_schema,
        data_type=data_type,
        batch_id="test-batch-001",
        config=conversion_config,
    )

    assert output_path.is_file()
    assert metadata.status is FileStatus.SUCCESS
    assert metadata.row_count == 3
    assert metadata.column_count == dataset.expected_column_count
    assert metadata.source_sha256 == expected_hash
    assert metadata.batch_id == "test-batch-001"
    assert metadata.security_code == "000001.SZ"

    parquet_file = pq.ParquetFile(output_path)

    assert parquet_file.metadata.num_rows == 3
    assert parquet_file.schema_arrow.names == [field.target_name for field in dataset.fields]

    file_metadata = parquet_file.metadata.metadata

    assert file_metadata[b"ods.source_sha256"] == expected_hash.encode()
    assert file_metadata[b"ods.batch_id"] == b"test-batch-001"
    assert file_metadata[b"ods.security_code"] == b"000001.SZ"

    table = pq.read_table(output_path)

    assert table.num_rows == 3
    assert table.column(0).to_pylist() == [
        "row1_0",
        "row2_0",
        "row3_0",
    ]


def test_convert_header_only_csv(
    tmp_path,
    ods_schema,
    conversion_config,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    source_path = create_source_csv(tmp_path, dataset)
    output_path = create_output_path(tmp_path, data_type)

    metadata = convert_csv_to_parquet(
        source_path,
        output_path,
        ods_schema=ods_schema,
        data_type=data_type,
        batch_id="empty-batch",
        config=conversion_config,
    )

    assert output_path.is_file()
    assert metadata.status is FileStatus.SUCCESS
    assert metadata.row_count == 0
    assert pq.ParquetFile(output_path).metadata.num_rows == 0


def test_reject_empty_csv(
    tmp_path,
    ods_schema,
    conversion_config,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    source_path = create_source_csv(tmp_path, dataset)
    source_path.write_bytes(b"")

    output_path = create_output_path(tmp_path, data_type)

    with pytest.raises(OdsConversionError, match="empty"):
        convert_csv_to_parquet(
            source_path,
            output_path,
            ods_schema=ods_schema,
            data_type=data_type,
            batch_id="empty-file-batch",
            config=conversion_config,
        )

    assert not output_path.exists()


def test_reject_wrong_csv_header(
    tmp_path,
    ods_schema,
    conversion_config,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    wrong_header = [field.source_name for field in dataset.fields]
    wrong_header[0] = "错误字段"

    source_path = create_source_csv(
        tmp_path,
        dataset,
        header=wrong_header,
    )
    output_path = create_output_path(tmp_path, data_type)

    with pytest.raises(OdsConversionError, match="header"):
        convert_csv_to_parquet(
            source_path,
            output_path,
            ods_schema=ods_schema,
            data_type=data_type,
            batch_id="wrong-header-batch",
            config=conversion_config,
        )

    assert not output_path.exists()


def test_reject_wrong_row_column_count(
    tmp_path,
    ods_schema,
    conversion_config,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    invalid_row = make_row(dataset.expected_column_count - 1)

    source_path = create_source_csv(
        tmp_path,
        dataset,
        rows=[invalid_row],
    )
    output_path = create_output_path(tmp_path, data_type)

    with pytest.raises(OdsConversionError, match="columns"):
        convert_csv_to_parquet(
            source_path,
            output_path,
            ods_schema=ods_schema,
            data_type=data_type,
            batch_id="wrong-width-batch",
            config=conversion_config,
        )

    assert not output_path.exists()


def test_column_count_error_reports_physical_line_after_multiline_record(
    tmp_path,
    ods_schema,
    conversion_config,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    valid_row = make_row(dataset.expected_column_count, "valid")
    invalid_row = make_row(dataset.expected_column_count - 1, "invalid")

    source_path = create_source_csv(tmp_path, dataset)
    header = ",".join(field.source_name for field in dataset.fields)

    multiline_record = (
        ",".join(valid_row[:1]) + ',"第一行内容\n第二行内容",' + ",".join(valid_row[2:]) + "\n"
    )
    invalid_record = ",".join(invalid_row) + "\n"

    source_path.write_bytes((header + "\n" + multiline_record + invalid_record).encode("gb18030"))

    output_path = create_output_path(tmp_path, data_type)

    with pytest.raises(
        OdsConversionError,
        match=r"physical line 4.*columns",
    ):
        convert_csv_to_parquet(
            source_path,
            output_path,
            ods_schema=ods_schema,
            data_type=data_type,
            batch_id="multiline-physical-line-test",
            config=conversion_config,
        )

    assert not output_path.exists()


def test_refuse_to_overwrite_existing_output(
    tmp_path,
    ods_schema,
    conversion_config,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    source_path = create_source_csv(tmp_path, dataset)
    output_path = create_output_path(tmp_path, data_type)

    output_path.parent.mkdir(parents=True)
    original_content = b"existing-output-must-not-change"
    output_path.write_bytes(original_content)

    with pytest.raises(OdsConversionError, match="already exists"):
        convert_csv_to_parquet(
            source_path,
            output_path,
            ods_schema=ods_schema,
            data_type=data_type,
            batch_id="overwrite-test",
            config=conversion_config,
        )

    assert output_path.read_bytes() == original_content


def test_reject_wrong_source_filename(
    tmp_path,
    ods_schema,
    conversion_config,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    source_path = create_source_csv(
        tmp_path,
        dataset,
        filename="wrong.csv",
    )
    output_path = create_output_path(tmp_path, data_type)

    with pytest.raises(OdsConversionError, match="filename"):
        convert_csv_to_parquet(
            source_path,
            output_path,
            ods_schema=ods_schema,
            data_type=data_type,
            batch_id="wrong-filename",
            config=conversion_config,
        )

    assert not output_path.exists()


def test_source_file_id_is_deterministic(
    tmp_path,
    ods_schema,
    conversion_config,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    source_path = create_source_csv(tmp_path, dataset)
    first_output = create_output_path(tmp_path, data_type)

    first = convert_csv_to_parquet(
        source_path,
        first_output,
        ods_schema=ods_schema,
        data_type=data_type,
        batch_id="identity-test-001",
        config=conversion_config,
    )

    second_output = (
        tmp_path / "second-output" / "trade_date=20261030" / data_type / "000001.SZ.parquet"
    )

    second = convert_csv_to_parquet(
        source_path,
        second_output,
        ods_schema=ods_schema,
        data_type=data_type,
        batch_id="identity-test-002",
        config=conversion_config,
    )

    assert first.source_file_id == second.source_file_id


def test_source_file_id_changes_when_source_content_changes(
    tmp_path,
    ods_schema,
    conversion_config,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    source_path = create_source_csv(
        tmp_path,
        dataset,
        rows=[make_row(dataset.expected_column_count, "first")],
    )

    first = convert_csv_to_parquet(
        source_path,
        create_output_path(tmp_path, data_type),
        ods_schema=ods_schema,
        data_type=data_type,
        batch_id="content-test-001",
        config=conversion_config,
    )

    changed_rows = [make_row(dataset.expected_column_count, "changed")]
    create_source_csv(
        tmp_path,
        dataset,
        rows=changed_rows,
    )

    second_output = (
        tmp_path / "second-output" / "trade_date=20261030" / data_type / "000001.SZ.parquet"
    )

    second = convert_csv_to_parquet(
        source_path,
        second_output,
        ods_schema=ods_schema,
        data_type=data_type,
        batch_id="content-test-002",
        config=conversion_config,
    )

    assert first.source_file_id != second.source_file_id


def test_source_file_id_changes_when_schema_version_changes(
    tmp_path,
    ods_schema,
    conversion_config,
):
    import dataclasses

    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]
    source_path = create_source_csv(tmp_path, dataset)

    first = convert_csv_to_parquet(
        source_path,
        create_output_path(tmp_path, data_type),
        ods_schema=ods_schema,
        data_type=data_type,
        batch_id="schema-test-001",
        config=conversion_config,
    )

    updated_schema = dataclasses.replace(
        ods_schema,
        schema_version="1.0.1",
    )

    second_output = (
        tmp_path / "second-output" / "trade_date=20261030" / data_type / "000001.SZ.parquet"
    )

    second = convert_csv_to_parquet(
        source_path,
        second_output,
        ods_schema=updated_schema,
        data_type=data_type,
        batch_id="schema-test-002",
        config=conversion_config,
    )

    assert first.source_file_id != second.source_file_id


def test_reject_invalid_gb18030_encoding(
    tmp_path,
    ods_schema,
    conversion_config,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    source_path = create_source_csv(tmp_path, dataset)
    original_bytes = source_path.read_bytes()

    # Append an invalid GB18030 byte sequence.
    source_path.write_bytes(original_bytes + b"\xff")

    expected_source_bytes = source_path.read_bytes()
    output_path = create_output_path(tmp_path, data_type)

    with pytest.raises(OdsConversionError, match="Conversion failed"):
        convert_csv_to_parquet(
            source_path,
            output_path,
            ods_schema=ods_schema,
            data_type=data_type,
            batch_id="invalid-encoding-batch",
            config=conversion_config,
        )

    assert source_path.read_bytes() == expected_source_bytes
    assert not output_path.exists()

    temporary_files = list(output_path.parent.glob(f".{output_path.name}.*.tmp"))
    assert temporary_files == []


def test_decimal_source_field_preserves_raw_string(
    tmp_path,
    ods_schema,
    conversion_config,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    row = make_row(dataset.expected_column_count)
    row[8] = "NOT_A_VALID_DECIMAL"

    source_path = create_source_csv(
        tmp_path,
        dataset,
        rows=[row],
    )
    output_path = create_output_path(tmp_path, data_type)

    metadata = convert_csv_to_parquet(
        source_path,
        output_path,
        ods_schema=ods_schema,
        data_type=data_type,
        batch_id="decimal-raw-preservation",
        config=conversion_config,
    )

    table = pq.read_table(output_path)

    assert metadata.row_count == 1
    assert table.schema.field("trade_price_raw").type == pa.string()
    assert table.column("trade_price_raw").to_pylist() == ["NOT_A_VALID_DECIMAL"]


def test_reject_malformed_csv_and_cleanup_temporary_file(
    tmp_path,
    ods_schema,
    conversion_config,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    source_path = create_source_csv(tmp_path, dataset)
    original_bytes = source_path.read_bytes()

    # Append a CSV record with an unterminated quoted field.
    source_path.write_bytes(original_bytes + b'"unterminated\n')

    expected_source_bytes = source_path.read_bytes()
    output_path = create_output_path(tmp_path, data_type)

    with pytest.raises(
        OdsConversionError,
        match=r"CSV parse error.*physical line 2",
    ):
        convert_csv_to_parquet(
            source_path,
            output_path,
            ods_schema=ods_schema,
            data_type=data_type,
            batch_id="malformed-csv-batch",
            config=conversion_config,
        )

    assert source_path.read_bytes() == expected_source_bytes
    assert not output_path.exists()

    temporary_files = list(output_path.parent.glob(f".{output_path.name}.*.tmp"))
    assert temporary_files == []


@pytest.mark.parametrize(
    ("data_type", "fixture_name", "expected_columns"),
    [
        ("market_snapshot", "market_snapshot.csv", 67),
        ("tick_trade", "tick_trade.csv", 13),
        ("tick_order", "tick_order.csv", 11),
    ],
)
def test_convert_ods_csv_fixtures(
    tmp_path,
    ods_schema,
    conversion_config,
    data_type,
    fixture_name,
    expected_columns,
):
    fixture_path = Path("tests/fixtures/ods") / fixture_name
    assert fixture_path.is_file()

    source_dir = tmp_path / "000001.SZ"
    source_dir.mkdir(parents=True)

    source_path = source_dir / ods_schema.datasets[data_type].source_file
    source_path.write_bytes(fixture_path.read_bytes())

    output_path = create_output_path(tmp_path, data_type)
    dataset = ods_schema.datasets[data_type]

    metadata = convert_csv_to_parquet(
        source_path,
        output_path,
        ods_schema=ods_schema,
        data_type=data_type,
        batch_id=f"fixture-{data_type}",
        config=conversion_config,
    )

    table = pq.read_table(output_path)

    assert metadata.status is FileStatus.SUCCESS
    assert metadata.row_count == 1
    assert metadata.column_count == expected_columns

    assert table.num_rows == 1
    assert table.num_columns == expected_columns
    assert table.schema.names == [field.target_name for field in dataset.fields]

    assert table.column("trailing_empty_field").to_pylist() == [""]
    assert fixture_path.is_file()
