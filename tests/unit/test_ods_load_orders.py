import csv
import hashlib
from dataclasses import replace
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.load_orders import OrderLoadError, load_orders
from ashare_warehouse.ods.schema import load_ods_schema

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MAPPING_PATH = PROJECT_ROOT / "configs" / "schema" / "field_mapping.yaml"


@pytest.fixture
def ods_schema():
    return load_ods_schema(MAPPING_PATH)


@pytest.fixture
def conversion_config():
    return OdsConversionConfig(batch_size_rows=2)


def create_source_csv(tmp_path, dataset, rows=None, filename=None):
    security_dir = tmp_path / "000001.SZ"
    security_dir.mkdir(parents=True, exist_ok=True)

    source_path = security_dir / (filename or dataset.source_file)
    header = [field.source_name for field in dataset.fields]

    with source_path.open("w", encoding="gb18030", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(header)
        writer.writerows(rows or [])

    return source_path


def make_order_row(dataset, order_id, exchange_order_id, order_type):
    row = [f"value_{index}" for index in range(dataset.expected_column_count)]
    row[4] = order_id
    row[5] = exchange_order_id
    row[6] = order_type
    row[10] = ""
    return row


def test_load_orders_success_preserves_raw_fields_and_row_order(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["tick_order"]
    rows = [
        make_order_row(dataset, "0", "111", "0"),
        make_order_row(dataset, "0", "122", "0"),
        make_order_row(dataset, "0", "152", "0"),
        make_order_row(dataset, "0", "168", "0"),
        make_order_row(dataset, "0", "31", "0"),
    ]
    source_path = create_source_csv(tmp_path, dataset, rows=rows)
    original_hash = hashlib.sha256(source_path.read_bytes()).hexdigest()
    output_root = tmp_path / "ods"

    metadata = load_orders(
        source_path,
        output_root,
        ods_schema=ods_schema,
        batch_id="orders-test-001",
        config=conversion_config,
    )

    expected_output = (
        output_root / f"trade_date={ods_schema.trade_date}" / "tick_order" / "000001.SZ.parquet"
    )

    assert expected_output.is_file()
    assert Path(metadata.ods_file_path) == expected_output.resolve()
    assert metadata.data_type == "tick_order"
    assert metadata.security_code == "000001.SZ"
    assert metadata.row_count == len(rows)
    assert metadata.source_sha256 == original_hash

    parquet_file = pq.ParquetFile(expected_output)
    assert parquet_file.metadata.num_rows == len(rows)
    assert parquet_file.metadata.num_columns == dataset.expected_column_count

    table = pq.read_table(expected_output)
    assert table.schema.field("order_id").type.__str__() == "string"
    assert table.schema.field("exchange_order_id").type.__str__() == "string"
    assert table.schema.field("order_type").type.__str__() == "string"

    assert table.column("order_id").to_pylist() == ["0"] * 5
    assert table.column("exchange_order_id").to_pylist() == ["111", "122", "152", "168", "31"]
    assert table.column("order_type").to_pylist() == ["0"] * 5
    assert table.column("trailing_empty_field").to_pylist() == [""] * 5

    assert hashlib.sha256(source_path.read_bytes()).hexdigest() == original_hash


def test_load_orders_rejects_schema_without_tick_order(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["tick_order"]
    source_path = create_source_csv(tmp_path, dataset)
    schema_without_orders = replace(
        ods_schema,
        datasets={
            name: value for name, value in ods_schema.datasets.items() if name != "tick_order"
        },
    )

    with pytest.raises(OrderLoadError, match="does not define"):
        load_orders(
            source_path,
            tmp_path / "ods",
            ods_schema=schema_without_orders,
            batch_id="orders-test-002",
            config=conversion_config,
        )


def test_load_orders_rejects_wrong_source_filename(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["tick_order"]
    source_path = create_source_csv(tmp_path, dataset, filename="wrong.csv")

    with pytest.raises(OrderLoadError, match="Source filename mismatch"):
        load_orders(
            source_path,
            tmp_path / "ods",
            ods_schema=ods_schema,
            batch_id="orders-test-003",
            config=conversion_config,
        )


def test_load_orders_wraps_conversion_error(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["tick_order"]
    source_path = create_source_csv(tmp_path, dataset)
    source_path.write_text("wrong_header\n", encoding="gb18030")

    with pytest.raises(OrderLoadError, match="Failed to load tick orders"):
        load_orders(
            source_path,
            tmp_path / "ods",
            ods_schema=ods_schema,
            batch_id="orders-test-004",
            config=conversion_config,
        )


def test_load_orders_detects_row_count_reconciliation_failure(
    tmp_path,
    ods_schema,
    conversion_config,
    monkeypatch,
):
    import importlib

    loader_module = importlib.import_module("ashare_warehouse.ods.load_orders")
    original_convert = loader_module.convert_csv_to_parquet

    dataset = ods_schema.datasets["tick_order"]
    source_path = create_source_csv(
        tmp_path,
        dataset,
        rows=[make_order_row(dataset, "0", "111", "0")],
    )

    def convert_with_incorrect_metadata(*args, **kwargs):
        metadata = original_convert(*args, **kwargs)
        return replace(metadata, row_count=metadata.row_count + 1)

    monkeypatch.setattr(
        loader_module,
        "convert_csv_to_parquet",
        convert_with_incorrect_metadata,
    )

    with pytest.raises(OrderLoadError, match="row count reconciliation failed"):
        load_orders(
            source_path,
            tmp_path / "ods",
            ods_schema=ods_schema,
            batch_id="orders-test-005",
            config=conversion_config,
        )


def test_load_orders_refuses_to_overwrite_existing_output(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["tick_order"]
    source_path = create_source_csv(
        tmp_path,
        dataset,
        rows=[make_order_row(dataset, "0", "111", "0")],
    )
    output_path = (
        tmp_path
        / "ods"
        / f"trade_date={ods_schema.trade_date}"
        / "tick_order"
        / "000001.SZ.parquet"
    )
    output_path.parent.mkdir(parents=True)
    output_path.write_bytes(b"existing")

    with pytest.raises(OrderLoadError, match="Failed to load"):
        load_orders(
            source_path,
            tmp_path / "ods",
            ods_schema=ods_schema,
            batch_id="orders-test-006",
            config=conversion_config,
        )

    assert output_path.read_bytes() == b"existing"
