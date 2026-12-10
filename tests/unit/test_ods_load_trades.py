import csv
import hashlib
from dataclasses import replace
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.load_trades import TradeLoadError, load_trades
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


def make_trade_row(dataset, trade_id, ask_ref, bid_ref):
    row = [f"value_{index}" for index in range(dataset.expected_column_count)]
    row[4] = trade_id
    row[10] = ask_ref
    row[11] = bid_ref
    row[12] = ""
    return row


def test_load_trades_success_preserves_raw_fields_and_row_order(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["tick_trade"]
    rows = [
        make_trade_row(dataset, "862", "0", "861"),
        make_trade_row(dataset, "864", "0", "863"),
        make_trade_row(dataset, "866", "0", "865"),
        make_trade_row(dataset, "868", "0", "867"),
        make_trade_row(dataset, "870", "0", "869"),
    ]
    source_path = create_source_csv(tmp_path, dataset, rows=rows)
    original_hash = hashlib.sha256(source_path.read_bytes()).hexdigest()
    output_root = tmp_path / "ods"

    metadata = load_trades(
        source_path,
        output_root,
        ods_schema=ods_schema,
        batch_id="trades-test-001",
        config=conversion_config,
    )

    expected_output = (
        output_root / f"trade_date={ods_schema.trade_date}" / "tick_trade" / "000001.SZ.parquet"
    )

    assert expected_output.is_file()
    assert Path(metadata.ods_file_path) == expected_output.resolve()
    assert metadata.data_type == "tick_trade"
    assert metadata.security_code == "000001.SZ"
    assert metadata.row_count == len(rows)
    assert metadata.source_sha256 == original_hash

    parquet_file = pq.ParquetFile(expected_output)
    assert parquet_file.metadata.num_rows == len(rows)
    assert parquet_file.metadata.num_columns == dataset.expected_column_count

    table = pq.read_table(expected_output)
    assert table.schema.field("trade_id").type.__str__() == "string"
    assert table.schema.field("ask_order_ref").type.__str__() == "string"
    assert table.schema.field("bid_order_ref").type.__str__() == "string"

    assert table.column("trade_id").to_pylist() == ["862", "864", "866", "868", "870"]
    assert table.column("ask_order_ref").to_pylist() == ["0"] * 5
    assert table.column("bid_order_ref").to_pylist() == ["861", "863", "865", "867", "869"]
    assert table.column("trailing_empty_field").to_pylist() == [""] * 5

    assert hashlib.sha256(source_path.read_bytes()).hexdigest() == original_hash


def test_load_trades_rejects_schema_without_tick_trade(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["tick_trade"]
    source_path = create_source_csv(tmp_path, dataset)
    schema_without_trades = replace(
        ods_schema,
        datasets={
            name: value for name, value in ods_schema.datasets.items() if name != "tick_trade"
        },
    )

    with pytest.raises(TradeLoadError, match="does not define"):
        load_trades(
            source_path,
            tmp_path / "ods",
            ods_schema=schema_without_trades,
            batch_id="trades-test-002",
            config=conversion_config,
        )


def test_load_trades_rejects_wrong_source_filename(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["tick_trade"]
    source_path = create_source_csv(tmp_path, dataset, filename="wrong.csv")

    with pytest.raises(TradeLoadError, match="Source filename mismatch"):
        load_trades(
            source_path,
            tmp_path / "ods",
            ods_schema=ods_schema,
            batch_id="trades-test-003",
            config=conversion_config,
        )


def test_load_trades_wraps_conversion_error(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["tick_trade"]
    source_path = create_source_csv(tmp_path, dataset)
    source_path.write_text("wrong_header\n", encoding="gb18030")

    with pytest.raises(TradeLoadError, match="Failed to load tick trades"):
        load_trades(
            source_path,
            tmp_path / "ods",
            ods_schema=ods_schema,
            batch_id="trades-test-004",
            config=conversion_config,
        )


def test_load_trades_detects_row_count_reconciliation_failure(
    tmp_path,
    ods_schema,
    conversion_config,
    monkeypatch,
):
    import importlib

    loader_module = importlib.import_module("ashare_warehouse.ods.load_trades")
    original_convert = loader_module.convert_csv_to_parquet

    dataset = ods_schema.datasets["tick_trade"]
    source_path = create_source_csv(
        tmp_path,
        dataset,
        rows=[make_trade_row(dataset, "862", "0", "861")],
    )

    def convert_with_incorrect_metadata(*args, **kwargs):
        metadata = original_convert(*args, **kwargs)
        return replace(metadata, row_count=metadata.row_count + 1)

    monkeypatch.setattr(
        loader_module,
        "convert_csv_to_parquet",
        convert_with_incorrect_metadata,
    )

    with pytest.raises(TradeLoadError, match="row count reconciliation failed"):
        load_trades(
            source_path,
            tmp_path / "ods",
            ods_schema=ods_schema,
            batch_id="trades-test-005",
            config=conversion_config,
        )


def test_load_trades_refuses_to_overwrite_existing_output(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["tick_trade"]
    source_path = create_source_csv(
        tmp_path,
        dataset,
        rows=[make_trade_row(dataset, "862", "0", "861")],
    )
    output_path = (
        tmp_path
        / "ods"
        / f"trade_date={ods_schema.trade_date}"
        / "tick_trade"
        / "000001.SZ.parquet"
    )
    output_path.parent.mkdir(parents=True)
    output_path.write_bytes(b"existing")

    with pytest.raises(TradeLoadError, match="Failed to load"):
        load_trades(
            source_path,
            tmp_path / "ods",
            ods_schema=ods_schema,
            batch_id="trades-test-006",
            config=conversion_config,
        )

    assert output_path.read_bytes() == b"existing"
