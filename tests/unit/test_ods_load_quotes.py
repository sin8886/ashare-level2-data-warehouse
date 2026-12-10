import csv
import hashlib
from dataclasses import replace
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.load_quotes import (
    QuoteLoadError,
    load_quotes,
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


def make_row(column_count, prefix="value"):
    return [f"{prefix}_{index}" for index in range(column_count)]


def test_load_quotes_success_and_reconcile_row_count(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["market_snapshot"]
    rows = [
        make_row(dataset.expected_column_count, "row1"),
        make_row(dataset.expected_column_count, "row2"),
        make_row(dataset.expected_column_count, "row3"),
    ]
    source_path = create_source_csv(tmp_path, dataset, rows=rows)
    original_hash = hashlib.sha256(source_path.read_bytes()).hexdigest()
    output_root = tmp_path / "ods"

    metadata = load_quotes(
        source_path,
        output_root,
        ods_schema=ods_schema,
        batch_id="quotes-test-001",
        config=conversion_config,
    )

    expected_output = (
        output_root
        / f"trade_date={ods_schema.trade_date}"
        / "market_snapshot"
        / "000001.SZ.parquet"
    )

    assert expected_output.is_file()
    assert Path(metadata.ods_file_path) == expected_output.resolve()
    assert metadata.data_type == "market_snapshot"
    assert metadata.security_code == "000001.SZ"
    assert metadata.row_count == 3
    assert metadata.source_sha256 == original_hash

    parquet_file = pq.ParquetFile(expected_output)
    assert parquet_file.metadata.num_rows == metadata.row_count
    assert parquet_file.metadata.num_columns == dataset.expected_column_count

    assert hashlib.sha256(source_path.read_bytes()).hexdigest() == original_hash


def test_load_quotes_rejects_schema_without_market_snapshot(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["market_snapshot"]
    source_path = create_source_csv(tmp_path, dataset)
    schema_without_quotes = replace(
        ods_schema,
        datasets={
            name: value for name, value in ods_schema.datasets.items() if name != "market_snapshot"
        },
    )

    with pytest.raises(QuoteLoadError, match="does not define"):
        load_quotes(
            source_path,
            tmp_path / "ods",
            ods_schema=schema_without_quotes,
            batch_id="quotes-test-002",
            config=conversion_config,
        )


def test_load_quotes_rejects_wrong_source_filename(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["market_snapshot"]
    source_path = create_source_csv(
        tmp_path,
        dataset,
        filename="wrong.csv",
    )

    with pytest.raises(QuoteLoadError, match="Source filename mismatch"):
        load_quotes(
            source_path,
            tmp_path / "ods",
            ods_schema=ods_schema,
            batch_id="quotes-test-003",
            config=conversion_config,
        )


def test_load_quotes_wraps_conversion_error(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["market_snapshot"]
    source_path = create_source_csv(tmp_path, dataset)
    source_path.write_text("wrong_header\\n", encoding="gb18030")

    with pytest.raises(QuoteLoadError, match="Failed to load market snapshot"):
        load_quotes(
            source_path,
            tmp_path / "ods",
            ods_schema=ods_schema,
            batch_id="quotes-test-004",
            config=conversion_config,
        )


def test_load_quotes_detects_row_count_reconciliation_failure(
    tmp_path,
    ods_schema,
    conversion_config,
    monkeypatch,
):
    import importlib

    loader_module = importlib.import_module("ashare_warehouse.ods.load_quotes")
    original_convert = loader_module.convert_csv_to_parquet

    dataset = ods_schema.datasets["market_snapshot"]
    source_path = create_source_csv(
        tmp_path,
        dataset,
        rows=[make_row(dataset.expected_column_count)],
    )

    def convert_with_incorrect_metadata(*args, **kwargs):
        metadata = original_convert(*args, **kwargs)
        return replace(metadata, row_count=metadata.row_count + 1)

    monkeypatch.setattr(
        loader_module,
        "convert_csv_to_parquet",
        convert_with_incorrect_metadata,
    )

    with pytest.raises(QuoteLoadError, match="row count reconciliation failed"):
        load_quotes(
            source_path,
            tmp_path / "ods",
            ods_schema=ods_schema,
            batch_id="quotes-test-006",
            config=conversion_config,
        )


def test_load_quotes_refuses_to_overwrite_existing_output(
    tmp_path,
    ods_schema,
    conversion_config,
):
    dataset = ods_schema.datasets["market_snapshot"]
    source_path = create_source_csv(
        tmp_path,
        dataset,
        rows=[make_row(dataset.expected_column_count)],
    )
    output_path = (
        tmp_path
        / "ods"
        / f"trade_date={ods_schema.trade_date}"
        / "market_snapshot"
        / "000001.SZ.parquet"
    )
    output_path.parent.mkdir(parents=True)
    output_path.write_bytes(b"existing")

    with pytest.raises(QuoteLoadError, match="Failed to load"):
        load_quotes(
            source_path,
            tmp_path / "ods",
            ods_schema=ods_schema,
            batch_id="quotes-test-005",
            config=conversion_config,
        )

    assert output_path.read_bytes() == b"existing"
