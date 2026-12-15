import csv
import hashlib
from copy import deepcopy
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from ashare_warehouse.dwd.orders import (
    load_order_enum_mappings,
    write_standardized_orders,
)
from ashare_warehouse.dwd.quotes import PriceProfiles
from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.load_orders import load_orders
from ashare_warehouse.ods.schema import load_ods_schema
from ashare_warehouse.quality.rules import (
    QualityError,
    QualityRule,
    QualityRules,
    load_quality_rules,
    write_quarantine,
)

ROOT = Path(__file__).resolve().parents[2]
CONFIG = ROOT / "configs" / "quality" / "dwd_rules.yaml"


@pytest.fixture
def rules():
    return load_quality_rules(CONFIG)


def create_dwd(tmp_path, rows, data_type="tick_order", *, remove=None, meta_change=None):
    fields = [
        pa.field("wind_code", pa.string()),
        pa.field("trade_date", pa.string()),
        pa.field("event_time_raw", pa.string()),
        pa.field("identity_status", pa.string()),
        pa.field("time_parse_status", pa.string()),
        pa.field("order_code", pa.string()),
        pa.field("order_price_raw", pa.string()),
        pa.field("source_file_id", pa.string()),
        pa.field("source_file_path", pa.string()),
        pa.field("source_sha256", pa.string()),
        pa.field("source_row_number", pa.int64()),
        pa.field("source_row_number_status", pa.string()),
        pa.field("source_record_ordinal", pa.int64()),
        pa.field("ingestion_batch_id", pa.string()),
        pa.field("data_type", pa.string()),
    ]
    metadata = {
        b"dwd.ods.data_type": data_type.encode(),
        b"dwd.ods.source_file_id": b"a" * 64,
        b"dwd.ods.source_file_path": b"source/order.csv",
        b"dwd.ods.source_sha256": b"b" * 64,
        b"dwd.ods.batch_id": b"batch-1",
    }
    if meta_change:
        metadata.update(meta_change)
    if remove:
        fields = [field for field in fields if field.name != remove]
    schema = pa.schema(fields, metadata=metadata)
    data = []
    for ordinal, changes in enumerate(rows, 1):
        row = {
            "wind_code": "000001.SZ",
            "trade_date": "20261030",
            "event_time_raw": "93000000",
            "identity_status": "VALID",
            "time_parse_status": "VALID",
            "order_code": "?",
            "order_price_raw": "2748800",
            "source_file_id": "a" * 64,
            "source_file_path": "source/order.csv",
            "source_sha256": "b" * 64,
            "source_row_number": None,
            "source_row_number_status": "NOT_RECORDED_IN_ODS",
            "source_record_ordinal": ordinal,
            "ingestion_batch_id": "batch-1",
            "data_type": data_type,
        }
        row.update(changes)
        data.append(row)
    source = tmp_path / "dwd" / "input.parquet"
    source.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(data, schema=schema), source)
    return source


@pytest.mark.parametrize("data_type", ["market_snapshot", "tick_trade", "tick_order"])
def test_quarantine_keeps_full_row_and_all_rule_reasons(tmp_path, rules, data_type):
    source = create_dwd(
        tmp_path,
        [
            {},
            {"event_time_raw": "", "time_parse_status": "EMPTY"},
            {"wind_code": "", "identity_status": "MISMATCH"},
        ],
        data_type,
    )
    before = hashlib.sha256(source.read_bytes()).hexdigest()
    output = tmp_path / "quarantine" / "bad.parquet"
    summary = write_quarantine(source, output, rules=rules, batch_size=1)
    assert (
        summary.input_rows,
        summary.valid_rows,
        summary.quarantined_rows,
        summary.violations,
    ) == (3, 1, 2, 4)
    parquet = pq.ParquetFile(output)
    rows = parquet.read().to_pylist()
    assert [row["rule_id"] for row in rows] == [
        "DWD_REQUIRED_EVENT_TIME",
        "DWD_TIME_VALID",
        "DWD_REQUIRED_SYMBOL",
        "DWD_IDENTITY_VALID",
    ]
    assert all(row["source_file_id"] == "a" * 64 for row in rows)
    assert all(row["source_file_path"] == "source/order.csv" for row in rows)
    assert all(row["source_row_number"] is None for row in rows)
    assert all(row["batch_id"] == "batch-1" and row["detected_at"].tzinfo for row in rows)
    assert all(row["error_code"] and row["error_message"] for row in rows)
    assert all(row["order_code"] == "?" and row["order_price_raw"] == "2748800" for row in rows)
    assert parquet.schema_arrow.metadata[b"quality.rules_version"] == b"1.0.0"
    assert hashlib.sha256(source.read_bytes()).hexdigest() == before


def test_no_violations_produces_empty_quarantine(tmp_path, rules):
    source = create_dwd(tmp_path, [{}])
    output = tmp_path / "quarantine" / "empty.parquet"
    summary = write_quarantine(source, output, rules=rules)
    assert (summary.valid_rows, summary.quarantined_rows, summary.violations) == (1, 0, 0)
    assert pq.ParquetFile(output).metadata.num_rows == 0


@pytest.mark.parametrize("batch_size", [1, 2, 16])
def test_quarantine_retains_unchecked_fields_and_violation_order(tmp_path, rules, batch_size):
    source = create_dwd(
        tmp_path,
        [
            {"order_code": "valid"},
            {
                "event_time_raw": "",
                "time_parse_status": "EMPTY",
                "order_code": "A",
                "order_price_raw": "10000",
            },
            {},
            {"wind_code": "", "identity_status": "MISMATCH", "order_code": "B"},
        ],
    )
    output = tmp_path / "quarantine" / "bad.parquet"
    summary = write_quarantine(source, output, rules=rules, batch_size=batch_size)
    rows = pq.ParquetFile(output).read().to_pylist()
    assert (
        summary.input_rows,
        summary.valid_rows,
        summary.quarantined_rows,
        summary.violations,
    ) == (
        4,
        2,
        2,
        4,
    )
    assert [
        (row["source_record_ordinal"], row["rule_id"], row["order_code"], row["order_price_raw"])
        for row in rows
    ] == [
        (2, "DWD_REQUIRED_EVENT_TIME", "A", "10000"),
        (2, "DWD_TIME_VALID", "A", "10000"),
        (4, "DWD_REQUIRED_SYMBOL", "B", "2748800"),
        (4, "DWD_IDENTITY_VALID", "B", "2748800"),
    ]


def test_missing_rule_field_or_corrupt_lineage_fails_without_publication(tmp_path, rules):
    source = create_dwd(tmp_path, [{}], remove="time_parse_status")
    output = tmp_path / "quarantine" / "bad.parquet"
    with pytest.raises(QualityError, match="rule field"):
        write_quarantine(source, output, rules=rules)
    assert not output.exists()
    source = create_dwd(tmp_path, [{"source_file_id": "c" * 64}])
    with pytest.raises(QualityError, match="Inconsistent DWD lineage"):
        write_quarantine(source, output, rules=rules)
    assert not output.exists()
    assert list(output.parent.iterdir()) == []


def test_bad_row_number_and_existing_output_are_rejected(tmp_path, rules):
    source = create_dwd(tmp_path, [{"source_row_number": 2}])
    output = tmp_path / "quarantine" / "bad.parquet"
    with pytest.raises(QualityError, match="physical line"):
        write_quarantine(source, output, rules=rules)
    assert not output.exists()
    output.write_bytes(b"existing")
    with pytest.raises(QualityError, match="already exists"):
        write_quarantine(source, output, rules=rules)
    assert output.read_bytes() == b"existing"
    with pytest.raises(QualityError, match="outside"):
        write_quarantine(source, source.parent / "bad.parquet", rules=rules)


@pytest.mark.parametrize("change", ["extra", "missing", "unknown", "bad_values", "duplicate"])
def test_invalid_config_fails_closed(tmp_path, change):
    config = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))
    if change == "extra":
        config["rules"][0]["extra"] = True
    elif change == "missing":
        del config["rules"][0]["error_code"]
    elif change == "unknown":
        config["rules"][0]["check"] = "guess"
    elif change == "bad_values":
        config["rules"][0]["allowed_values"] = ["x"]
    else:
        config["rules"].append(deepcopy(config["rules"][0]))
    path = tmp_path / "rules.yaml"
    path.write_text(yaml.safe_dump(config), encoding="utf-8")
    with pytest.raises(QualityError):
        load_quality_rules(path)


def test_direct_invalid_rule_construction_is_rejected():
    with pytest.raises(QualityError):
        QualityRule("TEST", ("tick_order",), "x", "allowed", (), "E", "message")
    with pytest.raises(QualityError):
        QualityRules("1.0.0", ())


def test_late_lineage_error_discards_partial_output(tmp_path, rules):
    source = create_dwd(
        tmp_path,
        [
            {"event_time_raw": "bad", "time_parse_status": "INVALID_FORMAT"},
            {"ingestion_batch_id": "wrong"},
        ],
    )
    output = tmp_path / "quarantine" / "bad.parquet"
    with pytest.raises(QualityError, match="record 2"):
        write_quarantine(source, output, rules=rules, batch_size=1)
    assert not output.exists()
    assert list(output.parent.iterdir()) == []


def test_duplicate_yaml_keys_rejected(tmp_path):
    path = tmp_path / "rules.yaml"
    path.write_text('rules_version: "1.0.0"\nrules_version: "2.0.0"\nrules: []\n', encoding="utf-8")
    with pytest.raises(QualityError, match="Duplicate"):
        load_quality_rules(path)


def test_real_ods_to_dwd_to_quarantine_pipeline(tmp_path, rules):
    schema = load_ods_schema(ROOT / "configs" / "schema" / "field_mapping.yaml")
    dataset = schema.datasets["tick_order"]
    folder = tmp_path / "source" / "000001.SZ"
    folder.mkdir(parents=True)
    csv_path = folder / dataset.source_file
    with csv_path.open("w", encoding="gb18030", newline="") as file:
        writer = csv.writer(file)
        writer.writerow([field.source_name for field in dataset.fields])
        writer.writerow(
            ["000001.SZ", "000001", "20261030", "bad", "1", "2", "?", "?", "10000", "100", ""]
        )
    metadata = load_orders(
        csv_path,
        tmp_path / "ods",
        ods_schema=schema,
        batch_id="batch-1",
        config=OdsConversionConfig(batch_size_rows=1),
    )
    dwd = tmp_path / "dwd" / "orders.parquet"
    write_standardized_orders(
        Path(metadata.ods_file_path),
        dwd,
        ods_schema=schema,
        price_profiles=PriceProfiles("1.0.0", ()),
        enum_mappings=load_order_enum_mappings(
            ROOT / "configs" / "schema" / "order_enum_mappings.yaml"
        ),
        source_csv_path=csv_path,
        source_encoding="gb18030",
    )
    output = tmp_path / "quarantine" / "orders.parquet"
    summary = write_quarantine(dwd, output, rules=rules)
    row = pq.ParquetFile(output).read().to_pylist()[0]
    assert (summary.input_rows, summary.quarantined_rows, summary.violations) == (1, 1, 1)
    assert row["rule_id"] == "DWD_TIME_VALID"
    assert row["source_row_number"] == 2
    assert row["event_time_raw"] == "bad"
    assert row["order_id"] == "1"
    assert row["exchange_order_id"] == "2"
    assert row["order_type"] == "?"
    assert row["order_price_raw"] == "10000"
