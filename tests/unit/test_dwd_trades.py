import csv
import hashlib
from datetime import date, time
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq
import pytest
import yaml

from ashare_warehouse.dwd.quotes import (
    PriceEvidence,
    PriceProfile,
    PriceProfileError,
    PriceProfiles,
    QuoteStandardizationError,
    load_price_profiles,
)
from ashare_warehouse.dwd.trades import iter_standardized_trades, write_standardized_trades
from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.load_trades import load_trades
from ashare_warehouse.ods.schema import load_ods_schema

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def ods_schema():
    return load_ods_schema(ROOT / "configs" / "schema" / "field_mapping.yaml")


@pytest.fixture
def empty_profiles():
    return load_price_profiles(ROOT / "configs" / "schema" / "price_profiles.yaml")


def trade_profile(*, symbol="000001.SZ", status="VERIFIED"):
    evidence = PriceEvidence(
        reference="synthetic test evidence",
        scope="SECURITY",
        market="SZ",
        symbol=symbol,
        data_type="tick_trade",
        field_name="trade_price_raw",
        effective_from=date(2026, 10, 30),
        effective_to=date(2026, 10, 30),
    )
    return PriceProfile(
        market="SZ",
        data_type="tick_trade",
        field_name="trade_price_raw",
        scope="SECURITY",
        symbol=symbol,
        effective_from=date(2026, 10, 30),
        effective_to=date(2026, 10, 30),
        scale_factor=Decimal("0.5"),
        validation_status=status,
        evidence=evidence,
    )


def make_trade_ods(tmp_path, ods_schema, changes):
    dataset = ods_schema.datasets["tick_trade"]
    directory = tmp_path / "source" / "000001.SZ"
    directory.mkdir(parents=True)
    csv_path = directory / dataset.source_file
    rows = []
    for change in changes:
        row = dict.fromkeys((field.target_name for field in dataset.fields), "")
        row.update(
            wind_code="000001.SZ",
            exchange_code="000001",
            trade_date="20261030",
            event_time_raw="93000000",
            trade_id="10",
            trade_code="F",
            order_code="0",
            bs_flag="B",
            trade_price_raw="1000",
            trade_quantity_raw="100",
            ask_order_ref="0001",
            bid_order_ref="0",
        )
        row.update(change)
        rows.append(row)
    with csv_path.open("w", encoding="gb18030", newline="") as file:
        writer = csv.writer(file)
        writer.writerow([field.source_name for field in dataset.fields])
        writer.writerows([[row[field.target_name] for field in dataset.fields] for row in rows])
    metadata = load_trades(
        csv_path,
        tmp_path / "ods",
        ods_schema=ods_schema,
        batch_id="batch-1",
        config=OdsConversionConfig(batch_size_rows=2),
    )
    return Path(metadata.ods_file_path), csv_path, rows


def test_events_are_preserved_without_deduplication_or_direction_inference(
    tmp_path, ods_schema, empty_profiles
):
    source, csv_path, original = make_trade_ods(
        tmp_path,
        ods_schema,
        [
            {},
            {},
            {
                "trade_id": "10",
                "ask_order_ref": "",
                "bid_order_ref": "0003",
                "event_time_raw": "bad",
                "bs_flag": "?",
            },
        ],
    )
    before = hashlib.sha256(source.read_bytes()).hexdigest()
    batches = list(
        iter_standardized_trades(
            source, ods_schema=ods_schema, price_profiles=empty_profiles, batch_size=1
        )
    )
    rows = [batch.to_pylist()[0] for batch in batches]
    assert len(rows) == 3
    assert [{key: row[key] for key in original[0]} for row in rows] == original
    assert [row["source_record_ordinal"] for row in rows] == [1, 2, 3]
    assert [row["duplicate_status"] for row in rows] == [
        "RAW_EXACT_FIRST_OBSERVED",
        "RAW_EXACT_REPEAT_CANDIDATE",
        "RAW_EXACT_FIRST_OBSERVED",
    ]
    assert all(row["trade_direction"] is None for row in rows)
    assert all(row["trade_direction_source"] == "bs_flag" for row in rows)
    assert all(row["trade_direction_status"] == "UNCONFIRMED" for row in rows)
    assert rows[0]["event_time"] == time(9, 30)
    assert rows[2]["time_parse_status"] == "INVALID_FORMAT"
    assert rows[0]["trade_price"] is None
    assert rows[0]["trade_price_unit_status"] == "NO_MATCH"
    assert rows[0]["trade_quantity_numeric_unscaled"] == Decimal("100")
    assert rows[0]["trade_quantity_numeric_unit_status"] == "UNCONFIRMED"
    assert rows[0]["source_row_number"] is None
    assert rows[0]["source_row_number_status"] == "NOT_RECORDED_IN_ODS"
    assert rows[0]["source_sha256"] == hashlib.sha256(csv_path.read_bytes()).hexdigest()
    assert rows[0]["ingestion_batch_id"] == "batch-1"
    assert hashlib.sha256(source.read_bytes()).hexdigest() == before


@pytest.mark.parametrize(
    ("profiles", "expected_status", "expected_price"),
    [
        ((trade_profile(),), "VERIFIED", Decimal("500")),
        ((trade_profile(status="UNCONFIRMED"),), "UNCONFIRMED", None),
        ((trade_profile(), trade_profile()), "CONFLICT", None),
        ((trade_profile(symbol="000002.SZ"),), "NO_MATCH", None),
    ],
)
def test_trade_price_requires_verified_matching_unique_profile(
    tmp_path, ods_schema, profiles, expected_status, expected_price
):
    source, _, _ = make_trade_ods(tmp_path, ods_schema, [{}, {"wind_code": "000002.SZ"}])
    rows = next(
        iter_standardized_trades(
            source, ods_schema=ods_schema, price_profiles=PriceProfiles("1.0.0", profiles)
        )
    ).to_pylist()
    assert rows[0]["trade_price"] == expected_price
    assert rows[0]["trade_price_unit_status"] == expected_status
    assert rows[0]["price_semantics_status"] == "UNCONFIRMED"
    assert rows[1]["trade_price"] is None
    assert rows[1]["trade_price_unit_status"] == "NOT_EVALUATED_IDENTITY"


def test_profile_scope_rejects_quote_trade_cross_matching():
    profiles = PriceProfiles("1.0.0", (trade_profile(),))
    with pytest.raises(PriceProfileError):
        profiles.match(
            market="SZ",
            symbol="000001.SZ",
            data_type="market_snapshot",
            field_name="trade_price_raw",
            trade_date="20261030",
        )
    assert (
        profiles.match(
            market="SZ",
            symbol="000001.SZ",
            data_type="tick_trade",
            field_name="trade_price_raw",
            trade_date="20261031",
        ).status
        == "NO_MATCH"
    )


def test_write_and_verify_multiline_source_without_overwrite(tmp_path, ods_schema, empty_profiles):
    source, csv_path, original = make_trade_ods(
        tmp_path, ods_schema, [{"trade_code": "x\ny"}, {"trade_id": "11", "bs_flag": ""}]
    )
    output = tmp_path / "dwd" / "trades.parquet"
    count = write_standardized_trades(
        source,
        output,
        ods_schema=ods_schema,
        price_profiles=empty_profiles,
        batch_size=1,
        source_csv_path=csv_path,
        source_encoding="gb18030",
    )
    rows = pq.ParquetFile(output).read().to_pylist()
    assert count == len(original) == len(rows)
    assert [row["source_row_number"] for row in rows] == [2, 4]
    assert all(row["source_row_number_status"] == "VERIFIED_FROM_SOURCE" for row in rows)
    assert rows[1]["trade_direction_status"] == "EMPTY"
    with pytest.raises(QuoteStandardizationError, match="already exists"):
        write_standardized_trades(
            source, output, ods_schema=ods_schema, price_profiles=empty_profiles
        )
    with pytest.raises(QuoteStandardizationError, match="outside"):
        write_standardized_trades(
            source,
            source.parent / "other.parquet",
            ods_schema=ods_schema,
            price_profiles=empty_profiles,
        )


def test_invalid_lineage_or_changed_source_never_publishes(tmp_path, ods_schema, empty_profiles):
    source, csv_path, _ = make_trade_ods(tmp_path, ods_schema, [{}])
    csv_path.write_bytes(csv_path.read_bytes() + b"x")
    output = tmp_path / "dwd" / "trades.parquet"
    with pytest.raises(QuoteStandardizationError, match="size"):
        write_standardized_trades(
            source,
            output,
            ods_schema=ods_schema,
            price_profiles=empty_profiles,
            source_csv_path=csv_path,
            source_encoding="gb18030",
        )
    assert not output.exists()


def test_trade_profile_yaml_loads_with_explicit_trade_scope(tmp_path):
    evidence = {
        "reference": "synthetic test evidence",
        "scope": "SECURITY",
        "market": "SZ",
        "symbol": "000001.SZ",
        "data_type": "tick_trade",
        "field_name": "trade_price_raw",
        "effective_from": "20261030",
        "effective_to": "20261030",
    }
    rule = {
        **evidence,
        "scale_factor": "0.5",
        "validation_status": "VERIFIED",
        "evidence": evidence,
    }
    del rule["reference"]
    path = tmp_path / "profiles.yaml"
    path.write_text(
        yaml.safe_dump({"profile_version": "1.0.0", "profiles": [rule]}), encoding="utf-8"
    )
    profiles = load_price_profiles(path)
    assert profiles.require_core_metric_profile(
        market="SZ",
        symbol="000001.SZ",
        data_type="tick_trade",
        field_name="trade_price_raw",
        trade_date="20261030",
    ).scale_factor == Decimal("0.5")
    rule["field_name"] = "last_price_raw"
    path.write_text(
        yaml.safe_dump({"profile_version": "1.0.0", "profiles": [rule]}), encoding="utf-8"
    )
    with pytest.raises(PriceProfileError):
        load_price_profiles(path)


def test_numeric_errors_are_explicit_and_never_rounded(tmp_path, ods_schema):
    source, _, _ = make_trade_ods(
        tmp_path,
        ods_schema,
        [
            {"trade_price_raw": "bad", "trade_quantity_raw": "NaN"},
            {"trade_price_raw": "0.0000000000000000001", "trade_quantity_raw": ""},
            {"trade_price_raw": "", "trade_quantity_raw": "123"},
        ],
    )
    rows = next(
        iter_standardized_trades(
            source, ods_schema=ods_schema, price_profiles=PriceProfiles("1.0.0", (trade_profile(),))
        )
    ).to_pylist()
    assert [row["trade_price_parse_status"] for row in rows] == [
        "INVALID",
        "PRECISION_EXCEEDED",
        "EMPTY",
    ]
    assert [row["trade_price"] for row in rows] == [None] * 3
    assert [row["trade_quantity_numeric_parse_status"] for row in rows] == [
        "INVALID",
        "EMPTY",
        "VALID",
    ]


def test_interrupted_write_does_not_publish(tmp_path, ods_schema, empty_profiles, monkeypatch):
    import ashare_warehouse.dwd.trades as trades

    source, _, _ = make_trade_ods(tmp_path, ods_schema, [{}, {}])
    output = tmp_path / "dwd" / "trades.parquet"
    real_batches = trades._trade_batches

    def broken_batches(*args):
        yield next(real_batches(*args))
        raise RuntimeError("interrupted")

    monkeypatch.setattr(trades, "_trade_batches", broken_batches)
    with pytest.raises(RuntimeError, match="interrupted"):
        write_standardized_trades(
            source, output, ods_schema=ods_schema, price_profiles=empty_profiles, batch_size=1
        )
    assert not output.exists()
    assert list(output.parent.iterdir()) == []


def test_empty_file_remains_empty(tmp_path, ods_schema, empty_profiles):
    source, _, _ = make_trade_ods(tmp_path, ods_schema, [])
    output = tmp_path / "dwd" / "trades.parquet"
    assert (
        write_standardized_trades(
            source, output, ods_schema=ods_schema, price_profiles=empty_profiles
        )
        == 0
    )
    parquet = pq.ParquetFile(output)
    assert parquet.metadata.num_rows == 0
    assert "ask_order_ref" in parquet.schema_arrow.names
