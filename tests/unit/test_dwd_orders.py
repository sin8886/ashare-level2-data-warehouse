import csv
import hashlib
from copy import deepcopy
from datetime import date
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq
import pytest
import yaml

from ashare_warehouse.dwd.orders import (
    OrderMappingError,
    iter_standardized_orders,
    load_order_enum_mappings,
    write_standardized_orders,
)
from ashare_warehouse.dwd.quotes import (
    PriceEvidence,
    PriceProfile,
    PriceProfileError,
    PriceProfiles,
    QuoteStandardizationError,
)
from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.load_orders import load_orders
from ashare_warehouse.ods.schema import load_ods_schema

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def schema():
    return load_ods_schema(ROOT / "configs" / "schema" / "field_mapping.yaml")


@pytest.fixture
def profiles():
    return PriceProfiles("1.0.0", ())


@pytest.fixture
def rule():
    scope = {
        "market": "SZ",
        "scope": "SECURITY",
        "symbol": "000001.SZ",
        "field_name": "order_code",
        "raw_value": "X",
        "standard_value": "BUY",
        "effective_from": "20261030",
        "effective_to": "20261030",
    }
    return {
        **scope,
        "validation_status": "VERIFIED",
        "evidence": {**scope, "reference": "synthetic evidence"},
    }


def load_rules(tmp_path, rules):
    path = tmp_path / "enum.yaml"
    path.write_text(yaml.safe_dump({"mapping_version": "1.0.0", "rules": rules}), encoding="utf-8")
    return load_order_enum_mappings(path)


def make_orders(tmp_path, schema, changes):
    dataset = schema.datasets["tick_order"]
    directory = tmp_path / "source" / "000001.SZ"
    directory.mkdir(parents=True)
    csv_path = directory / dataset.source_file
    rows = []
    for change in changes:
        row = dict.fromkeys((f.target_name for f in dataset.fields), "")
        row.update(
            wind_code="000001.SZ",
            exchange_code="000001",
            trade_date="20261030",
            event_time_raw="93000000",
            order_id="001",
            exchange_order_id="0002",
            order_type="A",
            order_code="X",
            order_price_raw="10000",
            order_quantity_raw="100",
        )
        row.update(change)
        rows.append(row)
    with csv_path.open("w", encoding="gb18030", newline="") as file:
        writer = csv.writer(file)
        writer.writerow([f.source_name for f in dataset.fields])
        writer.writerows([[row[f.target_name] for f in dataset.fields] for row in rows])
    meta = load_orders(
        csv_path,
        tmp_path / "ods",
        ods_schema=schema,
        batch_id="batch-1",
        config=OdsConversionConfig(batch_size_rows=2),
    )
    return Path(meta.ods_file_path), csv_path, rows


def test_unknown_values_preserve_all_rows_identifiers_and_raw_values(tmp_path, schema, profiles):
    mappings = load_order_enum_mappings(ROOT / "configs" / "schema" / "order_enum_mappings.yaml")
    source, csv_path, original = make_orders(
        tmp_path,
        schema,
        [
            {},
            {},
            {
                "order_type": "?",
                "order_code": "",
                "event_time_raw": "bad",
                "order_price_raw": "2748800",
                "exchange_order_id": "0003",
            },
        ],
    )
    before = hashlib.sha256(source.read_bytes()).hexdigest()
    batches = list(
        iter_standardized_orders(
            source, ods_schema=schema, price_profiles=profiles, enum_mappings=mappings, batch_size=1
        )
    )
    rows = [batch.to_pylist()[0] for batch in batches]
    assert [{key: row[key] for key in original[0]} for row in rows] == original
    assert [row["source_record_ordinal"] for row in rows] == [1, 2, 3]
    assert [row["order_type_status"] for row in rows] == ["NO_MATCH"] * 3
    assert [row["order_direction_status"] for row in rows] == ["NO_MATCH", "NO_MATCH", "EMPTY"]
    assert all(
        row["order_type_standard"] is None and row["order_direction"] is None for row in rows
    )
    assert all(
        row["order_price"] is None and row["order_price_unit_status"] == "NO_MATCH" for row in rows
    )
    assert all(row["price_semantics_status"] == "UNCONFIRMED" for row in rows)
    assert rows[2]["time_parse_status"] == "INVALID_FORMAT"
    assert rows[0]["source_sha256"] == hashlib.sha256(csv_path.read_bytes()).hexdigest()
    assert rows[0]["source_row_number_status"] == "NOT_RECORDED_IN_ODS"
    assert hashlib.sha256(source.read_bytes()).hexdigest() == before


def test_scoped_verified_rules_unknown_conflicts_and_identity(tmp_path, schema, profiles, rule):
    type_rule = deepcopy(rule)
    type_rule.update(field_name="order_type", raw_value="A", standard_value="LIMIT")
    type_rule["evidence"].update(field_name="order_type", raw_value="A", standard_value="LIMIT")
    mappings = load_rules(tmp_path, [rule, type_rule])
    source, _, _ = make_orders(
        tmp_path, schema, [{}, {"order_code": "?"}, {"wind_code": "000002.SZ"}]
    )
    rows = next(
        iter_standardized_orders(
            source, ods_schema=schema, price_profiles=profiles, enum_mappings=mappings
        )
    ).to_pylist()
    assert (rows[0]["order_type_standard"], rows[0]["order_type_status"]) == ("LIMIT", "VERIFIED")
    assert (rows[0]["order_direction"], rows[0]["order_direction_status"]) == ("BUY", "VERIFIED")
    assert (rows[1]["order_direction"], rows[1]["order_direction_status"]) == (None, "NO_MATCH")
    assert (rows[2]["order_direction"], rows[2]["order_direction_status"]) == (
        None,
        "NOT_EVALUATED_IDENTITY",
    )
    scope = dict(market="SZ", symbol="000001.SZ", field_name="order_code", raw_value="X")
    assert mappings.match(**scope, trade_date="20261029") == (None, "NO_MATCH")
    assert mappings.match(**scope, trade_date="20261030") == ("BUY", "VERIFIED")
    assert mappings.match(**{**scope, "symbol": "000002.SZ"}, trade_date="20261030") == (
        None,
        "NO_MATCH",
    )
    unconfirmed = deepcopy(rule)
    unconfirmed["validation_status"] = "UNCONFIRMED"
    assert load_rules(tmp_path, [unconfirmed]).match(**scope, trade_date="20261030") == (
        None,
        "UNCONFIRMED",
    )
    assert load_rules(tmp_path, [rule, unconfirmed]).match(**scope, trade_date="20261030") == (
        None,
        "CONFLICT",
    )


@pytest.mark.parametrize(
    "change", ["unknown", "missing", "date", "status", "direction", "evidence"]
)
def test_invalid_config_fails_closed(tmp_path, rule, change):
    if change == "unknown":
        rule["extra"] = "x"
    elif change == "missing":
        del rule["scope"]
    elif change == "date":
        rule["effective_to"] = "20260230"
    elif change == "status":
        rule["validation_status"] = "UNKNOWN"
    elif change == "direction":
        rule["standard_value"] = "CANCEL"
        rule["evidence"]["standard_value"] = "CANCEL"
    else:
        rule["evidence"]["market"] = "SH"
    with pytest.raises(OrderMappingError):
        load_rules(tmp_path, [rule])


def test_writing_verifies_source_lines_and_wont_overwrite(tmp_path, schema, profiles):
    mappings = load_rules(tmp_path, [])
    source, csv_path, _ = make_orders(
        tmp_path, schema, [{"order_type": "A\nB"}, {"order_id": "002"}]
    )
    output = tmp_path / "dwd" / "orders.parquet"
    assert (
        write_standardized_orders(
            source,
            output,
            ods_schema=schema,
            price_profiles=profiles,
            enum_mappings=mappings,
            source_csv_path=csv_path,
            source_encoding="gb18030",
            batch_size=1,
        )
        == 2
    )
    rows = pq.ParquetFile(output).read().to_pylist()
    assert [row["source_row_number"] for row in rows] == [2, 4]
    assert all(row["source_row_number_status"] == "VERIFIED_FROM_SOURCE" for row in rows)
    with pytest.raises(QuoteStandardizationError, match="already exists"):
        write_standardized_orders(
            source, output, ods_schema=schema, price_profiles=profiles, enum_mappings=mappings
        )
    with pytest.raises(QuoteStandardizationError, match="outside"):
        write_standardized_orders(
            source,
            source.parent / "other.parquet",
            ods_schema=schema,
            price_profiles=profiles,
            enum_mappings=mappings,
        )


def test_changed_source_is_not_published(tmp_path, schema, profiles):
    mappings = load_rules(tmp_path, [])
    source, csv_path, _ = make_orders(tmp_path, schema, [{}])
    csv_path.write_bytes(csv_path.read_bytes() + b"x")
    output = tmp_path / "dwd" / "orders.parquet"
    with pytest.raises(QuoteStandardizationError, match="size"):
        write_standardized_orders(
            source,
            output,
            ods_schema=schema,
            price_profiles=profiles,
            enum_mappings=mappings,
            source_csv_path=csv_path,
            source_encoding="gb18030",
        )
    assert not output.exists()


def test_price_requires_order_scoped_profile_and_semantics_remain_unconfirmed(tmp_path, schema):
    mappings = load_rules(tmp_path, [])
    source, _, _ = make_orders(
        tmp_path, schema, [{}, {"wind_code": "000002.SZ", "order_price_raw": "2748800"}]
    )
    evidence = PriceEvidence(
        reference="synthetic test evidence",
        scope="SECURITY",
        market="SZ",
        symbol="000001.SZ",
        data_type="tick_order",
        field_name="order_price_raw",
        effective_from=date(2026, 10, 30),
        effective_to=date(2026, 10, 30),
    )
    profile = PriceProfile(
        market="SZ",
        data_type="tick_order",
        field_name="order_price_raw",
        scope="SECURITY",
        symbol="000001.SZ",
        effective_from=date(2026, 10, 30),
        effective_to=date(2026, 10, 30),
        scale_factor=Decimal("0.5"),
        validation_status="VERIFIED",
        evidence=evidence,
    )
    profiles = PriceProfiles("1.0.0", (profile,))
    rows = next(
        iter_standardized_orders(
            source, ods_schema=schema, price_profiles=profiles, enum_mappings=mappings
        )
    ).to_pylist()
    assert rows[0]["order_price"] == Decimal("5000")
    assert rows[0]["order_price_unit_status"] == "VERIFIED"
    assert rows[0]["price_semantics_status"] == "UNCONFIRMED"
    assert rows[1]["order_price"] is None
    assert rows[1]["order_price_unit_status"] == "NOT_EVALUATED_IDENTITY"
    conflict = PriceProfiles("1.0.0", (profile, profile))
    result = next(
        iter_standardized_orders(
            source, ods_schema=schema, price_profiles=conflict, enum_mappings=mappings
        )
    ).to_pylist()[0]
    assert result["order_price"] is None
    assert result["order_price_unit_status"] == "CONFLICT"
    with pytest.raises(PriceProfileError):
        profiles.match(
            market="SZ",
            symbol="000001.SZ",
            data_type="tick_trade",
            field_name="order_price_raw",
            trade_date="20261030",
        )


def test_market_rules_require_market_evidence_and_conflict_with_security(tmp_path, rule):
    market_rule = deepcopy(rule)
    market_rule.update(scope="MARKET", symbol=None)
    market_rule["evidence"].update(scope="MARKET", symbol=None)
    scope = dict(market="SZ", symbol="000002.SZ", field_name="order_code", raw_value="X")
    assert load_rules(tmp_path, [market_rule]).match(**scope, trade_date="20261030") == (
        "BUY",
        "VERIFIED",
    )
    scope["symbol"] = "000001.SZ"
    assert load_rules(tmp_path, [market_rule, rule]).match(**scope, trade_date="20261030") == (
        None,
        "CONFLICT",
    )
    market_rule["evidence"]["scope"] = "SECURITY"
    with pytest.raises(OrderMappingError):
        load_rules(tmp_path, [market_rule])


def test_failed_write_is_not_published(tmp_path, schema, profiles, monkeypatch):
    import ashare_warehouse.dwd.orders as orders

    mappings = load_rules(tmp_path, [])
    source, _, _ = make_orders(tmp_path, schema, [{}, {}])
    output = tmp_path / "dwd" / "orders.parquet"
    real_batches = orders._order_batches

    def broken(*args):
        yield next(real_batches(*args))
        raise RuntimeError("interrupted")

    monkeypatch.setattr(orders, "_order_batches", broken)
    with pytest.raises(RuntimeError, match="interrupted"):
        write_standardized_orders(
            source,
            output,
            ods_schema=schema,
            price_profiles=profiles,
            enum_mappings=mappings,
            batch_size=1,
        )
    assert not output.exists()
    assert list(output.parent.iterdir()) == []
