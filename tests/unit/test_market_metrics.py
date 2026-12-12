import hashlib
import json
from datetime import date, time
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ashare_warehouse.dws.market_metrics import (
    MarketMetricError,
    _Aggregate,
    _minute_row,
    write_market_metrics,
)

DAY = date(2026, 10, 30)
DATE = "20261030"
SOURCE = "a" * 64


def _trade(symbol, minute, *, status="OK", quantity_unit="TEST_QUANTITY"):
    verified = status == "OK"
    return {
        "symbol": symbol,
        "trade_date": DAY,
        "minute_start": minute,
        "raw_record_count": 1,
        "eligible_count": 1,
        "quarantined_count": 0,
        "invalid_identity_count": 0,
        "classified_execution_count": int(verified),
        "classified_non_execution_count": 0,
        "unknown_event_count": int(not verified),
        "invalid_quantity_count": 0,
        "invalid_amount_count": 0,
        "trade_count": 1 if verified else None,
        "trade_count_status": status,
        "trade_volume": Decimal("2") if verified else None,
        "trade_volume_status": status,
        "quantity_unit": quantity_unit if verified else None,
        "trade_amount": Decimal("3") if verified else None,
        "trade_amount_status": status,
        "amount_unit": "TEST_AMOUNT" if verified else None,
    }


def _order(symbol, minute):
    return {
        "symbol": symbol,
        "trade_date": DAY,
        "minute_start": minute,
        "raw_record_count": 2,
        "eligible_record_count": 2,
        "quarantined_count": 0,
        "invalid_identity_count": 0,
    }


def _metadata(symbol, kind):
    return {
        b"dwd.ods.security_code": symbol.encode(),
        b"dwd.ods.trade_date": DATE.encode(),
        b"dwd.ods.data_type": kind.encode(),
        b"dws.metric_version": b"1.0.0",
        b"dwd.ods.source_file_id": b"source",
        b"dws.source_dwd_sha256": SOURCE.encode(),
        b"dws.order_dwd_sha256": SOURCE.encode(),
        b"dws.trade_dwd_sha256": SOURCE.encode(),
    }


def _topic(tmp_path, symbol, topic, rows):
    directory = tmp_path / f"{symbol}-{topic}"
    directory.mkdir()
    path = directory / "minute_metrics.parquet"
    kind = "tick_trade" if topic == "trade" else "tick_order"
    pq.write_table(
        pa.Table.from_pylist(rows).replace_schema_metadata(_metadata(symbol, kind)), path
    )
    summary = {
        "version": "1.0.0",
        "symbol": symbol,
        "trade_date": DATE,
        "minute_metrics_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "input_rows": sum(row["raw_record_count"] for row in rows) + 1,
        "unbucketed_rows": 1,
        "minute_count": len(rows),
        "source_dwd_sha256": SOURCE,
        "order_dwd_sha256": SOURCE,
        "trade_dwd_sha256": SOURCE,
    }
    (directory / "summary.json").write_text(json.dumps(summary), encoding="utf-8")
    return directory


def _quote(tmp_path, symbol):
    path = tmp_path / f"{symbol}-quote.parquet"
    base = {
        "symbol": symbol,
        "market": "SZ",
        "trade_date_standard": DAY,
        "time_parse_status": "VALID",
        "identity_status": "VALID",
        "source_file_id": "source",
    }
    rows = [
        {**base, "event_time": time(9, 29, 59, 999000), "source_record_ordinal": 1},
        {**base, "event_time": time(9, 30), "source_record_ordinal": 2},
        {**base, "event_time": None, "time_parse_status": "INVALID", "source_record_ordinal": 3},
    ]
    pq.write_table(
        pa.Table.from_pylist(rows).replace_schema_metadata(_metadata(symbol, "market_snapshot")),
        path,
    )
    return path


def _fixture(tmp_path):
    a, b = "000001.SZ", "000002.SZ"
    trade_a = _topic(
        tmp_path,
        a,
        "trade",
        [
            _trade(a, time(9, 29)),
            _trade(a, time(9, 30)),
            _trade(a, time(23, 59)),
        ],
    )
    trade_b = _topic(
        tmp_path,
        b,
        "trade",
        [
            _trade(b, time(9, 30)),
            _trade(b, time(9, 59)),
        ],
    )
    order_a = _topic(tmp_path, a, "order", [_order(a, time(9, 30))])
    quote_a = _quote(tmp_path, a)
    manifest = {
        "scope_label": "synthetic_sample",
        "trade_date": DATE,
        "securities": [
            {"symbol": a, "quote": str(quote_a), "trade": str(trade_a), "order": str(order_a)},
            {"symbol": b, "quote": None, "trade": str(trade_b), "order": None},
            {"symbol": "600000.SH", "quote": None, "trade": None, "order": None},
        ],
    }
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path, manifest


def test_market_minute_hour_and_explicit_coverage_are_recomputable(tmp_path):
    manifest, _ = _fixture(tmp_path)
    output = tmp_path / "out"
    summary = write_market_metrics(manifest, output)
    coverage = pq.read_table(output / "coverage.parquet").to_pylist()
    minutes = pq.read_table(output / "minute_activity.parquet").to_pylist()
    hours = pq.read_table(output / "hourly_activity.parquet").to_pylist()
    assert summary["scope_interpretation"] == "EXPLICIT_MANIFEST_NOT_FULL_MARKET"
    sz = next(row for row in coverage if row["market"] == "SZ")
    sh = next(row for row in coverage if row["market"] == "SH")
    assert (sz["expected_symbols"], sz["trade_input_symbols"], sz["order_input_symbols"]) == (
        2,
        2,
        1,
    )
    assert (sh["expected_symbols"], sh["trade_input_symbols"]) == (1, 0)
    assert (sz["quote_unbucketed_records"], sz["trade_unbucketed_records"]) == (1, 2)
    minute = next(row for row in minutes if row["minute_start"] == time(9, 30))
    assert minute["trade_raw_records"] == 2 and minute["order_raw_records"] == 2
    assert minute["trade_active_symbols"] == 2
    assert minute["trade_count"] == 2 and minute["trade_volume"] == Decimal(4)
    assert minute["trade_amount"] == Decimal(6) and minute["trade_amount_status"] == "OK_OBSERVED"
    hour = next(row for row in hours if row["hour_start"] == time(9))
    assert hour["trade_active_symbols"] == 2 and hour["trade_symbol_minutes"] == 4
    assert hour["trade_raw_records"] == 4 and hour["trade_count"] == 4
    assert hour["quote_raw_records"] == 2 and hour["quote_active_symbols"] == 1
    assert next(row for row in minutes if row["minute_start"] == time(23, 59))["trade_count"] == 1
    assert any(row["hour_start"] == time(23) for row in hours)
    assert all("sector" not in row for row in minutes)
    assert (output / "summary.json").is_file()
    with pytest.raises(MarketMetricError, match="already exists"):
        write_market_metrics(manifest, output)


def test_unverified_or_incompatible_units_never_produce_partial_core_metrics():
    agg = _Aggregate()
    first = _trade("000001.SZ", time(9, 30))
    second = _trade("000002.SZ", time(9, 30), status="UNKNOWN_EVENT_SEMANTICS")
    agg.add("trade", 1, first)
    agg.add("trade", 1, second)
    result = agg.result()
    assert all(result[field] is None for field in ("trade_count", "trade_volume", "trade_amount"))
    assert result["unknown_trade_event_records"] == 1
    agg = _Aggregate()
    agg.add("trade", 1, first)
    agg.add("trade", 1, _trade("000002.SZ", time(9, 30), quantity_unit="OTHER_UNIT"))
    result = agg.result()
    assert result["trade_count"] == 2 and result["trade_amount"] == Decimal(6)
    assert result["trade_volume"] is None and result["quantity_unit"] is None


def test_filtered_trade_values_cannot_enter_core_sums():
    row = _trade("000001.SZ", time(9, 30))
    row["trade_count_status"] = row["trade_volume_status"] = row["trade_amount_status"] = (
        "OK_FILTERED"
    )
    agg = _Aggregate()
    agg.add("trade", 1, row)
    assert all(
        agg.result()[metric] is None for metric in ("trade_count", "trade_volume", "trade_amount")
    )


def test_inconsistent_verified_trade_states_are_rejected():
    row = _trade("000001.SZ", time(9, 30), status="UNKNOWN_EVENT_SEMANTICS")
    row["trade_count_status"] = "OK"
    row["trade_count"] = 1
    with pytest.raises(MarketMetricError, match="incomplete"):
        _minute_row(row, "000001.SZ", DAY, "trade")


def test_hourly_overflow_does_not_return_partial_amount():
    agg = _Aggregate()
    row = _trade("000001.SZ", time(9, 30))
    row["trade_amount"] = Decimal("9" * 58)
    agg.add("trade", 1, row)
    agg.add("trade", 1, row)
    result = agg.result()
    assert result["trade_amount"] is None
    assert result["trade_amount_status"] == "ARITHMETIC_OVERFLOW"
    assert result["trade_count"] == 2


@pytest.mark.parametrize("bad", ["duplicate_symbol", "duplicate_path", "missing_path", "date"])
def test_manifest_errors_are_explicit(tmp_path, bad):
    path, manifest = _fixture(tmp_path)
    if bad == "duplicate_symbol":
        manifest["securities"].append(dict(manifest["securities"][0]))
    elif bad == "duplicate_path":
        manifest["securities"][1]["quote"] = manifest["securities"][0]["quote"]
    elif bad == "missing_path":
        manifest["securities"][0]["quote"] = str(tmp_path / "missing")
    else:
        manifest["trade_date"] = "20260230"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    output = tmp_path / "out"
    with pytest.raises(MarketMetricError):
        write_market_metrics(path, output)
    assert not output.exists()


@pytest.mark.parametrize(
    "bad", ["hash", "duplicate_minute", "source_mismatch", "counts", "missing_column"]
)
def test_incomplete_or_inconsistent_upstream_results_are_rejected(tmp_path, bad):
    manifest, config = _fixture(tmp_path)
    directory = Path(config["securities"][0]["trade"])
    data = directory / "minute_metrics.parquet"
    summary_path = directory / "summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    if bad == "hash":
        summary["minute_metrics_sha256"] = "0" * 64
    elif bad == "counts":
        summary["input_rows"] += 1
    elif bad == "source_mismatch":
        summary["source_dwd_sha256"] = "b" * 64
    elif bad == "duplicate_minute":
        parquet = pq.read_table(data)
        pq.write_table(pa.concat_tables([parquet, parquet.slice(0, 1)]), data)
        summary["minute_metrics_sha256"] = hashlib.sha256(data.read_bytes()).hexdigest()
    else:
        pq.write_table(pq.read_table(data).drop(["trade_volume_status"]), data)
        summary["minute_metrics_sha256"] = hashlib.sha256(data.read_bytes()).hexdigest()
    summary_path.write_text(json.dumps(summary), encoding="utf-8")
    output = tmp_path / "out"
    with pytest.raises(MarketMetricError):
        write_market_metrics(manifest, output)
    assert not output.exists()


def test_trade_and_order_must_reference_the_same_trade_input(tmp_path):
    manifest, config = _fixture(tmp_path)
    directory = Path(config["securities"][0]["order"])
    data = directory / "minute_metrics.parquet"
    table = pq.read_table(data)
    metadata = dict(table.schema.metadata)
    metadata[b"dws.trade_dwd_sha256"] = b"b" * 64
    pq.write_table(table.replace_schema_metadata(metadata), data)
    summary_path = directory / "summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    summary["trade_dwd_sha256"] = "b" * 64
    summary["minute_metrics_sha256"] = hashlib.sha256(data.read_bytes()).hexdigest()
    summary_path.write_text(json.dumps(summary), encoding="utf-8")
    with pytest.raises(MarketMetricError, match="different trade inputs"):
        write_market_metrics(manifest, tmp_path / "out")
