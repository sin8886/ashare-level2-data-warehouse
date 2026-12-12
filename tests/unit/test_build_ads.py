import hashlib
import json
from datetime import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from test_market_metrics import _fixture

from ashare_warehouse.ads.build_ads import _QUOTE_FIELDS, AdsError, build_ads
from ashare_warehouse.dws.market_metrics import write_market_metrics


def _rewrite_topic(directory, topic, *, unknown=False):
    directory = Path(directory)
    data = directory / "minute_metrics.parquet"
    table = pq.read_table(data)
    rows = table.to_pylist()
    if topic == "trade" and unknown:
        for row in rows:
            row.update(
                classified_execution_count=0,
                unknown_event_count=1,
                trade_count=None,
                trade_volume=None,
                trade_amount=None,
                quantity_unit=None,
                amount_unit=None,
                trade_count_status="UNKNOWN_EVENT_SEMANTICS",
                trade_volume_status="UNKNOWN_EVENT_SEMANTICS",
                trade_amount_status="UNKNOWN_EVENT_SEMANTICS",
            )
    if topic == "order":
        for row in rows:
            row["minute_start"] = time(9, 31)
            row.update(
                verified_buy_record_count=0,
                verified_sell_record_count=0,
                unverified_direction_record_count=row["eligible_record_count"],
                cancel_count=None,
                cancel_rate=None,
                cancel_status="UNCONFIRMED_MARKET_SEMANTICS",
            )
    pq.write_table(pa.Table.from_pylist(rows).replace_schema_metadata(table.schema.metadata), data)
    summary_path = directory / "summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    raw = sum(row["raw_record_count"] for row in rows)
    summary["minute_metrics_sha256"] = hashlib.sha256(data.read_bytes()).hexdigest()
    summary["eligibility_counts"] = {"ELIGIBLE": raw, "INVALID_TIME": 1}
    if topic == "trade":
        summary["event_counts"] = {
            "UNKNOWN" if unknown else "EXECUTION": raw,
            "NOT_EVALUATED": 1,
        }
    else:
        total = summary["input_rows"]
        summary["mapping_status_counts"] = {
            "order_type": {"NO_MATCH": total},
            "order_code": {"NO_MATCH": total},
        }
        summary["association_quality"] = {
            "interpretation": "CANDIDATE_OBSERVATION_ONLY",
            "verified_match_rate": None,
            "verified_direction_consistency": None,
        }
    summary_path.write_text(json.dumps(summary), encoding="utf-8")


def _rewrite_quote(path):
    path = Path(path)
    table = pq.read_table(path)
    rows = table.to_pylist()
    for row in rows:
        for name, _ in _QUOTE_FIELDS:
            row.setdefault(name, None)
        row.update(
            source_file_path="synthetic.csv",
            source_sha256="b" * 64,
            source_row_number_status="NOT_RECORDED_IN_ODS",
            ingestion_batch_id="synthetic",
            price_profile_version="1.0.0",
            levels=1,
            quote_metric_rules_version="1.0.0",
            book_observation="NOT_EVALUATED",
        )
        for name, _ in _QUOTE_FIELDS:
            if name.endswith("_status") and name not in (
                "time_parse_status",
                "identity_status",
                "source_row_number_status",
            ):
                row[name] = "BOOK_NO_MATCH"
        if row["event_time"] is None:
            row["spread_status"] = "INVALID_TIME"
    pq.write_table(pa.Table.from_pylist(rows).replace_schema_metadata(table.schema.metadata), path)


def _market(tmp_path, *, unknown=False):
    manifest_path, manifest = _fixture(tmp_path)
    for item in manifest["securities"]:
        if item["quote"]:
            _rewrite_quote(item["quote"])
        for topic in ("trade", "order"):
            if item[topic]:
                _rewrite_topic(item[topic], topic, unknown=unknown)
    market = tmp_path / "market"
    write_market_metrics(manifest_path, market)
    return market, manifest


def _read(output, name):
    return pq.read_table(output / f"{name}.parquet").to_pylist()


def test_ads_datasets_scope_quality_and_verified_daily_metrics(tmp_path):
    market, _ = _market(tmp_path)
    output = tmp_path / "ads"
    summary = build_ads(market, output)
    security = _read(output, "ads_security_summary")
    market_rows = _read(output, "ads_market_overview")
    times = _read(output, "ads_security_timeseries")
    quote = _read(output, "ads_orderbook_snapshot_metrics")
    quality = _read(output, "ads_data_quality_overview")
    order = _read(output, "ads_order_flow_summary")
    assert len(summary["datasets"]) == 9
    assert summary["scope_interpretation"] == "EXPLICIT_MANIFEST_NOT_FULL_MARKET"
    assert len(security) == 3 and len(quality) == 9 and len(quote) == 3
    missing = next(row for row in security if row["symbol"] == "600000.SH")
    assert missing["quote_status"] == missing["trade_status"] == "NOT_PROVIDED"
    assert missing["trade_raw_records"] is None and missing["trade_count"] is None
    first = next(row for row in security if row["symbol"] == "000001.SZ")
    assert first["quote_raw_records"] == 3 and first["quote_unbucketed_records"] == 1
    assert first["trade_raw_records"] == 4 and first["trade_count"] == 3
    sz = next(row for row in market_rows if row["market"] == "SZ")
    assert sz["expected_symbols"] == 2 and sz["trade_count"] == 5
    assert sz["trade_raw_records"] == 5 and sz["trade_unbucketed_records"] == 2
    assert all(row["cancel_count"] is None and row["cancel_rate"] is None for row in order)
    assert all(row["best_bid"] is None for row in quote)
    assert all("sector" not in row for row in security)
    assert any(row["trade_data_status"] == "NO_OBSERVED_RECORDS" for row in times)
    quote_quality = next(
        row for row in quality if row["symbol"] == "000001.SZ" and row["topic"] == "quote"
    )
    assert quote_quality["invalid_time_rows"] == quote_quality["unbucketed_rows"] == 1
    for filename, detail in summary["datasets"].items():
        assert hashlib.sha256((output / filename).read_bytes()).hexdigest() == detail["sha256"]
    with pytest.raises(AdsError, match="already exists"):
        build_ads(market, output)


def test_unknown_events_stay_null_in_ads(tmp_path):
    market, _ = _market(tmp_path, unknown=True)
    output = tmp_path / "ads"
    build_ads(market, output)
    for name in (
        "ads_market_overview",
        "ads_security_summary",
        "ads_security_timeseries",
        "ads_trade_activity_timeseries",
    ):
        for row in _read(output, name):
            assert row["trade_count"] is None
            assert row["trade_volume"] is None and row["trade_amount"] is None
    assert all(
        row["cancel_rate"] is None and row["cancel_count"] is None
        for row in _read(output, "ads_order_flow_summary")
    )


def test_filtered_upstream_values_are_not_promoted_to_daily_totals(tmp_path):
    manifest_path, manifest = _fixture(tmp_path)
    for item in manifest["securities"]:
        if item["quote"]:
            _rewrite_quote(item["quote"])
        for topic in ("trade", "order"):
            if item[topic]:
                _rewrite_topic(item[topic], topic)
    directory = Path(manifest["securities"][0]["trade"])
    data = directory / "minute_metrics.parquet"
    table = pq.ParquetFile(data).read()
    rows = table.to_pylist()
    for row in rows:
        row["trade_count_status"] = row["trade_volume_status"] = row["trade_amount_status"] = (
            "OK_FILTERED"
        )
    pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), data)
    summary_path = directory / "summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    summary["minute_metrics_sha256"] = hashlib.sha256(data.read_bytes()).hexdigest()
    summary_path.write_text(json.dumps(summary), encoding="utf-8")
    market = tmp_path / "market"
    write_market_metrics(manifest_path, market)
    output = tmp_path / "ads"
    build_ads(market, output)
    first = next(
        row for row in _read(output, "ads_security_summary") if row["symbol"] == "000001.SZ"
    )
    assert first["trade_count"] is None and first["trade_count_status"] != "OK_OBSERVED"
    observed = next(
        row
        for row in _read(output, "ads_trade_activity_timeseries")
        if row["symbol"] == "000001.SZ"
    )
    assert observed["trade_count"] == 1 and observed["trade_count_status"] == "OK_FILTERED"
    assert (
        next(row for row in _read(output, "ads_market_overview") if row["market"] == "SZ")[
            "trade_count"
        ]
        is None
    )


def test_market_partition_parent_does_not_change_physical_schema(tmp_path):
    market, _ = _market(tmp_path)
    parent = tmp_path / "trade_date=20261030"
    parent.mkdir()
    relocated = parent / "market"
    market.rename(relocated)
    output = tmp_path / "ads"
    build_ads(relocated, output)
    assert len(_read(output, "ads_market_overview")) == 2


def test_missing_topics_produce_empty_tables_not_fabricated_rows(tmp_path):
    manifest_path, manifest = _fixture(tmp_path)
    for item in manifest["securities"]:
        item.update(quote=None, trade=None, order=None)
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    market, output = tmp_path / "market", tmp_path / "ads"
    write_market_metrics(manifest_path, market)
    build_ads(market, output)
    assert len(_read(output, "ads_security_summary")) == 3
    for name in (
        "ads_security_timeseries", "ads_orderbook_snapshot_metrics",
        "ads_trade_activity_timeseries", "ads_order_flow_summary",
    ):
        assert _read(output, name) == []
    assert all(
        row["input_status"] == "NOT_PROVIDED" and row["input_rows"] is None
        for row in _read(output, "ads_data_quality_overview")
    )


@pytest.mark.parametrize(
    "kind", ["changed_input", "missing_marker", "mismatched_market", "duplicate_minute"]
)
def test_incomplete_or_inconsistent_inputs_are_rejected(tmp_path, kind):
    market, manifest = _market(tmp_path)
    if kind == "changed_input":
        (Path(manifest["securities"][0]["trade"]) / "minute_metrics.parquet").write_bytes(
            b"corrupt"
        )
    elif kind == "missing_marker":
        (market / "summary.json").unlink()
    else:
        data = market / "minute_activity.parquet"
        table = pq.read_table(data)
        rows = table.to_pylist()
        if kind == "mismatched_market":
            rows[0]["trade_raw_records"] += 1
        else:
            rows.append(rows[0])
        pq.write_table(pa.Table.from_pylist(rows, schema=table.schema), data)
        summary_path = market / "summary.json"
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        summary["minute_activity_sha256"] = hashlib.sha256(data.read_bytes()).hexdigest()
        summary["minute_rows"] = len(rows)
        summary_path.write_text(json.dumps(summary), encoding="utf-8")
    output = tmp_path / "ads"
    with pytest.raises(AdsError):
        build_ads(market, output)
    assert not output.exists()
