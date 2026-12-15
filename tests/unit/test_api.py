import hashlib
import json
import sqlite3
from datetime import date, time
from decimal import Decimal
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from ashare_warehouse.api.data import Settings
from ashare_warehouse.api.main import create_app
from ashare_warehouse.query import duckdb_client as duckdb_client_module


def _sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def api_data(tmp_path):
    parallel = tmp_path / "parallel"
    run = parallel / "runs" / ("b" * 32)
    ads = run / "ads"
    ads.mkdir(parents=True)
    day = date(2026, 10, 30)
    common = {"scope_label": "SAMPLE", "market": "SZ", "trade_date": day}
    symbol = "000001.SZ"
    summaries = [
        {
            **common,
            "symbol": value,
            "quote_raw_records": 10,
            "trade_raw_records": 2,
            "order_raw_records": 3,
            "trade_amount": Decimal("12.345678901234567890"),
            "trade_amount_status": "OK",
            "amount_unit": "verified",
            "trade_volume": None,
            "trade_volume_status": "UNVERIFIED",
        }
        for value in (symbol, "000002.SZ")
    ]
    market = {
        **common,
        "expected_symbols": 2,
        "quote_raw_records": 20,
        "trade_raw_records": 4,
        "order_raw_records": 6,
        "trade_volume": None,
    }
    activity = [
        {**common, "symbol": symbol, "minute_start": value, "trade_raw_records": 1}
        for value in (time(9, 30), time(10))
    ]
    rows = {
        "ads_market_overview": [market],
        "ads_market_minute_timeseries": [{**market, "minute_start": time(9, 30)}],
        "ads_market_hourly_timeseries": [{**market, "hour_start": time(9)}],
        "ads_security_summary": summaries,
        "ads_security_timeseries": activity,
        "ads_orderbook_snapshot_metrics": [
            {
                "scope_label": "SAMPLE",
                "symbol": symbol,
                "trade_date_standard": day,
                "event_time": time(9, 30),
                "source_record_ordinal": 1,
                "best_bid": None,
                "best_bid_status": "BOOK_NO_MATCH",
                "price_unit": None,
            }
        ],
        "ads_trade_activity_timeseries": activity,
        "ads_order_flow_summary": activity,
        "ads_data_quality_overview": [
            *[
                {
                    **common,
                    "symbol": symbol,
                    "topic": topic,
                    "input_status": "PROVIDED",
                    "input_rows": 2,
                    "unbucketed_rows": 0,
                    "eligible_rows": 2,
                    "quarantined_rows": int(topic == "trade"),
                    "invalid_identity_rows": 0,
                    "invalid_time_rows": 0,
                    "unknown_trade_event_rows": 2 if topic == "trade" else None,
                }
                for topic in ("quote", "trade", "order")
            ]
        ],
    }
    datasets = {}
    for name, records in rows.items():
        path = ads / f"{name}.parquet"
        pq.write_table(pa.Table.from_pylist(records), path)
        datasets[path.name] = {"rows": len(records), "sha256": _sha(path)}
    (ads / "summary.json").write_text(
        json.dumps(
            {
                "version": "1.0.0",
                "trade_date": "20261030",
                "scope_label": "SAMPLE",
                "scope_interpretation": "EXPLICIT_MANIFEST_NOT_FULL_MARKET",
                "expected_securities": 2,
                "datasets": datasets,
            }
        ),
        encoding="utf-8",
    )

    (run / "run_report.json").write_text(
        json.dumps(
            {
                "run_id": "b" * 32,
                "trade_date": "20261030",
                "status": "SUCCESS",
                "expected_securities": 2,
                "legacy_securities": 0,
                "shards": 1,
            }
        ),
        encoding="utf-8",
    )
    pipeline = parallel / "shards" / "0000" / "pipeline"
    checkpoint_dir = pipeline / "checkpoints"
    checkpoint_dir.mkdir(parents=True)
    (parallel / "parallel_request.json").write_text(
        json.dumps({"legacy_symbols": [], "chunks": [[symbol, "000002.SZ"]]}), encoding="utf-8"
    )
    folder = Path("attempts") / symbol / ("a" * 32)
    batch = pipeline / folder / "dwd"
    batch.mkdir(parents=True)
    sqlite3.connect(batch / ".run_lock.sqlite3").close()
    relative = Path("trade_date=20261030") / "tick_trade" / f"{symbol}.parquet"
    dwd = batch / "dwd" / relative
    quarantine = batch / "quarantine" / relative
    dwd.parent.mkdir(parents=True)
    quarantine.parent.mkdir(parents=True)
    pq.write_table(
        pa.table(
            {
                "symbol": [symbol] * 3,
                "event_time": pa.array([time(9, 30), time(9, 31), time(10)], type=pa.time64("us")),
                "trade_price_raw": ["10000", "2748800", "3"],
                "trade_price_unit_status": ["UNVERIFIED"] * 3,
                "trade_price_parse_status": ["VALID"] * 3,
                "trade_quantity_raw": ["2", "3", "4"],
                "trade_quantity_numeric_unit_status": ["UNVERIFIED"] * 3,
                "event_semantics_status": ["UNVERIFIED"] * 3,
                "time_parse_status": ["VALID"] * 3,
                "identity_status": ["VALID"] * 3,
                "source_record_ordinal": [1, 2, 3],
                "source_file_id": ["file"] * 3,
                "source_file_path": ["raw"] * 3,
                "source_sha256": ["c" * 64] * 3,
                "source_row_number": [2, 3, 4],
                "ingestion_batch_id": ["batch"] * 3,
            }
        ),
        dwd,
    )
    pq.write_table(pa.table({"source_record_ordinal": [1]}), quarantine)
    order_relative = Path("trade_date=20261030") / "tick_order" / f"{symbol}.parquet"
    order = batch / "dwd" / order_relative
    order_quarantine = batch / "quarantine" / order_relative
    order.parent.mkdir(parents=True)
    order_quarantine.parent.mkdir(parents=True)
    pq.write_table(
        pa.table(
            {
                "symbol": [symbol],
                "event_time": pa.array([time(9, 30)], type=pa.time64("us")),
                "order_price_raw": ["10000"],
                "order_price_unit_status": ["UNVERIFIED"],
                "order_price_parse_status": ["VALID"],
                "order_quantity_raw": ["2"],
                "order_quantity_numeric_unit_status": ["UNVERIFIED"],
                "event_semantics_status": ["UNVERIFIED"],
                "time_parse_status": ["VALID"],
                "identity_status": ["VALID"],
                "source_record_ordinal": [1],
                "source_file_id": ["file"],
                "source_file_path": ["raw"],
                "source_sha256": ["c" * 64],
                "source_row_number": [2],
                "ingestion_batch_id": ["batch"],
            }
        ),
        order,
    )
    pq.write_table(pa.table({"source_record_ordinal": [1]}), order_quarantine)
    with sqlite3.connect(batch / "state.sqlite3") as conn:
        conn.execute(
            "CREATE TABLE tasks (task_key TEXT PRIMARY KEY, status TEXT, "
            "dwd_sha256 TEXT, quarantine_sha256 TEXT)"
        )
        conn.execute(
            "INSERT INTO tasks VALUES (?, 'SUCCESS', ?, ?)",
            (f"20261030/tick_trade/{symbol}", _sha(dwd), _sha(quarantine)),
        )
        conn.execute(
            "INSERT INTO tasks VALUES (?, 'SUCCESS', ?, ?)",
            (f"20261030/tick_order/{symbol}", _sha(order), _sha(order_quarantine)),
        )
    artifacts = {
        (folder / "dwd" / "dwd" / relative).as_posix(): _sha(dwd),
        (folder / "dwd" / "quarantine" / relative).as_posix(): _sha(quarantine),
        (folder / "dwd" / "dwd" / order_relative).as_posix(): _sha(order),
        (folder / "dwd" / "quarantine" / order_relative).as_posix(): _sha(order_quarantine),
    }
    (checkpoint_dir / f"{symbol}.json").write_text(
        json.dumps({"symbol": symbol, "folder": folder.as_posix(), "artifacts": artifacts}),
        encoding="utf-8",
    )
    return Settings(ads_dir=ads, parallel_root=parallel)


@pytest.fixture
def client(api_data):
    return TestClient(create_app(api_data))


def test_health_openapi_and_missing_configuration():
    client = TestClient(create_app(Settings()))
    assert client.get("/health").json() == {"status": "ok"}
    assert client.get("/openapi.json").status_code == 200
    response = client.get("/api/market/overview", params={"trade_date": "20261030"})
    assert response.status_code == 503
    assert response.json()["error"] == "DATA_UNAVAILABLE"


def test_market_and_quality_match_published_ads(client):
    params = {"trade_date": "20261030"}
    overview = client.get("/api/market/overview", params=params).json()
    assert overview["items"][0]["quote_raw_records"] == 20
    assert overview["items"][0]["trade_volume"] is None
    assert overview["scope"]["scope_interpretation"] == "EXPLICIT_MANIFEST_NOT_FULL_MARKET"
    quality_rows = client.get("/api/quality/overview", params=params).json()["items"]
    trade_quality = next(row for row in quality_rows if row["topic"] == "trade")
    assert trade_quality["input_rows"] == 2
    assert trade_quality["quarantined_rows"] == 1
    assert trade_quality["unknown_trade_event_rows"] == 2
    assert (
        client.get("/api/market/timeseries", params={**params, "resolution": "hour"}).status_code
        == 200
    )


def test_quality_totals_preserve_unknown_values(client, api_data):
    assert api_data.ads_dir is not None
    path = api_data.ads_dir / "ads_data_quality_overview.parquet"
    records = pq.ParquetFile(path).read().to_pylist()
    records.append(
        {
            **records[0],
            "symbol": "000002.SZ",
            "unknown_trade_event_rows": None,
        }
    )
    pq.write_table(pa.Table.from_pylist(records), path)
    summary_path = api_data.ads_dir / "summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    summary["datasets"][path.name] = {"rows": len(records), "sha256": _sha(path)}
    summary_path.write_text(json.dumps(summary), encoding="utf-8")
    response = client.get("/api/quality/overview", params={"trade_date": "20261030"})
    assert response.status_code == 200
    group = next(row for row in response.json()["items"] if row["topic"] == "quote")
    assert group["input_rows"] == 4
    assert group["unknown_trade_event_rows"] is None


def test_search_pagination_detail_and_empty_date(client):
    first = client.get(
        "/api/securities/search", params={"trade_date": "20261030", "q": "000", "limit": 1}
    ).json()
    assert first["items"][0]["symbol"] == "000001.SZ"
    assert first["has_more"] is True
    second = client.get(
        "/api/securities/search",
        params={"trade_date": "20261030", "q": "000", "limit": 1, "offset": 1},
    ).json()
    assert second["items"][0]["symbol"] == "000002.SZ"
    assert second["has_more"] is False
    detail = client.get(
        "/api/securities/000001.SZ/detail", params={"trade_date": "20261030"}
    ).json()
    assert detail["data"]["trade_volume"] is None
    assert detail["data"]["trade_amount"] == "12.345678901234567890"
    empty = client.get("/api/securities/999999.SZ/detail", params={"trade_date": "20261030"}).json()
    assert empty["data"] is None
    assert client.get("/api/securities/999999.SZ/dates").json()["items"] == []
    assert (
        client.get("/api/market/overview", params={"trade_date": "20261031"}).json()["items"] == []
    )


def test_metrics_time_bounds_preserve_status_and_nulls(client):
    response = client.get(
        "/api/securities/000001.SZ/metrics",
        params={"trade_date": "20261030", "start": "09:30:00", "end": "10:00:00"},
    )
    assert response.status_code == 200
    result = response.json()
    assert len(result["activity"]["items"]) == 1
    book = result["book"]["items"][0]
    assert book["best_bid"] is None
    assert book["best_bid_status"] == "BOOK_NO_MATCH"
    assert book["price_unit"] is None


def test_security_quality_exposes_per_topic_counts(client):
    response = client.get("/api/securities/000001.SZ/quality", params={"trade_date": "20261030"})
    assert response.status_code == 200
    rows = response.json()["items"]
    assert [row["topic"] for row in rows] == ["order", "quote", "trade"]
    trade = next(row for row in rows if row["topic"] == "trade")
    assert trade["quarantined_rows"] == 1
    assert trade["unknown_trade_event_rows"] == 2
    assert (
        client.get("/api/securities/999999.SZ/quality", params={"trade_date": "20261030"}).json()[
            "items"
        ]
        == []
    )


@pytest.mark.parametrize(
    "params",
    [
        {"trade_date": "20261030", "start": "10:00", "end": "09:30"},
        {"trade_date": "20260230", "start": "09:30", "end": "10:00"},
        {"trade_date": "20261030", "start": "09:30"},
    ],
)
def test_invalid_metric_filters_are_rejected(client, params):
    assert client.get("/api/securities/000001.SZ/metrics", params=params).status_code == 422


def test_events_are_bounded_cursor_pages_with_raw_values(client):
    params = {
        "symbol": "000001.SZ",
        "trade_date": "20261030",
        "start": "09:30",
        "end": "10:00",
        "limit": 1,
    }
    first = client.get("/api/events/trades", params=params).json()
    assert first["items"][0]["trade_price_raw"] == "10000"
    assert first["items"][0]["trade_price_unit_status"] == "UNVERIFIED"
    assert first["includes_quarantined_rows"] is True
    assert first["next_cursor"] == 1
    second = client.get("/api/events/trades", params={**params, "after": 1}).json()
    assert second["items"][0]["trade_price_raw"] == "2748800"
    assert second["next_cursor"] is None
    assert client.get("/api/events/trades", params={**params, "limit": 1000}).status_code == 422
    assert client.get("/api/events/trades", params={**params, "symbol": "bad"}).status_code == 422


def test_order_events_preserve_raw_values(client):
    response = client.get(
        "/api/events/orders",
        params={"symbol": "000001.SZ", "trade_date": "20261030", "start": "09:30", "end": "10:00"},
    )
    assert response.status_code == 200
    row = response.json()["items"][0]
    assert row["order_price_raw"] == "10000"
    assert row["order_price_unit_status"] == "UNVERIFIED"
    assert row["event_semantics_status"] == "UNVERIFIED"


def test_event_connection_failure_is_reported_and_retry_succeeds(client, monkeypatch):
    original_connect = duckdb_client_module.duckdb.connect
    connections = 0

    def fail_connect(*args, **kwargs):
        nonlocal connections
        connections += 1
        if connections == 2:
            raise duckdb.IOException("simulated connection failure")
        return original_connect(*args, **kwargs)

    params = {
        "symbol": "000001.SZ",
        "trade_date": "20261030",
        "start": "09:30",
        "end": "10:00",
    }
    with monkeypatch.context() as patcher:
        patcher.setattr(duckdb_client_module.duckdb, "connect", fail_connect)
        failed = client.get("/api/events/trades", params=params)

    assert failed.status_code == 503
    assert failed.json()["error"] == "DATA_UNAVAILABLE"
    assert "simulated connection failure" in failed.json()["detail"]
    retried = client.get("/api/events/trades", params=params)
    assert retried.status_code == 200


def test_changed_event_data_is_rejected(client, api_data):
    root = api_data.parallel_root
    assert root is not None
    checkpoint = root / "shards" / "0000" / "pipeline" / "checkpoints" / "000001.SZ.json"
    value = json.loads(checkpoint.read_text(encoding="utf-8"))
    key = next(iter(value["artifacts"]))
    value["artifacts"][key] = "0" * 64
    checkpoint.write_text(json.dumps(value), encoding="utf-8")
    response = client.get(
        "/api/events/trades",
        params={"symbol": "000001.SZ", "trade_date": "20261030", "start": "09:30", "end": "10:00"},
    )
    assert response.status_code == 503
