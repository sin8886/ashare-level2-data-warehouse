import hashlib
import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ashare_warehouse.ads.cross_day import (
    CrossDayAdsError,
    query_cross_day_ads,
)

DATASETS = (
    "ads_market_overview",
    "ads_market_minute_timeseries",
    "ads_market_hourly_timeseries",
    "ads_security_summary",
    "ads_security_timeseries",
    "ads_orderbook_snapshot_metrics",
    "ads_trade_activity_timeseries",
    "ads_order_flow_summary",
    "ads_data_quality_overview",
)


def _write_ads(root: Path, trade_date: str, *, market="SH"):
    root.mkdir()
    entries = {}
    for dataset in DATASETS:
        path = root / f"{dataset}.parquet"
        if dataset == "ads_market_overview":
            table = pa.table(
                {
                    "trade_date": pa.array([date.fromisoformat(
                        f"{trade_date[:4]}-{trade_date[4:6]}-{trade_date[6:]}"
                    )]),
                    "market": [market],
                    "scope_label": ["FIRST_N_MANIFEST_SECURITIES"],
                    "expected_symbols": [2],
                    "quote_raw_records": [100],
                    "trade_raw_records": [200],
                    "order_raw_records": [300],
                    "unknown_trade_event_records": [200],
                }
            )
        else:
            table = pa.table({"value": pa.array([], type=pa.int64())})
        pq.write_table(table, path)
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        entries[path.name] = {"rows": table.num_rows, "sha256": digest}
    (root / "summary.json").write_text(
        json.dumps(
            {
                "version": "1.0.0",
                "trade_date": trade_date,
                "scope_label": "FIRST_N_MANIFEST_SECURITIES",
                "scope_interpretation": "EXPLICIT_MANIFEST_NOT_FULL_MARKET",
                "datasets": entries,
            }
        ),
        encoding="utf-8",
    )


def test_cross_day_query_keeps_daily_market_totals_separate(tmp_path):
    first, second = tmp_path / "day1", tmp_path / "day2"
    _write_ads(first, "20261029")
    _write_ads(second, "20261030", market="SZ")

    report = query_cross_day_ads([first, second])

    assert report["status"] == "PASS"
    assert report["row_count"] == 2
    assert [row["trade_date"] for row in report["rows"]] == ["2026-10-29", "2026-10-30"]
    assert [row["quote_raw_records"] for row in report["rows"]] == [100, 100]
    assert report["aggregation_policy"] == "KEEP_DAILY_MARKET_ROWS_SEPARATE; NO_CROSS_DATE_SUM"


def test_cross_day_query_rejects_duplicate_dates(tmp_path):
    first, second = tmp_path / "day1", tmp_path / "day2"
    _write_ads(first, "20261029")
    _write_ads(second, "20261029", market="SZ")

    with pytest.raises(CrossDayAdsError, match="different trade dates"):
        query_cross_day_ads([first, second])


def test_cross_day_query_rejects_changed_dataset_hash(tmp_path):
    first, second = tmp_path / "day1", tmp_path / "day2"
    _write_ads(first, "20261029")
    _write_ads(second, "20261030")
    with (second / "ads_market_overview.parquet").open("ab") as stream:
        stream.write(b"changed")

    with pytest.raises(CrossDayAdsError, match="changed ADS dataset"):
        query_cross_day_ads([first, second])
