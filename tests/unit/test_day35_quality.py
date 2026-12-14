import hashlib
import importlib.util
import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "build_day35_quality", ROOT / "scripts" / "build_day35_quality.py"
)
assert SPEC is not None and SPEC.loader is not None
day35 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(day35)


def _write_json(path, value):
    path.write_text(json.dumps(value), encoding="utf-8")


@pytest.fixture
def successful_run(tmp_path):
    run = tmp_path / "run"
    ads = run / "ads"
    ads.mkdir(parents=True)
    rows = []
    for topic, total in (("quote", 5), ("trade", 7), ("order", 8)):
        rows.append(
            {
                "scope_label": "SAMPLE",
                "market": "SZ",
                "symbol": "000001.SZ",
                "trade_date": date(2026, 10, 30),
                "topic": topic,
                "input_status": "PROVIDED",
                "input_rows": total,
                "unbucketed_rows": 1 if topic == "order" else 0,
                "quarantined_rows": 1 if topic == "order" else 0,
                "invalid_identity_rows": 0,
                "invalid_time_rows": 0,
                "unknown_trade_event_rows": 7 if topic == "trade" else None,
            }
        )
    quality = ads / "ads_data_quality_overview.parquet"
    pq.write_table(pa.Table.from_pylist(rows), quality)
    _write_json(
        ads / "summary.json",
        {
            "version": "1.0.0",
            "trade_date": "20261030",
            "expected_securities": 1,
            "scope_label": "SAMPLE",
            "scope_interpretation": "EXPLICIT_MANIFEST_NOT_FULL_MARKET",
            "datasets": {
                quality.name: {
                    "rows": 3,
                    "sha256": hashlib.sha256(quality.read_bytes()).hexdigest(),
                }
            },
        },
    )
    _write_json(
        run / "run_report.json",
        {
            "run_id": "a" * 32,
            "status": "SUCCESS",
            "trade_date": "20261030",
            "expected_securities": 1,
            "workers": 2,
            "elapsed_seconds": 10.5,
            "failure": None,
            "counts": {
                "ads/ads_data_quality_overview.parquet": 3,
                "audit_dwd_rows": 20,
                "audit_quarantined_rows": 1,
            },
        },
    )
    event = {
        "stage": "ads",
        "status": "SUCCESS",
        "elapsed_seconds": 2.5,
        "peak_rss_mib": 100.0,
        "output_free_bytes": 1000,
        "temp_free_bytes": 2000,
        "exit_code": 0,
    }
    (run / "events.jsonl").write_text(json.dumps(event) + "\n", encoding="utf-8")
    return run


def test_success_summary_preserves_unknowns_and_resource_scope(successful_run, tmp_path):
    output = tmp_path / "output"
    day35.build_quality(successful_run, output)
    row = pq.ParquetFile(output / "ads_data_quality_run.parquet").read().to_pylist()[0]
    assert row["quality_status"] == "COMPLETE_INPUTS"
    assert row["observed_input_rows"] == 20
    assert row["observed_quarantined_rows"] == 1
    assert row["observed_unknown_trade_event_rows"] == 7
    assert row["failed_file_count"] is None
    assert row["failed_file_count_status"] == "NOT_COLLECTED"
    assert row["scope_interpretation"] == "EXPLICIT_MANIFEST_NOT_FULL_MARKET"
    event = pq.ParquetFile(output / "ads_data_quality_run_events.parquet").read().to_pylist()[0]
    assert event["peak_rss_mib"] == 100
    assert event["stage"] == "ads"
    assert json.loads((output / "summary.json").read_text(encoding="utf-8"))["run_status"] == (
        "SUCCESS"
    )


def test_failed_run_without_ads_or_events_keeps_unavailable_values_null(tmp_path):
    run = tmp_path / "run"
    run.mkdir()
    _write_json(
        run / "run_report.json",
        {
            "run_id": "b" * 32,
            "status": "FAILED",
            "trade_date": "20261030",
            "expected_securities": 3,
            "workers": 1,
            "elapsed_seconds": 1.0,
            "failure": "Shard 0000 failed; see log",
        },
    )
    out = tmp_path / "output"
    day35.build_quality(run, out)
    row = pq.ParquetFile(out / "ads_data_quality_run.parquet").read().to_pylist()[0]
    assert row["run_status"] == "FAILED"
    assert row["failure"] == "Shard 0000 failed; see log"
    assert row["quality_status"] == "NOT_PUBLISHED_FOR_VERIFIED_RUN"
    assert row["observed_input_rows"] is None
    assert row["failed_file_count"] is None
    assert row["events_status"] == "NOT_RECORDED"
    assert row["events_count"] is None
    assert pq.ParquetFile(out / "ads_data_quality_run_events.parquet").metadata.num_rows == 0


def test_failed_run_keeps_recorded_error_event_without_publishing_old_ads(successful_run, tmp_path):
    report_path = successful_run / "run_report.json"
    report = json.loads(report_path.read_text(encoding="utf-8"))
    report.update(status="FAILED", failure="Shard failed")
    _write_json(report_path, report)
    event = {
        "stage": "dwd", "status": "FAILED", "elapsed_seconds": 1.0,
        "symbol": "000001.SZ", "error": "Source failed", "log": "failed.log",
    }
    (successful_run / "events.jsonl").write_text(json.dumps(event) + "\n", encoding="utf-8")
    out = tmp_path / "output"
    result = day35.build_quality(successful_run, out)
    assert result["quality_status"] == "NOT_PUBLISHED_FOR_VERIFIED_RUN"
    assert result["quality_path"] is None
    saved = pq.ParquetFile(out / "ads_data_quality_run_events.parquet").read().to_pylist()[0]
    assert saved["error"] == "Source failed"
    assert saved["log"] == "failed.log"
    assert saved["peak_rss_mib"] is None


def test_changed_quality_file_is_rejected(successful_run, tmp_path):
    target = successful_run / "ads" / "ads_data_quality_overview.parquet"
    target.write_bytes(b"corrupted")
    out = tmp_path / "output"
    with pytest.raises(day35.QualitySummaryError, match="ADS summary"):
        day35.build_quality(successful_run, out)
    assert not out.exists()


def test_missing_topics_are_not_reported_as_zero(successful_run, tmp_path):
    ads = successful_run / "ads"
    quality = ads / "ads_data_quality_overview.parquet"
    rows = pq.ParquetFile(quality).read().to_pylist()
    for row in rows:
        if row["topic"] != "quote":
            row["input_status"] = "NOT_PROVIDED"
            for name in day35._COUNTS:
                row[name] = None
    pq.write_table(pa.Table.from_pylist(rows), quality)
    summary_path = ads / "summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    summary["datasets"][quality.name]["sha256"] = hashlib.sha256(quality.read_bytes()).hexdigest()
    _write_json(summary_path, summary)
    result = day35.build_quality(successful_run, tmp_path / "output")
    assert result["quality_status"] == "PARTIAL_INPUTS"
    assert result["not_provided_topics"] == 2
    assert result["observed_input_rows"] == 5
    assert result["observed_unknown_trade_event_rows"] is None


def test_inconsistent_audit_count_is_rejected(successful_run, tmp_path):
    path = successful_run / "run_report.json"
    report = json.loads(path.read_text(encoding="utf-8"))
    report["counts"]["audit_quarantined_rows"] = 0
    _write_json(path, report)
    with pytest.raises(day35.QualitySummaryError, match="counts do not match"):
        day35.build_quality(successful_run, tmp_path / "output")


def test_existing_or_historical_output_is_rejected(successful_run, tmp_path):
    existing = tmp_path / "existing"
    existing.mkdir()
    marker = existing / "keep"
    marker.write_text("unchanged", encoding="utf-8")
    with pytest.raises(day35.QualitySummaryError, match="Output exists"):
        day35.build_quality(successful_run, existing)
    with pytest.raises(day35.QualitySummaryError, match="conflicts"):
        day35.build_quality(successful_run, successful_run / "new")
    assert marker.read_text(encoding="utf-8") == "unchanged"


def test_invalid_event_is_rejected(successful_run, tmp_path):
    (successful_run / "events.jsonl").write_text('{"stage": "ads"}\n', encoding="utf-8")
    with pytest.raises(day35.QualitySummaryError, match="event stage or status"):
        day35.build_quality(successful_run, tmp_path / "output")


def test_invalid_run_status_type_is_rejected(successful_run, tmp_path):
    path = successful_run / "run_report.json"
    report = json.loads(path.read_text(encoding="utf-8"))
    report["status"] = []
    _write_json(path, report)
    with pytest.raises(day35.QualitySummaryError, match="final status"):
        day35.build_quality(successful_run, tmp_path / "output")
