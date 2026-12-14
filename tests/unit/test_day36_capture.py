import hashlib
import importlib.util
import json
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = Path(__file__).resolve().parents[2]


def _module(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    assert spec is not None and spec.loader is not None
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


day35 = _module("build_day35_quality")
day36 = _module("capture_day36")


def _write(path, value):
    path.write_text(json.dumps(value), encoding="utf-8")


def _sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def evidence(tmp_path):
    project = tmp_path / "project"
    source = project / "src" / "ashare_warehouse" / "example.py"
    source.parent.mkdir(parents=True)
    source.write_text("value = 1\n", encoding="utf-8")
    (project / "scripts").mkdir()
    (project / "tools").mkdir()
    parallel_code = project / "tools" / "day31_parallel.py"
    parallel_code.write_text("pass\n", encoding="utf-8")
    (project / "pyproject.toml").write_text("[project]\n", encoding="utf-8")
    manifest = tmp_path / "manifest.csv"
    baseline = tmp_path / "baseline.csv"
    manifest.write_text("manifest", encoding="utf-8")
    baseline.write_text("baseline", encoding="utf-8")
    parallel = tmp_path / "parallel"
    run_id = "a" * 32
    run = parallel / "runs" / run_id
    ads = run / "ads"
    ads.mkdir(parents=True)
    request = {
        "all": True,
        "limit_securities": None,
        "hashes": {"manifest": _sha(manifest), "baseline": _sha(baseline)},
        "versions": {
            "src/ashare_warehouse/example.py": _sha(source),
            "pyproject.toml": _sha(project / "pyproject.toml"),
        },
        "parallel_code_sha256": _sha(parallel_code),
        "legacy_symbols": [],
        "chunks": [["000001.SZ"]],
    }
    _write(parallel / "parallel_request.json", request)
    quality_rows = [
        {
            "scope_label": "SAMPLE",
            "market": "SZ",
            "symbol": "000001.SZ",
            "trade_date": date(2026, 10, 30),
            "topic": topic,
            "input_status": "PROVIDED",
            "input_rows": total,
            "unbucketed_rows": int(topic == "order"),
            "quarantined_rows": int(topic == "order"),
            "invalid_identity_rows": 0,
            "invalid_time_rows": 0,
            "unknown_trade_event_rows": 7 if topic == "trade" else None,
        }
        for topic, total in (("quote", 5), ("trade", 7), ("order", 8))
    ]
    quality = ads / "ads_data_quality_overview.parquet"
    pq.write_table(pa.Table.from_pylist(quality_rows), quality)
    _write(
        ads / "summary.json",
        {
            "version": "1.0.0",
            "trade_date": "20261030",
            "expected_securities": 1,
            "scope_label": "SAMPLE",
            "scope_interpretation": "EXPLICIT_MANIFEST_NOT_FULL_MARKET",
            "datasets": {quality.name: {"rows": 3, "sha256": _sha(quality)}},
        },
    )
    _write(
        run / "run_report.json",
        {
            "run_id": run_id,
            "status": "SUCCESS",
            "trade_date": "20261030",
            "expected_securities": 1,
            "legacy_securities": 0,
            "shards": 1,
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
    event = {"stage": "ads", "status": "SUCCESS", "elapsed_seconds": 2.5, "peak_rss_mib": 100}
    (run / "events.jsonl").write_text(json.dumps(event) + "\n", encoding="utf-8")
    quality_dir = tmp_path / "quality"
    day35.build_quality(run, quality_dir)

    sample_dir = tmp_path / "sample"
    sample_dir.mkdir()
    _write(
        sample_dir / "sample.json",
        {
            "status": "SELECTED",
            "trade_date": "20261030",
            "manifest_sha256": _sha(manifest),
            "parallel_request_sha256": _sha(parallel / "parallel_request.json"),
            "population": 1,
            "sample": [{"symbol": "000001.SZ", "checkpoint_present": True}],
            "seed": "seed",
        },
    )
    checks = {}
    for kind in ("market_snapshot", "tick_trade", "tick_order"):
        dwd_hash = hashlib.sha256(kind.encode()).hexdigest()
        checks[kind] = {
            "dwd_sha256": dwd_hash,
            "checked_snapshots" if kind == "market_snapshot" else "checked_minutes": 2,
        }
        _write(
            sample_dir / f"000001.SZ_{kind}_raw.json",
            {
                "status": "MATCHED",
                "symbol": "000001.SZ",
                "trade_date": "20261030",
                "data_type": kind,
                "dwd_sha256": dwd_hash,
                "checkpoint_sha256": "a" * 64,
                "sampled_rows": [{"row": 1}],
            },
        )
    _write(
        sample_dir / "000001.SZ_metrics.json",
        {
            "status": "MATCHED",
            "symbol": "000001.SZ",
            "trade_date": "20261030",
            "checkpoint_sha256": "a" * 64,
            "checked": checks,
        },
    )
    benchmark_dir = tmp_path / "benchmark"
    benchmark_dir.mkdir()
    _write(
        benchmark_dir / "benchmark.json",
        {
            "status": "RECORDED",
            "trade_date": "20261030",
            "symbol": "000001.SZ",
            "data_type": "market_snapshot",
            "batch_root": "sample",
            "method": "one execution per query",
            "scenarios": {
                name: {"elapsed_seconds": 0.1, "result_rows": 2}
                for name in ("scan", "symbol", "symbol_time", "bounded_fetch")
            },
        },
    )
    return {
        "parallel_root": parallel,
        "run_id": run_id,
        "manifest": manifest,
        "baseline": baseline,
        "quality_dir": quality_dir,
        "sample_dir": sample_dir,
        "benchmark_dir": benchmark_dir,
        "output": tmp_path / "state.json",
        "project_root": project,
    }


def test_capture_records_versions_unknowns_and_sample_scope(evidence):
    added = evidence["project_root"] / "scripts" / "new.py"
    added.write_text("pass\n", encoding="utf-8")
    result = day36.capture(**evidence)
    assert result == json.loads(evidence["output"].read_text(encoding="utf-8"))
    assert result["current_version_comparison"]["status"] == "DIFFERS_FROM_HISTORICAL"
    assert result["current_version_comparison"]["added"]["scripts/new.py"] == _sha(added)
    assert result["historical_request"]["chunks"] == [["000001.SZ"]]
    assert result["historical_git_commit"] is None
    assert result["run_quality"]["failed_file_count"] is None
    assert result["run_quality"]["failed_file_count_status"] == "NOT_COLLECTED"
    assert result["sample_verification"]["raw_records"] == 3
    assert result["historical_top_level_events"][0]["peak_rss_mib"] == 100


def test_recorded_input_paths_can_be_from_another_machine(evidence):
    path = evidence["quality_dir"] / "summary.json"
    summary = json.loads(path.read_text(encoding="utf-8"))
    inputs = {}
    for name, digest in summary["inputs"].items():
        name = name.replace("\\", "/")
        inputs["X:\\other\\host" + name[name.index("/runs/") :].replace("/", "\\")] = digest
    summary["inputs"] = inputs
    _write(path, summary)
    assert day36.capture(**evidence)["current_version_comparison"]["status"] == (
        "MATCHES_RECORDED_SCOPE"
    )


@pytest.mark.parametrize(
    "relative_path",
    [
        ("manifest", None),
        ("baseline", None),
        ("quality_dir", "ads_data_quality_run.parquet"),
        ("parallel_root", "runs/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/events.jsonl"),
    ],
)
def test_changed_input_is_rejected_without_output(evidence, relative_path):
    name, child = relative_path
    path = evidence[name] if child is None else evidence[name] / child
    path.write_bytes(path.read_bytes() + b"x")
    with pytest.raises(day36.CaptureError):
        day36.capture(**evidence)
    assert not evidence["output"].exists()


def test_unrelated_or_inconsistent_sample_is_rejected(evidence):
    path = evidence["sample_dir"] / "000001.SZ_tick_trade_raw.json"
    report = json.loads(path.read_text(encoding="utf-8"))
    report["dwd_sha256"] = "b" * 64
    _write(path, report)
    with pytest.raises(day36.CaptureError, match="Inconsistent sampled evidence"):
        day36.capture(**evidence)
    assert not evidence["output"].exists()


def test_duplicate_security_scope_is_rejected(evidence):
    path = evidence["parallel_root"] / "parallel_request.json"
    request = json.loads(path.read_text(encoding="utf-8"))
    request["legacy_symbols"] = ["000001.SZ"]
    _write(path, request)
    with pytest.raises(day36.CaptureError, match="security scope"):
        day36.capture(**evidence)
    assert not evidence["output"].exists()


def test_existing_or_historical_output_is_never_overwritten(evidence):
    evidence["output"].write_text("keep", encoding="utf-8")
    with pytest.raises(day36.CaptureError, match="Output exists"):
        day36.capture(**evidence)
    assert evidence["output"].read_text(encoding="utf-8") == "keep"
    evidence["output"] = evidence["parallel_root"] / "new.json"
    with pytest.raises(day36.CaptureError, match="conflicts"):
        day36.capture(**evidence)
    assert not evidence["output"].exists()


def test_invalid_benchmark_is_rejected(evidence):
    path = evidence["benchmark_dir"] / "benchmark.json"
    report = json.loads(path.read_text(encoding="utf-8"))
    report["scenarios"]["bounded_fetch"]["elapsed_seconds"] = -1
    _write(path, report)
    with pytest.raises(day36.CaptureError, match="Invalid benchmark scenario"):
        day36.capture(**evidence)
    assert not evidence["output"].exists()


def test_changed_evidence_during_capture_is_rejected(evidence, monkeypatch):
    original = day36._benchmarks

    def change_after_read(*args):
        result = original(*args)
        evidence["manifest"].write_text("changed", encoding="utf-8")
        return result

    monkeypatch.setattr(day36, "_benchmarks", change_after_read)
    with pytest.raises(day36.CaptureError, match="changed during capture"):
        day36.capture(**evidence)
    assert not evidence["output"].exists()


def test_wrong_quality_run_is_rejected(evidence):
    path = evidence["quality_dir"] / "summary.json"
    summary = json.loads(path.read_text(encoding="utf-8"))
    summary["run_id"] = "b" * 32
    _write(path, summary)
    with pytest.raises(day36.CaptureError, match="different run"):
        day36.capture(**evidence)
    assert not evidence["output"].exists()
