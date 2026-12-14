import csv
import hashlib
import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "run_day31.py"
SPEC = importlib.util.spec_from_file_location("run_day31", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
pipeline = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pipeline)


def _rows():
    manifest = []
    baseline = []
    for symbol in ("000001.SZ", "000002.SZ"):
        for kind in sorted(pipeline.KINDS):
            common = {
                "security_code": symbol,
                "trade_date": "20261030",
                "file_type": kind,
                "relative_path": f"{symbol}/{kind}.csv",
            }
            manifest.append({**common, "file_exists": "True", "file_size_bytes": "10"})
            baseline.append({**common, "data_rows": "7", "status": "SUCCESS"})
    return manifest, baseline


def test_scope_selects_complete_securities_in_manifest_order():
    manifest, baseline = _rows()
    day, symbols, source, expected = pipeline._scope(manifest, baseline, 1)
    assert day == "20261030"
    assert symbols == ["000001.SZ"]
    assert len(source[symbols[0]]) == len(expected[symbols[0]]) == 3


@pytest.mark.parametrize("limit", [0, -1, 3])
def test_scope_rejects_invalid_limit(limit):
    with pytest.raises(pipeline.PipelineError, match="limit"):
        pipeline._scope(*_rows(), limit)


def test_scope_rejects_duplicate_and_incomplete_manifest():
    manifest, baseline = _rows()
    with pytest.raises(pipeline.PipelineError, match="duplicate"):
        pipeline._scope(manifest + [manifest[0]], baseline, None)
    with pytest.raises(pipeline.PipelineError, match="three types"):
        pipeline._scope(manifest[:-1], baseline, None)


@pytest.mark.parametrize(
    "field,value",
    [
        ("data_rows", "-1"),
        ("data_rows", "invalid"),
        ("status", "FAILED"),
        ("relative_path", "different.csv"),
    ],
)
def test_scope_rejects_bad_baseline(field, value):
    manifest, baseline = _rows()
    baseline[0][field] = value
    with pytest.raises(pipeline.PipelineError):
        pipeline._scope(manifest, baseline, 1)


def test_scope_rejects_missing_or_duplicate_baseline():
    manifest, baseline = _rows()
    with pytest.raises(pipeline.PipelineError, match="incomplete"):
        pipeline._scope(manifest, baseline[1:], 1)
    with pytest.raises(pipeline.PipelineError, match="baseline entry"):
        pipeline._scope(manifest, baseline + [baseline[0]], 1)


def test_read_csv_rejects_duplicate_columns(tmp_path):
    path = tmp_path / "manifest.csv"
    path.write_text("a,a\n1,2\n", encoding="utf-8")
    with pytest.raises(pipeline.PipelineError, match="columns"):
        pipeline._read_csv(path, {"a"})


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="wait4 measures Linux RSS")
def test_failed_stage_records_failure_and_exit_status(tmp_path):
    events = []
    log = tmp_path / "stage.log"
    with (tmp_path / "events.jsonl").open("w", encoding="utf-8") as stream:
        with pytest.raises(pipeline.PipelineError, match="failed"):
            pipeline._run_stage(
                "ods",
                "000001.SZ",
                [sys.executable, "-c", "raise SystemExit(7)"],
                log,
                events,
                stream,
                tmp_path,
                0,
                0,
            )
    saved = json.loads((tmp_path / "events.jsonl").read_text(encoding="utf-8"))
    assert saved["status"] == "FAILED"
    assert saved["exit_code"] == 7
    assert saved["peak_rss_mib"] > 0
    assert log.exists()


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="wait4 measures Linux RSS")
def test_disk_reserve_refuses_to_launch_child(tmp_path):
    events = []
    with (tmp_path / "events.jsonl").open("w", encoding="utf-8") as stream:
        with pytest.raises(pipeline.PipelineError, match="reserve"):
            pipeline._run_stage(
                "ods",
                None,
                [sys.executable, "-c", "raise SystemExit(0)"],
                tmp_path / "stage.log",
                events,
                stream,
                tmp_path,
                10**30,
                0,
            )
    assert events[0]["status"] == "FAILED"
    assert not (tmp_path / "stage.log").exists()


def test_csv_writer_preserves_selected_rows(tmp_path):
    rows = [{"symbol": "000001.SZ", "value": "中文"}]
    path = tmp_path / "selected.csv"
    pipeline._write_csv(path, ["symbol", "value"], rows)
    with path.open(encoding="utf-8", newline="") as stream:
        assert list(csv.DictReader(stream)) == rows
    with pytest.raises(FileExistsError):
        pipeline._write_csv(path, ["symbol", "value"], rows)


def test_checkpoint_uses_external_ods_root_without_reconverting(tmp_path):
    data_root = tmp_path / "raw"
    source_dir = data_root / "000001.SZ"
    source_dir.mkdir(parents=True)
    source = source_dir / "行情.csv"
    source.write_bytes(b"source-bytes")
    ods_root = tmp_path / "existing_ods"
    ods_path = (
        ods_root
        / "trade_date=20261029"
        / "market_snapshot"
        / "000001.SZ.parquet"
    )
    ods_path.parent.mkdir(parents=True)
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    schema = pa.schema(
        [pa.field("value", pa.string())],
        metadata={b"ods.source_sha256": digest.encode("ascii")},
    )
    pq.write_table(pa.Table.from_pylist([{"value": "raw"}], schema=schema), ods_path)
    row = {
        "relative_path": "000001.SZ/行情.csv",
        "file_type": "行情",
    }

    result = pipeline._source_hashes(
        tmp_path / "attempt",
        data_root,
        [row],
        "20261029",
        "000001.SZ",
        ods_root,
    )

    assert result == {"000001.SZ/行情.csv": digest}


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="wait4 measures Linux RSS")
def test_pipeline_failure_publishes_report_without_market_output(tmp_path):
    manifest, baseline = _rows()
    manifest_path, baseline_path = tmp_path / "manifest.csv", tmp_path / "baseline.csv"
    pipeline._write_csv(manifest_path, list(manifest[0]), manifest)
    pipeline._write_csv(baseline_path, list(baseline[0]), baseline)
    raw = tmp_path / "raw"
    raw.mkdir()
    output = tmp_path / "output"
    command = [
        sys.executable,
        "-B",
        str(SCRIPT),
        "--manifest",
        str(manifest_path),
        "--baseline",
        str(baseline_path),
        "--data-root",
        str(raw),
        "--output",
        str(output),
        "--limit-securities",
        "1",
        "--reserve-gib",
        "0",
        "--temp-reserve-gib",
        "0",
    ]
    result = subprocess.run(command, capture_output=True, text=True, check=False)
    run_dir = next((output / "runs").iterdir())
    report = json.loads((run_dir / "run_report.json").read_text(encoding="utf-8"))
    assert result.returncode == 1
    assert report["status"] == "FAILED"
    assert report["stages"] == {"ods:FAILED": 1}
    assert (run_dir / "full_pipeline_run.md").is_file()
    assert not (run_dir / "market").exists()
    first_log = next((output / "attempts" / "000001.SZ").iterdir()) / "ods.log"
    original_log = first_log.read_bytes()
    resumed = subprocess.run(command + ["--resume"], capture_output=True, text=True, check=False)
    assert resumed.returncode == 1
    assert len(list((output / "attempts" / "000001.SZ").iterdir())) == 2
    assert first_log.read_bytes() == original_log
    assert len(list((output / "runs").iterdir())) == 2
    with baseline_path.open("a", encoding="utf-8") as stream:
        stream.write("\n")
    changed = subprocess.run(command + ["--resume"], capture_output=True, text=True, check=False)
    assert changed.returncode == 1
    assert "input files or runtime changed" in changed.stderr
    assert len(list((output / "runs").iterdir())) == 2


def test_checkpoint_rejects_modified_artifact_and_counts(tmp_path, monkeypatch):
    output = tmp_path / "output"
    folder = output / "attempts" / "000001.SZ" / ("a" * 32)
    for subdir in ("audit", "trade", "order"):
        (folder / subdir).mkdir(parents=True, exist_ok=True)
    (output / "checkpoints").mkdir()
    pipeline._write_json(
        folder / "audit" / "dwd_quality_report.json",
        {
            "status": "SUCCESS",
            "expected_files": 3,
            "file_status_counts": {"AUDITED": 3},
            "audited_totals": {"ods_rows": 1},
        },
    )
    table = pa.table({"value": [1]})
    for name in ("quote.parquet", "trade/minute_metrics.parquet", "order/minute_metrics.parquet"):
        pq.write_table(table, folder / name)
    extra = folder / "artifact.txt"
    extra.write_text("original", encoding="utf-8")
    monkeypatch.setattr(pipeline, "_source_hashes", lambda *args: {"source.csv": "original"})
    marker = output / "checkpoints" / "000001.SZ.json"
    saved = pipeline._checkpoint(folder, output, tmp_path, [], "20261030", "000001.SZ")
    pipeline._publish_checkpoint(marker, saved)
    assert pipeline._verify_checkpoint(marker, output, tmp_path, [], "20261030", "000001.SZ")
    with pytest.raises(FileExistsError):
        pipeline._publish_checkpoint(marker, saved)
    extra.write_text("changed", encoding="utf-8")
    with pytest.raises(pipeline.PipelineError, match="changed"):
        pipeline._verify_checkpoint(marker, output, tmp_path, [], "20261030", "000001.SZ")
    extra.write_text("original", encoding="utf-8")
    saved["counts"]["audit_ods_rows"] = 100
    marker.write_text(json.dumps(saved), encoding="utf-8")
    with pytest.raises(pipeline.PipelineError, match="changed"):
        pipeline._verify_checkpoint(marker, output, tmp_path, [], "20261030", "000001.SZ")


def test_source_hash_uses_parquet_file_metadata_and_detects_changes(tmp_path):
    source = tmp_path / "raw" / "000001.SZ" / "行情.csv"
    source.parent.mkdir(parents=True)
    source.write_bytes(b"raw data")
    folder = tmp_path / "run"
    ods = folder / "ods" / "trade_date=20261030" / "market_snapshot" / "000001.SZ.parquet"
    ods.parent.mkdir(parents=True)
    table = pa.table({"value": [1]})
    with pq.ParquetWriter(ods, table.schema) as writer:
        writer.write_table(table)
        writer.add_key_value_metadata(
            {"ods.source_sha256": hashlib.sha256(b"raw data").hexdigest()}
        )
    rows = [{"relative_path": "000001.SZ/行情.csv", "file_type": "行情"}]
    assert pipeline._source_hashes(folder, source.parent.parent, rows, "20261030", "000001.SZ")
    source.write_bytes(b"changed")
    with pytest.raises(pipeline.PipelineError, match="Source changed"):
        pipeline._source_hashes(folder, source.parent.parent, rows, "20261030", "000001.SZ")
