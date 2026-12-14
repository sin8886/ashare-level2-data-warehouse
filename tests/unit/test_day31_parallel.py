import importlib.util
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "tools" / "day31_parallel.py"
SPEC = importlib.util.spec_from_file_location("day31_parallel", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
parallel = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(parallel)


def test_chunks_are_bounded_and_preserve_order():
    assert parallel._chunks(["a", "b", "c", "d", "e"], 2) == [["a", "b"], ["c", "d"], ["e"]]
    assert parallel._chunks([], 2) == []


def test_shard_csv_rejects_changed_input(tmp_path):
    path = tmp_path / "manifest.csv"
    fields = ["symbol", "value"]
    rows = [{"symbol": "000001.SZ", "value": "original"}]
    parallel._validate_csv(path, fields, rows, False)
    parallel._validate_csv(path, fields, rows, True)
    with pytest.raises(parallel.legacy.PipelineError, match="changed"):
        parallel._validate_csv(path, fields, [{"symbol": "000001.SZ", "value": "other"}], True)


def test_legacy_reuse_rejects_changed_versions_or_inputs(tmp_path):
    versions = {"scripts/run_day31.py": "original"}
    hashes = {"manifest": "manifest", "baseline": "baseline"}
    dependencies = {"pyarrow": "1"}
    manifest, baseline, data = tmp_path / "m", tmp_path / "b", tmp_path / "raw"
    request = {
        "trade_date": "20261030",
        "limit_securities": None,
        "all": True,
        "manifest_path": str(manifest),
        "baseline_path": str(baseline),
        "data_root": str(data),
        "input_sha256": hashes,
        "python": sys.version,
        "dependencies": dependencies,
    }
    parallel.legacy._write_json(tmp_path / "run_request.json", request)
    parallel.legacy._write_json(tmp_path / "input_versions.json", versions)
    args = (tmp_path, data, manifest, baseline, hashes, versions, "20261030", dependencies)
    parallel._legacy_request(*args)
    changed = dict(versions, **{"scripts/run_day31.py": "changed"})
    with pytest.raises(parallel.legacy.PipelineError, match="changed"):
        parallel._legacy_request(
            tmp_path, data, manifest, baseline, hashes, changed, "20261030", dependencies
        )
    with pytest.raises(parallel.legacy.PipelineError, match="changed"):
        parallel._legacy_request(
            tmp_path,
            data,
            manifest,
            baseline,
            {"manifest": "changed", "baseline": "baseline"},
            versions,
            "20261030",
            dependencies,
        )


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="POSIX process groups")
def test_two_shards_can_run_concurrently(tmp_path):
    code = (
        "import pathlib,sys,time; "
        "pathlib.Path(sys.argv[1]).touch(); "
        "end=time.monotonic()+10; "
        "\nwhile not pathlib.Path(sys.argv[2]).exists():"
        "\n if time.monotonic()>end: raise SystemExit(2)"
        "\n time.sleep(.02)"
    )
    first, second = tmp_path / "first", tmp_path / "second"
    commands = [
        (0, [sys.executable, "-c", code, str(first), str(second)]),
        (1, [sys.executable, "-c", code, str(second), str(first)]),
    ]
    parallel._run_shards(commands, tmp_path, 2)
    assert first.is_file() and second.is_file()
    assert (tmp_path / "shard-0000.log").is_file()
    assert (tmp_path / "shard-0001.log").is_file()


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="POSIX process groups")
def test_failed_shard_stops_other_workers_and_reports_log(tmp_path):
    commands = [
        (0, [sys.executable, "-c", "raise SystemExit(7)"]),
        (1, [sys.executable, "-c", "import time; time.sleep(60)"]),
    ]
    with pytest.raises(parallel.legacy.PipelineError, match="Shard 0000 failed"):
        parallel._run_shards(commands, tmp_path, 2)
    assert (tmp_path / "shard-0000.log").is_file()


def _arguments():
    return SimpleNamespace(workers=2, reserve_gib=0, temp_reserve_gib=0, all=True, resume=False)


def test_combines_legacy_and_new_checkpoints_before_market(tmp_path, monkeypatch):
    output, old, raw = tmp_path / "output", tmp_path / "old", tmp_path / "raw"
    (output / "runs").mkdir(parents=True)
    (output / "shards").mkdir()
    old.mkdir()
    raw.mkdir()
    manifest, baseline = tmp_path / "manifest", tmp_path / "baseline"
    manifest.write_text("manifest", encoding="utf-8")
    baseline.write_text("baseline", encoding="utf-8")
    hashes = {
        "manifest": parallel.legacy._hash(manifest),
        "baseline": parallel.legacy._hash(baseline),
    }
    symbols = ["000001.SZ", "000002.SZ"]
    sources = {symbol: [{"symbol": symbol}] for symbol in symbols}
    baselines = {symbol: [{"symbol": symbol}] for symbol in symbols}
    verified = []
    monkeypatch.setattr(parallel, "_check_versions", lambda *args: None)
    monkeypatch.setattr(parallel, "_lock", lambda *args: None)

    def verify(path, root, data_root, rows, day, symbol):
        verified.append((root, symbol))
        return {"folder": f"attempts/{symbol}/run", "counts": {"audit_ods_rows": 7}}

    def run_shards(commands, run_dir, workers):
        assert workers == 2 and len(commands) == 1
        command = commands[0][1]
        shard_output = Path(command[command.index("--output") + 1])
        shard_output.mkdir()

    def run_stage(stage, symbol, command, log, events, stream, *args):
        if stage == "ads":
            ads = Path(command[command.index("--output") + 1])
            ads.mkdir()
            parallel.legacy._write_json(ads / "summary.json", {"datasets": {}})

    monkeypatch.setattr(parallel.legacy, "_verify_checkpoint", verify)
    monkeypatch.setattr(parallel, "_run_shards", run_shards)
    monkeypatch.setattr(parallel.legacy, "_run_stage", run_stage)
    result = parallel._run_locked(
        _arguments(),
        output,
        old,
        raw,
        "20261030",
        symbols,
        sources,
        baselines,
        [[symbols[1]]],
        ["symbol"],
        ["symbol"],
        hashes,
        manifest,
        baseline,
        {},
        "self",
    )
    run = next((output / "runs").iterdir())
    report = json.loads((run / "run_report.json").read_text(encoding="utf-8"))
    market = json.loads((run / "market_manifest.json").read_text(encoding="utf-8"))
    assert result == 0 and report["status"] == "SUCCESS"
    assert report["legacy_securities"] == 1 and report["counts"]["audit_ods_rows"] == 14
    assert verified.count((old, symbols[0])) == 2
    assert [item["symbol"] for item in market["securities"]] == symbols
    assert market["securities"][0]["quote"].startswith(str(old))
    assert market["securities"][1]["quote"].startswith(str(output))


def test_bad_legacy_checkpoint_stops_before_shards(tmp_path, monkeypatch):
    output, old, raw = tmp_path / "output", tmp_path / "old", tmp_path / "raw"
    (output / "runs").mkdir(parents=True)
    (output / "shards").mkdir()
    old.mkdir()
    raw.mkdir()
    manifest, baseline = tmp_path / "manifest", tmp_path / "baseline"
    manifest.write_text("manifest", encoding="utf-8")
    baseline.write_text("baseline", encoding="utf-8")
    hashes = {
        "manifest": parallel.legacy._hash(manifest),
        "baseline": parallel.legacy._hash(baseline),
    }
    symbols = ["000001.SZ"]

    def reject(*args):
        raise parallel.legacy.PipelineError("Checkpoint changed")

    def must_not_run(*args):
        pytest.fail("Shards must not run when a legacy checkpoint is invalid")

    monkeypatch.setattr(parallel.legacy, "_verify_checkpoint", reject)
    monkeypatch.setattr(parallel, "_run_shards", must_not_run)
    result = parallel._run_locked(
        _arguments(),
        output,
        old,
        raw,
        "20261030",
        symbols,
        {symbols[0]: []},
        {symbols[0]: []},
        [],
        [],
        [],
        hashes,
        manifest,
        baseline,
        {},
        "self",
    )
    report_path = next((output / "runs").iterdir()) / "run_report.json"
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert result == 1 and report["status"] == "FAILED"
    assert "Checkpoint changed" in report["failure"]


def test_incomplete_shard_is_resumed(tmp_path, monkeypatch):
    output, raw = tmp_path / "output", tmp_path / "raw"
    (output / "runs").mkdir(parents=True)
    shard = output / "shards" / "0000" / "pipeline"
    shard.mkdir(parents=True)
    raw.mkdir()
    manifest, baseline = tmp_path / "manifest", tmp_path / "baseline"
    manifest.write_text("manifest", encoding="utf-8")
    baseline.write_text("baseline", encoding="utf-8")
    hashes = {
        "manifest": parallel.legacy._hash(manifest),
        "baseline": parallel.legacy._hash(baseline),
    }
    symbol = "000001.SZ"
    observed_commands = []
    monkeypatch.setattr(parallel, "_check_versions", lambda *args: None)
    monkeypatch.setattr(parallel, "_lock", lambda *args: None)
    monkeypatch.setattr(
        parallel.legacy,
        "_verify_checkpoint",
        lambda *args: {"folder": "attempts/000001.SZ/run", "counts": {"audit_ods_rows": 7}},
    )

    def run_shards(commands, run_dir, workers):
        observed_commands.extend(commands)

    def run_stage(stage, symbol, command, log, events, stream, *args):
        if stage == "ads":
            ads = Path(command[command.index("--output") + 1])
            ads.mkdir()
            parallel.legacy._write_json(ads / "summary.json", {"datasets": {}})

    monkeypatch.setattr(parallel, "_run_shards", run_shards)
    monkeypatch.setattr(parallel.legacy, "_run_stage", run_stage)
    result = parallel._run_locked(
        _arguments(),
        output,
        None,
        raw,
        "20261030",
        [symbol],
        {symbol: [{"symbol": symbol}]},
        {symbol: [{"symbol": symbol}]},
        [[symbol]],
        ["symbol"],
        ["symbol"],
        hashes,
        manifest,
        baseline,
        {},
        "self",
    )
    assert result == 0
    assert len(observed_commands) == 1
    assert "--resume" in observed_commands[0][1]
