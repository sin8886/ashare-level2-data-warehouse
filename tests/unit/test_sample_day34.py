import csv
import hashlib
import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("sample_day34", ROOT / "scripts" / "sample_day34.py")
assert SPEC is not None and SPEC.loader is not None
sample_day34 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sample_day34)
SamplingError = sample_day34.SamplingError
select_sample = sample_day34.select_sample


@pytest.fixture
def sampling_scope(tmp_path):
    manifest = tmp_path / "manifest.csv"
    run = tmp_path / "run"
    legacy = tmp_path / "legacy"
    run.mkdir()
    legacy.mkdir()
    symbols = [f"{number:06d}.{market}" for market in ("SH", "SZ") for number in range(1, 7)]
    with manifest.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(
            stream,
            fieldnames=[
                "trade_date", "security_code", "file_type", "file_size_bytes", "file_exists"
            ],
        )
        writer.writeheader()
        for symbol in symbols:
            for kind in ("行情", "逐笔成交", "逐笔委托"):
                writer.writerow(
                    {
                        "trade_date": "20261030",
                        "security_code": symbol,
                        "file_type": kind,
                        "file_size_bytes": int(symbol[:6]),
                        "file_exists": "True",
                    }
                )
    request = {
        "all": True,
        "limit_securities": None,
        "hashes": {"manifest": hashlib.sha256(manifest.read_bytes()).hexdigest()},
        "legacy_symbols": symbols[:2],
        "chunks": [symbols[2:7], symbols[7:]],
    }
    (run / "parallel_request.json").write_text(json.dumps(request), encoding="utf-8")
    for symbol in symbols:
        base = legacy if symbol in symbols[:2] else (
            run / "shards" / ("0000" if symbol in symbols[2:7] else "0001") / "pipeline"
        )
        checkpoints = base / "checkpoints"
        checkpoints.mkdir(parents=True, exist_ok=True)
        (checkpoints / f"{symbol}.json").write_text("{}", encoding="utf-8")
    return manifest, run, legacy


def test_reproducible_stratification_and_run_locations(sampling_scope):
    manifest, run, legacy = sampling_scope
    result = select_sample(manifest, run, legacy, seed="fixed", per_stratum=1)
    assert result == select_sample(manifest, run, legacy, seed="fixed", per_stratum=1)
    assert result["population"] == 12
    assert result["status"] == "SELECTED"
    assert len(result["sample"]) == 6
    assert {(item["market"], item["size_class"]) for item in result["sample"]} == {
        (market, size) for market in ("SH", "SZ") for size in ("small", "medium", "large")
    }
    assert all(item["population"] == 2 for item in result["strata"])
    assert all(item["checkpoint_present"] for item in result["sample"])
    assert result["coverage"] == "MANIFEST_SCOPE_ONLY"


def test_missing_checkpoint_is_reported_without_replacement(sampling_scope):
    manifest, run, legacy = sampling_scope
    first = select_sample(manifest, run, legacy, seed="fixed", per_stratum=1)
    Path(first["sample"][0]["checkpoint"]).unlink()
    second = select_sample(manifest, run, legacy, seed="fixed", per_stratum=1)
    assert second["status"] == "INCOMPLETE"
    assert [item["symbol"] for item in first["sample"]] == [
        item["symbol"] for item in second["sample"]
    ]
    assert not second["sample"][0]["checkpoint_present"]


def test_manifest_changed_since_run_is_rejected(sampling_scope):
    manifest, run, legacy = sampling_scope
    with manifest.open("a", encoding="utf-8") as stream:
        stream.write("\n")
    with pytest.raises(SamplingError, match="Manifest hash"):
        select_sample(manifest, run, legacy, seed="fixed", per_stratum=1)


def test_overlapping_run_scopes_are_rejected(sampling_scope):
    manifest, run, legacy = sampling_scope
    path = run / "parallel_request.json"
    request = json.loads(path.read_text(encoding="utf-8"))
    request["chunks"][0].append(request["legacy_symbols"][0])
    path.write_text(json.dumps(request), encoding="utf-8")
    with pytest.raises(SamplingError, match="duplicate"):
        select_sample(manifest, run, legacy, seed="fixed", per_stratum=1)


@pytest.mark.parametrize("per_stratum", [0, -1, 101, True])
def test_invalid_sample_size_is_rejected(sampling_scope, per_stratum):
    manifest, run, legacy = sampling_scope
    with pytest.raises(SamplingError, match="per-stratum"):
        select_sample(manifest, run, legacy, seed="fixed", per_stratum=per_stratum)
