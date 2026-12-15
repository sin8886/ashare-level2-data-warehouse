import csv
import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pytest

SCRIPT_PATH = Path(__file__).resolve().parents[2] / "scripts" / "run_ods.py"
SPEC = importlib.util.spec_from_file_location("run_ods", SCRIPT_PATH)
assert SPEC is not None and SPEC.loader is not None
run_ods = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(run_ods)


TRADE_DATE = "20261030"

DATASETS = {
    "market_snapshot": ("行情", "行情.csv"),
    "tick_trade": ("逐笔成交", "逐笔成交.csv"),
    "tick_order": ("逐笔委托", "逐笔委托.csv"),
}


def make_schema():
    return SimpleNamespace(
        trade_date=TRADE_DATE,
        datasets={
            dataset: SimpleNamespace(source_file=filename)
            for dataset, (_, filename) in DATASETS.items()
        },
    )


def write_manifest(tmp_path, securities, datasets=None):
    datasets = datasets or list(DATASETS)
    data_root = tmp_path / "raw"
    data_root.mkdir(exist_ok=True)
    manifest_path = tmp_path / "manifest.csv"

    rows = []
    for security in securities:
        security_dir = data_root / security
        security_dir.mkdir(parents=True, exist_ok=True)

        for dataset in datasets:
            file_type, filename = DATASETS[dataset]
            source = security_dir / filename
            source.write_bytes(b"sample-data")

            rows.append(
                {
                    "trade_date": TRADE_DATE,
                    "security_code": security,
                    "file_type": file_type,
                    "relative_path": f"{security}/{filename}",
                    "file_size_bytes": str(source.stat().st_size),
                    "file_exists": "true",
                }
            )

    with manifest_path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(
            stream,
            fieldnames=[
                "trade_date",
                "security_code",
                "file_type",
                "relative_path",
                "file_size_bytes",
                "file_exists",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)

    return manifest_path, data_root


def test_select_security_codes_respects_manifest_order(tmp_path):
    manifest, _ = write_manifest(tmp_path, ["000001.SZ", "000002.SZ", "600000.SH"])

    result = run_ods._select_security_codes(manifest, TRADE_DATE, 2)

    assert result == ["000001.SZ", "000002.SZ"]


@pytest.mark.parametrize("limit", [0, -1, 101, 7710])
def test_select_security_codes_rejects_invalid_limit(tmp_path, limit):
    manifest, _ = write_manifest(tmp_path, ["000001.SZ"])

    with pytest.raises(run_ods.BatchInputError):
        run_ods._select_security_codes(manifest, TRADE_DATE, limit)


def test_build_tasks_creates_one_task_per_security_and_dataset(tmp_path):
    manifest, data_root = write_manifest(tmp_path, ["000001.SZ", "600000.SH"])

    tasks = run_ods._build_tasks(
        manifest,
        data_root,
        TRADE_DATE,
        ["000001.SZ", "600000.SH"],
        list(DATASETS),
        make_schema(),
    )

    assert len(tasks) == 6
    assert {task[1] for task in tasks} == set(DATASETS)
    assert all(task[2].is_file() for task in tasks)


def test_build_tasks_rejects_path_traversal(tmp_path):
    manifest, data_root = write_manifest(tmp_path, ["000001.SZ"])

    rows = list(csv.DictReader(manifest.open(encoding="utf-8")))
    rows[0]["relative_path"] = "../outside/行情.csv"

    with manifest.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)

    with pytest.raises(run_ods.BatchInputError, match="Path traversal"):
        run_ods._build_tasks(
            manifest,
            data_root,
            TRADE_DATE,
            ["000001.SZ"],
            ["market_snapshot"],
            make_schema(),
        )


def test_build_tasks_rejects_file_size_mismatch(tmp_path):
    manifest, data_root = write_manifest(
        tmp_path,
        ["000001.SZ"],
        ["market_snapshot"],
    )

    rows = list(csv.DictReader(manifest.open(encoding="utf-8")))
    rows[0]["file_size_bytes"] = "999"

    with manifest.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)

    with pytest.raises(run_ods.BatchInputError, match="Source size differs"):
        run_ods._build_tasks(
            manifest,
            data_root,
            TRADE_DATE,
            ["000001.SZ"],
            ["market_snapshot"],
            make_schema(),
        )


def test_run_batch_rejects_output_inside_raw_root(tmp_path, monkeypatch):
    manifest, data_root = write_manifest(
        tmp_path,
        ["000001.SZ"],
        ["market_snapshot"],
    )
    output_root = data_root / "ods"

    monkeypatch.setattr(run_ods, "load_runtime_config", lambda _: object())
    monkeypatch.setattr(run_ods, "load_ods_schema", lambda *args, **kwargs: make_schema())

    args = SimpleNamespace(
        runtime_config=tmp_path / "runtime.yaml",
        mapping=tmp_path / "mapping.yaml",
        schema_version="1.0.0",
        trade_date=None,
        batch_id="test-batch",
        manifest=manifest,
        data_root=data_root,
        output_root=output_root,
        limit_securities=1,
        datasets=["market_snapshot"],
    )

    assert run_ods.run_batch(args) == 1


def test_run_batch_continues_after_loader_failure(tmp_path, monkeypatch, capsys):
    manifest, data_root = write_manifest(
        tmp_path,
        ["000001.SZ", "600000.SH"],
        ["market_snapshot"],
    )
    output_root = tmp_path / "ods-output"
    calls = []

    def fake_loader(source_path, output_root, **kwargs):
        calls.append(source_path)
        if source_path.parent.name == "000001.SZ":
            raise RuntimeError("simulated conversion failure")
        return SimpleNamespace(row_count=7)

    monkeypatch.setattr(run_ods, "load_runtime_config", lambda _: object())
    monkeypatch.setattr(run_ods, "load_ods_schema", lambda *args, **kwargs: make_schema())
    monkeypatch.setitem(run_ods.LOADERS, "market_snapshot", fake_loader)
    monkeypatch.setattr(run_ods, "_peak_rss_mib", lambda: 123.45)

    args = SimpleNamespace(
        runtime_config=tmp_path / "runtime.yaml",
        mapping=tmp_path / "mapping.yaml",
        schema_version="1.0.0",
        trade_date=None,
        batch_id="test-batch",
        manifest=manifest,
        data_root=data_root,
        output_root=output_root,
        limit_securities=2,
        datasets=["market_snapshot"],
    )

    result = run_ods.run_batch(args)

    captured = capsys.readouterr()
    assert result == 1
    assert len(calls) == 2
    assert "FAILED 000001.SZ" in captured.err
    assert '"successful_files": 1' in captured.out
    assert '"failed_files": 1' in captured.out
    assert '"total_rows": 7' in captured.out
    assert '"peak_rss_mib": 123.45' in captured.out


def test_run_batch_passes_trade_date_override_to_schema_loader(monkeypatch, capsys):
    observed = {}

    def reject_schema_load(mapping_path, *, schema_version, trade_date):
        observed["trade_date"] = trade_date
        raise run_ods.SchemaError("stop after capturing override")

    monkeypatch.setattr(run_ods, "load_runtime_config", lambda _: object())
    monkeypatch.setattr(run_ods, "load_ods_schema", reject_schema_load)
    args = run_ods.build_parser().parse_args(
        [
            "--data-root",
            "raw",
            "--output-root",
            "ods",
            "--batch-id",
            "test",
            "--limit-securities",
            "1",
            "--trade-date",
            "20261029",
        ]
    )

    assert run_ods.run_batch(args) == 1
    assert observed == {"trade_date": "20261029"}
    assert "stop after capturing override" in capsys.readouterr().err
