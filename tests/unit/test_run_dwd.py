import csv
import importlib.util
import json
import sqlite3
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.load_orders import load_orders
from ashare_warehouse.ods.load_quotes import load_quotes
from ashare_warehouse.ods.load_trades import load_trades
from ashare_warehouse.ods.schema import load_ods_schema

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("run_dwd", ROOT / "scripts" / "run_dwd.py")
assert SPEC is not None and SPEC.loader is not None
run_dwd = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = run_dwd
SPEC.loader.exec_module(run_dwd)


@pytest.fixture
def batch(tmp_path):
    schema = load_ods_schema(ROOT / "configs" / "schema" / "field_mapping.yaml")
    ods_root = tmp_path / "ods"
    source_dir = tmp_path / "source" / "000001.SZ"
    source_dir.mkdir(parents=True)
    entries = []
    for label, kind, loader in (
        ("行情", "market_snapshot", load_quotes),
        ("逐笔成交", "tick_trade", load_trades),
        ("逐笔委托", "tick_order", load_orders),
    ):
        dataset = schema.datasets[kind]
        row = dict.fromkeys((field.target_name for field in dataset.fields), "0")
        row.update(
            wind_code="000001.SZ",
            trade_date="20261030",
            event_time_raw="93000000",
            trailing_empty_field="",
        )
        path = source_dir / dataset.source_file
        with path.open("w", encoding="gb18030", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow([field.source_name for field in dataset.fields])
            writer.writerow([row[field.target_name] for field in dataset.fields])
        loader(
            path,
            ods_root,
            ods_schema=schema,
            batch_id="batch-1",
            config=OdsConversionConfig(batch_size_rows=1),
        )
        entries.append(["20261030", "000001.SZ", label, "True"])
    manifest = tmp_path / "manifest.csv"
    with manifest.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["trade_date", "security_code", "file_type", "file_exists"])
        writer.writerows(entries)
    args = run_dwd.build_parser().parse_args(
        [
            "--manifest",
            str(manifest),
            "--ods-root",
            str(ods_root),
            "--output-root",
            str(tmp_path / "output"),
            "--limit-securities",
            "1",
            "--batch-size",
            "1",
        ]
    )
    return args


def task_rows(args):
    with sqlite3.connect(args.output_root / "state.sqlite3") as conn:
        conn.row_factory = sqlite3.Row
        return [dict(row) for row in conn.execute("SELECT * FROM tasks ORDER BY task_key")]


def last_summary(args):
    with sqlite3.connect(args.output_root / "state.sqlite3") as conn:
        value = conn.execute("SELECT summary_json FROM runs ORDER BY rowid DESC LIMIT 1").fetchone()
    return json.loads(value[0])


def test_batch_writes_three_datasets_and_skips_identical_rerun(batch):
    assert run_dwd.run_batch(batch) == 0
    summary = last_summary(batch)
    assert summary["success"] == 3 and summary["input_rows"] == 3
    assert summary["valid_rows"] == 3 and summary["quarantined_rows"] == 0
    for kind in run_dwd.DATASETS.values():
        relative = Path("trade_date=20261030") / kind / "000001.SZ.parquet"
        assert pq.ParquetFile(batch.output_root / "dwd" / relative).metadata.num_rows == 1
        assert pq.ParquetFile(batch.output_root / "quarantine" / relative).metadata.num_rows == 0
    assert all(row["status"] == "SUCCESS" for row in task_rows(batch))
    assert run_dwd.run_batch(batch) == 0
    summary = last_summary(batch)
    assert summary["skipped"] == 3 and summary["success"] == 0
    assert summary["newly_processed_rows"] == 0


def test_default_batch_size_is_used_for_dwd_and_can_be_overridden(batch):
    args = run_dwd.build_parser().parse_args(
        [
            "--manifest",
            str(batch.manifest),
            "--ods-root",
            str(batch.ods_root),
            "--output-root",
            str(batch.output_root),
        ]
    )
    assert run_dwd.run_batch(args) == 0
    assert last_summary(args)["batch_size"] == 8192
    batch.output_root = batch.output_root.with_name("override")
    assert run_dwd.run_batch(batch) == 0
    assert last_summary(batch)["batch_size"] == 1


def test_published_output_damage_is_not_silently_skipped(batch):
    assert run_dwd.run_batch(batch) == 0
    path = batch.output_root / "dwd" / "trade_date=20261030" / "tick_trade" / "000001.SZ.parquet"
    path.write_bytes(b"damaged")
    assert run_dwd.run_batch(batch) == 1
    summary = last_summary(batch)
    assert summary["failed"] == 1 and summary["skipped"] == 2
    assert "missing or changed" in summary["failures"][0]["error"]
    assert path.read_bytes() == b"damaged"


def test_missing_ods_reports_failure_and_retries_only_missing_file(batch):
    source = batch.ods_root / "trade_date=20261030" / "tick_order" / "000001.SZ.parquet"
    content = source.read_bytes()
    source.unlink()
    assert run_dwd.run_batch(batch) == 1
    assert last_summary(batch)["failed"] == 1
    source.write_bytes(content)
    assert run_dwd.run_batch(batch) == 0
    assert last_summary(batch)["skipped"] == 2
    assert last_summary(batch)["success"] == 1


def test_recovers_after_first_publish_without_duplicate_or_overwrite(batch, monkeypatch):
    original = run_dwd._publish
    calls = 0

    def interrupt_second(source, target, digest):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("interrupted publication")
        return original(source, target, digest)

    monkeypatch.setattr(run_dwd, "_publish", interrupt_second)
    assert run_dwd.run_batch(batch) == 1
    assert "PREPARED" in [row["status"] for row in task_rows(batch)]
    monkeypatch.setattr(run_dwd, "_publish", original)
    assert run_dwd.run_batch(batch) == 0
    summary = last_summary(batch)
    assert summary["recovered"] == 1 and summary["skipped"] == 2
    assert all(row["status"] == "SUCCESS" for row in task_rows(batch))


def test_config_or_input_changes_do_not_overwrite_existing_outputs(batch):
    assert run_dwd.run_batch(batch) == 0
    batch.schema_version = "2.0.0"
    assert run_dwd.run_batch(batch) == 1
    assert last_summary(batch)["failed"] == 3
    assert all("changed" in failure["error"] for failure in last_summary(batch)["failures"])


def test_changed_input_requires_new_output_root(batch):
    assert run_dwd.run_batch(batch) == 0
    source = batch.ods_root / "trade_date=20261030" / "tick_trade" / "000001.SZ.parquet"
    source.write_bytes(source.read_bytes() + b"changed")
    assert run_dwd.run_batch(batch) == 1
    summary = last_summary(batch)
    assert summary["failed"] == 1 and summary["skipped"] == 2
    assert "changed" in summary["failures"][0]["error"]


def test_ods_metadata_must_match_manifest_security(batch):
    source = batch.ods_root / "trade_date=20261030" / "tick_trade" / "000001.SZ.parquet"
    original = pq.ParquetFile(source)
    data = original.read()
    metadata = {
        key.decode(): value.decode()
        for key, value in original.metadata.metadata.items()
        if key.startswith(b"ods.")
    }
    metadata["ods.security_code"] = "000002.SZ"
    with pq.ParquetWriter(source, data.schema) as writer:
        writer.write_table(data)
        writer.add_key_value_metadata(metadata)
    assert run_dwd.run_batch(batch) == 1
    summary = last_summary(batch)
    assert summary["success"] == 2 and summary["failed"] == 1
    assert "security_code does not match manifest" in summary["failures"][0]["error"]
    output = batch.output_root / "dwd" / "trade_date=20261030" / "tick_trade" / "000001.SZ.parquet"
    assert not output.exists()


def test_ods_physical_schema_change_is_localized_and_rejected(batch):
    source = batch.ods_root / "trade_date=20261030" / "market_snapshot" / "000001.SZ.parquet"
    original = pq.ParquetFile(source)
    data = original.read()
    price_index = data.schema.get_field_index("last_price_raw")
    changed_data = data.set_column(
        price_index,
        "last_price_raw",
        data.column(price_index).cast(pa.string()),
    )
    metadata = {
        key.decode(): value.decode()
        for key, value in original.metadata.metadata.items()
        if key.startswith(b"ods.")
    }
    with pq.ParquetWriter(source, changed_data.schema) as writer:
        writer.write_table(changed_data)
        writer.add_key_value_metadata(metadata)

    assert run_dwd.run_batch(batch) == 1
    summary = last_summary(batch)
    assert summary["success"] == 2 and summary["failed"] == 1
    assert "ODS schema does not match the configured schema" in summary["failures"][0]["error"]
    output = (
        batch.output_root / "dwd" / "trade_date=20261030" / "market_snapshot" / "000001.SZ.parquet"
    )
    assert not output.exists()


def test_interrupted_running_attempt_is_recorded_and_retried(batch, monkeypatch):
    original = run_dwd._writer

    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(run_dwd, "_writer", interrupt)
    with pytest.raises(KeyboardInterrupt):
        run_dwd.run_batch(batch)
    monkeypatch.setattr(run_dwd, "_writer", original)
    assert run_dwd.run_batch(batch) == 0
    with sqlite3.connect(batch.output_root / "state.sqlite3") as conn:
        statuses = [row[0] for row in conn.execute("SELECT status FROM attempts")]
    assert statuses.count("INTERRUPTED") == 1
    assert statuses.count("SUCCESS") == 3


def test_recovery_refuses_conflicting_destination(batch, monkeypatch):
    original = run_dwd._publish
    calls = 0

    def interrupt_second(source, target, digest):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("interrupted publication")
        return original(source, target, digest)

    monkeypatch.setattr(run_dwd, "_publish", interrupt_second)
    assert run_dwd.run_batch(batch) == 1
    row = next(row for row in task_rows(batch) if row["status"] == "PREPARED")
    target = batch.output_root / "dwd" / f"trade_date={row['task_key']}.parquet"
    target.write_bytes(b"external conflict")
    monkeypatch.setattr(run_dwd, "_publish", original)
    assert run_dwd.run_batch(batch) == 1
    assert "changed prepared artifact" in last_summary(batch)["failures"][0]["error"]
    assert target.read_bytes() == b"external conflict"


def test_manifest_incomplete_and_duplicate_fail_preflight(batch):
    batch.manifest.write_text(
        "trade_date,security_code,file_type,file_exists\n20261030,000001.SZ,行情,True\n",
        encoding="utf-8",
    )
    with pytest.raises(run_dwd.BatchError, match="missing entries"):
        run_dwd.run_batch(batch)
    assert not batch.output_root.exists()


def test_trade_date_override_is_used_for_manifest_validation(batch):
    batch.trade_date = "20261029"

    with pytest.raises(run_dwd.BatchError, match="trade date mismatch"):
        run_dwd.run_batch(batch)

    assert not batch.output_root.exists()


def test_unavailable_manifest_source_cannot_report_success(batch):
    with batch.manifest.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.reader(stream))
    rows[-1][-1] = "False"
    with batch.manifest.open("w", encoding="utf-8", newline="") as stream:
        csv.writer(stream).writerows(rows)
    assert run_dwd.run_batch(batch) == 1
    summary = last_summary(batch)
    assert summary["success"] == 2 and summary["unavailable_source"] == 1
    assert summary["status"] == "PARTIAL_FAILURE"


def test_nonempty_output_conflict_and_overlapping_root_fail(batch):
    batch.output_root = batch.ods_root / "dwd"
    with pytest.raises(run_dwd.BatchError, match="separate"):
        run_dwd.run_batch(batch)


def test_concurrent_batch_lock_is_rejected(batch):
    batch.output_root.mkdir()
    lock = sqlite3.connect(batch.output_root / ".run_lock.sqlite3")
    try:
        lock.execute("BEGIN EXCLUSIVE")
        with pytest.raises(run_dwd.BatchError, match="Another batch"):
            run_dwd.run_batch(batch)
    finally:
        lock.close()
