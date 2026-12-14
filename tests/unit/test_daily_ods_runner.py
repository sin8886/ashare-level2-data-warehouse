import csv
import hashlib
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from ashare_warehouse.ingestion.daily_runner import (
    DailyOdsRunError,
    run_daily_ods,
)
from ashare_warehouse.ingestion.ods_baseline import (
    OdsBaselineError,
    build_ods_baseline,
)
from ashare_warehouse.ods.schema import load_ods_schema

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MAPPING_PATH = PROJECT_ROOT / "configs" / "schema" / "field_mapping.yaml"
RUNTIME_CONFIG_PATH = PROJECT_ROOT / "configs" / "runtime.yaml"
TRADE_DATE = "20261029"
SECURITY = "000001.SZ"


def _create_daily_source(tmp_path, *, wrong_header=False):
    data_root = tmp_path / TRADE_DATE
    security_dir = data_root / SECURITY
    security_dir.mkdir(parents=True)
    schema = load_ods_schema(MAPPING_PATH, trade_date=TRADE_DATE)
    type_by_dataset = {
        "market_snapshot": "行情",
        "tick_trade": "逐笔成交",
        "tick_order": "逐笔委托",
    }
    manifest_rows = []
    for dataset_name, dataset in schema.datasets.items():
        path = security_dir / dataset.source_file
        header = [field.source_name for field in dataset.fields]
        if wrong_header and dataset_name == "market_snapshot":
            header[0] = "wrong"
        with path.open("w", encoding="gb18030", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(header)
            writer.writerow([""] * len(header))
        manifest_rows.append(
            {
                "trade_date": TRADE_DATE,
                "security_code": SECURITY,
                "file_type": type_by_dataset[dataset_name],
                "relative_path": f"{SECURITY}/{dataset.source_file}",
                "file_size_bytes": path.stat().st_size,
                "file_exists": "True",
            }
        )

    manifest = tmp_path / "manifest" / "file_manifest.csv"
    manifest.parent.mkdir()
    with manifest.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=manifest_rows[0].keys())
        writer.writeheader()
        writer.writerows(manifest_rows)
    manifest.with_name("manifest_summary.json").write_text(
        json.dumps(
            {
                "trade_date": TRADE_DATE,
                "security_directory_count": 1,
                "expected_file_count": 3,
                "present_file_count": 3,
                "missing_file_count": 0,
                "unexpected_file_count": 0,
                "unexpected_root_entry_count": 0,
                "unexpected_directory_count": 0,
                "symlink_entry_count": 0,
                "special_entry_count": 0,
                "total_file_size_bytes": sum(
                    int(row["file_size_bytes"]) for row in manifest_rows
                ),
            }
        ),
        encoding="utf-8",
    )
    with manifest.with_name("manifest_exceptions.csv").open(
        "w", encoding="utf-8-sig", newline=""
    ) as stream:
        csv.DictWriter(
            stream,
            fieldnames=["security_code", "entry_name", "entry_type", "relative_path"],
        ).writeheader()
    return data_root, manifest


def _run(data_root, manifest, output_root, **overrides):
    options = {
        "data_root": data_root,
        "manifest_path": manifest,
        "output_root": output_root,
        "mapping_path": MAPPING_PATH,
        "runtime_config_path": RUNTIME_CONFIG_PATH,
        "batch_id": "day45-20261029",
        "progress": None,
    }
    options.update(overrides)
    return run_daily_ods(**options)


def test_daily_ods_converts_and_explicit_resume_skips_validated_outputs(tmp_path):
    data_root, manifest = _create_daily_source(tmp_path)
    output_root = tmp_path / "ods"

    first = _run(data_root, manifest, output_root)

    assert first["status"] == "PASS"
    assert first["converted_count"] == 3
    assert first["skipped_count"] == 0
    assert len(list(output_root.glob(f"trade_date={TRADE_DATE}/**/*.parquet"))) == 3
    sample_path = (
        output_root
        / f"trade_date={TRADE_DATE}"
        / "market_snapshot"
        / f"{SECURITY}.parquet"
    )
    metadata = pq.ParquetFile(sample_path).metadata.metadata
    assert metadata[b"ods.trade_date"] == TRADE_DATE.encode("ascii")
    assert json.loads(Path(first["report_path"]).read_text(encoding="utf-8"))["status"] == "PASS"

    before_hash = hashlib.sha256(sample_path.read_bytes()).hexdigest()
    resumed = _run(data_root, manifest, output_root, resume=True)

    assert resumed["status"] == "PASS"
    assert resumed["converted_count"] == 0
    assert resumed["skipped_count"] == 3
    assert hashlib.sha256(sample_path.read_bytes()).hexdigest() == before_hash


def test_header_mismatch_blocks_creation_of_ods_output(tmp_path):
    data_root, manifest = _create_daily_source(tmp_path, wrong_header=True)
    output_root = tmp_path / "ods"

    with pytest.raises(DailyOdsRunError, match="header audit failed"):
        _run(data_root, manifest, output_root)

    assert not output_root.exists()


def test_resume_requires_exact_original_request(tmp_path):
    data_root, manifest = _create_daily_source(tmp_path)
    output_root = tmp_path / "ods"
    _run(data_root, manifest, output_root)

    with pytest.raises(DailyOdsRunError, match="differs from the original"):
        _run(data_root, manifest, output_root, resume=True, batch_id="different-batch")


def test_existing_output_requires_explicit_resume(tmp_path):
    data_root, manifest = _create_daily_source(tmp_path)
    output_root = tmp_path / "ods"
    _run(data_root, manifest, output_root)

    with pytest.raises(FileExistsError, match="--resume"):
        _run(data_root, manifest, output_root)


def test_ods_state_builds_complete_audit_baseline(tmp_path):
    data_root, manifest = _create_daily_source(tmp_path)
    ods_root = tmp_path / "ods"
    _run(data_root, manifest, ods_root)

    report = build_ods_baseline(
        manifest_path=manifest,
        data_root=data_root,
        ods_root=ods_root,
        output_dir=tmp_path / "baseline",
        schema=load_ods_schema(MAPPING_PATH, trade_date=TRADE_DATE),
    )

    assert report["baseline_origin"] == "ODS_INGESTION_STATE_AND_PARQUET_METADATA"
    assert report["ods_file_count"] == 3
    with (tmp_path / "baseline" / "source_row_count.csv").open(
        encoding="utf-8-sig",
        newline="",
    ) as stream:
        rows = list(csv.DictReader(stream))
    assert len(rows) == 3
    assert all(row["status"] == "SUCCESS" and row["data_rows"] == "1" for row in rows)


def test_ods_state_baseline_rejects_non_success_task(tmp_path):
    data_root, manifest = _create_daily_source(tmp_path)
    ods_root = tmp_path / "ods"
    _run(data_root, manifest, ods_root)
    import sqlite3

    with sqlite3.connect(ods_root / "state" / "ingestion_state.sqlite3") as connection:
        connection.execute(
            "UPDATE ingestion_file_states SET status='FAILED' "
            "WHERE rowid=(SELECT min(rowid) FROM ingestion_file_states)"
        )

    with pytest.raises(OdsBaselineError, match="state is incomplete"):
        build_ods_baseline(
            manifest_path=manifest,
            data_root=data_root,
            ods_root=ods_root,
            output_dir=tmp_path / "baseline",
            schema=load_ods_schema(MAPPING_PATH, trade_date=TRADE_DATE),
        )
