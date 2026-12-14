import csv
import json
from pathlib import Path

import pytest

from ashare_warehouse.audit.source_headers import (
    SourceHeaderAuditError,
    audit_source_headers,
)
from ashare_warehouse.ods.schema import load_ods_schema

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MAPPING_PATH = PROJECT_ROOT / "configs" / "schema" / "field_mapping.yaml"


def _create_manifest(tmp_path, *, mismatch_dataset=None):
    data_root = tmp_path / "20261029"
    security = "000001.SZ"
    security_dir = data_root / security
    security_dir.mkdir(parents=True)
    schema = load_ods_schema(MAPPING_PATH, trade_date="20261029")
    manifest_path = tmp_path / "file_manifest.csv"
    rows = []

    for dataset_name, dataset in schema.datasets.items():
        path = security_dir / dataset.source_file
        header = [field.source_name for field in dataset.fields]
        if dataset_name == mismatch_dataset:
            header[0] = "unexpected"
        with path.open("w", encoding="gb18030", newline="") as stream:
            csv.writer(stream).writerow(header)
        rows.append(
            {
                "trade_date": "20261029",
                "security_code": security,
                "file_type": {
                    "market_snapshot": "行情",
                    "tick_trade": "逐笔成交",
                    "tick_order": "逐笔委托",
                }[dataset_name],
                "relative_path": f"{security}/{dataset.source_file}",
                "file_size_bytes": path.stat().st_size,
                "file_exists": "True",
            }
        )

    with manifest_path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    manifest_summary = {
        "trade_date": "20261029",
        "security_directory_count": 1,
        "expected_file_count": 3,
        "present_file_count": 3,
        "missing_file_count": 0,
        "unexpected_file_count": 0,
        "unexpected_root_entry_count": 0,
        "unexpected_directory_count": 0,
        "symlink_entry_count": 0,
        "special_entry_count": 0,
        "total_file_size_bytes": sum(int(row["file_size_bytes"]) for row in rows),
    }
    manifest_path.with_name("manifest_summary.json").write_text(
        json.dumps(manifest_summary),
        encoding="utf-8",
    )
    with manifest_path.with_name("manifest_exceptions.csv").open(
        "w", encoding="utf-8-sig", newline=""
    ) as stream:
        csv.DictWriter(
            stream,
            fieldnames=["security_code", "entry_name", "entry_type", "relative_path"],
        ).writeheader()
    return data_root, manifest_path, schema


def test_audits_headers_without_reading_or_converting_full_data(tmp_path):
    data_root, manifest_path, schema = _create_manifest(tmp_path)

    report = audit_source_headers(
        data_root=data_root,
        manifest_path=manifest_path,
        schema=schema,
        encoding="gb18030",
    )

    assert report["status"] == "PASS"
    assert report["source_file_count"] == 3
    assert report["headers_read"] == 3
    assert report["full_file_contents_read"] is False
    assert report["conversion_performed"] is False
    assert all(value["files_checked"] == 1 for value in report["datasets"].values())


def test_header_mismatch_is_reported_as_failure(tmp_path):
    data_root, manifest_path, schema = _create_manifest(
        tmp_path,
        mismatch_dataset="market_snapshot",
    )

    report = audit_source_headers(
        data_root=data_root,
        manifest_path=manifest_path,
        schema=schema,
        encoding="gb18030",
    )

    assert report["status"] == "FAIL"
    assert report["mismatch_count"] == 1
    assert report["issue_samples"][0]["dataset"] == "market_snapshot"


@pytest.mark.parametrize(
    "relative_path",
    [
        "../escape.csv",
        "/absolute.csv",
        "C:\\absolute.csv",
        "000001.SZ/../escape.csv",
        r"000001.SZ\..\escape.csv",
    ],
)
def test_rejects_unsafe_manifest_paths(tmp_path, relative_path):
    data_root, manifest_path, schema = _create_manifest(tmp_path)
    with manifest_path.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    rows[0]["relative_path"] = relative_path
    with manifest_path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)

    with pytest.raises(SourceHeaderAuditError, match="unsafe relative_path"):
        audit_source_headers(
            data_root=data_root,
            manifest_path=manifest_path,
            schema=schema,
            encoding="gb18030",
        )


def test_rejects_manifest_size_mismatch(tmp_path):
    data_root, manifest_path, schema = _create_manifest(tmp_path)
    with manifest_path.open(encoding="utf-8-sig", newline="") as stream:
        rows = list(csv.DictReader(stream))
    rows[0]["file_size_bytes"] = str(int(rows[0]["file_size_bytes"]) + 1)
    with manifest_path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)

    with pytest.raises(SourceHeaderAuditError, match="Source size differs"):
        audit_source_headers(
            data_root=data_root,
            manifest_path=manifest_path,
            schema=schema,
            encoding="gb18030",
        )
