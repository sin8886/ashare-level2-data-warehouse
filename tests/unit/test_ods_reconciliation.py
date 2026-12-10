import csv
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ashare_warehouse.ods.schema import load_ods_schema
from ashare_warehouse.quality.ods_reconciliation import (
    reconcile_ods,
    write_reconciliation_reports,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MAPPING_PATH = PROJECT_ROOT / "configs" / "schema" / "field_mapping.yaml"


@pytest.fixture
def ods_schema():
    return load_ods_schema(MAPPING_PATH)


@pytest.fixture
def source_report(tmp_path, ods_schema):
    report_path = tmp_path / "row_count_summary.csv"

    with report_path.open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "trade_date",
                "security_code",
                "file_type",
                "relative_path",
                "manifest_size_bytes",
                "actual_size_bytes",
                "data_rows",
                "status",
                "error",
            ],
        )
        writer.writeheader()
        writer.writerow(
            {
                "trade_date": ods_schema.trade_date,
                "security_code": "000001.SZ",
                "file_type": "逐笔成交",
                "relative_path": "000001.SZ/逐笔成交.csv",
                "manifest_size_bytes": 100,
                "actual_size_bytes": 100,
                "data_rows": 2,
                "status": "SUCCESS",
                "error": "",
            }
        )

    return report_path


def create_ods_parquet(
    tmp_path,
    ods_schema,
    row_count=2,
    security_code="000001.SZ",
    metadata_security_code=None,
):
    data_type = "tick_trade"
    dataset = ods_schema.datasets[data_type]

    columns = {
        field.target_name: [f"row_{row}_{field.target_name}" for row in range(row_count)]
        for field in dataset.fields
    }
    table = pa.table(columns)

    metadata = {
        b"ods.source_file_path": b"000001.SZ/\xe9\x80\x90\xe7\xac\x94\xe6\x88\x90\xe4\xba\xa4.csv",
        b"ods.source_file_id": b"test-source-file-id",
        b"ods.source_sha256": b"a" * 64,
        b"ods.security_code": (
            metadata_security_code or security_code
        ).encode("utf-8"),
        b"ods.data_type": data_type.encode("utf-8"),
        b"ods.batch_id": b"test-batch",
        b"ods.ingestion_timestamp": b"2026-10-30T10:00:00+00:00",
        b"ods.row_count": str(row_count).encode("utf-8"),
        b"ods.column_count": str(dataset.expected_column_count).encode("utf-8"),
        b"ods.schema_version": ods_schema.schema_version.encode("utf-8"),
        b"ods.trade_date": ods_schema.trade_date.encode("utf-8"),
    }

    table = table.replace_schema_metadata(metadata)

    output_path = (
        tmp_path
        / "ods"
        / f"trade_date={ods_schema.trade_date}"
        / data_type
        / f"{security_code}.parquet"
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, output_path)

    return output_path


def test_reconcile_ods_success(tmp_path, source_report, ods_schema):
    ods_path = create_ods_parquet(tmp_path, ods_schema)
    ods_root = tmp_path / "ods"

    results, summary = reconcile_ods(
        source_report=source_report,
        ods_root=ods_root,
        schema=ods_schema,
    )

    assert len(results) == 1
    assert results[0].status == "SUCCESS"
    assert results[0].expected_rows == 2
    assert results[0].actual_rows == 2
    assert results[0].ods_path == str(ods_path)

    assert summary.source_file_count == 1
    assert summary.ods_file_count == 1
    assert summary.result_count == 1
    assert summary.status_counts == {"SUCCESS": 1}


def test_reconcile_ods_missing_file(tmp_path, source_report, ods_schema):
    ods_root = tmp_path / "ods"
    ods_root.mkdir()

    results, summary = reconcile_ods(
        source_report=source_report,
        ods_root=ods_root,
        schema=ods_schema,
    )

    assert len(results) == 1
    assert results[0].status == "MISSING_ODS"
    assert results[0].expected_rows == 2

    assert summary.source_file_count == 1
    assert summary.ods_file_count == 0
    assert summary.result_count == 1
    assert summary.status_counts == {"MISSING_ODS": 1}


def test_reconcile_ods_row_count_mismatch(
    tmp_path,
    source_report,
    ods_schema,
):
    create_ods_parquet(tmp_path, ods_schema, row_count=1)
    ods_root = tmp_path / "ods"

    results, summary = reconcile_ods(
        source_report=source_report,
        ods_root=ods_root,
        schema=ods_schema,
    )

    assert len(results) == 1
    assert results[0].status == "ROW_COUNT_MISMATCH"
    assert results[0].expected_rows == 2
    assert results[0].actual_rows == 1
    assert results[0].error

    assert summary.source_file_count == 1
    assert summary.ods_file_count == 1
    assert summary.status_counts == {"ROW_COUNT_MISMATCH": 1}


def test_reconcile_ods_metadata_mismatch(
    tmp_path,
    source_report,
    ods_schema,
):
    create_ods_parquet(
        tmp_path,
        ods_schema,
        row_count=2,
        security_code="000001.SZ",
        metadata_security_code="000002.SZ",
    )
    ods_root = tmp_path / "ods"

    results, summary = reconcile_ods(
        source_report=source_report,
        ods_root=ods_root,
        schema=ods_schema,
    )

    assert len(results) == 1
    assert results[0].status == "METADATA_MISMATCH"
    assert results[0].expected_rows == 2
    assert results[0].actual_rows == 2
    assert "security_code" in results[0].error

    assert summary.source_file_count == 1
    assert summary.ods_file_count == 1
    assert summary.status_counts == {"METADATA_MISMATCH": 1}


def test_reconcile_ods_read_error(
    tmp_path,
    source_report,
    ods_schema,
):
    ods_path = (
        tmp_path
        / "ods"
        / f"trade_date={ods_schema.trade_date}"
        / "tick_trade"
        / "000001.SZ.parquet"
    )
    ods_path.parent.mkdir(parents=True, exist_ok=True)
    ods_path.write_bytes(b"this is not a valid parquet file")

    results, summary = reconcile_ods(
        source_report=source_report,
        ods_root=tmp_path / "ods",
        schema=ods_schema,
    )

    assert len(results) == 1
    assert results[0].status == "ODS_READ_ERROR"
    assert results[0].expected_rows == 2
    assert results[0].error

    assert summary.source_file_count == 1
    assert summary.ods_file_count == 1
    assert summary.status_counts == {"ODS_READ_ERROR": 1}


def test_reconcile_ods_orphan_file(
    tmp_path,
    source_report,
    ods_schema,
):
    ods_root = tmp_path / "ods"

    orphan_path = (
        ods_root
        / f"trade_date={ods_schema.trade_date}"
        / "tick_trade"
        / "000002.SZ.parquet"
    )
    orphan_path.parent.mkdir(parents=True, exist_ok=True)

    create_ods_parquet(
        tmp_path,
        ods_schema,
        row_count=2,
        security_code="000001.SZ",
    )

    orphan_table = pa.table({"value": ["orphan"]})
    pq.write_table(orphan_table, orphan_path)

    results, summary = reconcile_ods(
        source_report=source_report,
        ods_root=ods_root,
        schema=ods_schema,
    )

    orphan_results = [
        result for result in results
        if result.status == "ODS_ORPHAN"
    ]

    assert len(orphan_results) == 1
    assert orphan_results[0].security_code == "000002.SZ"
    assert orphan_results[0].error

    assert summary.source_file_count == 1
    assert summary.ods_file_count == 2
    assert summary.result_count == 2
    assert summary.status_counts == {
        "SUCCESS": 1,
        "ODS_ORPHAN": 1,
    }


def test_reconcile_ods_source_failed(
    tmp_path,
    source_report,
    ods_schema,
):
    report_content = source_report.read_text(encoding="utf-8-sig")
    report_content = report_content.replace(
        "SUCCESS",
        "FAILED",
        1,
    )
    source_report.write_text(
        report_content,
        encoding="utf-8-sig",
    )

    ods_root = tmp_path / "ods"
    ods_root.mkdir()

    results, summary = reconcile_ods(
        source_report=source_report,
        ods_root=ods_root,
        schema=ods_schema,
    )

    assert len(results) == 1
    assert results[0].status == "SOURCE_FAILED"
    assert results[0].actual_rows is None
    assert "FAILED" in results[0].error

    assert summary.source_file_count == 1
    assert summary.ods_file_count == 0
    assert summary.result_count == 1
    assert summary.status_counts == {"SOURCE_FAILED": 1}


def test_write_reconciliation_reports(
    tmp_path,
    source_report,
    ods_schema,
):
    create_ods_parquet(tmp_path, ods_schema)

    results, summary = reconcile_ods(
        source_report=source_report,
        ods_root=tmp_path / "ods",
        schema=ods_schema,
    )

    output_dir = tmp_path / "reports" / "quality"

    csv_path, json_path = write_reconciliation_reports(
        results=results,
        summary=summary,
        output_dir=output_dir,
    )

    assert csv_path.exists()
    assert json_path.exists()

    with csv_path.open(
        "r",
        encoding="utf-8-sig",
        newline="",
    ) as file:
        rows = list(csv.DictReader(file))

    assert len(rows) == 1
    assert rows[0]["status"] == "SUCCESS"
    assert rows[0]["expected_rows"] == "2"
    assert rows[0]["actual_rows"] == "2"

    report_summary = json.loads(
        json_path.read_text(encoding="utf-8")
    )

    assert report_summary["source_file_count"] == 1
    assert report_summary["ods_file_count"] == 1
    assert report_summary["result_count"] == 1
    assert report_summary["status_counts"] == {"SUCCESS": 1}


def test_reconcile_ods_empty_source_report(
    tmp_path,
    source_report,
    ods_schema,
):
    with source_report.open(
        "w",
        encoding="utf-8-sig",
        newline="",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "trade_date",
                "security_code",
                "file_type",
                "relative_path",
                "data_rows",
                "status",
            ],
        )
        writer.writeheader()

    ods_root = tmp_path / "ods"
    ods_root.mkdir()

    with pytest.raises(ValueError, match="contains no records"):
        reconcile_ods(
            source_report=source_report,
            ods_root=ods_root,
            schema=ods_schema,
        )


def test_reconcile_ods_trade_date_mismatch(
    tmp_path,
    source_report,
    ods_schema,
):
    report_content = source_report.read_text(encoding="utf-8-sig")
    report_content = report_content.replace(
        ods_schema.trade_date,
        "20261029",
    )
    source_report.write_text(
        report_content,
        encoding="utf-8-sig",
    )

    ods_root = tmp_path / "ods"
    ods_root.mkdir()

    with pytest.raises(ValueError, match="trade dates do not match"):
        reconcile_ods(
            source_report=source_report,
            ods_root=ods_root,
            schema=ods_schema,
        )


def test_reconcile_ods_unexpected_directory_layout(
    tmp_path,
    source_report,
    ods_schema,
):
    ods_root = tmp_path / "ods"
    unexpected_path = (
        ods_root
        / "unexpected_directory"
        / "tick_trade"
        / "000002.SZ.parquet"
    )
    unexpected_path.parent.mkdir(parents=True, exist_ok=True)

    pq.write_table(
        pa.table({"value": ["orphan"]}),
        unexpected_path,
    )

    results, summary = reconcile_ods(
        source_report=source_report,
        ods_root=ods_root,
        schema=ods_schema,
    )

    orphan_results = [
        result for result in results
        if result.status == "ODS_ORPHAN"
    ]

    assert len(orphan_results) == 1
    assert orphan_results[0].ods_path == str(unexpected_path)
    assert "unexpected partition or directory layout" in orphan_results[0].error

    assert summary.source_file_count == 1
    assert summary.ods_file_count == 1
    assert summary.result_count == 2
    assert summary.status_counts == {
        "MISSING_ODS": 1,
        "ODS_ORPHAN": 1,
    }
    assert summary.source_file_count == 1
    assert summary.ods_file_count == 1
    assert summary.result_count == 2
    assert summary.status_counts == {
        "MISSING_ODS": 1,
        "ODS_ORPHAN": 1,
    }
