import csv
import importlib.util
import os
from pathlib import Path

import pytest

from ashare_warehouse.audit.s_order_manifest import load_order_manifest

SCRIPT_PATH = Path(__file__).resolve().parents[2] / "scripts" / "audit" / "build_manifest.py"

SPEC = importlib.util.spec_from_file_location("build_manifest", SCRIPT_PATH)
assert SPEC is not None
assert SPEC.loader is not None

MANIFEST_MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MANIFEST_MODULE)

scan_data_root = MANIFEST_MODULE.scan_data_root
validate_paths = MANIFEST_MODULE.validate_paths


EXPECTED_FILES = ["行情.csv", "逐笔成交.csv", "逐笔委托.csv"]


def create_security(directory: Path, code: str = "000001.SZ") -> Path:
    security_dir = directory / code
    security_dir.mkdir(parents=True)

    for filename in EXPECTED_FILES:
        (security_dir / filename).write_bytes(b"test")

    return security_dir


def test_manifest_records_expected_files(tmp_path):
    data_root = tmp_path / "20261030"
    output_dir = tmp_path / "reports"
    data_root.mkdir()
    create_security(data_root)

    summary = scan_data_root(data_root, output_dir)

    assert summary["security_directory_count"] == 1
    assert summary["expected_file_count"] == 3
    assert summary["present_file_count"] == 3
    assert summary["missing_file_count"] == 0
    assert summary["total_file_size_bytes"] == 12

    with (output_dir / "file_manifest.csv").open(encoding="utf-8-sig", newline="") as file:
        rows = list(csv.DictReader(file))

    assert len(rows) == 3
    assert all(row["file_exists"] == "True" for row in rows)


def test_manifest_records_missing_file(tmp_path):
    data_root = tmp_path / "20261030"
    output_dir = tmp_path / "reports"
    data_root.mkdir()

    security_dir = create_security(data_root)
    (security_dir / "逐笔委托.csv").unlink()

    summary = scan_data_root(data_root, output_dir)

    assert summary["present_file_count"] == 2
    assert summary["missing_file_count"] == 1

    with (output_dir / "file_manifest.csv").open(encoding="utf-8-sig", newline="") as file:
        rows = list(csv.DictReader(file))

    missing_row = next(row for row in rows if row["file_type"] == "逐笔委托")

    assert missing_row["relative_path"] == "000001.SZ/逐笔委托.csv"
    assert missing_row["file_size_bytes"] == "0"
    assert missing_row["file_exists"] == "False"

    entries = load_order_manifest(
        manifest_path=output_dir / "file_manifest.csv",
        data_root=data_root,
        trade_date="20261030",
    )

    assert len(entries) == 1
    assert entries[0].security_code == "000001.SZ"
    assert entries[0].relative_path == "000001.SZ/逐笔委托.csv"
    assert entries[0].file_size_bytes == 0
    assert entries[0].file_exists is False


def test_manifest_records_unexpected_entries(tmp_path):
    data_root = tmp_path / "20261030"
    output_dir = tmp_path / "reports"
    data_root.mkdir()

    security_dir = create_security(data_root)
    (security_dir / "extra.txt").write_text("extra")
    (security_dir / "nested").mkdir()

    summary = scan_data_root(data_root, output_dir)

    assert summary["unexpected_file_count"] == 1
    assert summary["unexpected_directory_count"] == 1

    with (output_dir / "manifest_exceptions.csv").open(encoding="utf-8-sig", newline="") as file:
        types = {row["entry_type"] for row in csv.DictReader(file)}

    assert "UNEXPECTED_FILE" in types
    assert "UNEXPECTED_DIRECTORY" in types


def test_manifest_does_not_follow_symlinks(tmp_path):
    data_root = tmp_path / "20261030"
    output_dir = tmp_path / "reports"
    data_root.mkdir()

    security_dir = create_security(data_root)
    target = tmp_path / "outside.csv"
    target.write_text("outside")
    (security_dir / "linked.csv").symlink_to(target)

    summary = scan_data_root(data_root, output_dir)

    assert summary["symlink_entry_count"] == 1

    with (output_dir / "manifest_exceptions.csv").open(encoding="utf-8-sig", newline="") as file:
        types = {row["entry_type"] for row in csv.DictReader(file)}

    assert "SYMLINK" in types


def test_output_inside_data_root_is_rejected(tmp_path):
    data_root = tmp_path / "20261030"
    data_root.mkdir()
    output_dir = data_root / "reports"

    with pytest.raises(ValueError, match="inside the data root"):
        validate_paths(data_root, output_dir)

    with pytest.raises(ValueError, match="inside the data root"):
        scan_data_root(data_root, output_dir)

    assert not output_dir.exists()


def test_data_root_symlink_is_rejected(tmp_path):
    actual_root = tmp_path / "actual"
    actual_root.mkdir()
    linked_root = tmp_path / "linked"

    linked_root.symlink_to(actual_root, target_is_directory=True)

    with pytest.raises(ValueError, match="must not be a symlink"):
        validate_paths(linked_root, tmp_path / "reports")


@pytest.mark.parametrize("directory_name", ["20261399", "2026103", "not-a-date"])
def test_invalid_trade_date_is_rejected(tmp_path, directory_name):
    data_root = tmp_path / directory_name
    data_root.mkdir()

    with pytest.raises(ValueError, match="valid YYYYMMDD date"):
        validate_paths(data_root, tmp_path / "reports")


def test_manifest_records_unexpected_root_file(tmp_path):
    data_root = tmp_path / "20261030"
    data_root.mkdir()
    (data_root / "unexpected.txt").write_text("unexpected", encoding="utf-8")

    summary = scan_data_root(data_root, tmp_path / "reports")

    assert summary["unexpected_root_entry_count"] == 1
    assert summary["unexpected_file_count"] == 0

    with (tmp_path / "reports" / "manifest_exceptions.csv").open(
        encoding="utf-8-sig", newline=""
    ) as file:
        exceptions = list(csv.DictReader(file))

    assert any(
        row["entry_type"] == "UNEXPECTED_ROOT_ENTRY" and row["entry_name"] == "unexpected.txt"
        for row in exceptions
    )


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="FIFO is not supported")
def test_manifest_records_special_file(tmp_path):
    data_root = tmp_path / "20261030"
    security_dir = data_root / "000001.SZ"
    security_dir.mkdir(parents=True)

    os.mkfifo(security_dir / "unexpected_fifo")

    summary = scan_data_root(data_root, tmp_path / "reports")

    assert summary["special_entry_count"] == 1

    with (tmp_path / "reports" / "manifest_exceptions.csv").open(
        encoding="utf-8-sig", newline=""
    ) as file:
        exceptions = list(csv.DictReader(file))

    assert any(
        row["entry_type"] == "SPECIAL_FILE" and row["entry_name"] == "unexpected_fifo"
        for row in exceptions
    )


def test_manifest_existing_output_is_not_overwritten_by_default(tmp_path):
    data_root = tmp_path / "20261030"
    data_root.mkdir()

    output_dir = tmp_path / "reports"
    output_dir.mkdir()

    manifest_path = output_dir / "file_manifest.csv"
    original_content = "original content"
    manifest_path.write_text(original_content, encoding="utf-8")

    with pytest.raises(FileExistsError, match="already exist"):
        scan_data_root(data_root, output_dir)

    assert manifest_path.read_text(encoding="utf-8") == original_content


def test_manifest_overwrite_replaces_existing_regular_files(tmp_path):
    data_root = tmp_path / "20261030"
    data_root.mkdir()

    output_dir = tmp_path / "reports"
    output_dir.mkdir()

    manifest_path = output_dir / "file_manifest.csv"
    manifest_path.write_text("old content", encoding="utf-8")

    scan_data_root(data_root, output_dir, overwrite=True)

    content = manifest_path.read_text(encoding="utf-8-sig")
    assert "trade_date" in content
    assert "old content" not in content


def test_manifest_overwrite_rejects_output_symlink(tmp_path):
    data_root = tmp_path / "20261030"
    data_root.mkdir()

    output_dir = tmp_path / "reports"
    output_dir.mkdir()

    target_file = tmp_path / "protected.txt"
    original_content = "do not modify"
    target_file.write_text(original_content, encoding="utf-8")

    manifest_path = output_dir / "file_manifest.csv"
    manifest_path.symlink_to(target_file)

    with pytest.raises((FileExistsError, ValueError), match="symlink|symbolic"):
        scan_data_root(data_root, output_dir, overwrite=True)

    assert target_file.read_text(encoding="utf-8") == original_content


def test_manifest_cleans_temporary_files_when_scan_fails(tmp_path, monkeypatch):
    data_root = tmp_path / "20261030"
    data_root.mkdir()

    output_dir = tmp_path / "reports"

    def raise_scan_error(*args, **kwargs):
        raise OSError("Simulated directory scan failure")

    monkeypatch.setattr(MANIFEST_MODULE.os, "scandir", raise_scan_error)

    with pytest.raises(OSError, match="Simulated directory scan failure"):
        scan_data_root(data_root, output_dir)

    expected_outputs = [
        "file_manifest.csv",
        "manifest_exceptions.csv",
        "manifest_summary.json",
        "file_manifest.csv.tmp",
        "manifest_exceptions.csv.tmp",
        "manifest_summary.json.tmp",
    ]

    for filename in expected_outputs:
        assert not (output_dir / filename).exists(), filename


def test_manifest_publishes_outputs_without_temporary_files(tmp_path):
    data_root = tmp_path / "20261030"
    data_root.mkdir()
    create_security(data_root)

    output_dir = tmp_path / "reports"

    summary = scan_data_root(data_root, output_dir)

    expected_outputs = [
        "file_manifest.csv",
        "manifest_exceptions.csv",
        "manifest_summary.json",
    ]

    temporary_outputs = [
        "file_manifest.csv.tmp",
        "manifest_exceptions.csv.tmp",
        "manifest_summary.json.tmp",
    ]

    for filename in expected_outputs:
        output_path = output_dir / filename
        assert output_path.is_file(), filename
        assert output_path.stat().st_size > 0, filename

    for filename in temporary_outputs:
        assert not (output_dir / filename).exists(), filename

    assert summary["security_directory_count"] == 1


def test_manifest_entries_are_sorted_by_name(tmp_path):
    data_root = tmp_path / "20261030"
    data_root.mkdir()

    # 故意按逆序创建证券目录
    for code in ["000003.SZ", "000001.SZ", "000002.SZ"]:
        security_dir = create_security(data_root, code)

        # 故意按逆序创建异常文件
        for filename in ["z_extra.txt", "a_extra.txt"]:
            (security_dir / filename).write_text("extra", encoding="utf-8")

    output_dir = tmp_path / "reports"
    scan_data_root(data_root, output_dir)

    with (output_dir / "file_manifest.csv").open(encoding="utf-8-sig", newline="") as file:
        manifest_rows = list(csv.DictReader(file))

    manifest_codes = [row["security_code"] for row in manifest_rows]

    expected_codes = [
        code for code in ["000001.SZ", "000002.SZ", "000003.SZ"] for _ in EXPECTED_FILES
    ]

    assert manifest_codes == expected_codes

    with (output_dir / "manifest_exceptions.csv").open(encoding="utf-8-sig", newline="") as file:
        exception_rows = list(csv.DictReader(file))

    exception_entries = [(row["security_code"], row["entry_name"]) for row in exception_rows]

    expected_exceptions = [
        (code, filename)
        for code in ["000001.SZ", "000002.SZ", "000003.SZ"]
        for filename in ["a_extra.txt", "z_extra.txt"]
    ]

    assert exception_entries == expected_exceptions
