import csv
import importlib.util
import os
from pathlib import Path

import pytest

SCRIPT_PATH = (
    Path(__file__).resolve().parents[2]
    / "scripts"
    / "audit"
    / "build_manifest.py"
)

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

    with (output_dir / "file_manifest.csv").open(
        encoding="utf-8-sig", newline=""
    ) as file:
        rows = list(csv.DictReader(file))

    assert len(rows) == 3
    assert all(row["file_exists"] == "True" for row in rows)


def test_manifest_records_missing_file(tmp_path):
    data_root = tmp_path / "20261030"
    output_dir = tmp_path / "reports"
    data_root.mkdir()

    security_dir = create_security(data_root)
    (security_dir / "逐笔成交.csv").unlink()

    summary = scan_data_root(data_root, output_dir)

    assert summary["present_file_count"] == 2
    assert summary["missing_file_count"] == 1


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

    with (output_dir / "manifest_exceptions.csv").open(
        encoding="utf-8-sig", newline=""
    ) as file:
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

    with (output_dir / "manifest_exceptions.csv").open(
        encoding="utf-8-sig", newline=""
    ) as file:
        types = {row["entry_type"] for row in csv.DictReader(file)}

    assert "SYMLINK" in types


def test_output_inside_data_root_is_rejected(tmp_path):
    data_root = tmp_path / "20261030"
    data_root.mkdir()
    output_dir = data_root / "reports"

    with pytest.raises(ValueError, match="inside the data root"):
        validate_paths(data_root, output_dir)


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

    assert summary["unexpected_file_count"] == 1

    with (tmp_path / "reports" / "manifest_exceptions.csv").open(
        encoding="utf-8-sig", newline=""
    ) as file:
        exceptions = list(csv.DictReader(file))

    assert any(
        row["entry_type"] == "UNEXPECTED_ROOT_ENTRY"
        and row["entry_name"] == "unexpected.txt"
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
        row["entry_type"] == "SPECIAL_FILE"
        and row["entry_name"] == "unexpected_fifo"
        for row in exceptions
    )
