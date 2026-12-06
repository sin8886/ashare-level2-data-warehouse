from __future__ import annotations

import csv
from pathlib import Path

import pytest

from ashare_warehouse.audit.s_order_manifest import load_order_manifest

FIELDS = [
    "trade_date",
    "security_code",
    "file_type",
    "relative_path",
    "file_size_bytes",
    "file_exists",
    "scan_timestamp",
]


def write_manifest(path: Path, rows: list[dict[str, str]]) -> None:
    with path.open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=FIELDS)
        writer.writeheader()
        writer.writerows(rows)


def make_row(
    security_code: str = "000001.SZ",
    file_type: str = "逐笔委托",
    relative_path: str = "000001.SZ/逐笔委托.csv",
    file_size_bytes: str = "1024",
    file_exists: str = "True",
    trade_date: str = "20261030",
) -> dict[str, str]:
    return {
        "trade_date": trade_date,
        "security_code": security_code,
        "file_type": file_type,
        "relative_path": relative_path,
        "file_size_bytes": file_size_bytes,
        "file_exists": file_exists,
        "scan_timestamp": "2026-12-04T14:59:16+00:00",
    }


def test_load_manifest_selects_only_order_files(tmp_path: Path) -> None:
    manifest = tmp_path / "manifest.csv"
    data_root = tmp_path / "data"
    data_root.mkdir()

    rows = [
        make_row(file_type="行情", relative_path="000001.SZ/行情.csv"),
        make_row(file_type="逐笔成交", relative_path="000001.SZ/逐笔成交.csv"),
        make_row(),
        make_row(
            security_code="000002.SZ",
            relative_path="000002.SZ/逐笔委托.csv",
        ),
    ]
    write_manifest(manifest, rows)

    entries = load_order_manifest(
        manifest_path=manifest,
        data_root=data_root,
        trade_date="20261030",
    )

    assert len(entries) == 2
    assert [entry.security_code for entry in entries] == [
        "000001.SZ",
        "000002.SZ",
    ]
    assert all(entry.market == "SZ" for entry in entries)


def test_load_manifest_preserves_missing_files(tmp_path: Path) -> None:
    manifest = tmp_path / "manifest.csv"
    data_root = tmp_path / "data"
    data_root.mkdir()

    write_manifest(
        manifest,
        [make_row(file_exists="False", file_size_bytes="0")],
    )

    entries = load_order_manifest(
        manifest_path=manifest,
        data_root=data_root,
        trade_date="20261030",
    )

    assert len(entries) == 1
    assert entries[0].file_exists is False
    assert entries[0].file_size_bytes == 0


def test_load_manifest_rejects_duplicate_securities(tmp_path: Path) -> None:
    manifest = tmp_path / "manifest.csv"
    data_root = tmp_path / "data"
    data_root.mkdir()

    write_manifest(
        manifest,
        [
            make_row(),
            make_row(file_size_bytes="2048"),
        ],
    )

    with pytest.raises(ValueError, match="duplicate"):
        load_order_manifest(
            manifest_path=manifest,
            data_root=data_root,
            trade_date="20261030",
        )


@pytest.mark.parametrize(
    "relative_path",
    [
        "../outside.csv",
        "/tmp/outside.csv",
        "000001.SZ/../../outside.csv",
    ],
)
def test_load_manifest_rejects_unsafe_paths(
    tmp_path: Path,
    relative_path: str,
) -> None:
    manifest = tmp_path / "manifest.csv"
    data_root = tmp_path / "data"
    data_root.mkdir()

    write_manifest(
        manifest,
        [make_row(relative_path=relative_path)],
    )

    with pytest.raises(ValueError, match="path"):
        load_order_manifest(
            manifest_path=manifest,
            data_root=data_root,
            trade_date="20261030",
        )


@pytest.mark.parametrize(
    ("security_code", "trade_date"),
    [
        ("000001.SH", "20261030"),
        ("000001.SZ", "20261029"),
        ("INVALID", "20261030"),
    ],
)
def test_load_manifest_rejects_invalid_security_or_date(
    tmp_path: Path,
    security_code: str,
    trade_date: str,
) -> None:
    manifest = tmp_path / "manifest.csv"
    data_root = tmp_path / "data"
    data_root.mkdir()

    write_manifest(
        manifest,
        [
            make_row(
                security_code=security_code,
                trade_date=trade_date,
            )
        ],
    )

    with pytest.raises(ValueError):
        load_order_manifest(
            manifest_path=manifest,
            data_root=data_root,
            trade_date="20261030",
        )
