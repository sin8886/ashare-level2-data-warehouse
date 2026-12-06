from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path, PurePosixPath

REQUIRED_COLUMNS = {
    "trade_date",
    "security_code",
    "file_type",
    "relative_path",
    "file_size_bytes",
    "file_exists",
    "scan_timestamp",
}

SECURITY_CODE_PATTERN = re.compile(r"^(\d{6})\.(SH|SZ)$")


@dataclass(frozen=True)
class OrderManifestEntry:
    trade_date: str
    security_code: str
    market: str
    relative_path: str
    file_path: Path
    file_size_bytes: int
    file_exists: bool
    scan_timestamp: str


def _validate_trade_date(value: str) -> None:
    try:
        parsed = datetime.strptime(value, "%Y%m%d").date()
    except ValueError as exc:
        raise ValueError(f"Invalid trade date: {value}") from exc

    if parsed.strftime("%Y%m%d") != value:
        raise ValueError(f"Invalid trade date: {value}")


def _resolve_relative_path(data_root: Path, relative_path: str) -> Path:
    if not relative_path or "\\" in relative_path:
        raise ValueError(f"Invalid manifest path: {relative_path!r}")

    relative = PurePosixPath(relative_path)

    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError(f"Unsafe manifest path: {relative_path!r}")

    if not relative.parts or "." in relative.parts:
        raise ValueError(f"Invalid manifest path: {relative_path!r}")

    root = data_root.resolve(strict=True)
    candidate = root / Path(*relative.parts)
    resolved_candidate = candidate.resolve(strict=False)

    try:
        resolved_candidate.relative_to(root)
    except ValueError as exc:
        raise ValueError(f"Manifest path escapes data root: {relative_path!r}") from exc

    return candidate


def load_order_manifest(
    manifest_path: Path,
    data_root: Path,
    trade_date: str,
) -> list[OrderManifestEntry]:
    """Load and validate the order-file records from a file manifest."""
    _validate_trade_date(trade_date)

    manifest_path = Path(manifest_path)
    data_root = Path(data_root)

    if not manifest_path.is_file():
        raise FileNotFoundError(f"Manifest not found: {manifest_path}")

    if not data_root.is_dir() or data_root.is_symlink():
        raise ValueError(f"Data root must be an existing non-symlink directory: {data_root}")

    entries: list[OrderManifestEntry] = []
    seen_codes: set[str] = set()

    with manifest_path.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        if reader.fieldnames is None:
            raise ValueError("Manifest is empty or missing its header")

        missing_columns = REQUIRED_COLUMNS - set(reader.fieldnames)
        if missing_columns:
            raise ValueError(f"Manifest missing required columns: {sorted(missing_columns)}")

        for row_number, row in enumerate(reader, start=2):
            if row["file_type"] != "逐笔委托":
                continue

            row_date = row["trade_date"].strip()
            if row_date != trade_date:
                raise ValueError(f"Trade date mismatch at row {row_number}: {row_date}")
            _validate_trade_date(row_date)

            security_code = row["security_code"].strip()
            match = SECURITY_CODE_PATTERN.fullmatch(security_code)
            if match is None:
                raise ValueError(f"Invalid security code at row {row_number}: {security_code}")

            market = match.group(2)

            if security_code in seen_codes:
                raise ValueError(f"duplicate security code: {security_code}")
            seen_codes.add(security_code)

            relative_path = row["relative_path"].strip()
            file_path = _resolve_relative_path(data_root, relative_path)

            expected_path = f"{security_code}/逐笔委托.csv"
            if relative_path != expected_path:
                raise ValueError(f"Manifest path does not match security code: {relative_path}")

            try:
                file_size_bytes = int(row["file_size_bytes"])
            except (TypeError, ValueError) as exc:
                raise ValueError(f"Invalid file size at row {row_number}") from exc

            if file_size_bytes < 0:
                raise ValueError(f"Negative file size at row {row_number}")

            exists_value = row["file_exists"].strip()
            if exists_value not in ("True", "False"):
                raise ValueError(f"Invalid file_exists value at row {row_number}: {exists_value}")

            entries.append(
                OrderManifestEntry(
                    trade_date=row_date,
                    security_code=security_code,
                    market=market,
                    relative_path=relative_path,
                    file_path=file_path,
                    file_size_bytes=file_size_bytes,
                    file_exists=exists_value == "True",
                    scan_timestamp=row["scan_timestamp"].strip(),
                )
            )

    return sorted(entries, key=lambda entry: entry.security_code)
