from __future__ import annotations

import csv
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

PARSER_VERSION = "csv-reader-v1"


@dataclass(frozen=True)
class SOrderScanResult:
    file_path: str
    file_size_bytes: int
    file_mtime_ns: int
    rows_scanned: int
    s_count: int
    s_zero_price_qty_count: int
    s_time_counts: dict[str, int]
    duration_seconds: float


def scan_s_order_file(file_path: Path) -> SOrderScanResult:
    """
    Scan one Level-2 order CSV file.

    The source file is opened read-only.
    Only S-type records are included in S-order statistics.
    """
    file_path = Path(file_path)
    stat = file_path.stat()

    started = time.perf_counter()

    rows_scanned = 0
    s_count = 0
    s_zero_price_qty_count = 0
    s_time_counts: Counter[str] = Counter()

    with file_path.open(
        "r",
        encoding="gb18030",
        newline="",
    ) as file:
        reader = csv.reader(file)

        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValueError("CSV 文件为空，缺少表头") from exc

        header = [name.strip() for name in header]

        required_columns = (
            "委托类型",
            "时间",
            "委托价格",
            "委托数量",
        )

        indexes: dict[str, int] = {}

        for column in required_columns:
            matches = [index for index, name in enumerate(header) if name == column]

            if len(matches) != 1:
                raise ValueError(f"字段 {column!r} 应恰好出现一次，实际出现 {len(matches)} 次")

            indexes[column] = matches[0]

        type_index = indexes["委托类型"]
        time_index = indexes["时间"]
        price_index = indexes["委托价格"]
        qty_index = indexes["委托数量"]

        required_max_index = max(indexes.values())

        for row in reader:
            rows_scanned += 1

            if len(row) <= required_max_index:
                raise ValueError(
                    f"第 {rows_scanned + 1} 行字段不足："
                    f"需要索引 {required_max_index}，实际字段数 {len(row)}"
                )

            if row[type_index].strip() != "S":
                continue

            s_count += 1

            raw_time = row[time_index].strip()
            s_time_counts[raw_time] += 1

            price = row[price_index].strip()
            quantity = row[qty_index].strip()

            if price in ("0", "0.0", "") and quantity in (
                "0",
                "0.0",
                "",
            ):
                s_zero_price_qty_count += 1

    duration = time.perf_counter() - started

    return SOrderScanResult(
        file_path=str(file_path),
        file_size_bytes=stat.st_size,
        file_mtime_ns=stat.st_mtime_ns,
        rows_scanned=rows_scanned,
        s_count=s_count,
        s_zero_price_qty_count=s_zero_price_qty_count,
        s_time_counts=dict(s_time_counts),
        duration_seconds=duration,
    )
