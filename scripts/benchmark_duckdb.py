"""Record a reproducible DuckDB scan, security filter and time filter baseline."""

from __future__ import annotations

import argparse
import json
import os
import platform
import sqlite3
import sys
import tempfile
from datetime import UTC, datetime, time
from pathlib import Path
from time import perf_counter

import duckdb

from ashare_warehouse.query.duckdb_client import DATA_TYPES, DuckDBClient, QueryError


def _time(value: str) -> time:
    try:
        return time.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("Use a time such as 09:30:00") from exc


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-root", type=Path, required=True)
    parser.add_argument("--data-type", choices=sorted(DATA_TYPES), default="tick_trade")
    parser.add_argument("--trade-date", required=True, help="YYYYMMDD")
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--start", type=_time, default=time(9, 30))
    parser.add_argument("--end", type=_time, default=time(10, 0))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.output.exists() or args.output.is_symlink():
            raise QueryError(f"Output already exists: {args.output}")
        if args.output.resolve().is_relative_to(args.batch_root.resolve()):
            raise QueryError("Output must be outside the Day 23 batch root")
        with DuckDBClient(args.batch_root) as client:
            scan = client.profile_scan(args.data_type, args.trade_date)
            symbol = client.profile_scan(args.data_type, args.trade_date, symbol=args.symbol)
            window = client.profile_scan(
                args.data_type,
                args.trade_date,
                symbol=args.symbol,
                start=args.start,
                end=args.end,
            )
            started = perf_counter()
            events = client.fetch_events(
                args.data_type,
                args.trade_date,
                args.symbol,
                columns=("symbol", "event_time"),
                start=args.start,
                end=args.end,
                limit=1000,
            )
            fetch_elapsed = perf_counter() - started
        if not window["result_rows"] <= symbol["result_rows"] <= scan["result_rows"]:
            raise QueryError("Filtered row counts are inconsistent with the full scan")
        if events.num_rows != min(window["result_rows"], 1000):
            raise QueryError("Bounded fetch row count does not match the filtered scan")
        report = {
            "version": "1.0.0",
            "generated_at": datetime.now(UTC).isoformat(),
            "batch_root": str(args.batch_root.resolve()),
            "data_type": args.data_type,
            "trade_date": args.trade_date,
            "symbol": args.symbol,
            "environment": {
                "duckdb": duckdb.__version__,
                "python": platform.python_version(),
                "platform": platform.platform(),
                "logical_cpus": os.cpu_count(),
                "duckdb_threads": 1,
                "duckdb_memory_limit": "512MB",
            },
            "method": (
                "One sequential execution per query; no cold-cache control. "
                "Committed DWD and quarantine SHA-256 are checked before and after each query; "
                "scan timings exclude those checks, which may warm the OS cache. "
                "The bounded fetch wall time includes its file verification and result conversion. "
                "All DWD rows are included, including quarantined rows. The state database "
                "does not establish complete manifest or market coverage."
            ),
            "status": "INCOMPLETE" if scan["coverage"]["excluded_tasks"] else "RECORDED",
            "scenarios": {
                "scan": scan,
                "symbol": symbol,
                "symbol_time": window,
                "bounded_fetch": {
                    "elapsed_seconds": fetch_elapsed,
                    "result_rows": events.num_rows,
                    "limit": 1000,
                    "truncated": window["result_rows"] > 1000,
                    "columns": events.column_names,
                    "coverage": window["coverage"],
                },
            },
        }
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix=".duckdb-baseline-", dir=args.output.parent
        ) as directory:
            staged = Path(directory) / "baseline.json"
            with staged.open("w", encoding="utf-8", newline="\n") as stream:
                json.dump(report, stream, ensure_ascii=False, indent=2)
                stream.write("\n")
            os.link(staged, args.output)
        print(f"status={report['status']} output={args.output}")
        return 0 if report["status"] == "RECORDED" else 1
    except (QueryError, OSError, sqlite3.Error, duckdb.Error, ValueError) as exc:
        print(f"Benchmark failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
