from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from contextlib import closing
from dataclasses import asdict
from datetime import datetime
from pathlib import Path

from ashare_warehouse.audit.s_order_manifest import load_order_manifest
from ashare_warehouse.audit.s_order_scheduler import SOrderScheduler

REQUIRED_SCHEMA = {
    "scan_runs": {
        "run_id",
        "trade_date",
        "data_root",
        "parser_name",
        "parser_version",
        "status",
        "started_at",
        "finished_at",
        "total_securities",
        "success_count",
        "error_count",
        "duration_seconds",
        "notes",
    },
    "security_scan_results": {
        "trade_date",
        "security_code",
        "market",
        "relative_path",
        "file_size_bytes",
        "file_mtime_ns",
        "status",
        "rows_scanned",
        "s_count",
        "s_zero_price_qty_count",
        "started_at",
        "finished_at",
        "duration_seconds",
        "error_type",
        "error_message",
        "parser_version",
        "updated_at",
    },
    "s_time_distribution": {
        "trade_date",
        "security_code",
        "market",
        "raw_time",
        "record_count",
    },
}


def validate_trade_date(value: str) -> None:
    try:
        parsed = datetime.strptime(value, "%Y%m%d").date()
    except ValueError as exc:
        raise ValueError(f"Invalid trade date: {value}") from exc

    if parsed.strftime("%Y%m%d") != value:
        raise ValueError(f"Invalid trade date: {value}")


def validate_database_schema(db_path: Path) -> None:
    if db_path.is_symlink():
        raise ValueError(f"Database must not be a symbolic link: {db_path}")

    if not db_path.is_file():
        raise FileNotFoundError(f"Audit database not found: {db_path}")

    uri = f"{db_path.resolve().as_uri()}?mode=ro"

    try:
        with closing(sqlite3.connect(uri, uri=True)) as conn:
            for table_name, required_columns in REQUIRED_SCHEMA.items():
                rows = conn.execute(f'PRAGMA table_info("{table_name}")').fetchall()

                actual_columns = {row[1] for row in rows}
                if not actual_columns:
                    raise ValueError(f"Audit database is missing table: {table_name}")

                missing_columns = required_columns - actual_columns
                if missing_columns:
                    raise ValueError(
                        f"Table {table_name} is missing required columns: {sorted(missing_columns)}"
                    )
    except sqlite3.Error as exc:
        raise ValueError(f"Cannot validate audit database: {exc}") from exc


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the resumable A-share S-order audit scheduler."
    )
    parser.add_argument(
        "--manifest",
        required=True,
        type=Path,
        help="Validated order-file manifest CSV.",
    )
    parser.add_argument(
        "--data-root",
        required=True,
        type=Path,
        help="Root directory containing raw S-order files.",
    )
    parser.add_argument(
        "--trade-date",
        required=True,
        help="Trading date in YYYYMMDD format.",
    )
    parser.add_argument(
        "--db-path",
        required=True,
        type=Path,
        help="Path to an existing initialized audit SQLite database.",
    )
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()

    try:
        validate_trade_date(args.trade_date)

        if args.manifest.is_symlink():
            raise ValueError(f"Manifest must not be a symbolic link: {args.manifest}")

        if not args.manifest.is_file():
            raise FileNotFoundError(f"Manifest not found: {args.manifest}")

        if args.data_root.is_symlink() or not args.data_root.is_dir():
            raise ValueError(
                f"Data root must be an existing non-symlink directory: {args.data_root}"
            )

        if args.db_path.is_symlink():
            raise ValueError(f"Database must not be a symbolic link: {args.db_path}")

        manifest_path = args.manifest.resolve(strict=True)
        data_root = args.data_root.resolve(strict=True)
        db_path = args.db_path.resolve(strict=True)

        validate_database_schema(db_path)

        # Preflight validation. The scheduler validates the manifest again
        # after acquiring its database-specific single-instance lock.
        entries = load_order_manifest(
            manifest_path=manifest_path,
            data_root=data_root,
            trade_date=args.trade_date,
        )

    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    print(
        json.dumps(
            {
                "event": "scheduler_start",
                "trade_date": args.trade_date,
                "manifest": str(manifest_path),
                "data_root": str(data_root),
                "db_path": str(db_path),
                "manifest_security_count": len(entries),
            },
            ensure_ascii=False,
        ),
        flush=True,
    )

    try:
        scheduler = SOrderScheduler(
            manifest_path=manifest_path,
            data_root=data_root,
            trade_date=args.trade_date,
            db_path=db_path,
        )
        summary = scheduler.run()

    except KeyboardInterrupt:
        print("Scheduler interrupted by user.", file=sys.stderr)
        return 130
    except Exception as exc:
        print(
            f"Scheduler failed: {type(exc).__name__}: {exc}",
            file=sys.stderr,
        )
        return 1

    result = asdict(summary)
    result["event"] = "scheduler_finished"
    result["error_count_includes_missing"] = True

    print(json.dumps(result, ensure_ascii=False, indent=2))

    return 0 if summary.status == "SUCCESS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
