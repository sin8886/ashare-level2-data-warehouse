"""Build one security/day of order distributions and association quality."""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path

import pyarrow as pa

from ashare_warehouse.dwd.orders import OrderMappingError
from ashare_warehouse.dws.order_metrics import OrderMetricError, write_order_metrics
from ashare_warehouse.dws.quote_metrics import QuoteMetricError

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-root", type=Path, required=True)
    parser.add_argument("--trade-date", required=True, help="YYYYMMDD")
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--audit-report", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--order-mappings",
        type=Path,
        default=ROOT / "configs" / "schema" / "order_enum_mappings.yaml",
    )
    parser.add_argument("--batch-size", type=int, default=4096)
    args = parser.parse_args()
    try:
        result = write_order_metrics(
            args.batch_root,
            args.output,
            symbol=args.symbol,
            trade_date=args.trade_date,
            audit_report_path=args.audit_report,
            mappings_path=args.order_mappings,
            batch_size=args.batch_size,
        )
    except (
        OrderMetricError,
        OrderMappingError,
        QuoteMetricError,
        json.JSONDecodeError,
        OSError,
        sqlite3.Error,
        pa.ArrowException,
    ) as exc:
        print(f"Order metric build failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps({"output": str(args.output), **result}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
