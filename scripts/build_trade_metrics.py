"""Build evidence-gated trade minutes for one committed DWD task."""

from __future__ import annotations

import argparse
import json
import sqlite3
import sys
from pathlib import Path

import pyarrow as pa

from ashare_warehouse.dwd.quotes import PriceProfileError
from ashare_warehouse.dws.quote_metric_rules import QuoteMetricRuleError
from ashare_warehouse.dws.quote_metrics import QuoteMetricError
from ashare_warehouse.dws.trade_metric_rules import TradeMetricRuleError
from ashare_warehouse.dws.trade_metrics import TradeMetricError
from ashare_warehouse.dws.trade_metrics_io import write_trade_metrics

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-root", type=Path, required=True)
    parser.add_argument("--trade-date", required=True, help="YYYYMMDD")
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--price-profiles", type=Path, default=ROOT / "configs" / "schema" / "price_profiles.yaml"
    )
    parser.add_argument(
        "--metric-rules", type=Path, default=ROOT / "configs" / "schema" / "trade_metric_rules.yaml"
    )
    parser.add_argument("--batch-size", type=int, default=4096)
    args = parser.parse_args()
    try:
        result = write_trade_metrics(
            args.batch_root,
            args.output,
            symbol=args.symbol,
            trade_date=args.trade_date,
            price_profiles_path=args.price_profiles,
            rules_path=args.metric_rules,
            batch_size=args.batch_size,
        )
    except (
        TradeMetricError,
        TradeMetricRuleError,
        QuoteMetricError,
        QuoteMetricRuleError,
        PriceProfileError,
        OSError,
        sqlite3.Error,
        pa.ArrowException,
    ) as exc:
        print(f"Trade metric build failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps({"output": str(args.output), **result}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
