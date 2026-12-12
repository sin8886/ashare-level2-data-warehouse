"""Aggregate an explicitly enumerated security universe."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pyarrow as pa

from ashare_warehouse.dws.market_metrics import MarketMetricError, write_market_metrics


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = write_market_metrics(args.manifest, args.output)
    except (MarketMetricError, json.JSONDecodeError, OSError, pa.ArrowException) as exc:
        print(f"Market metric build failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps({"output": str(args.output), **result}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
