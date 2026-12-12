"""Publish ADS application datasets for one completed market scope."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pyarrow as pa

from ashare_warehouse.ads.build_ads import AdsError, build_ads
from ashare_warehouse.dws.market_metrics import MarketMetricError


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--market-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = build_ads(args.market_dir, args.output)
    except (AdsError, MarketMetricError, json.JSONDecodeError, OSError, pa.ArrowException) as exc:
        print(f"ADS build failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps({"output": str(args.output), **result}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
