"""Verify two daily ADS publications and query market rows without cross-day summing."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from ashare_warehouse.ads.cross_day import write_cross_day_report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ads-dir", type=Path, action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        report = write_cross_day_report(args.ads_dir, args.output)
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"Cross-day ADS validation failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
