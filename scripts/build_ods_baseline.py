"""Build an audit row-count baseline from a completed ODS ingestion state."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from ashare_warehouse.ingestion.ods_baseline import build_ods_baseline
from ashare_warehouse.ods.schema import load_ods_schema

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--ods-root", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument(
        "--mapping",
        type=Path,
        default=ROOT / "configs" / "schema" / "field_mapping.yaml",
    )
    parser.add_argument("--trade-date", required=True, help="YYYYMMDD")
    parser.add_argument("--schema-version", default="1.0.0")
    args = parser.parse_args()
    try:
        schema = load_ods_schema(
            args.mapping,
            schema_version=args.schema_version,
            trade_date=args.trade_date,
        )
        report = build_ods_baseline(
            manifest_path=args.manifest,
            data_root=args.data_root,
            ods_root=args.ods_root,
            output_dir=args.output_dir,
            schema=schema,
        )
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"ODS baseline failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
