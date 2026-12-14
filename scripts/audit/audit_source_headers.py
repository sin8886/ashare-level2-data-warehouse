"""Audit the first CSV record from each source file listed in a daily manifest."""

from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path

from ashare_warehouse.audit.source_headers import audit_source_headers
from ashare_warehouse.ods.runtime import load_runtime_config
from ashare_warehouse.ods.schema import load_ods_schema

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Read and compare CSV headers only; never convert source datasets."
    )
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument(
        "--mapping",
        type=Path,
        default=PROJECT_ROOT / "configs" / "schema" / "field_mapping.yaml",
    )
    parser.add_argument(
        "--runtime-config",
        type=Path,
        default=PROJECT_ROOT / "configs" / "runtime.yaml",
    )
    parser.add_argument("--output", type=Path)
    parser.add_argument("--schema-version", default="1.0.0")
    args = parser.parse_args()

    trade_date = args.data_root.name
    try:
        date.fromisoformat(f"{trade_date[:4]}-{trade_date[4:6]}-{trade_date[6:]}")
        if len(trade_date) != 8 or not trade_date.isascii() or not trade_date.isdigit():
            raise ValueError
    except ValueError:
        parser.error("data-root directory name must be a valid YYYYMMDD date")

    runtime = load_runtime_config(args.runtime_config)
    schema = load_ods_schema(
        args.mapping,
        schema_version=args.schema_version,
        trade_date=trade_date,
    )
    report = audit_source_headers(
        data_root=args.data_root,
        manifest_path=args.manifest,
        schema=schema,
        encoding=runtime.encoding,
    )
    output_path = args.output or args.manifest.with_name("source_header_audit.json")
    if output_path.exists() or output_path.is_symlink():
        parser.error(f"output already exists: {output_path}")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(report, stream, ensure_ascii=False, indent=2)
        stream.write("\n")
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
