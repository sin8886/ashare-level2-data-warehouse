"""Run a complete trading-day ODS batch with explicit resume and recovery controls."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from ashare_warehouse.ingestion.daily_runner import run_daily_ods

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Audit source headers and ingest one full date into a new ODS root."
    )
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--batch-id", required=True)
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
    parser.add_argument("--schema-version", default="1.0.0")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument(
        "--recover-interrupted",
        action="store_true",
        help="Explicitly mark interrupted tasks failed before retrying them.",
    )
    args = parser.parse_args()

    try:
        report = run_daily_ods(
            data_root=args.data_root,
            manifest_path=args.manifest,
            output_root=args.output_root,
            mapping_path=args.mapping,
            runtime_config_path=args.runtime_config,
            batch_id=args.batch_id,
            schema_version=args.schema_version,
            resume=args.resume,
            recover_interrupted=args.recover_interrupted,
        )
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"ODS run failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["status"] == "PASS" else 2


if __name__ == "__main__":
    raise SystemExit(main())
