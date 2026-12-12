"""Audit a Day 23 batch without modifying its state or input datasets."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from ashare_warehouse.quality.dwd_audit import AuditError, run_dwd_audit
from ashare_warehouse.quality.ods_reconciliation import ReconciliationError


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-root", type=Path, required=True)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--limit-securities", type=int)
    parser.add_argument("--batch-size", type=int, default=4096)
    args = parser.parse_args()
    try:
        report = run_dwd_audit(
            args.batch_root,
            args.baseline,
            args.output_dir,
            limit_securities=args.limit_securities,
            batch_size=args.batch_size,
        )
    except (AuditError, ReconciliationError, OSError, ValueError) as exc:
        print(f"Audit failed: {exc}", file=sys.stderr)
        return 1
    print(
        f"status={report['status']} files={report['file_status_counts']} "
        f"association_rows={report['association_rows']} report={args.output_dir}"
    )
    return 0 if report["status"] == "SUCCESS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
