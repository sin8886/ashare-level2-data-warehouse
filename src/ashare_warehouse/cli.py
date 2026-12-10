"""Command-line interface for the A-share Level-2 data warehouse."""

import argparse
import json
import sys
from pathlib import Path

from ashare_warehouse.ods.converter import (
    OdsConversionError,
    convert_csv_to_parquet,
)
from ashare_warehouse.ods.runtime import (
    RuntimeConfigError,
    load_runtime_config,
)
from ashare_warehouse.ods.schema import (
    SchemaError,
    load_ods_schema,
)
from ashare_warehouse.quality.ods_reconciliation import (
    ReconciliationError,
    reconcile_ods,
    write_reconciliation_reports,
)


def build_parser() -> argparse.ArgumentParser:
    """Build the command-line argument parser."""
    parser = argparse.ArgumentParser(
        prog="ashare-warehouse",
        description="A-share Level-2 Data Warehouse CLI",
    )
    commands = parser.add_subparsers(dest="command", required=True)

    ods_parser = commands.add_parser(
        "ods",
        help="ODS layer operations",
    )
    ods_commands = ods_parser.add_subparsers(
        dest="ods_command",
        required=True,
    )

    convert_parser = ods_commands.add_parser(
        "convert",
        help="Convert one source CSV file into a Parquet file",
    )
    convert_parser.add_argument(
        "--source",
        required=True,
        type=Path,
        help="Path to the source CSV file",
    )
    convert_parser.add_argument(
        "--batch-id",
        required=True,
        help="Ingestion batch identifier",
    )
    convert_parser.add_argument(
        "--runtime-config",
        type=Path,
        default=Path("configs/runtime.yaml"),
        help="Runtime configuration YAML",
    )
    convert_parser.add_argument(
        "--mapping",
        type=Path,
        default=Path("configs/schema/field_mapping.yaml"),
        help="ODS field mapping YAML",
    )
    convert_parser.add_argument(
        "--schema-version",
        default="1.0.0",
        help="ODS schema version",
    )
    convert_parser.add_argument(
        "--output-root",
        type=Path,
        default=Path("data/ods"),
        help="ODS output root directory",
    )

    reconcile_parser = ods_commands.add_parser(
        "reconcile",
        help="Reconcile ODS files against the source row-count report",
    )
    reconcile_parser.add_argument(
        "--source-report",
        type=Path,
        required=True,
        help="Source row-count summary CSV",
    )
    reconcile_parser.add_argument(
        "--ods-root",
        type=Path,
        default=Path("data/ods"),
        help="ODS root directory",
    )
    reconcile_parser.add_argument(
        "--mapping",
        type=Path,
        default=Path("configs/schema/field_mapping.yaml"),
        help="ODS field mapping YAML",
    )
    reconcile_parser.add_argument(
        "--schema-version",
        default="1.0.0",
        help="ODS schema version",
    )
    reconcile_parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("reports/quality"),
        help="Directory for reconciliation reports",
    )

    return parser


def _infer_data_type(source_path: Path, ods_schema) -> str:
    """Infer the dataset type from the exact configured source filename."""
    matches = [
        name
        for name, dataset in ods_schema.datasets.items()
        if source_path.name == dataset.source_file
    ]

    if len(matches) != 1:
        raise ValueError(
            f"Cannot uniquely identify data type from source filename: {source_path.name!r}"
        )

    return matches[0]


def _run_ods_convert(args: argparse.Namespace) -> int:
    """Execute a single-file ODS conversion."""
    try:
        runtime_config = load_runtime_config(args.runtime_config)
        ods_schema = load_ods_schema(
            args.mapping,
            schema_version=args.schema_version,
        )

        source_path = args.source
        data_type = _infer_data_type(source_path, ods_schema)

        security_code = source_path.parent.name
        if not security_code:
            raise ValueError("Cannot determine security code from source parent directory.")

        output_path = (
            args.output_root
            / f"trade_date={ods_schema.trade_date}"
            / data_type
            / f"{security_code}.parquet"
        )

        metadata = convert_csv_to_parquet(
            source_path,
            output_path,
            ods_schema=ods_schema,
            data_type=data_type,
            batch_id=args.batch_id,
            config=runtime_config,
        )

        result = {
            "status": metadata.status.value,
            "source": metadata.source_file_path,
            "output": metadata.ods_file_path,
            "security_code": metadata.security_code,
            "data_type": metadata.data_type,
            "trade_date": metadata.trade_date,
            "rows": metadata.row_count,
            "columns": metadata.column_count,
            "sha256": metadata.source_sha256,
            "batch_id": metadata.batch_id,
            "schema_version": metadata.schema_version,
        }

        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0

    except (
        OdsConversionError,
        RuntimeConfigError,
        SchemaError,
        OSError,
        ValueError,
    ) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


def _run_ods_reconcile(args: argparse.Namespace) -> int:
    """Execute read-only ODS reconciliation and write quality reports."""
    try:
        ods_schema = load_ods_schema(
            args.mapping,
            schema_version=args.schema_version,
        )

        results, summary = reconcile_ods(
            source_report=args.source_report,
            ods_root=args.ods_root,
            schema=ods_schema,
        )

        csv_path, json_path = write_reconciliation_reports(
            results=results,
            summary=summary,
            output_dir=args.output_dir,
        )

        output = {
            "status": "COMPLETED",
            "source_file_count": summary.source_file_count,
            "ods_file_count": summary.ods_file_count,
            "result_count": summary.result_count,
            "status_counts": summary.status_counts,
            "csv_report": str(csv_path),
            "json_report": str(json_path),
        }
        print(json.dumps(output, ensure_ascii=False, indent=2))
        return 0

    except (
        ReconciliationError,
        SchemaError,
        OSError,
        ValueError,
    ) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


def main(argv: list[str] | None = None) -> int:
    """CLI entry point."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "ods" and args.ods_command == "convert":
        return _run_ods_convert(args)

    if args.command == "ods" and args.ods_command == "reconcile":
        return _run_ods_reconcile(args)

    parser.error("Unsupported command")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
