"""Run bounded, sequential ODS conversion batches from an existing manifest."""

import argparse
import csv
import json
import resource
import sys
import time
from collections.abc import Callable
from pathlib import Path

from ashare_warehouse.metadata.models import FileMetadata
from ashare_warehouse.ods.load_orders import load_orders
from ashare_warehouse.ods.load_quotes import load_quotes
from ashare_warehouse.ods.load_trades import load_trades
from ashare_warehouse.ods.runtime import RuntimeConfigError, load_runtime_config
from ashare_warehouse.ods.schema import SchemaError, load_ods_schema

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_MANIFEST = PROJECT_ROOT / "reports/manifest/file_manifest.csv"
DEFAULT_RUNTIME_CONFIG = PROJECT_ROOT / "configs/runtime.yaml"
DEFAULT_MAPPING = PROJECT_ROOT / "configs/schema/field_mapping.yaml"

FILE_TYPE_TO_DATASET = {
    "行情": "market_snapshot",
    "逐笔成交": "tick_trade",
    "逐笔委托": "tick_order",
}

LOADERS: dict[str, Callable] = {
    "market_snapshot": load_quotes,
    "tick_trade": load_trades,
    "tick_order": load_orders,
}

REQUIRED_MANIFEST_COLUMNS = {
    "trade_date",
    "security_code",
    "file_type",
    "relative_path",
    "file_size_bytes",
    "file_exists",
}


class BatchInputError(ValueError):
    """Raised when the manifest or selected source files are invalid."""


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run a bounded sequential ODS conversion batch.")
    parser.add_argument(
        "--manifest",
        type=Path,
        default=DEFAULT_MANIFEST,
        help="Existing file manifest CSV.",
    )
    parser.add_argument(
        "--data-root",
        type=Path,
        required=True,
        help="Root directory containing the original security CSV directories.",
    )
    parser.add_argument(
        "--output-root",
        type=Path,
        required=True,
        help="Dedicated ODS output directory. Existing files are never overwritten.",
    )
    parser.add_argument(
        "--batch-id",
        required=True,
        help="Ingestion batch identifier.",
    )
    parser.add_argument(
        "--limit-securities",
        type=int,
        required=True,
        help="Required positive limit; selects the first N securities in manifest order.",
    )
    parser.add_argument(
        "--datasets",
        nargs="+",
        choices=sorted(LOADERS),
        default=sorted(LOADERS),
        help="Datasets to process. Defaults to all three datasets.",
    )
    parser.add_argument(
        "--runtime-config",
        type=Path,
        default=DEFAULT_RUNTIME_CONFIG,
        help="ODS runtime configuration YAML.",
    )
    parser.add_argument(
        "--mapping",
        type=Path,
        default=DEFAULT_MAPPING,
        help="ODS field mapping YAML.",
    )
    parser.add_argument(
        "--schema-version",
        default="1.0.0",
        help="ODS schema version.",
    )
    parser.add_argument(
        "--trade-date",
        help="Override the trade date configured in the field mapping.",
    )
    return parser


def _read_manifest_header(reader: csv.DictReader, manifest_path: Path) -> None:
    columns = set(reader.fieldnames or [])
    missing = REQUIRED_MANIFEST_COLUMNS - columns
    if missing:
        raise BatchInputError(f"Manifest is missing required columns: {sorted(missing)}")


def _select_security_codes(
    manifest_path: Path,
    trade_date: str,
    limit: int,
) -> list[str]:
    if limit <= 0:
        raise BatchInputError("--limit-securities must be a positive integer")
    if limit > 100:
        raise BatchInputError(
            "--limit-securities cannot exceed 100; "
            "full-market conversion is not allowed by this batch entry point"
        )

    selected: list[str] = []
    seen: set[str] = set()

    try:
        with manifest_path.open("r", encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            _read_manifest_header(reader, manifest_path)

            for row in reader:
                row_date = (row.get("trade_date") or "").strip()
                if row_date != trade_date:
                    raise BatchInputError(
                        f"Manifest trade_date mismatch: expected {trade_date}, got {row_date!r}"
                    )

                security_code = (row.get("security_code") or "").strip()
                if not security_code:
                    raise BatchInputError("Manifest contains an empty security_code")

                if security_code not in seen:
                    seen.add(security_code)
                    selected.append(security_code)

                    if len(selected) == limit:
                        break

    except OSError as exc:
        raise BatchInputError(f"Cannot read manifest {manifest_path}: {exc}") from exc

    if len(selected) < limit:
        raise BatchInputError(
            f"Manifest contains only {len(selected)} securities; {limit} were requested"
        )

    return selected


def _build_tasks(
    manifest_path: Path,
    data_root: Path,
    trade_date: str,
    selected_securities: list[str],
    datasets: list[str],
    ods_schema,
) -> list[tuple[str, str, Path]]:
    selected = set(selected_securities)
    requested = set(datasets)
    tasks: list[tuple[str, str, Path]] = []
    seen: set[tuple[str, str]] = set()
    data_root_resolved = data_root.resolve()

    try:
        with manifest_path.open("r", encoding="utf-8-sig", newline="") as stream:
            reader = csv.DictReader(stream)
            _read_manifest_header(reader, manifest_path)

            for row in reader:
                security_code = (row.get("security_code") or "").strip()
                if security_code not in selected:
                    continue

                row_date = (row.get("trade_date") or "").strip()
                if row_date != trade_date:
                    raise BatchInputError(
                        f"Manifest trade_date mismatch for {security_code}: "
                        f"expected {trade_date}, got {row_date!r}"
                    )

                file_type = (row.get("file_type") or "").strip()
                dataset = FILE_TYPE_TO_DATASET.get(file_type)
                if dataset is None:
                    raise BatchInputError(
                        f"Unknown manifest file_type for {security_code}: {file_type!r}"
                    )

                if dataset not in requested:
                    continue

                key = (security_code, dataset)
                if key in seen:
                    raise BatchInputError(f"Duplicate manifest entry: {security_code}/{dataset}")
                seen.add(key)

                relative_path_text = (row.get("relative_path") or "").strip()
                relative_path = Path(relative_path_text)

                if not relative_path_text or relative_path.is_absolute():
                    raise BatchInputError(f"Invalid relative_path for {security_code}/{dataset}")

                if ".." in relative_path.parts:
                    raise BatchInputError(f"Path traversal is not allowed: {relative_path_text}")

                source_path = (data_root_resolved / relative_path).resolve()
                if not source_path.is_relative_to(data_root_resolved):
                    raise BatchInputError(f"Source path escapes data root: {relative_path_text}")

                expected_filename = ods_schema.datasets[dataset].source_file
                if source_path.name != expected_filename:
                    raise BatchInputError(
                        f"Source filename mismatch for {security_code}/{dataset}: "
                        f"expected {expected_filename!r}, got {source_path.name!r}"
                    )

                if source_path.parent.name != security_code:
                    raise BatchInputError(
                        f"Security directory mismatch for {security_code}: {source_path.parent}"
                    )

                exists_value = (row.get("file_exists") or "").strip().lower()
                if exists_value != "true":
                    raise BatchInputError(
                        f"Manifest marks source as unavailable: {relative_path_text}"
                    )

                if not source_path.is_file():
                    raise BatchInputError(
                        f"Source file does not exist or is not a regular file: {source_path}"
                    )

                size_text = (row.get("file_size_bytes") or "").strip()
                try:
                    expected_size = int(size_text)
                except ValueError as exc:
                    raise BatchInputError(
                        f"Invalid file_size_bytes for {relative_path_text}: {size_text!r}"
                    ) from exc

                if expected_size < 0:
                    raise BatchInputError(f"Negative file_size_bytes for {relative_path_text}")

                actual_size = source_path.stat().st_size
                if actual_size != expected_size:
                    raise BatchInputError(
                        f"Source size differs from manifest for {relative_path_text}: "
                        f"manifest={expected_size}, actual={actual_size}"
                    )

                tasks.append((security_code, dataset, source_path))

    except OSError as exc:
        raise BatchInputError(f"Cannot validate manifest sources: {exc}") from exc

    expected_tasks = len(selected_securities) * len(requested)
    if len(tasks) != expected_tasks:
        missing = [
            f"{security}/{dataset}"
            for security in selected_securities
            for dataset in sorted(requested)
            if (security, dataset) not in seen
        ]
        raise BatchInputError(
            f"Manifest is incomplete for the selected sample. "
            f"Expected {expected_tasks} files, found {len(tasks)}. "
            f"Missing: {missing[:10]}"
        )

    return tasks


def _peak_rss_mib() -> float:
    # Linux / WSL reports ru_maxrss in KiB.
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024


def run_batch(args: argparse.Namespace) -> int:
    started_at = time.perf_counter()

    try:
        runtime_config = load_runtime_config(args.runtime_config)
        ods_schema = load_ods_schema(
            args.mapping,
            schema_version=args.schema_version,
            trade_date=args.trade_date,
        )

        if not args.batch_id.strip():
            raise BatchInputError("--batch-id must not be empty")

        manifest_path = args.manifest.resolve()
        data_root = args.data_root.resolve()
        output_root = args.output_root.resolve()

        if not manifest_path.is_file():
            raise BatchInputError(f"Manifest file does not exist: {manifest_path}")
        if not data_root.is_dir():
            raise BatchInputError(f"Data root is not a directory: {data_root}")

        if (
            output_root == data_root
            or output_root.is_relative_to(data_root)
            or data_root.is_relative_to(output_root)
        ):
            raise BatchInputError(
                "ODS output root and raw data root must be separate directories "
                "with no parent-child relationship."
            )

        selected_securities = _select_security_codes(
            manifest_path,
            ods_schema.trade_date,
            args.limit_securities,
        )
        tasks = _build_tasks(
            manifest_path,
            data_root,
            ods_schema.trade_date,
            selected_securities,
            args.datasets,
            ods_schema,
        )

    except (
        BatchInputError,
        RuntimeConfigError,
        SchemaError,
        OSError,
        ValueError,
    ) as exc:
        print(f"PRECHECK ERROR: {exc}", file=sys.stderr)
        return 1

    successful_files = 0
    failed_files = 0
    total_rows = 0
    failures: list[dict[str, str]] = []

    for index, (security_code, dataset, source_path) in enumerate(tasks, start=1):
        loader = LOADERS[dataset]
        try:
            metadata: FileMetadata = loader(
                source_path,
                args.output_root,
                ods_schema=ods_schema,
                batch_id=args.batch_id,
                config=runtime_config,
            )
            successful_files += 1
            total_rows += metadata.row_count

            print(
                f"[{index}/{len(tasks)}] SUCCESS "
                f"{security_code} {dataset} rows={metadata.row_count}",
                flush=True,
            )

        except Exception as exc:
            failed_files += 1
            failure = {
                "security_code": security_code,
                "dataset": dataset,
                "source": str(source_path),
                "error": str(exc),
            }
            failures.append(failure)
            print(
                f"[{index}/{len(tasks)}] FAILED {security_code} {dataset}: {exc}",
                file=sys.stderr,
                flush=True,
            )

    elapsed_seconds = time.perf_counter() - started_at
    summary = {
        "status": "SUCCESS" if failed_files == 0 else "PARTIAL_FAILURE",
        "trade_date": ods_schema.trade_date,
        "batch_id": args.batch_id,
        "selected_securities": len(selected_securities),
        "security_codes": selected_securities,
        "total_files": len(tasks),
        "successful_files": successful_files,
        "failed_files": failed_files,
        "total_rows": total_rows,
        "elapsed_seconds": round(elapsed_seconds, 3),
        "peak_rss_mib": round(_peak_rss_mib(), 2),
        "failures": failures,
    }
    print(json.dumps(summary, ensure_ascii=False, indent=2))

    return 1 if failed_files else 0


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return run_batch(args)


if __name__ == "__main__":
    raise SystemExit(main())
