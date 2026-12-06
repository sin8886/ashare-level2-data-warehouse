from __future__ import annotations

import argparse
import csv
from collections import defaultdict
from pathlib import Path


def count_file(path: Path, encoding: str) -> int:
    """Count CSV data records, excluding the header."""
    with path.open("r", encoding=encoding, newline="") as file:
        reader = csv.reader(file, strict=True)
        header = next(reader, None)

        if header is None:
            return 0

        return sum(1 for _ in reader)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Stream-count CSV data rows listed in a manifest."
    )
    parser.add_argument(
        "--manifest",
        default="reports/manifest/file_manifest.csv",
    )
    parser.add_argument(
        "--data-root",
        required=True,
        help="Root directory containing the original CSV files.",
    )
    parser.add_argument(
        "--output",
        default="reports/row_count_summary.csv",
    )
    parser.add_argument("--encoding", default="gb18030")
    args = parser.parse_args()

    manifest_path = Path(args.manifest).resolve()
    data_root = Path(args.data_root).resolve()
    output_path = Path(args.output)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    results = []
    totals = defaultdict(int)
    successes = 0
    failures = 0

    with manifest_path.open(
        "r", encoding="utf-8-sig", newline=""
    ) as manifest_file:
        manifest = csv.DictReader(manifest_file)

        required = {
            "trade_date",
            "security_code",
            "file_type",
            "relative_path",
            "file_size_bytes",
            "file_exists",
        }
        missing = required - set(manifest.fieldnames or [])

        if missing:
            raise ValueError(
                f"Manifest missing columns: {sorted(missing)}"
            )

        for index, item in enumerate(manifest, start=1):
            relative_path = Path(item["relative_path"])
            path = (data_root / relative_path).resolve()

            result = {
                "trade_date": item["trade_date"],
                "security_code": item["security_code"],
                "file_type": item["file_type"],
                "relative_path": item["relative_path"],
                "manifest_size_bytes": item["file_size_bytes"],
                "actual_size_bytes": "",
                "data_rows": "",
                "status": "",
                "error": "",
            }

            try:
                if not path.is_relative_to(data_root):
                    raise ValueError("Path escapes data root")

                if not path.is_file():
                    raise FileNotFoundError(str(path))

                actual_size = path.stat().st_size
                result["actual_size_bytes"] = actual_size

                if actual_size != int(item["file_size_bytes"]):
                    raise ValueError("File size differs from manifest")

                row_count = count_file(path, args.encoding)

                result["data_rows"] = row_count
                result["status"] = "SUCCESS"
                totals[item["file_type"]] += row_count
                successes += 1

            except Exception as exc:
                result["status"] = "FAILED"
                result["error"] = f"{type(exc).__name__}: {exc}"
                failures += 1

            results.append(result)

            if index % 500 == 0:
                print(
                    f"Progress: {index} files processed "
                    f"| success={successes} | failed={failures}",
                    flush=True,
                )

    fields = [
        "trade_date",
        "security_code",
        "file_type",
        "relative_path",
        "manifest_size_bytes",
        "actual_size_bytes",
        "data_rows",
        "status",
        "error",
    ]

    with output_path.open(
        "w", encoding="utf-8-sig", newline=""
    ) as output_file:
        writer = csv.DictWriter(output_file, fieldnames=fields)
        writer.writeheader()
        writer.writerows(results)

    print("\n========== ROW COUNT RESULT ==========")
    print(f"Manifest files: {len(results)}")
    print(f"Successful:    {successes}")
    print(f"Failed:        {failures}")

    for file_type, total in sorted(totals.items()):
        print(f"{file_type}: {total:,} rows")

    print(f"Output: {output_path.resolve()}")

    return 0 if failures == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
