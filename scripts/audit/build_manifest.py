from __future__ import annotations

import argparse
import csv
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path

EXPECTED_FILES = {
    "行情.csv": "行情",
    "逐笔成交.csv": "逐笔成交",
    "逐笔委托.csv": "逐笔委托",
}

OUTPUT_FILENAMES = [
    "file_manifest.csv",
    "manifest_exceptions.csv",
    "manifest_summary.json",
]

MANIFEST_FIELDS = [
    "trade_date",
    "security_code",
    "file_type",
    "relative_path",
    "file_size_bytes",
    "file_exists",
    "scan_timestamp",
]

EXCEPTION_FIELDS = [
    "security_code",
    "entry_name",
    "entry_type",
    "relative_path",
]


def validate_paths(data_root_arg: Path, output_dir_arg: Path) -> tuple[Path, Path]:
    # 必须在 resolve() 之前检查根目录本身是否为符号链接。
    if data_root_arg.is_symlink():
        raise ValueError(f"Data root must not be a symlink: {data_root_arg}")

    if not data_root_arg.exists() or not data_root_arg.is_dir():
        raise ValueError(f"Data root does not exist or is not a directory: {data_root_arg}")

    data_root = data_root_arg.resolve(strict=True)

    trade_date = data_root.name
    if len(trade_date) != 8 or not trade_date.isascii() or not trade_date.isdigit():
        raise ValueError(f"Data root directory name must be a valid YYYYMMDD date: {trade_date}")

    try:
        datetime.strptime(trade_date, "%Y%m%d")
    except ValueError as exc:
        raise ValueError(
            f"Data root directory name must be a valid YYYYMMDD date: {trade_date}"
        ) from exc

    output_dir = output_dir_arg.resolve()

    # 输出目录不能等于原始数据根目录，也不能位于原始数据根目录内部。
    if output_dir == data_root or output_dir.is_relative_to(data_root):
        raise ValueError(f"Output directory must not be inside the data root: {output_dir}")

    return data_root, output_dir


def scan_data_root(data_root: Path, output_dir: Path, overwrite: bool = False) -> dict:
    data_root, output_dir = validate_paths(data_root, output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    manifest_path, exceptions_path, report_path = [
        output_dir / filename for filename in OUTPUT_FILENAMES
    ]
    manifest_tmp = output_dir / f"{OUTPUT_FILENAMES[0]}.tmp"
    exceptions_tmp = output_dir / f"{OUTPUT_FILENAMES[1]}.tmp"
    report_tmp = output_dir / f"{OUTPUT_FILENAMES[2]}.tmp"

    temporary_paths = (manifest_tmp, exceptions_tmp, report_tmp)
    output_paths = (
        manifest_path,
        exceptions_path,
        report_path,
        *temporary_paths,
    )

    for path in output_paths:
        if path.is_symlink():
            raise ValueError(f"Output file must not be a symlink: {path}")

        if path.exists() and not path.is_file():
            raise ValueError(f"Output path must be a regular file: {path}")

    conflicts = [path for path in output_paths if path.exists()]

    if conflicts and not overwrite:
        conflict_paths = ", ".join(str(path) for path in conflicts)
        raise FileExistsError(
            f"Output files already exist; pass --overwrite to replace them: {conflict_paths}"
        )

    started = time.perf_counter()
    scan_timestamp = datetime.now(UTC).isoformat()

    securities = 0
    expected_files = 0
    present_files = 0
    missing_files = 0
    unexpected_files = 0
    unexpected_root_entries = 0
    unexpected_directories = 0
    special_entries = 0
    symlink_entries = 0
    total_bytes = 0

    trade_date = data_root.name

    try:
        with (
            manifest_tmp.open("w", newline="", encoding="utf-8-sig") as manifest_file,
            exceptions_tmp.open("w", newline="", encoding="utf-8-sig") as exception_file,
        ):
            manifest_writer = csv.DictWriter(manifest_file, fieldnames=MANIFEST_FIELDS)
            manifest_writer.writeheader()

            exception_writer = csv.DictWriter(exception_file, fieldnames=EXCEPTION_FIELDS)
            exception_writer.writeheader()

            with os.scandir(data_root) as entries:
                for security_entry in sorted(entries, key=lambda entry: entry.name):
                    if security_entry.is_symlink():
                        symlink_entries += 1
                        exception_writer.writerow(
                            {
                                "security_code": security_entry.name,
                                "entry_name": security_entry.name,
                                "entry_type": "SYMLINK",
                                "relative_path": security_entry.name,
                            }
                        )
                        continue

                    if not security_entry.is_dir(follow_symlinks=False):
                        unexpected_root_entries += 1
                        exception_writer.writerow(
                            {
                                "security_code": "",
                                "entry_name": security_entry.name,
                                "entry_type": "UNEXPECTED_ROOT_ENTRY",
                                "relative_path": security_entry.name,
                            }
                        )
                        continue

                    securities += 1
                    security_code = security_entry.name
                    security_path = Path(security_entry.path)
                    discovered_files = {}

                    with os.scandir(security_path) as children:
                        for child in sorted(children, key=lambda entry: entry.name):
                            relative_path = f"{security_code}/{child.name}"

                            if child.is_symlink():
                                symlink_entries += 1
                                exception_writer.writerow(
                                    {
                                        "security_code": security_code,
                                        "entry_name": child.name,
                                        "entry_type": "SYMLINK",
                                        "relative_path": relative_path,
                                    }
                                )
                            elif child.is_dir(follow_symlinks=False):
                                unexpected_directories += 1
                                exception_writer.writerow(
                                    {
                                        "security_code": security_code,
                                        "entry_name": child.name,
                                        "entry_type": "UNEXPECTED_DIRECTORY",
                                        "relative_path": relative_path,
                                    }
                                )
                            elif child.is_file(follow_symlinks=False):
                                if child.name in EXPECTED_FILES:
                                    discovered_files[child.name] = child
                                else:
                                    unexpected_files += 1
                                    exception_writer.writerow(
                                        {
                                            "security_code": security_code,
                                            "entry_name": child.name,
                                            "entry_type": "UNEXPECTED_FILE",
                                            "relative_path": relative_path,
                                        }
                                    )
                            else:
                                special_entries += 1
                                exception_writer.writerow(
                                    {
                                        "security_code": security_code,
                                        "entry_name": child.name,
                                        "entry_type": "SPECIAL_FILE",
                                        "relative_path": relative_path,
                                    }
                                )

                    for filename, file_type in EXPECTED_FILES.items():
                        expected_files += 1
                        child = discovered_files.get(filename)

                        if child is None:
                            missing_files += 1
                            relative_path = ""
                            file_size = ""
                            exists = False
                        else:
                            present_files += 1
                            file_size = child.stat(follow_symlinks=False).st_size
                            total_bytes += file_size
                            relative_path = f"{security_code}/{filename}"
                            exists = True

                        manifest_writer.writerow(
                            {
                                "trade_date": trade_date,
                                "security_code": security_code,
                                "file_type": file_type,
                                "relative_path": relative_path,
                                "file_size_bytes": file_size,
                                "file_exists": exists,
                                "scan_timestamp": scan_timestamp,
                            }
                        )

        duration_seconds = round(time.perf_counter() - started, 3)

        summary = {
            "trade_date": trade_date,
            "data_root": str(data_root),
            "scan_timestamp": scan_timestamp,
            "security_directory_count": securities,
            "expected_file_count": expected_files,
            "present_file_count": present_files,
            "missing_file_count": missing_files,
            "unexpected_file_count": unexpected_files,
            "unexpected_root_entry_count": unexpected_root_entries,
            "unexpected_directory_count": unexpected_directories,
            "symlink_entry_count": symlink_entries,
            "special_entry_count": special_entries,
            "total_file_size_bytes": total_bytes,
            "total_file_size_gib": round(total_bytes / (1024**3), 3),
            "scan_duration_seconds": duration_seconds,
            "manifest_path": str(manifest_path),
            "exceptions_path": str(exceptions_path),
        }

        report_tmp.write_text(
            json.dumps(summary, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

        # 所有临时文件生成成功后，再发布正式结果。
        manifest_tmp.replace(manifest_path)
        exceptions_tmp.replace(exceptions_path)
        report_tmp.replace(report_path)

        return summary
    finally:
        for temporary_path in temporary_paths:
            temporary_path.unlink(missing_ok=True)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build a read-only metadata manifest for A-share Level-2 files."
    )
    parser.add_argument("--data-root", required=True, type=Path)
    parser.add_argument("--output-dir", type=Path, default=Path("reports/manifest"))
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace existing manifest output files.",
    )
    args = parser.parse_args()

    try:
        summary = scan_data_root(
            args.data_root,
            args.output_dir,
            overwrite=args.overwrite,
        )
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
