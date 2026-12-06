import csv
import multiprocessing as mp
import os
import resource
import time
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq


DATA_ROOT = Path(
    "/mnt/d/WeGame/202610/20261030/20261030"
)

TASKS = [
    {
        "name": "111012_order",
        "input": DATA_ROOT / "111012.SH/逐笔委托.csv",
        "output": Path(
            "reports/benchmark/regression/111012_order_sequential_atomic_test.parquet"
        ),
        "expected_rows": 2_377_134,
    },
    {
        "name": "159915_trade",
        "input": DATA_ROOT / "159915.SZ/逐笔成交.csv",
        "output": Path(
            "reports/benchmark/regression/159915_trade_sequential_atomic_test.parquet"
        ),
        "expected_rows": 740_617,
    },
]

BATCH_SIZE = 50_000
ENCODING = "gb18030"


def process_file(task):
    source = task["input"]
    output = task["output"]
    temporary_output = output.with_name(output.name + ".tmp")
    writer = None
    total_rows = 0
    batch_count = 0
    output_columns = None

    if not source.is_file():
        raise FileNotFoundError(source)

    if output.exists():
        raise FileExistsError(output)

    if temporary_output.exists():
        raise FileExistsError(temporary_output)

    try:
        with source.open(
            "r", encoding=ENCODING, newline=""
        ) as file:
            reader = csv.reader(file)
            header = next(reader)
            expected_columns = len(header)

            if expected_columns == 0:
                raise ValueError(f"Empty CSV header: {source}")

            while True:
                rows = []

                for _ in range(BATCH_SIZE):
                    try:
                        rows.append(next(reader))
                    except StopIteration:
                        break

                if not rows:
                    break

                if any(len(row) != expected_columns for row in rows):
                    raise ValueError(f"Column mismatch: {source}")

                df = pl.DataFrame(
                    rows,
                    schema=[(name, pl.String) for name in header],
                    orient="row",
                    strict=True,
                )

                table = df.to_arrow()

                if writer is None:
                    writer = pq.ParquetWriter(
                        temporary_output,
                        table.schema,
                        compression="zstd",
                    )

                writer.write_table(
                    table,
                    row_group_size=BATCH_SIZE,
                )

                total_rows += len(rows)
                batch_count += 1

                del rows, df, table

        if writer is None:
            raise ValueError(f"No data rows found: {source}")

        writer.close()
        writer = None

        parquet = pq.ParquetFile(temporary_output)
        output_rows = parquet.metadata.num_rows
        output_columns = len(parquet.schema_arrow)

        if total_rows != task["expected_rows"]:
            raise RuntimeError(f"Input row mismatch: {task['name']}")

        if output_rows != task["expected_rows"]:
            raise RuntimeError(f"Output row mismatch: {task['name']}")

        if output_columns != expected_columns:
            raise RuntimeError(f"Output column mismatch: {task['name']}")

        output_size = temporary_output.stat().st_size
        temporary_output.replace(output)

    except Exception:
        if writer is not None:
            try:
                writer.close()
            except Exception:
                pass
        if temporary_output.exists():
            temporary_output.unlink()
        raise

    return {
        "name": task["name"],
        "rows": total_rows,
        "columns": output_columns,
        "batches": batch_count,
        "peak_rss_mib": (
            resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
        ),
        "output_size_mib": output_size / 1024 / 1024,
    }


def read_rss_kib(pid):
    status = Path(f"/proc/{pid}/status")
    try:
        for line in status.read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return 0
    return 0


def main():
    expected_total_rows = sum(task["expected_rows"] for task in TASKS)

    if not TASKS:
        raise ValueError("No benchmark tasks configured")

    task_names = [task["name"] for task in TASKS]
    if len(task_names) != len(set(task_names)):
        raise ValueError("Duplicate task names")

    for task in TASKS:
        if not task["input"].is_file():
            raise FileNotFoundError(task["input"])

        output = task["output"]
        temporary_output = output.with_name(output.name + ".tmp")

        if output.exists():
            raise FileExistsError(output)

        if temporary_output.exists():
            raise FileExistsError(temporary_output)

    print("========== SEQUENTIAL BENCHMARK ==========")
    print("Workers: 1")
    print("Batch size:", BATCH_SIZE)
    print("Encoding:", ENCODING)

    start = time.perf_counter()
    results = []

    for task in TASKS:
        results.append(process_file(task))

    elapsed = time.perf_counter() - start

    if len(results) != len(TASKS):
        raise RuntimeError("Task result count mismatch")

    result_names = [item["name"] for item in results]
    if len(result_names) != len(set(result_names)):
        raise RuntimeError("Duplicate task results")

    if set(result_names) != set(task_names):
        raise RuntimeError("Task result identity mismatch")

    task_by_name = {task["name"]: task for task in TASKS}

    for item in results:
        task = task_by_name[item["name"]]
        output = task["output"]
        temporary_output = output.with_name(output.name + ".tmp")

        if item["rows"] != task["expected_rows"]:
            raise RuntimeError(f"Result row mismatch: {item['name']}")

        if item["columns"] <= 0:
            raise RuntimeError(f"Invalid result column count: {item['name']}")

        if not output.is_file():
            raise RuntimeError(f"Output file missing: {output}")

        if temporary_output.exists():
            raise RuntimeError(f"Temporary file remains: {temporary_output}")

        parquet = pq.ParquetFile(output)
        if parquet.metadata.num_rows != task["expected_rows"]:
            raise RuntimeError(f"Final Parquet row mismatch: {item['name']}")

        if len(parquet.schema_arrow) != item["columns"]:
            raise RuntimeError(f"Final Parquet column mismatch: {item['name']}")

    total_rows = sum(item["rows"] for item in results)

    if total_rows != expected_total_rows:
        raise RuntimeError(
            f"Total row mismatch: {total_rows} != {expected_total_rows}"
        )

    peak_rss_mib = (
        resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    )

    print("\\n========== FILE RESULTS ==========")
    for item in results:
        print(f"\\n{item['name']}")
        for key, value in item.items():
            if key != "name":
                print(f"  {key}: {value}")

    print("\\n========== TOTAL ==========")
    print("Workers: 1")
    print(f"Total rows: {total_rows:,}")
    print(f"Elapsed: {elapsed:.3f} seconds")
    print(f"Combined throughput: {total_rows / elapsed:,.0f} rows/sec")
    print(f"Peak process RSS: {peak_rss_mib:.2f} MiB")
    print("TASK_COUNT_CHECK: PASS")
    print("OUTPUT_VALIDATION: PASS")
    print("TOTAL_ROW_CHECK: PASS")
    print("ALL_ROW_CHECKS: PASS")


if __name__ == "__main__":
    main()
