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
            "reports/benchmark/regression/111012_order_parallel_atomic_test.parquet"
        ),
        "expected_rows": 2_377_134,
        "expected_columns": 11,
    },
    {
        "name": "159915_trade",
        "input": DATA_ROOT / "159915.SZ/逐笔成交.csv",
        "output": Path(
            "reports/benchmark/regression/159915_trade_parallel_atomic_test.parquet"
        ),
        "expected_rows": 740_617,
        "expected_columns": 13,
    },
]

BATCH_SIZE = 100_000
ENCODING = "gb18030"


def process_file(task):
    source = task["input"]
    output = task["output"]
    temporary_output = output.with_name(output.name + ".tmp")
    writer = None
    total_rows = 0
    batch_count = 0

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

            while True:
                rows = []

                for _ in range(BATCH_SIZE):
                    try:
                        rows.append(next(reader))
                    except StopIteration:
                        break

                if not rows:
                    break

                if any(len(row) != len(header) for row in rows):
                    raise ValueError(
                        f"Column mismatch: {source}"
                    )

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

    except Exception:
        try:
            if writer is not None:
                writer.close()
        finally:
            writer = None
            if temporary_output.exists():
                temporary_output.unlink()
        raise

    finally:
        if writer is not None:
            try:
                writer.close()
            except Exception:
                if temporary_output.exists():
                    temporary_output.unlink()
                raise

    try:
        parquet = pq.ParquetFile(temporary_output)
        output_rows = parquet.metadata.num_rows
        output_columns = len(parquet.schema_arrow)

        if total_rows != task["expected_rows"]:
            raise RuntimeError(
                f"Input row mismatch: {task['name']}"
            )

        if output_rows != task["expected_rows"]:
            raise RuntimeError(
                f"Output row mismatch: {task['name']}"
            )

        if output_columns != task["expected_columns"]:
            raise RuntimeError(
                f"Output column mismatch: {task['name']}"
            )

        if output.exists():
            raise FileExistsError(output)

        output_size = temporary_output.stat().st_size
        temporary_output.replace(output)

    except Exception:
        if temporary_output.exists():
            temporary_output.unlink()
        raise

    return {
        "name": task["name"],
        "rows": total_rows,
        "columns": output_columns,
        "batches": batch_count,
        "peak_rss_mib": (
            resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            / 1024
        ),
        "output_size_mib": (
            output_size / 1024 / 1024
        ),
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
    for task in TASKS:
        if not task["input"].is_file():
            raise FileNotFoundError(task["input"])
        if task["output"].exists():
            raise FileExistsError(task["output"])

        temporary_output = task["output"].with_name(
            task["output"].name + ".tmp"
        )
        if temporary_output.exists():
            raise FileExistsError(temporary_output)

    print("========== PARALLEL BENCHMARK ==========")
    print("Workers:", len(TASKS))
    print("Batch size:", BATCH_SIZE)
    print("Encoding:", ENCODING)
    print("RSS sampling interval: 0.2 seconds")

    start = time.perf_counter()
    peak_total_rss_kib = 0
    sample_count = 0

    try:
        with mp.get_context("spawn").Pool(processes=len(TASKS)) as pool:
            worker_pids = [worker.pid for worker in pool._pool]
            result = pool.map_async(process_file, TASKS)

            while not result.ready():
                pids = [os.getpid(), *worker_pids]
                total_rss_kib = sum(read_rss_kib(pid) for pid in pids)
                peak_total_rss_kib = max(
                    peak_total_rss_kib, total_rss_kib
                )
                sample_count += 1
                time.sleep(0.2)

            results = result.get()

            pids = [os.getpid(), *worker_pids]
            total_rss_kib = sum(read_rss_kib(pid) for pid in pids)
            peak_total_rss_kib = max(
                peak_total_rss_kib, total_rss_kib
            )

    except Exception:
        # Keep successfully committed outputs from other workers.
        # Each worker is responsible for cleaning its own temporary file.
        raise

    elapsed = time.perf_counter() - start

    if len(results) != len(TASKS):
        raise RuntimeError(
            f"Worker result count mismatch: "
            f"{len(results)} != {len(TASKS)}"
        )

    expected_by_name = {
        task["name"]: task for task in TASKS
    }
    result_names = [item["name"] for item in results]

    if len(set(result_names)) != len(result_names):
        raise RuntimeError("Duplicate worker result names")

    if set(result_names) != set(expected_by_name):
        raise RuntimeError(
            f"Worker result names mismatch: {result_names}"
        )

    for item in results:
        task = expected_by_name[item["name"]]

        if item["rows"] != task["expected_rows"]:
            raise RuntimeError(
                f"Worker row result mismatch: {item['name']}"
            )

        if item["columns"] != task["expected_columns"]:
            raise RuntimeError(
                f"Worker column result mismatch: {item['name']}"
            )

        output = task["output"]
        temporary_output = output.with_name(output.name + ".tmp")

        if not output.is_file():
            raise RuntimeError(
                f"Worker output missing: {output}"
            )

        if temporary_output.exists():
            raise RuntimeError(
                f"Temporary output remains: {temporary_output}"
            )

    total_rows = sum(item["rows"] for item in results)
    expected_total_rows = sum(
        task["expected_rows"] for task in TASKS
    )

    if total_rows != expected_total_rows:
        raise RuntimeError(
            f"Total row mismatch: "
            f"{total_rows} != {expected_total_rows}"
        )

    print("\n========== WORKER RESULTS ==========")

    for item in results:
        print(f"\n{item['name']}")
        for key, value in item.items():
            if key != "name":
                print(f"  {key}: {value}")

    print("\n========== TOTAL ==========")
    print("Workers:", len(results))
    print(f"Total rows: {total_rows:,}")
    print(f"Elapsed: {elapsed:.3f} seconds")
    print(f"Combined throughput: {total_rows / elapsed:,.0f} rows/sec")
    print(f"Peak combined RSS: {peak_total_rss_kib / 1024:.2f} MiB")
    print("RSS samples:", sample_count)
    print("ALL_ROW_CHECKS: PASS")


if __name__ == "__main__":
    main()
