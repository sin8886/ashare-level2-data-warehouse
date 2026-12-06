import argparse
import csv
import resource
import time
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq


DEFAULT_INPUT = Path(
    "/mnt/d/WeGame/202610/20261030/20261030/"
    "111012.SH/逐笔委托.csv"
)
DEFAULT_OUTPUT = Path(
    "reports/benchmark/regression/111012_order_benchmark.parquet"
)
BATCH_SIZE = 200_000
EXPECTED_ROWS = 2_377_134
ENCODING = "gb18030"


def parse_args():
    parser = argparse.ArgumentParser(
        description="Benchmark GB18030 CSV to ZSTD Parquet conversion."
    )
    parser.add_argument("--input", type=Path, default=DEFAULT_INPUT)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE)
    parser.add_argument("--expected-rows", type=int, default=EXPECTED_ROWS)
    return parser.parse_args()


def main():
    args = parse_args()
    source = args.input
    output = args.output
    batch_size = args.batch_size
    expected_rows = args.expected_rows
    temporary_output = output.with_name(output.name + ".tmp")

    if batch_size <= 0:
        raise ValueError("batch-size must be positive")

    if not source.is_file():
        raise FileNotFoundError(source)

    if output.exists():
        raise FileExistsError(
            f"Output already exists; refusing to overwrite: {output}"
        )

    if temporary_output.exists():
        raise FileExistsError(
            f"Temporary output already exists; refusing to overwrite: "
            f"{temporary_output}"
        )

    output.parent.mkdir(parents=True, exist_ok=True)

    file_size = source.stat().st_size
    total_rows = 0
    batch_count = 0
    writer = None
    header = None
    start = time.perf_counter()

    print("========== CSV TO PARQUET BENCHMARK ==========")
    print("Input:", source)
    print("Output:", output)
    print(f"Input size: {file_size / 1024 / 1024:.2f} MiB")
    print(f"Batch size: {batch_size:,}")
    print("Encoding:", ENCODING)

    try:
        with source.open("r", encoding=ENCODING, newline="") as file:
            reader = csv.reader(file)
            header = next(reader)

            if not header:
                raise ValueError("CSV header is empty")

            while True:
                rows = []

                for _ in range(batch_size):
                    try:
                        rows.append(next(reader))
                    except StopIteration:
                        break

                if not rows:
                    break

                if any(len(row) != len(header) for row in rows):
                    raise ValueError(
                        f"Column count mismatch in batch {batch_count + 1}"
                    )

                df = pl.DataFrame(
                    rows,
                    schema=[(name, pl.String) for name in header],
                    orient="row",
                    strict=True,
                )

                if not all(dtype == pl.String for dtype in df.dtypes):
                    raise TypeError("Unexpected non-string column type")

                table = df.to_arrow()

                if writer is None:
                    writer = pq.ParquetWriter(
                        temporary_output,
                        table.schema,
                        compression="zstd",
                    )

                writer.write_table(
                    table,
                    row_group_size=batch_size,
                )

                total_rows += len(rows)
                batch_count += 1

                if batch_count == 1 or batch_count % 10 == 0:
                    print(
                        f"Processed batches: {batch_count}, "
                        f"rows: {total_rows:,}"
                    )

                del rows, df, table

        if writer is not None:
            writer.close()
            writer = None

        if not temporary_output.is_file():
            raise RuntimeError("Parquet temporary output was not created")

        parquet_file = pq.ParquetFile(temporary_output)
        output_rows = parquet_file.metadata.num_rows
        output_columns = len(parquet_file.schema_arrow)

        if total_rows != expected_rows:
            raise RuntimeError(
                f"Input row count mismatch: expected={expected_rows}, "
                f"actual={total_rows}"
            )

        if output_rows != expected_rows:
            raise RuntimeError(
                f"Parquet row count mismatch: expected={expected_rows}, "
                f"actual={output_rows}"
            )

        if output_columns != len(header):
            raise RuntimeError(
                f"Column count mismatch: expected={len(header)}, "
                f"actual={output_columns}"
            )

        if output.exists():
            raise FileExistsError(
                f"Output appeared during benchmark; refusing to overwrite: "
                f"{output}"
            )

        output_size = temporary_output.stat().st_size
        temporary_output.replace(output)

    except Exception:
        if writer is not None:
            writer.close()
        if temporary_output.exists():
            temporary_output.unlink()
        raise

    elapsed = time.perf_counter() - start
    peak_rss_mb = (
        resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024
    )
    print("\n========== RESULT ==========")
    print(f"Input rows: {total_rows:,}")
    print(f"Output rows: {output_rows:,}")
    print(f"Output columns: {output_columns}")
    print(f"Batch count: {batch_count}")
    print(f"Elapsed: {elapsed:.3f} seconds")
    print(f"Throughput: {total_rows / elapsed:,.0f} rows/sec")
    print(
        "Input throughput: "
        f"{file_size / 1024 / 1024 / elapsed:.2f} MiB/sec"
    )
    print(f"Peak RSS: {peak_rss_mb:.2f} MiB")
    print(f"Parquet size: {output_size / 1024 / 1024:.2f} MiB")
    print("ROW_COUNT_CHECK: PASS")
    print("COLUMN_COUNT_CHECK: PASS")
    print("OUTPUT_EXISTS: PASS")


if __name__ == "__main__":
    main()
