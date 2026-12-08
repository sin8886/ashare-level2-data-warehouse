"""Write and validate temporary ODS Parquet files."""

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


class OdsWriterError(RuntimeError):
    """Raised when an ODS Parquet file cannot be written or validated."""


def validate_parquet_file(
    path: Path,
    *,
    expected_schema: pa.Schema,
    expected_rows: int,
) -> None:
    """Validate Parquet row count and Arrow schema."""

    try:
        parquet_file = pq.ParquetFile(path)
        metadata = parquet_file.metadata

        if metadata.num_rows != expected_rows:
            raise OdsWriterError(
                f"Parquet row count mismatch: "
                f"expected {expected_rows}, got {metadata.num_rows}"
            )

        actual_schema = parquet_file.schema_arrow

        if not actual_schema.equals(expected_schema, check_metadata=True):
            raise OdsWriterError("Parquet Arrow schema does not match expected schema")

    except OdsWriterError:
        raise
    except Exception as exc:
        raise OdsWriterError(f"Parquet validation failed: {exc}") from exc


def write_record_batches(
    path: Path,
    *,
    schema: pa.Schema,
    batches: list[pa.RecordBatch],
    compression: str = "zstd",
    row_group_size: int = 50_000,
) -> int:
    """Write bounded RecordBatches to a Parquet file and validate the result."""

    if not isinstance(schema, pa.Schema):
        raise OdsWriterError("schema must be a PyArrow Schema")

    if not isinstance(compression, str) or not compression.strip():
        raise OdsWriterError("compression must be a non-empty string")

    if (
        not isinstance(row_group_size, int)
        or isinstance(row_group_size, bool)
        or row_group_size <= 0
    ):
        raise OdsWriterError("row_group_size must be a positive integer")

    if not isinstance(batches, list):
        raise OdsWriterError("batches must be a list")

    total_rows = 0

    try:
        with pq.ParquetWriter(
            path,
            schema,
            compression=compression,
        ) as writer:
            for index, batch in enumerate(batches):
                if not isinstance(batch, pa.RecordBatch):
                    raise OdsWriterError(
                        f"batch {index} must be a PyArrow RecordBatch"
                    )

                if not batch.schema.equals(schema, check_metadata=True):
                    raise OdsWriterError(
                        f"batch {index} schema does not match expected schema"
                    )

                if batch.num_rows <= 0:
                    raise OdsWriterError(f"batch {index} must not be empty")

                writer.write_batch(
                    batch,
                    row_group_size=row_group_size,
                )
                total_rows += batch.num_rows

    except OdsWriterError:
        raise
    except Exception as exc:
        raise OdsWriterError(f"Parquet writing failed: {exc}") from exc

    validate_parquet_file(
        path,
        expected_schema=schema,
        expected_rows=total_rows,
    )

    return total_rows
