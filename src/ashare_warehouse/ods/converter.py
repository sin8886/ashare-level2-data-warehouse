"""Single-file streaming CSV-to-Parquet ODS converter."""

import csv
import hashlib
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq

from ashare_warehouse.metadata.models import FileMetadata, FileStatus
from ashare_warehouse.ods.batches import build_record_batch
from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.reader import open_hashed_csv
from ashare_warehouse.ods.schema import OdsSchema, to_pyarrow_schema
from ashare_warehouse.ods.validation import (
    validate_file_metadata_against_schema,
)
from ashare_warehouse.ods.writer import validate_parquet_file


class OdsConversionError(RuntimeError):
    """Raised when a source CSV cannot be converted into a valid ODS file."""


def convert_csv_to_parquet(
    source_path: Path,
    output_path: Path,
    *,
    ods_schema: OdsSchema,
    data_type: str,
    batch_id: str,
    config: OdsConversionConfig,
) -> FileMetadata:
    """Convert one source CSV into one validated ODS file.

    The source file is read-only. Existing output files are never overwritten.
    CSV rows are processed in bounded-size Arrow batches.
    """

    source_path = Path(source_path)
    output_path = Path(output_path)

    if not source_path.is_file():
        raise OdsConversionError(f"Source file does not exist: {source_path}")

    if not isinstance(batch_id, str) or not batch_id.strip():
        raise OdsConversionError("batch_id must be a non-empty string")

    if data_type not in ods_schema.datasets:
        raise OdsConversionError(f"Unsupported data_type: {data_type}")

    dataset = ods_schema.datasets[data_type]

    if source_path.name != dataset.source_file:
        raise OdsConversionError(
            f"Source filename mismatch: expected {dataset.source_file!r}, got {source_path.name!r}"
        )

    security_code = source_path.parent.name

    if not security_code:
        raise OdsConversionError("Cannot determine security code from parent directory")

    if output_path.exists():
        raise OdsConversionError(f"Output already exists: {output_path}")

    source_path = source_path.resolve(strict=True)
    source_stat_before = source_path.stat()

    expected_schema = to_pyarrow_schema(
        dataset,
        schema_version=ods_schema.schema_version,
        trade_date=ods_schema.trade_date,
    )

    expected_header = [field.source_name for field in dataset.fields]

    output_path.parent.mkdir(parents=True, exist_ok=True)

    temp_fd, temp_name = tempfile.mkstemp(
        prefix=f".{output_path.name}.",
        suffix=".tmp",
        dir=output_path.parent,
    )
    os.close(temp_fd)
    temp_path = Path(temp_name)

    published = False

    try:
        row_count = 0
        pending_rows: list[list[str]] = []

        with open_hashed_csv(
            source_path,
            encoding=config.encoding,
        ) as (csv_reader, digest):
            try:
                header = next(csv_reader, None)
            except csv.Error as exc:
                raise OdsConversionError(
                    f"CSV parse error in {source_path} "
                    f"at physical line {csv_reader.line_num}: {exc}"
                ) from exc

            if header is None:
                raise OdsConversionError("Source CSV is empty or has no header")

            if header != expected_header:
                raise OdsConversionError("CSV header does not match the configured ODS schema")

            with pq.ParquetWriter(
                temp_path,
                expected_schema,
                compression=config.compression,
            ) as parquet_writer:
                while True:
                    try:
                        row = next(csv_reader)
                    except StopIteration:
                        break
                    except csv.Error as exc:
                        raise OdsConversionError(
                            f"CSV parse error in {source_path} "
                            f"at physical line {csv_reader.line_num}: {exc}"
                        ) from exc

                    row_number = csv_reader.line_num

                    if len(row) != len(expected_header):
                        raise OdsConversionError(
                            f"CSV record ending at physical line {row_number} "
                            f"has {len(row)} columns; "
                            f"expected {len(expected_header)}"
                        )

                    pending_rows.append(row)

                    if len(pending_rows) >= config.batch_size_rows:
                        record_batch = build_record_batch(
                            pending_rows,
                            expected_schema,
                        )
                        parquet_writer.write_batch(
                            record_batch,
                            row_group_size=config.row_group_size,
                        )
                        row_count += record_batch.num_rows
                        pending_rows.clear()

                if pending_rows:
                    record_batch = build_record_batch(
                        pending_rows,
                        expected_schema,
                    )
                    parquet_writer.write_batch(
                        record_batch,
                        row_group_size=config.row_group_size,
                    )
                    row_count += record_batch.num_rows
                    pending_rows.clear()

                source_sha256 = digest.hexdigest()

                source_stat_after = source_path.stat()

                if (
                    source_stat_before.st_size != source_stat_after.st_size
                    or source_stat_before.st_mtime_ns != source_stat_after.st_mtime_ns
                    or source_stat_before.st_ino != source_stat_after.st_ino
                ):
                    raise OdsConversionError("Source file changed during conversion")

                ingestion_timestamp = datetime.now(UTC)

                source_identity = "\0".join(
                    (
                        source_path.as_posix(),
                        source_sha256,
                        ods_schema.schema_version,
                    )
                )
                source_file_id = hashlib.sha256(source_identity.encode("utf-8")).hexdigest()

                lineage_metadata = {
                    "ods.source_file_id": source_file_id,
                    "ods.source_file_path": source_path.as_posix(),
                    "ods.source_file_size_bytes": str(source_stat_before.st_size),
                    "ods.source_sha256": source_sha256,
                    "ods.security_code": security_code,
                    "ods.data_type": data_type,
                    "ods.batch_id": batch_id,
                    "ods.ingestion_timestamp": ingestion_timestamp.isoformat(),
                    "ods.row_count": str(row_count),
                    "ods.column_count": str(dataset.expected_column_count),
                    "ods.schema_version": ods_schema.schema_version,
                    "ods.trade_date": ods_schema.trade_date,
                }

                parquet_writer.add_key_value_metadata(lineage_metadata)

        validate_parquet_file(
            temp_path,
            expected_schema=expected_schema,
            expected_rows=row_count,
        )

        parquet_metadata = pq.ParquetFile(temp_path).metadata.metadata or {}

        for key, value in lineage_metadata.items():
            actual_value = parquet_metadata.get(key.encode("utf-8"))

            if actual_value != value.encode("utf-8"):
                raise OdsConversionError(f"Parquet lineage metadata validation failed: {key}")

        file_metadata = FileMetadata(
            source_file_id=source_file_id,
            batch_id=batch_id,
            source_file_path=source_path.as_posix(),
            source_file_size_bytes=source_stat_before.st_size,
            source_sha256=source_sha256,
            trade_date=ods_schema.trade_date,
            security_code=security_code,
            data_type=data_type,
            ods_file_path=output_path.resolve().as_posix(),
            row_count=row_count,
            column_count=dataset.expected_column_count,
            schema_version=ods_schema.schema_version,
            status=FileStatus.SUCCESS,
            ingestion_timestamp=ingestion_timestamp,
        )

        validate_file_metadata_against_schema(file_metadata, ods_schema)

        try:
            os.link(temp_path, output_path)
        except FileExistsError as exc:
            raise OdsConversionError(
                f"Output already exists; refusing to overwrite: {output_path}"
            ) from exc
        except OSError as exc:
            raise OdsConversionError(f"Atomic publication failed: {exc}") from exc

        published = True
        return file_metadata

    except OdsConversionError:
        raise
    except (csv.Error, UnicodeDecodeError, OSError, ValueError) as exc:
        raise OdsConversionError(f"Conversion failed for {source_path}: {exc}") from exc
    except Exception as exc:
        raise OdsConversionError(f"Unexpected conversion failure for {source_path}: {exc}") from exc
    finally:
        try:
            temp_path.unlink(missing_ok=True)
        except OSError as exc:
            if not published:
                raise OdsConversionError(f"Failed to clean up temporary file: {temp_path}") from exc
