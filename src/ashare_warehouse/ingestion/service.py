"""Service orchestration for reliable ODS file ingestion."""

from __future__ import annotations

import hashlib
from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq

from ashare_warehouse.ingestion.state import IngestionStateError, IngestionStateStore
from ashare_warehouse.metadata.models import FileMetadata, FileStatus
from ashare_warehouse.ods.schema import to_pyarrow_schema
from ashare_warehouse.ods.writer import validate_parquet_file


class OdsIngestionService:
    """Coordinate ODS conversion tasks with persistent ingestion state."""

    def __init__(self, state_store: IngestionStateStore) -> None:
        self.state_store = state_store

    @staticmethod
    def build_task_key(source_path: Path, schema_version: str) -> str:
        """Build a stable task key without reading the source file."""
        normalized_path = str(source_path.resolve())
        identity = f"{normalized_path}\0{schema_version}"
        return hashlib.sha256(identity.encode("utf-8")).hexdigest()

    def register_source(
        self,
        source_path: Path,
        schema_version: str,
    ) -> tuple[str, dict[str, object]]:
        """Register a source file and return its task key and state record."""
        source_path = Path(source_path).resolve()

        if not source_path.is_file():
            raise FileNotFoundError(f"Source file does not exist: {source_path}")

        source_stat = source_path.stat()
        task_key = self.build_task_key(source_path, schema_version)

        self.state_store.register(
            task_key=task_key,
            source_path=source_path,
            source_size_bytes=source_stat.st_size,
            source_mtime_ns=source_stat.st_mtime_ns,
            schema_version=schema_version,
        )

        record = self.state_store.get(task_key)
        if record is None:
            raise RuntimeError("Ingestion task registration failed")

        return task_key, record

    def _validate_success_output(
        self,
        *,
        record: dict[str, object],
        source_path: Path,
        output_path: Path,
        ods_schema,
        data_type: str,
    ) -> FileMetadata:
        """Validate a previously successful ODS output for idempotent skipping."""
        if not output_path.is_file():
            raise IngestionStateError(f"SUCCESS output is missing: {output_path}")

        dataset = ods_schema.datasets[data_type]
        expected_schema = to_pyarrow_schema(
            dataset,
            schema_version=ods_schema.schema_version,
            trade_date=ods_schema.trade_date,
        )

        stored_rows = record["row_count"]
        if not isinstance(stored_rows, int) or stored_rows < 0:
            raise IngestionStateError("SUCCESS state contains an invalid row_count")
        expected_rows = stored_rows

        try:
            parquet_file = pq.ParquetFile(output_path)
            parquet_metadata = parquet_file.metadata
            validate_parquet_file(
                output_path,
                expected_schema=expected_schema,
                expected_rows=expected_rows,
            )
            actual_rows = sum(
                batch.num_rows for batch in parquet_file.iter_batches(batch_size=65536)
            )
        except Exception as exc:
            raise IngestionStateError(
                f"SUCCESS output is unreadable or invalid: {output_path}"
            ) from exc
        if actual_rows != expected_rows:
            raise IngestionStateError(
                f"Parquet physical row count mismatch: expected {expected_rows}, got {actual_rows}"
            )

        raw_metadata = parquet_metadata.metadata or {}
        required_keys = (
            "ods.source_file_id",
            "ods.source_file_path",
            "ods.source_file_size_bytes",
            "ods.source_sha256",
            "ods.security_code",
            "ods.data_type",
            "ods.batch_id",
            "ods.ingestion_timestamp",
            "ods.row_count",
            "ods.column_count",
            "ods.schema_version",
            "ods.trade_date",
        )

        values = {}
        for key in required_keys:
            raw_value = raw_metadata.get(key.encode("utf-8"))
            if raw_value is None:
                raise IngestionStateError(f"Parquet lineage metadata is missing: {key}")
            try:
                values[key] = raw_value.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise IngestionStateError(f"Parquet lineage metadata is invalid: {key}") from exc

        expected_values = {
            "ods.source_file_path": source_path.as_posix(),
            "ods.source_file_size_bytes": str(record["source_size_bytes"]),
            "ods.security_code": source_path.parent.name,
            "ods.data_type": data_type,
            "ods.row_count": str(expected_rows),
            "ods.column_count": str(dataset.expected_column_count),
            "ods.schema_version": ods_schema.schema_version,
            "ods.trade_date": ods_schema.trade_date,
        }

        for key, expected in expected_values.items():
            if values[key] != expected:
                raise IngestionStateError(
                    f"Parquet lineage mismatch for {key}: "
                    f"expected {expected!r}, got {values[key]!r}"
                )

        if values["ods.source_file_id"] != record["source_file_id"]:
            raise IngestionStateError("Parquet source_file_id does not match SQLite state")

        identity = (
            f"{source_path.resolve().as_posix()}\0"
            f"{values['ods.source_sha256']}\0"
            f"{ods_schema.schema_version}"
        )
        expected_file_id = hashlib.sha256(identity.encode("utf-8")).hexdigest()
        if values["ods.source_file_id"] != expected_file_id:
            raise IngestionStateError("Parquet source_file_id is invalid")

        if values["ods.source_sha256"] != record["source_sha256"]:
            raise IngestionStateError("Parquet source_sha256 does not match SQLite state")

        if Path(output_path).resolve().as_posix() != str(record["output_path"]):
            raise IngestionStateError("Output path does not match SQLite state")

        try:
            ingestion_timestamp = datetime.fromisoformat(values["ods.ingestion_timestamp"])
            column_count = int(values["ods.column_count"])
            row_count = int(values["ods.row_count"])
            source_size = int(values["ods.source_file_size_bytes"])
        except ValueError as exc:
            raise IngestionStateError("Parquet lineage metadata contains invalid values") from exc

        return FileMetadata(
            source_file_id=values["ods.source_file_id"],
            batch_id=values["ods.batch_id"],
            source_file_path=values["ods.source_file_path"],
            source_file_size_bytes=source_size,
            source_sha256=values["ods.source_sha256"],
            trade_date=values["ods.trade_date"],
            security_code=values["ods.security_code"],
            data_type=values["ods.data_type"],
            ods_file_path=output_path.resolve().as_posix(),
            row_count=row_count,
            column_count=column_count,
            schema_version=values["ods.schema_version"],
            status=FileStatus.SKIPPED,
            ingestion_timestamp=ingestion_timestamp,
        )

    def ingest(
        self,
        *,
        source_path: Path,
        output_path: Path,
        ods_schema,
        data_type: str,
        batch_id: str,
        config,
    ):
        """Convert one source file while tracking its persistent state."""
        from ashare_warehouse.ods.converter import (
            OdsConversionError,
            convert_csv_to_parquet,
        )

        source_path = Path(source_path).resolve()
        output_path = Path(output_path).resolve()

        task_key, record = self.register_source(
            source_path,
            ods_schema.schema_version,
        )

        status = record["status"]

        if status == FileStatus.PROCESSING.value:
            raise IngestionStateError(
                "Task is PROCESSING; explicit recovery is required before retry"
            )

        if status == FileStatus.SUCCESS.value:
            return self._validate_success_output(
                record=record,
                source_path=source_path,
                output_path=output_path,
                ods_schema=ods_schema,
                data_type=data_type,
            )

        if status not in {
            FileStatus.PENDING.value,
            FileStatus.FAILED.value,
        }:
            raise IngestionStateError(f"Unsupported ingestion state: {status}")

        if output_path.exists():
            raise OdsConversionError(f"Output already exists; refusing to overwrite: {output_path}")

        self.state_store.mark_processing(task_key)

        try:
            metadata = convert_csv_to_parquet(
                source_path,
                output_path,
                ods_schema=ods_schema,
                data_type=data_type,
                batch_id=batch_id,
                config=config,
            )
            self.state_store.mark_success(task_key, metadata)
            return metadata

        except Exception as exc:
            try:
                self.state_store.mark_failed(
                    task_key,
                    str(exc) or type(exc).__name__,
                )
            except Exception as state_exc:
                exc.add_note(f"Additionally failed to persist FAILED state: {state_exc}")
            raise
