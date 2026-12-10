"""Tick order ODS loader."""

from pathlib import Path

import pyarrow.parquet as pq

from ashare_warehouse.metadata.models import FileMetadata
from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.converter import convert_csv_to_parquet
from ashare_warehouse.ods.schema import OdsSchema


class OrderLoadError(RuntimeError):
    """Raised when tick order ODS loading or reconciliation fails."""


def load_orders(
    source_path: Path,
    output_root: Path,
    *,
    ods_schema: OdsSchema,
    batch_id: str,
    config: OdsConversionConfig,
) -> FileMetadata:
    """Load one tick order CSV into its ODS Parquet location."""
    source_path = Path(source_path)
    output_root = Path(output_root)

    if "tick_order" not in ods_schema.datasets:
        raise OrderLoadError("ODS schema does not define the tick_order dataset")

    dataset = ods_schema.datasets["tick_order"]

    if source_path.name != dataset.source_file:
        raise OrderLoadError(
            f"Source filename mismatch: expected {dataset.source_file!r}, got {source_path.name!r}"
        )

    security_code = source_path.parent.name
    if not security_code:
        raise OrderLoadError("Cannot determine security code from source path")

    output_path = (
        output_root
        / f"trade_date={ods_schema.trade_date}"
        / "tick_order"
        / f"{security_code}.parquet"
    )

    try:
        metadata = convert_csv_to_parquet(
            source_path,
            output_path,
            ods_schema=ods_schema,
            data_type="tick_order",
            batch_id=batch_id,
            config=config,
        )

        parquet_rows = pq.ParquetFile(output_path).metadata.num_rows

    except Exception as exc:
        if isinstance(exc, OrderLoadError):
            raise
        raise OrderLoadError(f"Failed to load tick orders {source_path}: {exc}") from exc

    if metadata.row_count != parquet_rows:
        raise OrderLoadError(
            "Tick order row count reconciliation failed: "
            f"converted={metadata.row_count}, parquet={parquet_rows}"
        )

    return metadata
