"""Tick trade ODS loader."""

from pathlib import Path

import pyarrow.parquet as pq

from ashare_warehouse.metadata.models import FileMetadata
from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.converter import convert_csv_to_parquet
from ashare_warehouse.ods.schema import OdsSchema


class TradeLoadError(RuntimeError):
    """Raised when tick trade ODS loading or reconciliation fails."""


def load_trades(
    source_path: Path,
    output_root: Path,
    *,
    ods_schema: OdsSchema,
    batch_id: str,
    config: OdsConversionConfig,
) -> FileMetadata:
    """Load one tick trade CSV into its ODS Parquet location."""
    source_path = Path(source_path)
    output_root = Path(output_root)

    if "tick_trade" not in ods_schema.datasets:
        raise TradeLoadError("ODS schema does not define the tick_trade dataset")

    dataset = ods_schema.datasets["tick_trade"]

    if source_path.name != dataset.source_file:
        raise TradeLoadError(
            f"Source filename mismatch: expected {dataset.source_file!r}, got {source_path.name!r}"
        )

    security_code = source_path.parent.name
    if not security_code:
        raise TradeLoadError("Cannot determine security code from source path")

    output_path = (
        output_root
        / f"trade_date={ods_schema.trade_date}"
        / "tick_trade"
        / f"{security_code}.parquet"
    )

    try:
        metadata = convert_csv_to_parquet(
            source_path,
            output_path,
            ods_schema=ods_schema,
            data_type="tick_trade",
            batch_id=batch_id,
            config=config,
        )

        parquet_rows = pq.ParquetFile(output_path).metadata.num_rows

    except Exception as exc:
        if isinstance(exc, TradeLoadError):
            raise
        raise TradeLoadError(f"Failed to load tick trades {source_path}: {exc}") from exc

    if metadata.row_count != parquet_rows:
        raise TradeLoadError(
            "Tick trade row count reconciliation failed: "
            f"converted={metadata.row_count}, parquet={parquet_rows}"
        )

    return metadata
