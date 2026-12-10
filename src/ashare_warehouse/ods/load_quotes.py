"""Market snapshot ODS loader."""

from pathlib import Path

import pyarrow.parquet as pq

from ashare_warehouse.metadata.models import FileMetadata
from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.converter import convert_csv_to_parquet
from ashare_warehouse.ods.schema import OdsSchema


class QuoteLoadError(RuntimeError):
    """Raised when market snapshot ODS loading or reconciliation fails."""


def load_quotes(
    source_path: Path,
    output_root: Path,
    *,
    ods_schema: OdsSchema,
    batch_id: str,
    config: OdsConversionConfig,
) -> FileMetadata:
    """Load one market snapshot CSV into its ODS Parquet location."""
    source_path = Path(source_path)
    output_root = Path(output_root)

    if "market_snapshot" not in ods_schema.datasets:
        raise QuoteLoadError("ODS schema does not define the market_snapshot dataset")

    dataset = ods_schema.datasets["market_snapshot"]

    if source_path.name != dataset.source_file:
        raise QuoteLoadError(
            f"Source filename mismatch: expected {dataset.source_file!r}, got {source_path.name!r}"
        )

    security_code = source_path.parent.name
    if not security_code:
        raise QuoteLoadError("Cannot determine security code from source path")

    output_path = (
        output_root
        / f"trade_date={ods_schema.trade_date}"
        / "market_snapshot"
        / f"{security_code}.parquet"
    )

    try:
        metadata = convert_csv_to_parquet(
            source_path,
            output_path,
            ods_schema=ods_schema,
            data_type="market_snapshot",
            batch_id=batch_id,
            config=config,
        )

        parquet_rows = pq.ParquetFile(output_path).metadata.num_rows

    except Exception as exc:
        if isinstance(exc, QuoteLoadError):
            raise
        raise QuoteLoadError(f"Failed to load market snapshot {source_path}: {exc}") from exc

    if metadata.row_count != parquet_rows:
        raise QuoteLoadError(
            "Market snapshot row count reconciliation failed: "
            f"converted={metadata.row_count}, parquet={parquet_rows}"
        )

    return metadata
