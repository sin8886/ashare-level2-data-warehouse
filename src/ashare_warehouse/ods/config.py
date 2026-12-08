"""Immutable runtime configuration for ODS conversion."""

from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class OdsConversionConfig:
    """Configuration for streaming CSV-to-Parquet conversion."""

    encoding: str = "gb18030"
    batch_size_rows: int = 50_000
    compression: str = "zstd"
    row_group_size: int = 50_000
    csv_parser: str = "python_csv"

    def __post_init__(self) -> None:
        if not isinstance(self.encoding, str) or not self.encoding.strip():
            raise ValueError("encoding must be a non-empty string")

        if not isinstance(self.compression, str) or not self.compression.strip():
            raise ValueError("compression must be a non-empty string")

        if self.csv_parser != "python_csv":
            raise ValueError("csv_parser must be 'python_csv'")

        for field_name in ("batch_size_rows", "row_group_size"):
            value = getattr(self, field_name)
            if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
                raise ValueError(f"{field_name} must be a positive integer")
