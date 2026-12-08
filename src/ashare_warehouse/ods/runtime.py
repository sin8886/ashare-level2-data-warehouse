from pathlib import Path
from typing import Any

import yaml

from ashare_warehouse.ods.config import OdsConversionConfig


class RuntimeConfigError(ValueError):
    """Raised when the runtime configuration is invalid."""


def _require_mapping(value: Any, name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise RuntimeConfigError(f"{name} must be a YAML mapping.")
    return value


def _require_value(
    mapping: dict[str, Any],
    key: str,
    section: str,
) -> Any:
    if key not in mapping:
        raise RuntimeConfigError(f"Missing required runtime configuration: {section}.{key}")
    return mapping[key]


def load_runtime_config(path: str | Path) -> OdsConversionConfig:
    """Load and validate the ODS runtime configuration from YAML."""
    config_path = Path(path)

    try:
        with config_path.open("r", encoding="utf-8") as stream:
            raw = yaml.safe_load(stream)
    except (OSError, yaml.YAMLError) as exc:
        raise RuntimeConfigError(
            f"Cannot load runtime configuration '{config_path}': {exc}"
        ) from exc

    root = _require_mapping(raw, "Runtime configuration")

    input_config = _require_mapping(
        _require_value(root, "input", "root"),
        "input",
    )
    processing_config = _require_mapping(
        _require_value(root, "processing", "root"),
        "processing",
    )
    output_config = _require_mapping(
        _require_value(root, "output", "root"),
        "output",
    )

    encoding = _require_value(input_config, "encoding", "input")
    parser = _require_value(input_config, "parser", "input")
    streaming = _require_value(input_config, "streaming", "input")
    raw_data_read_only = _require_value(
        input_config,
        "raw_data_read_only",
        "input",
    )

    if not isinstance(encoding, str) or not encoding.strip():
        raise RuntimeConfigError("input.encoding must be a non-empty string.")

    if parser != "python_csv":
        raise RuntimeConfigError("input.parser must be 'python_csv'.")

    if streaming is not True:
        raise RuntimeConfigError("input.streaming must be true.")

    if raw_data_read_only is not True:
        raise RuntimeConfigError("input.raw_data_read_only must be true.")

    batch_size_rows = _require_value(
        processing_config,
        "batch_size_rows",
        "processing",
    )
    workers = _require_value(processing_config, "workers", "processing")

    if type(batch_size_rows) is not int or batch_size_rows <= 0:
        raise RuntimeConfigError("processing.batch_size_rows must be a positive integer.")

    if type(workers) is not int or workers != 1:
        raise RuntimeConfigError(
            "processing.workers must be 1 according to the validated runtime baseline."
        )

    output_format = _require_value(output_config, "format", "output")
    compression = _require_value(output_config, "compression", "output")
    row_group_size = _require_value(
        output_config,
        "row_group_size",
        "output",
    )

    if output_format != "parquet":
        raise RuntimeConfigError("output.format must be 'parquet'.")

    if not isinstance(compression, str) or not compression.strip():
        raise RuntimeConfigError("output.compression must be a non-empty string.")

    if type(row_group_size) is not int or row_group_size <= 0:
        raise RuntimeConfigError("output.row_group_size must be a positive integer.")

    try:
        return OdsConversionConfig(
            encoding=encoding,
            batch_size_rows=batch_size_rows,
            compression=compression,
            row_group_size=row_group_size,
            csv_parser=parser,
        )
    except (TypeError, ValueError) as exc:
        raise RuntimeConfigError(f"Invalid ODS conversion configuration: {exc}") from exc
