"""ODS schema models and field-mapping configuration loader."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import pyarrow as pa
import yaml

_ALLOWED_SOURCE_TYPES = {"STRING", "DECIMAL"}
_PHYSICAL_TYPE = "string"
_MAPPING_VERSION_PATTERN = re.compile(r"^\d+\.\d+$")
_SCHEMA_VERSION_PATTERN = re.compile(r"^\d+\.\d+\.\d+$")


class SchemaError(ValueError):
    """Raised when an ODS schema definition is invalid."""


@dataclass(frozen=True, slots=True)
class FieldSchema:
    """Immutable definition of one ODS field."""

    source_name: str
    target_name: str
    source_type: str
    physical_type: str
    semantic_status: str
    source_index: int


@dataclass(frozen=True, slots=True)
class DatasetSchema:
    """Immutable schema definition for one source dataset."""

    name: str
    source_file: str
    expected_column_count: int
    semantic_status: str
    fields: tuple[FieldSchema, ...]


@dataclass(frozen=True, slots=True)
class OdsSchema:
    """Immutable ODS schema containing all configured datasets."""

    mapping_version: str
    schema_version: str
    trade_date: str
    datasets: dict[str, DatasetSchema]


def _require_mapping(value: Any, context: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise SchemaError(f"{context} must be a mapping")
    return value


def _require_non_empty_string(value: Any, context: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise SchemaError(f"{context} must be a non-empty string")
    return value


def _validate_trade_date(value: Any) -> str:
    if isinstance(value, int) and not isinstance(value, bool):
        value = str(value)

    trade_date = _require_non_empty_string(value, "trade_date")

    if not re.fullmatch(r"\d{8}", trade_date):
        raise SchemaError("trade_date must use YYYYMMDD format")

    try:
        date.fromisoformat(f"{trade_date[:4]}-{trade_date[4:6]}-{trade_date[6:]}")
    except ValueError as exc:
        raise SchemaError("trade_date must be a valid calendar date") from exc

    return trade_date


def _parse_field(
    raw_field: Any,
    dataset_name: str,
    expected_index: int,
) -> FieldSchema:
    context = f"{dataset_name}.fields[{expected_index}]"
    field = _require_mapping(raw_field, context)

    required_keys = {
        "source",
        "target",
        "type",
        "status",
        "source_index",
    }
    missing_keys = required_keys - field.keys()
    if missing_keys:
        raise SchemaError(f"{context} is missing required keys: {sorted(missing_keys)}")

    source_name = field["source"]
    if not isinstance(source_name, str):
        raise SchemaError(f"{context}.source must be a string")

    target_name = _require_non_empty_string(field["target"], f"{context}.target")
    source_type = _require_non_empty_string(field["type"], f"{context}.type")
    semantic_status = _require_non_empty_string(field["status"], f"{context}.status")

    if source_type not in _ALLOWED_SOURCE_TYPES:
        raise SchemaError(f"{context}.type has unsupported value: {source_type}")

    source_index = field["source_index"]
    if (
        not isinstance(source_index, int)
        or isinstance(source_index, bool)
        or source_index != expected_index
    ):
        raise SchemaError(f"{context}.source_index must equal {expected_index}")

    return FieldSchema(
        source_name=source_name,
        target_name=target_name,
        source_type=source_type,
        physical_type=_PHYSICAL_TYPE,
        semantic_status=semantic_status,
        source_index=source_index,
    )


def _parse_dataset(name: str, raw_dataset: Any) -> DatasetSchema:
    dataset = _require_mapping(raw_dataset, f"datasets.{name}")

    required_keys = {
        "source_file",
        "expected_column_count",
        "semantic_status",
        "fields",
    }
    missing_keys = required_keys - dataset.keys()
    if missing_keys:
        raise SchemaError(f"datasets.{name} is missing required keys: {sorted(missing_keys)}")

    source_file = _require_non_empty_string(dataset["source_file"], f"datasets.{name}.source_file")
    semantic_status = _require_non_empty_string(
        dataset["semantic_status"], f"datasets.{name}.semantic_status"
    )

    expected_count = dataset["expected_column_count"]
    if (
        not isinstance(expected_count, int)
        or isinstance(expected_count, bool)
        or expected_count <= 0
    ):
        raise SchemaError(f"datasets.{name}.expected_column_count must be a positive integer")

    raw_fields = dataset["fields"]
    if not isinstance(raw_fields, list):
        raise SchemaError(f"datasets.{name}.fields must be a list")

    if len(raw_fields) != expected_count:
        raise SchemaError(
            f"datasets.{name} expected {expected_count} fields, got {len(raw_fields)}"
        )

    fields = tuple(_parse_field(field, name, index) for index, field in enumerate(raw_fields))

    target_names = [field.target_name for field in fields]
    if len(target_names) != len(set(target_names)):
        raise SchemaError(f"datasets.{name} contains duplicate target names")

    trailing_field = fields[-1]
    if (
        trailing_field.target_name != "trailing_empty_field"
        or trailing_field.source_name != ""
        or trailing_field.semantic_status != "STRUCTURAL_EMPTY_FIELD"
    ):
        raise SchemaError(f"datasets.{name} must preserve its trailing structural empty field")

    return DatasetSchema(
        name=name,
        source_file=source_file,
        expected_column_count=expected_count,
        semantic_status=semantic_status,
        fields=fields,
    )


def load_ods_schema(
    mapping_path: str | Path,
    schema_version: str = "1.0.0",
    trade_date: str | None = None,
) -> OdsSchema:
    """Load and validate an ODS schema from field_mapping.yaml."""

    if not isinstance(schema_version, str) or not _SCHEMA_VERSION_PATTERN.fullmatch(schema_version):
        raise SchemaError("schema_version must use semantic version format: MAJOR.MINOR.PATCH")

    path = Path(mapping_path)
    try:
        with path.open("r", encoding="utf-8") as file:
            config = yaml.safe_load(file)
    except (OSError, yaml.YAMLError) as exc:
        raise SchemaError(f"Unable to load field mapping: {path}") from exc

    config = _require_mapping(config, "configuration")

    mapping_version = config.get("version")
    if not isinstance(mapping_version, str) or not _MAPPING_VERSION_PATTERN.fullmatch(
        mapping_version
    ):
        raise SchemaError("mapping version must use MAJOR.MINOR format")

    configured_trade_date = _validate_trade_date(config.get("trade_date"))
    if trade_date is None:
        trade_date = configured_trade_date
    else:
        trade_date = _validate_trade_date(trade_date)

    raw_datasets = _require_mapping(config.get("datasets"), "configuration.datasets")
    if not raw_datasets:
        raise SchemaError("configuration.datasets must not be empty")

    datasets = {
        name: _parse_dataset(name, raw_dataset) for name, raw_dataset in raw_datasets.items()
    }

    return OdsSchema(
        mapping_version=mapping_version,
        schema_version=schema_version,
        trade_date=trade_date,
        datasets=datasets,
    )


def to_pyarrow_schema(
    dataset: DatasetSchema,
    *,
    schema_version: str,
    trade_date: str,
) -> pa.Schema:
    """Convert a validated ODS dataset definition into a PyArrow schema."""

    if not isinstance(dataset, DatasetSchema):
        raise SchemaError("dataset must be a DatasetSchema instance")

    if not isinstance(schema_version, str) or not _SCHEMA_VERSION_PATTERN.fullmatch(schema_version):
        raise SchemaError("schema_version must use semantic version format: MAJOR.MINOR.PATCH")

    trade_date = _require_non_empty_string(trade_date, "trade_date")

    arrow_fields = []
    for field in dataset.fields:
        field_metadata = {
            b"source_name": field.source_name.encode("utf-8"),
            b"source_type": field.source_type.encode("utf-8"),
            b"semantic_status": field.semantic_status.encode("utf-8"),
            b"source_index": str(field.source_index).encode("ascii"),
        }
        arrow_fields.append(
            pa.field(
                field.target_name,
                pa.string(),
                nullable=True,
                metadata=field_metadata,
            )
        )

    schema_metadata = {
        b"ods.schema_version": schema_version.encode("ascii"),
        b"ods.trade_date": trade_date.encode("ascii"),
        b"ods.dataset_name": dataset.name.encode("utf-8"),
        b"ods.source_file": dataset.source_file.encode("utf-8"),
        b"ods.expected_column_count": str(dataset.expected_column_count).encode("ascii"),
    }

    return pa.schema(arrow_fields, metadata=schema_metadata)
