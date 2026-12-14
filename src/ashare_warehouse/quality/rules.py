"""Versioned DWD quality checks and row-level quarantine output."""

from __future__ import annotations

import os
import re
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from ashare_warehouse.dwd.quotes import _UniqueKeyLoader

_DATA_TYPES = frozenset({"market_snapshot", "tick_trade", "tick_order"})
_RULE_FIELDS = frozenset(
    {"rule_id", "data_types", "field", "check", "allowed_values", "error_code", "error_message"}
)
_ADDED_FIELDS = frozenset({"rule_id", "error_code", "error_message", "batch_id", "detected_at"})
_REQUIRED_LINEAGE = {
    "source_file_id": pa.string(),
    "source_file_path": pa.string(),
    "source_sha256": pa.string(),
    "source_row_number": pa.int64(),
    "source_row_number_status": pa.string(),
    "source_record_ordinal": pa.int64(),
    "ingestion_batch_id": pa.string(),
    "data_type": pa.string(),
}


class QualityError(ValueError):
    """Raised when rules, input lineage, or quarantine output are invalid."""


def _keys(value: Any, expected: frozenset[str], context: str) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != expected:
        raise QualityError(f"{context} must contain exactly {sorted(expected)}")
    return value


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise QualityError(f"{name} must be a non-empty string without outer whitespace")
    return value


@dataclass(frozen=True, slots=True)
class QualityRule:
    rule_id: str
    data_types: tuple[str, ...]
    field: str
    check: str
    allowed_values: tuple[str, ...]
    error_code: str
    error_message: str

    def __post_init__(self) -> None:
        for name in ("rule_id", "field", "error_code", "error_message"):
            _text(getattr(self, name), name)
        if not re.fullmatch(r"[A-Z][A-Z0-9_]*", self.rule_id):
            raise QualityError("rule_id must be an uppercase identifier")
        if not isinstance(self.data_types, tuple) or not self.data_types:
            raise QualityError("data_types must be a non-empty tuple")
        if any(not isinstance(item, str) or item not in _DATA_TYPES for item in self.data_types):
            raise QualityError("Unsupported data type")
        if len(set(self.data_types)) != len(self.data_types):
            raise QualityError("Duplicate data type")
        if self.check not in ("required", "allowed"):
            raise QualityError("Unsupported check")
        if not isinstance(self.allowed_values, tuple):
            raise QualityError("allowed_values must be a tuple")
        for value in self.allowed_values:
            _text(value, "allowed value")
        if len(set(self.allowed_values)) != len(self.allowed_values):
            raise QualityError("Duplicate allowed value")
        if self.check == "required" and self.allowed_values:
            raise QualityError("required check must not specify allowed values")
        if self.check == "allowed" and not self.allowed_values:
            raise QualityError("allowed check requires allowed values")

    def fails(self, value: str | None) -> bool:
        if self.check == "required":
            return value is None or value == ""
        return value not in self.allowed_values


@dataclass(frozen=True, slots=True)
class QualityRules:
    rules_version: str
    rules: tuple[QualityRule, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.rules_version, str) or not re.fullmatch(
            r"[0-9]+\.[0-9]+\.[0-9]+", self.rules_version
        ):
            raise QualityError("rules_version must use MAJOR.MINOR.PATCH")
        if not isinstance(self.rules, tuple) or not self.rules:
            raise QualityError("rules must be a non-empty tuple")
        ids = set()
        for rule in self.rules:
            if not isinstance(rule, QualityRule):
                raise QualityError("Invalid quality rule")
            rule.__post_init__()
            if rule.rule_id in ids:
                raise QualityError(f"Duplicate rule_id: {rule.rule_id}")
            ids.add(rule.rule_id)


@dataclass(frozen=True, slots=True)
class QualitySummary:
    input_rows: int
    valid_rows: int
    quarantined_rows: int
    violations: int
    rules_version: str


def load_quality_rules(path: str | Path) -> QualityRules:
    """Load strict YAML; invalid or duplicate keys fail closed."""
    try:
        with Path(path).open(encoding="utf-8") as file:
            root = _keys(
                yaml.load(file, Loader=_UniqueKeyLoader),
                frozenset({"rules_version", "rules"}),
                "quality rules",
            )
        if not isinstance(root["rules"], list):
            raise QualityError("rules must be a list")
        rules = []
        for index, value in enumerate(root["rules"]):
            item = _keys(value, _RULE_FIELDS, f"rule {index}").copy()
            for name in ("data_types", "allowed_values"):
                if not isinstance(item[name], list):
                    raise QualityError(f"{name} must be a list")
                item[name] = tuple(item[name])
            rules.append(QualityRule(**item))
        return QualityRules(root["rules_version"], tuple(rules))
    except (OSError, yaml.YAMLError, ValueError, TypeError) as exc:
        if isinstance(exc, QualityError):
            raise
        raise QualityError(f"Invalid quality rules: {exc}") from exc


def _prepare(
    source_path: Path, rules: QualityRules
) -> tuple[pq.ParquetFile, pa.Schema, tuple[QualityRule, ...], dict[str, str]]:
    if not isinstance(rules, QualityRules):
        raise QualityError("rules must be QualityRules")
    rules.__post_init__()
    if not source_path.is_file():
        raise QualityError(f"DWD file does not exist: {source_path}")
    parquet = pq.ParquetFile(source_path)
    schema = parquet.schema_arrow
    if len(set(schema.names)) != len(schema.names):
        raise QualityError("Input schema has duplicate fields")
    if _ADDED_FIELDS.intersection(schema.names):
        raise QualityError("Quality output fields collide with input schema")
    for name, field_type in _REQUIRED_LINEAGE.items():
        if name not in schema.names or schema.field(name).type != field_type:
            raise QualityError(f"Missing or invalid lineage field: {name}")
    raw_metadata = schema.metadata or {}
    metadata: dict[str, str] = {}
    for name in ("data_type", "source_file_id", "source_file_path", "source_sha256", "batch_id"):
        value = raw_metadata.get(f"dwd.ods.{name}".encode())
        if value is None:
            raise QualityError(f"Missing DWD lineage metadata: {name}")
        try:
            metadata[name] = _text(value.decode("utf-8"), f"metadata.{name}")
        except UnicodeDecodeError as exc:
            raise QualityError(f"Invalid DWD lineage metadata: {name}") from exc
    if metadata["data_type"] not in _DATA_TYPES:
        raise QualityError("Unsupported DWD data type")
    for name in ("source_file_id", "source_sha256"):
        if not re.fullmatch(r"[0-9a-f]{64}", metadata[name]):
            raise QualityError(f"Invalid DWD lineage {name}")
    active = tuple(rule for rule in rules.rules if metadata["data_type"] in rule.data_types)
    if not active:
        raise QualityError("No rules configured for input data type")
    for rule in active:
        if rule.field not in schema.names or schema.field(rule.field).type != pa.string():
            raise QualityError(f"Missing or invalid rule field: {rule.field}")
    fields = list(schema) + [
        pa.field("rule_id", pa.string(), nullable=False),
        pa.field("error_code", pa.string(), nullable=False),
        pa.field("error_message", pa.string(), nullable=False),
        pa.field("batch_id", pa.string(), nullable=False),
        pa.field("detected_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
    output_metadata = dict(raw_metadata)
    output_metadata[b"quality.rules_version"] = rules.rules_version.encode("utf-8")
    return parquet, pa.schema(fields, metadata=output_metadata), active, metadata


def _violations(
    parquet: pq.ParquetFile,
    output_schema: pa.Schema,
    active: tuple[QualityRule, ...],
    lineage: dict[str, str],
    batch_size: int,
    counts: dict[str, int],
) -> Iterator[pa.RecordBatch]:
    detected_at = datetime.now(UTC)
    ordinal = 0
    needed_columns = list(dict.fromkeys((*_REQUIRED_LINEAGE, *(rule.field for rule in active))))
    for batch in parquet.iter_batches(batch_size=batch_size):
        columns = batch.select(needed_columns).to_pydict()
        indices = []
        failed_rules = []
        for index in range(batch.num_rows):
            ordinal += 1
            expected = {
                "source_file_id": lineage["source_file_id"],
                "source_file_path": lineage["source_file_path"],
                "source_sha256": lineage["source_sha256"],
                "ingestion_batch_id": lineage["batch_id"],
                "data_type": lineage["data_type"],
                "source_record_ordinal": ordinal,
            }
            if any(columns[name][index] != value for name, value in expected.items()):
                raise QualityError(f"Inconsistent DWD lineage at record {ordinal}")
            row_number = columns["source_row_number"][index]
            row_status = columns["source_row_number_status"][index]
            if not (
                (row_status == "NOT_RECORDED_IN_ODS" and row_number is None)
                or (
                    row_status == "VERIFIED_FROM_SOURCE"
                    and row_number is not None
                    and row_number > 0
                )
            ):
                raise QualityError(f"Invalid source physical line at record {ordinal}")
            failures = [rule for rule in active if rule.fails(columns[rule.field][index])]
            if failures:
                counts["quarantined_rows"] += 1
                indices.extend([index] * len(failures))
                failed_rules.extend(failures)
            else:
                counts["valid_rows"] += 1
        if failed_rules:
            selected = batch.take(pa.array(indices, type=pa.int32()))
            arrays = list(selected.columns) + [
                pa.array([r.rule_id for r in failed_rules], type=pa.string()),
                pa.array([r.error_code for r in failed_rules], type=pa.string()),
                pa.array([r.error_message for r in failed_rules], type=pa.string()),
                pa.array([lineage["batch_id"]] * len(failed_rules), type=pa.string()),
                pa.array([detected_at] * len(failed_rules), type=pa.timestamp("us", tz="UTC")),
            ]
            counts["violations"] += len(failed_rules)
            yield pa.RecordBatch.from_arrays(arrays, schema=output_schema)
    counts["input_rows"] = ordinal
    if ordinal != parquet.metadata.num_rows:
        raise QualityError("DWD row count differs from Parquet metadata")


def write_quarantine(
    source_path: str | Path,
    output_path: str | Path,
    *,
    rules: QualityRules,
    batch_size: int = 4096,
) -> QualitySummary:
    """Write one new Parquet record per rule violation; the input is never modified."""
    if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
        raise QualityError("batch_size must be a positive integer")
    source_path, output_path = Path(source_path), Path(output_path)
    if output_path.exists() or output_path.is_symlink():
        raise QualityError(f"Output already exists: {output_path}")
    if output_path.resolve().is_relative_to(source_path.resolve().parent):
        raise QualityError("Quarantine output must be outside the DWD source directory")
    parquet, schema, active, lineage = _prepare(source_path, rules)
    counts = {"input_rows": 0, "valid_rows": 0, "quarantined_rows": 0, "violations": 0}
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(
        prefix=f".{output_path.name}.", suffix=".tmp", dir=output_path.parent
    )
    os.close(fd)
    temporary_path = Path(temp_name)
    try:
        with pq.ParquetWriter(temporary_path, schema, compression="zstd") as writer:
            for batch in _violations(parquet, schema, active, lineage, batch_size, counts):
                writer.write_batch(batch)
        output = pq.ParquetFile(temporary_path)
        if output.metadata.num_rows != counts["violations"] or not output.schema_arrow.equals(
            schema, check_metadata=True
        ):
            raise QualityError("Quarantine schema or row count validation failed")
        try:
            os.link(temporary_path, output_path)
        except OSError as exc:
            raise QualityError(f"Unable to publish quarantine output: {output_path}") from exc
        return QualitySummary(**counts, rules_version=rules.rules_version)
    finally:
        temporary_path.unlink(missing_ok=True)
