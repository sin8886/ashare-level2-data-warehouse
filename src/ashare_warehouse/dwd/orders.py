"""Tick-order normalization and explicitly scoped enum mappings."""

from __future__ import annotations

import re
import struct
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any, BinaryIO

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from ashare_warehouse.dwd.quotes import (
    _DECIMAL_TYPE,
    _UNSCALED_FACTOR,
    MatchStatus,
    PriceProfiles,
    QuoteStandardizationError,
    _check_output_location,
    _open_ods_source,
    _parse_date,
    _parse_quote_decimal,
    _parse_quote_time,
    _require_keys,
    _require_string,
    _source_line_numbers,
    _UniqueKeyLoader,
    _validate_evidence_scope,
    _write_new_parquet,
)
from ashare_warehouse.ods.schema import OdsSchema


class OrderMappingError(ValueError):
    """Invalid order enum configuration or mapping request."""


_RULE_KEYS = frozenset(
    {
        "market",
        "scope",
        "symbol",
        "field_name",
        "raw_value",
        "standard_value",
        "effective_from",
        "effective_to",
        "validation_status",
        "evidence",
    }
)
_EVIDENCE_KEYS = _RULE_KEYS - {"validation_status", "evidence"} | {"reference"}


@dataclass(frozen=True, slots=True)
class OrderEnumRule:
    market: str
    scope: str
    symbol: str | None
    field_name: str
    raw_value: str
    standard_value: str
    effective_from: date
    effective_to: date
    validation_status: str
    evidence: tuple[tuple[str, Any], ...]

    def __post_init__(self) -> None:
        if not isinstance(self.market, str) or not re.fullmatch(r"[A-Z]{2,8}", self.market):
            raise OrderMappingError("Invalid market")
        try:
            _validate_evidence_scope(self.scope, self.symbol, self.market, "rule")
            _require_string(self.raw_value, "raw_value")
            _require_string(self.standard_value, "standard_value")
        except ValueError as exc:
            raise OrderMappingError(str(exc)) from exc
        if self.field_name not in ("order_type", "order_code"):
            raise OrderMappingError("Invalid source field")
        if not re.fullmatch(r"[A-Z][A-Z0-9_]*", self.standard_value):
            raise OrderMappingError("Invalid standardized value")
        if self.field_name == "order_code" and self.standard_value not in ("BUY", "SELL"):
            raise OrderMappingError("Direction must be BUY or SELL")
        if type(self.effective_from) is not date or type(self.effective_to) is not date:
            raise OrderMappingError("Effective dates must be dates")
        if self.effective_from > self.effective_to:
            raise OrderMappingError("Inverted effective dates")
        if self.validation_status not in ("VERIFIED", "UNCONFIRMED"):
            raise OrderMappingError("Invalid validation status")
        if not isinstance(self.evidence, tuple) or any(
            not isinstance(item, tuple) or len(item) != 2 for item in self.evidence
        ):
            raise OrderMappingError("Evidence must be an immutable tuple")
        try:
            evidence = dict(self.evidence)
        except (TypeError, ValueError) as exc:
            raise OrderMappingError("Invalid evidence") from exc
        if len(evidence) != len(self.evidence) or set(evidence) != _EVIDENCE_KEYS:
            raise OrderMappingError("Evidence fields are invalid")
        try:
            _require_string(evidence["reference"], "evidence.reference")
        except ValueError as exc:
            raise OrderMappingError(str(exc)) from exc
        for key in ("market", "scope", "symbol", "field_name", "raw_value", "standard_value"):
            if evidence[key] != getattr(self, key):
                raise OrderMappingError(f"Evidence does not cover {key}")
        if (
            type(evidence["effective_from"]) is not date
            or type(evidence["effective_to"]) is not date
            or evidence["effective_from"] > self.effective_from
            or evidence["effective_to"] < self.effective_to
        ):
            raise OrderMappingError("Evidence dates do not cover the rule")


@dataclass(frozen=True, slots=True)
class OrderEnumMappings:
    mapping_version: str
    rules: tuple[OrderEnumRule, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.mapping_version, str) or not re.fullmatch(
            r"[0-9]+\.[0-9]+\.[0-9]+", self.mapping_version
        ):
            raise OrderMappingError("Invalid mapping version")
        if not isinstance(self.rules, tuple):
            raise OrderMappingError("rules must be a tuple")
        for rule in self.rules:
            if not isinstance(rule, OrderEnumRule):
                raise OrderMappingError("Invalid rule")
            rule.__post_init__()

    def match(
        self,
        *,
        market: str,
        symbol: str,
        field_name: str,
        raw_value: str | None,
        trade_date: str,
    ) -> tuple[str | None, str]:
        self.__post_init__()
        try:
            _validate_evidence_scope("SECURITY", symbol, market, "match")
            day = _parse_date(trade_date, "trade_date")
        except ValueError as exc:
            raise OrderMappingError(str(exc)) from exc
        if field_name not in ("order_type", "order_code"):
            raise OrderMappingError("Invalid source field")
        if raw_value is None or raw_value == "":
            return None, "EMPTY"
        if not isinstance(raw_value, str):
            raise OrderMappingError("raw_value must be a string")
        matches = [
            rule
            for rule in self.rules
            if rule.market == market
            and rule.field_name == field_name
            and rule.raw_value == raw_value
            and (rule.scope == "MARKET" or rule.symbol == symbol)
            and rule.effective_from <= day <= rule.effective_to
        ]
        if not matches:
            return None, "NO_MATCH"
        if len(matches) > 1:
            return None, "CONFLICT"
        rule = matches[0]
        if rule.validation_status != "VERIFIED":
            return None, "UNCONFIRMED"
        return rule.standard_value, "VERIFIED"


def load_order_enum_mappings(path: str | Path) -> OrderEnumMappings:
    """Load strict versioned rules; evidence content still requires human review."""
    try:
        with Path(path).open(encoding="utf-8") as file:
            root = _require_keys(
                yaml.load(file, Loader=_UniqueKeyLoader),
                frozenset({"mapping_version", "rules"}),
                "order mappings",
            )
        if not isinstance(root["rules"], list):
            raise OrderMappingError("rules must be a list")
        rules = []
        for index, value in enumerate(root["rules"]):
            rule = _require_keys(value, _RULE_KEYS, f"rule {index}").copy()
            evidence = _require_keys(rule["evidence"], _EVIDENCE_KEYS, "evidence").copy()
            for name in ("effective_from", "effective_to"):
                rule[name] = _parse_date(rule[name], name)
                evidence[name] = _parse_date(evidence[name], f"evidence.{name}")
            rule["evidence"] = tuple(evidence.items())
            rules.append(OrderEnumRule(**rule))
        return OrderEnumMappings(root["mapping_version"], tuple(rules))
    except (OSError, yaml.YAMLError, ValueError, TypeError) as exc:
        if isinstance(exc, OrderMappingError):
            raise
        raise OrderMappingError(f"Invalid order enum mappings: {exc}") from exc


@dataclass(frozen=True, slots=True)
class _OrderSource:
    parquet: pq.ParquetFile
    schema: pa.Schema
    lineage: dict[str, str]
    price_status: MatchStatus
    price_factor: Decimal | None


def _order_source(
    source_path: Path,
    ods_schema: OdsSchema,
    profiles: PriceProfiles,
    mappings: OrderEnumMappings,
) -> _OrderSource:
    if not isinstance(profiles, PriceProfiles) or not isinstance(mappings, OrderEnumMappings):
        raise QuoteStandardizationError("Invalid price profiles or order enum mappings")
    mappings.__post_init__()
    parquet, expected, lineage = _open_ods_source(source_path, ods_schema, "tick_order")
    required = {
        "wind_code",
        "trade_date",
        "event_time_raw",
        "order_id",
        "exchange_order_id",
        "order_type",
        "order_code",
        "order_price_raw",
        "order_quantity_raw",
    }
    if not required.issubset(expected.names):
        raise QuoteStandardizationError("ODS order schema is missing required fields")
    symbol = lineage["security_code"]
    scope = {
        "market": symbol.rsplit(".", 1)[1],
        "symbol": symbol,
        "data_type": "tick_order",
        "field_name": "order_price_raw",
        "trade_date": lineage["trade_date"],
    }
    match = profiles.match(**scope)
    factor = (
        profiles.require_core_metric_profile(**scope).scale_factor
        if (match.status == "VERIFIED")
        else None
    )
    fields = list(expected)
    fields.extend(
        [
            pa.field("symbol", pa.string()),
            pa.field("market", pa.string()),
            pa.field("data_type", pa.string()),
            pa.field("trade_date_standard", pa.date32()),
            pa.field("event_time", pa.time32("ms")),
            pa.field("time_parse_status", pa.string()),
            pa.field("identity_status", pa.string()),
            pa.field("order_type_standard", pa.string()),
            pa.field("order_type_status", pa.string()),
            pa.field("order_direction", pa.string()),
            pa.field("order_direction_status", pa.string()),
            pa.field("order_direction_source", pa.string()),
            pa.field("event_semantics_status", pa.string()),
            pa.field("order_price", _DECIMAL_TYPE),
            pa.field("order_price_unit_status", pa.string()),
            pa.field("order_price_parse_status", pa.string()),
            pa.field("price_semantics_status", pa.string()),
            pa.field("order_quantity_numeric_unscaled", _DECIMAL_TYPE),
            pa.field("order_quantity_numeric_parse_status", pa.string()),
            pa.field("order_quantity_numeric_unit_status", pa.string()),
            pa.field("source_file_id", pa.string()),
            pa.field("source_file_path", pa.string()),
            pa.field("source_sha256", pa.string()),
            pa.field("source_row_number", pa.int64()),
            pa.field("source_row_number_status", pa.string()),
            pa.field("source_record_ordinal", pa.int64()),
            pa.field("ingestion_batch_id", pa.string()),
            pa.field("ingested_at", pa.string()),
            pa.field("ods_schema_version", pa.string()),
            pa.field("price_profile_version", pa.string()),
            pa.field("order_enum_mapping_version", pa.string()),
        ]
    )
    if len({item.name for item in fields}) != len(fields):
        raise QuoteStandardizationError("DWD fields collide with ODS field names")
    metadata = dict(expected.metadata or {})
    metadata.update({f"dwd.ods.{key}".encode(): value.encode() for key, value in lineage.items()})
    metadata[b"dwd.price_profile_version"] = profiles.profile_version.encode()
    metadata[b"dwd.order_enum_mapping_version"] = mappings.mapping_version.encode()
    return _OrderSource(
        parquet, pa.schema(fields, metadata=metadata), lineage, match.status, factor
    )


def _order_batches(
    source: _OrderSource,
    profiles: PriceProfiles,
    mappings: OrderEnumMappings,
    batch_size: int,
    source_lines: BinaryIO | None,
) -> Iterator[pa.RecordBatch]:
    ordinal = 0
    lineage = source.lineage
    symbol = lineage["security_code"]
    market = symbol.rsplit(".", 1)[1]
    day = _parse_date(lineage["trade_date"], "ODS trade_date")
    # Resolve each distinct enum once per file; each call validates its scope.
    cache: dict[tuple[str, str | None], tuple[str | None, str]] = {}
    for batch in source.parquet.iter_batches(batch_size=batch_size):
        raw = batch.to_pydict()
        count = batch.num_rows
        identity = [
            "VALID" if code == symbol and trade_date == lineage["trade_date"] else "MISMATCH"
            for code, trade_date in zip(raw["wind_code"], raw["trade_date"], strict=True)
        ]
        times = [_parse_quote_time(value) for value in raw["event_time_raw"]]
        if source_lines is None:
            physical_lines: list[int | None] = [None] * count
            line_status = "NOT_RECORDED_IN_ODS"
        else:
            line_bytes = source_lines.read(count * 8)
            if len(line_bytes) != count * 8:
                raise QuoteStandardizationError("Verified source line count does not match ODS")
            physical_lines = [number[0] for number in struct.iter_unpack(">Q", line_bytes)]
            line_status = "VERIFIED_FROM_SOURCE"
        enum_results = {}
        for field in ("order_type", "order_code"):
            results = []
            for value, state in zip(raw[field], identity, strict=True):
                if state != "VALID":
                    results.append((None, "NOT_EVALUATED_IDENTITY"))
                    continue
                key = (field, value)
                if key not in cache:
                    if len(cache) >= 4096:
                        cache.clear()
                    cache[key] = mappings.match(
                        market=market,
                        symbol=symbol,
                        field_name=field,
                        raw_value=value,
                        trade_date=lineage["trade_date"],
                    )
                results.append(cache[key])
            enum_results[field] = results
        prices = [
            _parse_quote_decimal(value, source.price_factor if state == "VALID" else None)
            for value, state in zip(raw["order_price_raw"], identity, strict=True)
        ]
        quantities = [
            _parse_quote_decimal(value, _UNSCALED_FACTOR) for value in raw["order_quantity_raw"]
        ]
        values: dict[str, list[Any]] = {
            **raw,
            "symbol": raw["wind_code"],
            "market": [market] * count,
            "data_type": ["tick_order"] * count,
            "trade_date_standard": [day if state == "VALID" else None for state in identity],
            "event_time": [value for value, _ in times],
            "time_parse_status": [status for _, status in times],
            "identity_status": identity,
            "order_type_standard": [value for value, _ in enum_results["order_type"]],
            "order_type_status": [status for _, status in enum_results["order_type"]],
            "order_direction": [value for value, _ in enum_results["order_code"]],
            "order_direction_status": [status for _, status in enum_results["order_code"]],
            "order_direction_source": ["order_code"] * count,
            "event_semantics_status": ["UNCONFIRMED"] * count,
            "order_price": [value for value, _ in prices],
            "order_price_unit_status": [
                source.price_status if state == "VALID" else "NOT_EVALUATED_IDENTITY"
                for state in identity
            ],
            "order_price_parse_status": [status for _, status in prices],
            "price_semantics_status": ["UNCONFIRMED"] * count,
            "order_quantity_numeric_unscaled": [value for value, _ in quantities],
            "order_quantity_numeric_parse_status": [status for _, status in quantities],
            "order_quantity_numeric_unit_status": ["UNCONFIRMED"] * count,
            "source_file_id": [lineage["source_file_id"]] * count,
            "source_file_path": [lineage["source_file_path"]] * count,
            "source_sha256": [lineage["source_sha256"]] * count,
            "source_row_number": physical_lines,
            "source_row_number_status": [line_status] * count,
            "source_record_ordinal": list(range(ordinal + 1, ordinal + count + 1)),
            "ingestion_batch_id": [lineage["batch_id"]] * count,
            "ingested_at": [lineage["ingestion_timestamp"]] * count,
            "ods_schema_version": [lineage["schema_version"]] * count,
            "price_profile_version": [profiles.profile_version] * count,
            "order_enum_mapping_version": [mappings.mapping_version] * count,
        }
        yield pa.RecordBatch.from_arrays(
            [pa.array(values[field.name], type=field.type) for field in source.schema],
            schema=source.schema,
        )
        ordinal += count
    if ordinal != source.parquet.metadata.num_rows:
        raise QuoteStandardizationError("Read order rows do not match ODS Parquet metadata")


def iter_standardized_orders(
    source_path: str | Path,
    *,
    ods_schema: OdsSchema,
    price_profiles: PriceProfiles,
    enum_mappings: OrderEnumMappings,
    batch_size: int = 4096,
    source_csv_path: str | Path | None = None,
    source_encoding: str | None = None,
) -> Iterator[pa.RecordBatch]:
    """Read one order file without deleting or rewriting any source records."""
    if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
        raise QuoteStandardizationError("batch_size must be a positive integer")
    source = _order_source(Path(source_path), ods_schema, price_profiles, enum_mappings)
    with _source_line_numbers(
        source, ods_schema, source_csv_path, source_encoding, batch_size
    ) as f:
        yield from _order_batches(source, price_profiles, enum_mappings, batch_size, f)


def write_standardized_orders(
    source_path: str | Path,
    output_path: str | Path,
    *,
    ods_schema: OdsSchema,
    price_profiles: PriceProfiles,
    enum_mappings: OrderEnumMappings,
    batch_size: int = 4096,
    source_csv_path: str | Path | None = None,
    source_encoding: str | None = None,
) -> int:
    """Write one new order Parquet file after validating its rows and schema."""
    if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
        raise QuoteStandardizationError("batch_size must be a positive integer")
    source_path = Path(source_path)
    _check_output_location(source_path, Path(output_path))
    source = _order_source(source_path, ods_schema, price_profiles, enum_mappings)
    with _source_line_numbers(
        source, ods_schema, source_csv_path, source_encoding, batch_size
    ) as f:
        return _write_new_parquet(
            source_path,
            Path(output_path),
            source.schema,
            _order_batches(source, price_profiles, enum_mappings, batch_size, f),
        )
