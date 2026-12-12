"""Price profiles and market snapshot standardization.

The public matching result contains no conversion factor. Consumers must use
the core-metric admission method to obtain one; this is an API contract, not a
security boundary against deliberate access to Python internals.
"""

from __future__ import annotations

import csv
import hashlib
import os
import re
import struct
import tempfile
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from dataclasses import InitVar, dataclass, field
from datetime import date, datetime, time
from decimal import Decimal, DecimalException, Inexact, InvalidOperation, localcontext
from pathlib import Path
from typing import Any, BinaryIO, Literal, Protocol

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from ashare_warehouse.ods.reader import open_hashed_csv
from ashare_warehouse.ods.schema import OdsSchema, to_pyarrow_schema

ValidationStatus = Literal["VERIFIED", "UNCONFIRMED"]
MatchStatus = Literal["VERIFIED", "UNCONFIRMED", "NO_MATCH", "CONFLICT"]
EvidenceScope = Literal["MARKET", "SECURITY"]

_PRICE_FIELDS = frozenset(
    {
        "last_price_raw",
        "high_price_raw",
        "low_price_raw",
        "open_price_raw",
        "prev_close_raw",
        "weighted_ask_price_raw",
        "weighted_bid_price_raw",
        *(f"ask_price_{level}_raw" for level in range(1, 11)),
        *(f"bid_price_{level}_raw" for level in range(1, 11)),
    }
)
_PROFILE_KEYS = frozenset(
    {
        "market",
        "data_type",
        "field_name",
        "scope",
        "symbol",
        "effective_from",
        "effective_to",
        "scale_factor",
        "validation_status",
        "evidence",
    }
)
_EVIDENCE_KEYS = frozenset(
    {
        "reference",
        "scope",
        "market",
        "symbol",
        "data_type",
        "field_name",
        "effective_from",
        "effective_to",
    }
)


class PriceProfileError(ValueError):
    """Raised for invalid price profiles or ineligible core-metric input."""


class _UniqueKeyLoader(yaml.SafeLoader):
    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict:
        mapping = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            if not isinstance(key, str):
                raise PriceProfileError("Configuration keys must be strings")
            if key in mapping:
                raise PriceProfileError(f"Duplicate configuration key: {key}")
            mapping[key] = self.construct_object(value_node, deep=deep)
        return mapping


def _require_string(value: Any, context: str) -> str:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise PriceProfileError(f"{context} must be a non-empty string without outer whitespace")
    return value


def _parse_date(value: Any, context: str) -> date:
    text = _require_string(value, context)
    if not re.fullmatch(r"[0-9]{8}", text):
        raise PriceProfileError(f"{context} must be a YYYYMMDD string")
    try:
        return date(int(text[:4]), int(text[4:6]), int(text[6:]))
    except ValueError as exc:
        raise PriceProfileError(f"{context} must be a valid calendar date") from exc


def _validate_dates(start: Any, end: Any, context: str) -> None:
    if type(start) is not date or type(end) is not date:
        raise PriceProfileError(f"{context} dates must be date objects")
    if start > end:
        raise PriceProfileError(f"{context} has an inverted effective date range")


def _validate_scope(market: Any, data_type: Any, field_name: Any, context: str) -> None:
    market = _require_string(market, f"{context}.market")
    if not re.fullmatch(r"[A-Z]{2,8}", market):
        raise PriceProfileError(f"{context}.market must be an uppercase market code")
    fields = {
        "market_snapshot": _PRICE_FIELDS,
        "tick_trade": frozenset({"trade_price_raw"}),
        "tick_order": frozenset({"order_price_raw"}),
    }
    if not isinstance(data_type, str) or data_type not in fields:
        raise PriceProfileError(f"{context}.data_type is not supported")
    if not isinstance(field_name, str) or field_name not in fields[data_type]:
        raise PriceProfileError(f"{context}.field_name is not a price field for {data_type}")


def _validate_symbol(symbol: Any, market: str, context: str) -> None:
    symbol = _require_string(symbol, context)
    if not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol) or symbol.rsplit(".", 1)[1] != market:
        raise PriceProfileError(f"{context} must be a security code in market {market}")


def _validate_evidence_scope(scope: Any, symbol: Any, market: str, context: str) -> None:
    if scope == "MARKET":
        if symbol is not None:
            raise PriceProfileError(f"{context}.symbol must be null for MARKET scope")
    elif scope == "SECURITY":
        _validate_symbol(symbol, market, f"{context}.symbol")
    else:
        raise PriceProfileError(f"{context}.scope must be MARKET or SECURITY")


@dataclass(frozen=True, slots=True)
class PriceEvidence:
    reference: str
    scope: EvidenceScope
    market: str
    symbol: str | None
    data_type: str
    field_name: str
    effective_from: date
    effective_to: date

    def __post_init__(self) -> None:
        _require_string(self.reference, "evidence.reference")
        _validate_scope(self.market, self.data_type, self.field_name, "evidence")
        _validate_evidence_scope(self.scope, self.symbol, self.market, "evidence")
        _validate_dates(self.effective_from, self.effective_to, "evidence")


@dataclass(frozen=True, slots=True)
class PriceProfile:
    market: str
    data_type: str
    field_name: str
    scope: EvidenceScope
    symbol: str | None
    effective_from: date
    effective_to: date
    scale_factor: InitVar[Decimal | None]
    validation_status: ValidationStatus
    evidence: PriceEvidence
    _scale_factor: Decimal | None = field(init=False, repr=False)

    def __post_init__(self, scale_factor: Decimal | None) -> None:
        self._validate(scale_factor)
        object.__setattr__(self, "_scale_factor", scale_factor)

    def _validate(self, scale_factor: Decimal | None) -> None:
        _validate_scope(self.market, self.data_type, self.field_name, "profile")
        _validate_evidence_scope(self.scope, self.symbol, self.market, "profile")
        _validate_dates(self.effective_from, self.effective_to, "profile")
        if self.validation_status not in ("VERIFIED", "UNCONFIRMED"):
            raise PriceProfileError("profile.validation_status is invalid")
        if not isinstance(self.evidence, PriceEvidence):
            raise PriceProfileError("profile.evidence must be a PriceEvidence")
        self.evidence.__post_init__()
        if (
            self.evidence.scope != self.scope
            or self.evidence.market != self.market
            or self.evidence.symbol != self.symbol
            or self.evidence.data_type != self.data_type
            or self.evidence.field_name != self.field_name
            or self.evidence.effective_from > self.effective_from
            or self.evidence.effective_to < self.effective_to
        ):
            raise PriceProfileError("Evidence scope must cover the profile scope and dates")
        if scale_factor is not None and (
            not isinstance(scale_factor, Decimal)
            or not scale_factor.is_finite()
            or scale_factor <= 0
        ):
            raise PriceProfileError("profile.scale_factor must be a finite positive Decimal")
        if self.validation_status == "VERIFIED" and scale_factor is None:
            raise PriceProfileError("VERIFIED profile requires a scale_factor")


@dataclass(frozen=True, slots=True)
class PriceProfileMatch:
    profile_version: str
    status: MatchStatus
    match_count: int

    @property
    def validation_status(self) -> ValidationStatus:
        return "VERIFIED" if self.status == "VERIFIED" else "UNCONFIRMED"


@dataclass(frozen=True, slots=True)
class _CoreMetricPriceProfile:
    profile_version: str
    market: str
    symbol: str
    data_type: str
    field_name: str
    trade_date: date
    scale_factor: Decimal
    evidence: PriceEvidence


@dataclass(frozen=True, slots=True)
class PriceProfiles:
    profile_version: str
    profiles: tuple[PriceProfile, ...]

    def __post_init__(self) -> None:
        version = _require_string(self.profile_version, "profile_version")
        if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
            raise PriceProfileError("profile_version must use MAJOR.MINOR.PATCH format")
        if not isinstance(self.profiles, tuple):
            raise PriceProfileError("profiles must be a tuple")
        for profile in self.profiles:
            if not isinstance(profile, PriceProfile):
                raise PriceProfileError("profiles must contain only PriceProfile instances")
            profile._validate(profile._scale_factor)

    def _matching_profiles(
        self, *, market: str, symbol: str, data_type: str, field_name: str, trade_date: str
    ) -> tuple[date, tuple[PriceProfile, ...]]:
        self.__post_init__()
        _validate_scope(market, data_type, field_name, "match")
        _validate_symbol(symbol, market, "match.symbol")
        requested_date = _parse_date(trade_date, "trade_date")
        matches = tuple(
            profile
            for profile in self.profiles
            if profile.market == market
            and profile.data_type == data_type
            and profile.field_name == field_name
            and (profile.scope == "MARKET" or profile.symbol == symbol)
            and profile.effective_from <= requested_date <= profile.effective_to
        )
        return requested_date, matches

    def match(
        self, *, market: str, symbol: str, data_type: str, field_name: str, trade_date: str
    ) -> PriceProfileMatch:
        """Return match status, never conversion parameters."""
        _, matches = self._matching_profiles(
            market=market,
            symbol=symbol,
            data_type=data_type,
            field_name=field_name,
            trade_date=trade_date,
        )
        if not matches:
            status: MatchStatus = "NO_MATCH"
        elif len(matches) > 1:
            status = "CONFLICT"
        else:
            status = matches[0].validation_status
        return PriceProfileMatch(self.profile_version, status, len(matches))

    def require_core_metric_profile(
        self, *, market: str, symbol: str, data_type: str, field_name: str, trade_date: str
    ) -> _CoreMetricPriceProfile:
        """Revalidate and admit only one verified, in-scope unit profile."""
        requested_date, matches = self._matching_profiles(
            market=market,
            symbol=symbol,
            data_type=data_type,
            field_name=field_name,
            trade_date=trade_date,
        )
        if not matches:
            status = "NO_MATCH"
        elif len(matches) > 1:
            status = "CONFLICT"
        else:
            status = matches[0].validation_status
        if status != "VERIFIED":
            raise PriceProfileError(
                f"Price field {field_name!r} is ineligible for core metrics: {status}"
            )
        profile = matches[0]
        profile._validate(profile._scale_factor)
        factor = profile._scale_factor
        if factor is None:
            raise PriceProfileError("VERIFIED profile requires a scale_factor")
        return _CoreMetricPriceProfile(
            profile_version=self.profile_version,
            market=market,
            symbol=symbol,
            data_type=data_type,
            field_name=field_name,
            trade_date=requested_date,
            scale_factor=factor,
            evidence=profile.evidence,
        )


def _require_keys(value: Any, keys: frozenset[str], context: str) -> dict:
    if not isinstance(value, dict):
        raise PriceProfileError(f"{context} must be a mapping")
    missing = keys - value.keys()
    extra = value.keys() - keys
    if missing or extra:
        raise PriceProfileError(
            f"{context} has missing keys {sorted(missing)} and unknown keys {sorted(extra)}"
        )
    return value


def _parse_evidence(value: Any, context: str) -> PriceEvidence:
    evidence = _require_keys(value, _EVIDENCE_KEYS, context)
    return PriceEvidence(
        reference=evidence["reference"],
        scope=evidence["scope"],
        market=evidence["market"],
        symbol=evidence["symbol"],
        data_type=evidence["data_type"],
        field_name=evidence["field_name"],
        effective_from=_parse_date(evidence["effective_from"], f"{context}.effective_from"),
        effective_to=_parse_date(evidence["effective_to"], f"{context}.effective_to"),
    )


def _parse_profile(value: Any, index: int) -> PriceProfile:
    context = f"profiles[{index}]"
    profile = _require_keys(value, _PROFILE_KEYS, context)
    factor = profile["scale_factor"]
    scale_factor = None
    if factor is not None:
        factor = _require_string(factor, f"{context}.scale_factor")
        try:
            scale_factor = Decimal(factor)
        except InvalidOperation as exc:
            raise PriceProfileError(f"{context}.scale_factor must be a decimal string") from exc

    return PriceProfile(
        market=profile["market"],
        data_type=profile["data_type"],
        field_name=profile["field_name"],
        scope=profile["scope"],
        symbol=profile["symbol"],
        effective_from=_parse_date(profile["effective_from"], f"{context}.effective_from"),
        effective_to=_parse_date(profile["effective_to"], f"{context}.effective_to"),
        scale_factor=scale_factor,
        validation_status=profile["validation_status"],
        evidence=_parse_evidence(profile["evidence"], f"{context}.evidence"),
    )


def load_price_profiles(path: str | Path) -> PriceProfiles:
    """Load a versioned set of quote price rules without touching ODS data."""
    path = Path(path)
    try:
        with path.open("r", encoding="utf-8") as file:
            config = yaml.load(file, Loader=_UniqueKeyLoader)
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise PriceProfileError(f"Unable to load price profiles: {path}") from exc

    config = _require_keys(config, frozenset({"profile_version", "profiles"}), "configuration")
    profiles = config["profiles"]
    if not isinstance(profiles, list):
        raise PriceProfileError("profiles must be a list")
    return PriceProfiles(
        profile_version=config["profile_version"],
        profiles=tuple(_parse_profile(profile, index) for index, profile in enumerate(profiles)),
    )


class QuoteStandardizationError(ValueError):
    """Raised when an ODS quote file cannot be safely standardized."""


_DECIMAL_TYPE = pa.decimal256(76, 18)
_DECIMAL_QUANTUM = Decimal("1e-18")
_UNSCALED_FACTOR = Decimal(1)
_LINEAGE_KEYS = (
    "source_file_id",
    "source_file_path",
    "source_file_size_bytes",
    "source_sha256",
    "security_code",
    "data_type",
    "batch_id",
    "ingestion_timestamp",
    "row_count",
    "column_count",
    "schema_version",
    "trade_date",
)


@dataclass(frozen=True, slots=True)
class _QuoteSource:
    parquet: pq.ParquetFile
    schema: pa.Schema
    lineage: dict[str, str]
    price_fields: tuple[str, ...]
    numeric_fields: tuple[str, ...]
    prices: dict[str, tuple[MatchStatus, Decimal | None]]


class _SourceWithLineage(Protocol):
    @property
    def parquet(self) -> pq.ParquetFile: ...

    @property
    def lineage(self) -> dict[str, str]: ...


def _open_ods_source(
    source_path: Path, ods_schema: OdsSchema, data_type: str
) -> tuple[pq.ParquetFile, pa.Schema, dict[str, str]]:
    if not isinstance(ods_schema, OdsSchema):
        raise QuoteStandardizationError("ods_schema must be an OdsSchema")
    dataset = ods_schema.datasets.get(data_type)
    if dataset is None:
        raise QuoteStandardizationError(f"ODS schema does not define {data_type}")
    if not source_path.is_file():
        raise QuoteStandardizationError(f"ODS file does not exist: {source_path}")

    parquet = pq.ParquetFile(source_path)
    expected = to_pyarrow_schema(
        dataset, schema_version=ods_schema.schema_version, trade_date=ods_schema.trade_date
    )
    if not parquet.schema_arrow.equals(expected, check_metadata=True):
        raise QuoteStandardizationError("ODS schema does not match the configured schema")

    footer = parquet.metadata.metadata or {}
    lineage = {}
    for key in _LINEAGE_KEYS:
        raw = footer.get(f"ods.{key}".encode("ascii"))
        if raw is None:
            raise QuoteStandardizationError(f"ODS lineage is missing: ods.{key}")
        try:
            value = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise QuoteStandardizationError(f"ODS lineage is invalid: ods.{key}") from exc
        if not value.strip():
            raise QuoteStandardizationError(f"ODS lineage is empty: ods.{key}")
        lineage[key] = value
    if lineage["data_type"] != data_type:
        raise QuoteStandardizationError(f"ODS lineage data_type must be {data_type}")
    if lineage["trade_date"] != ods_schema.trade_date:
        raise QuoteStandardizationError("ODS lineage trade_date does not match schema")
    if lineage["schema_version"] != ods_schema.schema_version:
        raise QuoteStandardizationError("ODS lineage schema_version does not match schema")
    if lineage["row_count"] != str(parquet.metadata.num_rows):
        raise QuoteStandardizationError("ODS lineage row_count does not match Parquet")
    if lineage["column_count"] != str(len(expected)):
        raise QuoteStandardizationError("ODS lineage column_count does not match schema")
    if not lineage["source_file_size_bytes"].isdigit():
        raise QuoteStandardizationError("ODS lineage source_file_size_bytes is invalid")
    if not re.fullmatch(r"[0-9a-fA-F]{64}", lineage["source_file_id"]):
        raise QuoteStandardizationError("ODS lineage source_file_id is invalid")
    if not re.fullmatch(r"[0-9a-fA-F]{64}", lineage["source_sha256"]):
        raise QuoteStandardizationError("ODS lineage source_sha256 is invalid")
    identity = "\0".join(
        (lineage["source_file_path"], lineage["source_sha256"], lineage["schema_version"])
    )
    expected_file_id = hashlib.sha256(identity.encode("utf-8")).hexdigest()
    if lineage["source_file_id"] != expected_file_id:
        raise QuoteStandardizationError("ODS source_file_id does not match source lineage")
    try:
        timestamp = datetime.fromisoformat(lineage["ingestion_timestamp"])
    except ValueError as exc:
        raise QuoteStandardizationError("ODS lineage ingestion_timestamp is invalid") from exc
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise QuoteStandardizationError("ODS ingestion_timestamp must include a timezone")
    symbol = lineage["security_code"]
    if not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol):
        raise QuoteStandardizationError("ODS lineage security_code is invalid")
    _parse_date(lineage["trade_date"], "ODS trade_date")
    return parquet, expected, lineage


def _quote_source(
    source_path: Path, ods_schema: OdsSchema, price_profiles: PriceProfiles
) -> _QuoteSource:
    if not isinstance(price_profiles, PriceProfiles):
        raise QuoteStandardizationError("price_profiles must be a PriceProfiles")
    parquet, expected, lineage = _open_ods_source(source_path, ods_schema, "market_snapshot")
    dataset = ods_schema.datasets["market_snapshot"]
    symbol = lineage["security_code"]
    market = symbol.rsplit(".", 1)[1]

    price_fields = tuple(name for name in expected.names if name in _PRICE_FIELDS)
    if set(price_fields) != _PRICE_FIELDS:
        raise QuoteStandardizationError("ODS quote schema is missing configured price fields")
    numeric_fields = tuple(
        item.target_name
        for item in dataset.fields
        if item.source_type == "DECIMAL" and item.target_name not in _PRICE_FIELDS
    )
    prices = {}
    for field_name in price_fields:
        scope = {
            "market": market,
            "symbol": symbol,
            "data_type": "market_snapshot",
            "field_name": field_name,
            "trade_date": lineage["trade_date"],
        }
        match = price_profiles.match(**scope)
        factor = None
        if match.status == "VERIFIED":
            factor = price_profiles.require_core_metric_profile(**scope).scale_factor
        prices[field_name] = (match.status, factor)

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
            pa.field("price_semantics_status", pa.string()),
            pa.field("volume_unit_status", pa.string()),
            pa.field("amount_unit_status", pa.string()),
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
        ]
    )
    for raw_name in price_fields:
        name = raw_name.removesuffix("_raw")
        fields.extend(
            [
                pa.field(name, _DECIMAL_TYPE),
                pa.field(f"{name}_unit_status", pa.string()),
                pa.field(f"{name}_parse_status", pa.string()),
            ]
        )
    for raw_name in numeric_fields:
        name = raw_name.removesuffix("_raw")
        fields.extend(
            [
                pa.field(f"{name}_numeric_unscaled", _DECIMAL_TYPE),
                pa.field(f"{name}_numeric_parse_status", pa.string()),
                pa.field(f"{name}_numeric_unit_status", pa.string()),
            ]
        )
    names = [item.name for item in fields]
    if len(names) != len(set(names)):
        raise QuoteStandardizationError("DWD fields collide with ODS field names")
    metadata = dict(expected.metadata or {})
    metadata.update({f"dwd.ods.{k}".encode(): v.encode() for k, v in lineage.items()})
    metadata[b"dwd.price_profile_version"] = price_profiles.profile_version.encode("utf-8")
    schema = pa.schema(fields, metadata=metadata)
    return _QuoteSource(parquet, schema, lineage, price_fields, numeric_fields, prices)


def _parse_quote_time(raw: str | None) -> tuple[time | None, str]:
    if raw is None or raw == "":
        return None, "EMPTY"
    if not re.fullmatch(r"[0-9]{8,9}", raw):
        return None, "INVALID_FORMAT"
    value = raw.zfill(9)
    hour, minute, second, millis = (
        int(value[:2]),
        int(value[2:4]),
        int(value[4:6]),
        int(value[6:]),
    )
    if hour > 23 or minute > 59 or second > 59:
        return None, "OUT_OF_RANGE"
    return time(hour, minute, second, millis * 1000), "VALID"


def _parse_quote_decimal(raw: str | None, factor: Decimal | None) -> tuple[Decimal | None, str]:
    if raw is None or raw == "":
        return None, "EMPTY"
    if raw != raw.strip():
        return None, "INVALID"
    try:
        value = Decimal(raw)
    except InvalidOperation:
        return None, "INVALID"
    if not value.is_finite():
        return None, "INVALID"
    if factor is None:
        return None, "VALID"
    try:
        with localcontext() as context:
            context.prec = 76
            context.traps[Inexact] = True
            normalized = (value * factor).quantize(_DECIMAL_QUANTUM)
    except DecimalException:
        return None, "PRECISION_EXCEEDED"
    return normalized, "VALID"


@contextmanager
def _source_line_numbers(
    source: _SourceWithLineage,
    ods_schema: OdsSchema,
    source_csv_path: str | Path | None,
    source_encoding: str | None,
    batch_size: int,
) -> Generator[BinaryIO | None, None, None]:
    if source_csv_path is None:
        if source_encoding is not None:
            raise QuoteStandardizationError("source_encoding requires source_csv_path")
        yield None
        return
    if not isinstance(source_encoding, str) or not source_encoding.strip():
        raise QuoteStandardizationError("source_encoding is required with source_csv_path")
    csv_path = Path(source_csv_path)
    if not csv_path.is_file():
        raise QuoteStandardizationError(f"Source CSV does not exist: {csv_path}")

    with tempfile.TemporaryFile() as line_numbers:
        try:
            before = csv_path.stat()
            if str(before.st_size) != source.lineage["source_file_size_bytes"]:
                raise QuoteStandardizationError("Source CSV size does not match ODS lineage")
            with open_hashed_csv(csv_path, encoding=source_encoding) as (reader, digest):
                header = next(reader, None)
                dataset = ods_schema.datasets[source.lineage["data_type"]]
                if header != [item.source_name for item in dataset.fields]:
                    raise QuoteStandardizationError("Source CSV header does not match ODS schema")
                names = source.parquet.schema_arrow.names
                for batch in source.parquet.iter_batches(batch_size=batch_size):
                    for expected in batch.to_pylist():
                        start_line = reader.line_num + 1
                        row = next(reader, None)
                        if row != [expected[name] for name in names]:
                            raise QuoteStandardizationError(
                                f"Source CSV record does not match ODS at line {start_line}"
                            )
                        line_numbers.write(struct.pack(">Q", start_line))
                if next(reader, None) is not None:
                    raise QuoteStandardizationError("Source CSV has more records than ODS")
                if digest.hexdigest() != source.lineage["source_sha256"].lower():
                    raise QuoteStandardizationError("Source CSV SHA-256 does not match ODS lineage")
            after = csv_path.stat()
            if (before.st_size, before.st_mtime_ns, before.st_ino) != (
                after.st_size,
                after.st_mtime_ns,
                after.st_ino,
            ):
                raise QuoteStandardizationError("Source CSV changed while verifying lineage")
        except (OSError, UnicodeError, LookupError, csv.Error) as exc:
            raise QuoteStandardizationError(f"Unable to verify source CSV: {csv_path}") from exc
        line_numbers.seek(0)
        yield line_numbers


def _standardize_quote_batches(
    source: _QuoteSource,
    price_profiles: PriceProfiles,
    batch_size: int,
    source_lines: BinaryIO | None,
) -> Iterator[pa.RecordBatch]:
    ordinal = 0
    lineage = source.lineage
    market = lineage["security_code"].rsplit(".", 1)[1]
    trade_date = _parse_date(lineage["trade_date"], "ODS trade_date")
    for batch in source.parquet.iter_batches(batch_size=batch_size):
        raw = batch.to_pydict()
        count = batch.num_rows
        times = [_parse_quote_time(value) for value in raw["event_time_raw"]]
        identity = [
            "VALID"
            if symbol == lineage["security_code"] and day == lineage["trade_date"]
            else "MISMATCH"
            for symbol, day in zip(raw["wind_code"], raw["trade_date"], strict=True)
        ]
        if source_lines is None:
            physical_lines: list[int | None] = [None] * count
            line_status = "NOT_RECORDED_IN_ODS"
        else:
            raw_lines = source_lines.read(count * 8)
            if len(raw_lines) != count * 8:
                raise QuoteStandardizationError("Verified source line count does not match ODS")
            physical_lines = [number[0] for number in struct.iter_unpack(">Q", raw_lines)]
            line_status = "VERIFIED_FROM_SOURCE"
        values: dict[str, list[Any]] = {
            **raw,
            "symbol": raw["wind_code"],
            "market": [market] * count,
            "data_type": ["market_snapshot"] * count,
            "trade_date_standard": [trade_date if state == "VALID" else None for state in identity],
            "event_time": [item[0] for item in times],
            "time_parse_status": [item[1] for item in times],
            "identity_status": identity,
            "price_semantics_status": ["UNCONFIRMED"] * count,
            "volume_unit_status": ["UNCONFIRMED"] * count,
            "amount_unit_status": ["UNCONFIRMED"] * count,
            "source_file_id": [lineage["source_file_id"]] * count,
            "source_file_path": [lineage["source_file_path"]] * count,
            "source_sha256": [lineage["source_sha256"]] * count,
            "source_row_number": physical_lines,
            "source_row_number_status": [line_status] * count,
            "source_record_ordinal": list(range(ordinal + 1, ordinal + count + 1)),
            "ingestion_batch_id": [lineage["batch_id"]] * count,
            "ingested_at": [lineage["ingestion_timestamp"]] * count,
            "ods_schema_version": [lineage["schema_version"]] * count,
            "price_profile_version": [price_profiles.profile_version] * count,
        }
        for raw_name in source.price_fields:
            name = raw_name.removesuffix("_raw")
            unit_status, factor = source.prices[raw_name]
            parsed = [
                _parse_quote_decimal(value, factor if state == "VALID" else None)
                for value, state in zip(raw[raw_name], identity, strict=True)
            ]
            values[name] = [item[0] for item in parsed]
            values[f"{name}_parse_status"] = [item[1] for item in parsed]
            values[f"{name}_unit_status"] = [
                unit_status if state == "VALID" else "NOT_EVALUATED_IDENTITY" for state in identity
            ]
        for raw_name in source.numeric_fields:
            name = raw_name.removesuffix("_raw")
            parsed = [_parse_quote_decimal(value, _UNSCALED_FACTOR) for value in raw[raw_name]]
            values[f"{name}_numeric_unscaled"] = [item[0] for item in parsed]
            values[f"{name}_numeric_parse_status"] = [item[1] for item in parsed]
            values[f"{name}_numeric_unit_status"] = ["UNCONFIRMED"] * count
        arrays = [pa.array(values[item.name], type=item.type) for item in source.schema]
        yield pa.RecordBatch.from_arrays(arrays, schema=source.schema)
        ordinal += count
    if ordinal != source.parquet.metadata.num_rows:
        raise QuoteStandardizationError("Read quote rows do not match ODS Parquet metadata")


def iter_standardized_quotes(
    source_path: str | Path,
    *,
    ods_schema: OdsSchema,
    price_profiles: PriceProfiles,
    batch_size: int = 4096,
    source_csv_path: str | Path | None = None,
    source_encoding: str | None = None,
) -> Iterator[pa.RecordBatch]:
    """Read one ODS quote file in bounded batches without modifying it."""
    if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
        raise QuoteStandardizationError("batch_size must be a positive integer")
    source = _quote_source(Path(source_path), ods_schema, price_profiles)
    with _source_line_numbers(
        source, ods_schema, source_csv_path, source_encoding, batch_size
    ) as f:
        yield from _standardize_quote_batches(source, price_profiles, batch_size, f)


def write_standardized_quotes(
    source_path: str | Path,
    output_path: str | Path,
    *,
    ods_schema: OdsSchema,
    price_profiles: PriceProfiles,
    batch_size: int = 4096,
    source_csv_path: str | Path | None = None,
    source_encoding: str | None = None,
) -> int:
    """Write a new DWD Parquet file atomically; never overwrite existing files."""
    if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
        raise QuoteStandardizationError("batch_size must be a positive integer")
    source_path = Path(source_path)
    _check_output_location(source_path, Path(output_path))
    source = _quote_source(source_path, ods_schema, price_profiles)
    with _source_line_numbers(
        source, ods_schema, source_csv_path, source_encoding, batch_size
    ) as f:
        return _write_new_parquet(
            source_path,
            Path(output_path),
            source.schema,
            _standardize_quote_batches(source, price_profiles, batch_size, f),
        )


def _check_output_location(source_path: Path, output_path: Path) -> None:
    if output_path.exists() or output_path.is_symlink():
        raise QuoteStandardizationError(f"Output already exists: {output_path}")
    if output_path.resolve().is_relative_to(source_path.resolve().parent):
        raise QuoteStandardizationError("DWD output must be outside the ODS source directory")


def _write_new_parquet(
    source_path: Path, output_path: Path, schema: pa.Schema, batches: Iterator[pa.RecordBatch]
) -> int:
    _check_output_location(source_path, output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(
        prefix=f".{output_path.name}.", suffix=".tmp", dir=output_path.parent
    )
    os.close(fd)
    temporary_path = Path(temp_name)
    try:
        rows = 0
        with pq.ParquetWriter(temporary_path, schema, compression="zstd") as writer:
            for batch in batches:
                writer.write_batch(batch)
                rows += batch.num_rows
        output = pq.ParquetFile(temporary_path)
        if output.metadata.num_rows != rows or not output.schema_arrow.equals(
            schema, check_metadata=True
        ):
            raise QuoteStandardizationError("DWD output schema or row count validation failed")
        try:
            os.link(temporary_path, output_path)
        except OSError as exc:
            raise QuoteStandardizationError(f"Unable to publish DWD output: {output_path}") from exc
        return rows
    finally:
        temporary_path.unlink(missing_ok=True)
