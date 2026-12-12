"""Streaming normalization of one ODS tick-trade file."""

from __future__ import annotations

import json
import sqlite3
import struct
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any, BinaryIO

import pyarrow as pa
import pyarrow.parquet as pq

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
    _source_line_numbers,
    _write_new_parquet,
)
from ashare_warehouse.ods.schema import OdsSchema


@dataclass(frozen=True, slots=True)
class _TradeSource:
    parquet: pq.ParquetFile
    schema: pa.Schema
    lineage: dict[str, str]
    price_status: MatchStatus
    price_factor: Decimal | None


def _trade_source(
    source_path: Path, ods_schema: OdsSchema, profiles: PriceProfiles
) -> _TradeSource:
    if not isinstance(profiles, PriceProfiles):
        raise QuoteStandardizationError("price_profiles must be a PriceProfiles")
    parquet, expected, lineage = _open_ods_source(source_path, ods_schema, "tick_trade")
    required = {
        "wind_code",
        "trade_date",
        "event_time_raw",
        "trade_id",
        "trade_code",
        "order_code",
        "bs_flag",
        "trade_price_raw",
        "trade_quantity_raw",
        "ask_order_ref",
        "bid_order_ref",
    }
    if not required.issubset(expected.names):
        raise QuoteStandardizationError("ODS trade schema is missing required fields")
    symbol = lineage["security_code"]
    scope = {
        "market": symbol.rsplit(".", 1)[1],
        "symbol": symbol,
        "data_type": "tick_trade",
        "field_name": "trade_price_raw",
        "trade_date": lineage["trade_date"],
    }
    match = profiles.match(**scope)
    factor = (
        profiles.require_core_metric_profile(**scope).scale_factor
        if match.status == "VERIFIED"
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
            pa.field("trade_direction", pa.string()),
            pa.field("trade_direction_source", pa.string()),
            pa.field("trade_direction_status", pa.string()),
            pa.field("event_semantics_status", pa.string()),
            pa.field("duplicate_status", pa.string()),
            pa.field("trade_price", _DECIMAL_TYPE),
            pa.field("trade_price_unit_status", pa.string()),
            pa.field("trade_price_parse_status", pa.string()),
            pa.field("price_semantics_status", pa.string()),
            pa.field("trade_quantity_numeric_unscaled", _DECIMAL_TYPE),
            pa.field("trade_quantity_numeric_parse_status", pa.string()),
            pa.field("trade_quantity_numeric_unit_status", pa.string()),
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
    if len({item.name for item in fields}) != len(fields):
        raise QuoteStandardizationError("DWD fields collide with ODS field names")
    metadata = dict(expected.metadata or {})
    metadata.update({f"dwd.ods.{key}".encode(): value.encode() for key, value in lineage.items()})
    metadata[b"dwd.price_profile_version"] = profiles.profile_version.encode("utf-8")
    return _TradeSource(
        parquet, pa.schema(fields, metadata=metadata), lineage, match.status, factor
    )


def _trade_batches(
    source: _TradeSource, profiles: PriceProfiles, batch_size: int, source_lines: BinaryIO | None
) -> Iterator[pa.RecordBatch]:
    with tempfile.TemporaryDirectory(prefix="dwd-trade-duplicates-") as directory:
        connection = sqlite3.connect(Path(directory) / "events.sqlite")
        try:
            connection.execute("PRAGMA cache_size = -2048")
            connection.execute("CREATE TABLE events (raw_fields TEXT PRIMARY KEY) WITHOUT ROWID")
            yield from _trade_batches_with_candidates(
                source, profiles, batch_size, source_lines, connection
            )
        finally:
            connection.close()


def _trade_batches_with_candidates(
    source: _TradeSource,
    profiles: PriceProfiles,
    batch_size: int,
    source_lines: BinaryIO | None,
    connection: sqlite3.Connection,
) -> Iterator[pa.RecordBatch]:
    ordinal = 0
    lineage = source.lineage
    trade_date = _parse_date(lineage["trade_date"], "ODS trade_date")
    market = lineage["security_code"].rsplit(".", 1)[1]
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
            line_bytes = source_lines.read(count * 8)
            if len(line_bytes) != count * 8:
                raise QuoteStandardizationError("Verified source line count does not match ODS")
            physical_lines = [number[0] for number in struct.iter_unpack(">Q", line_bytes)]
            line_status = "VERIFIED_FROM_SOURCE"
        prices = [
            _parse_quote_decimal(value, source.price_factor if state == "VALID" else None)
            for value, state in zip(raw["trade_price_raw"], identity, strict=True)
        ]
        quantities = [
            _parse_quote_decimal(value, _UNSCALED_FACTOR) for value in raw["trade_quantity_raw"]
        ]
        duplicate_status = []
        for row in zip(*(raw[name] for name in source.parquet.schema_arrow.names), strict=True):
            key = json.dumps(row, ensure_ascii=False, separators=(",", ":"))
            inserted = connection.execute(
                "INSERT INTO events VALUES (?) ON CONFLICT DO NOTHING", (key,)
            ).rowcount
            duplicate_status.append(
                "RAW_EXACT_FIRST_OBSERVED" if inserted else "RAW_EXACT_REPEAT_CANDIDATE"
            )
        connection.commit()
        values: dict[str, list[Any]] = {
            **raw,
            "symbol": raw["wind_code"],
            "market": [market] * count,
            "data_type": ["tick_trade"] * count,
            "trade_date_standard": [trade_date if state == "VALID" else None for state in identity],
            "event_time": [value for value, _ in times],
            "time_parse_status": [status for _, status in times],
            "identity_status": identity,
            "trade_direction": [None] * count,
            "trade_direction_source": ["bs_flag"] * count,
            "trade_direction_status": [
                "EMPTY" if value is None or value == "" else "UNCONFIRMED"
                for value in raw["bs_flag"]
            ],
            "event_semantics_status": ["UNCONFIRMED"] * count,
            "duplicate_status": duplicate_status,
            "trade_price": [value for value, _ in prices],
            "trade_price_unit_status": [
                source.price_status if state == "VALID" else "NOT_EVALUATED_IDENTITY"
                for state in identity
            ],
            "trade_price_parse_status": [status for _, status in prices],
            "price_semantics_status": ["UNCONFIRMED"] * count,
            "trade_quantity_numeric_unscaled": [value for value, _ in quantities],
            "trade_quantity_numeric_parse_status": [status for _, status in quantities],
            "trade_quantity_numeric_unit_status": ["UNCONFIRMED"] * count,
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
        }
        yield pa.RecordBatch.from_arrays(
            [pa.array(values[field.name], type=field.type) for field in source.schema],
            schema=source.schema,
        )
        ordinal += count
    if ordinal != source.parquet.metadata.num_rows:
        raise QuoteStandardizationError("Read trade rows do not match ODS Parquet metadata")


def iter_standardized_trades(
    source_path: str | Path,
    *,
    ods_schema: OdsSchema,
    price_profiles: PriceProfiles,
    batch_size: int = 4096,
    source_csv_path: str | Path | None = None,
    source_encoding: str | None = None,
) -> Iterator[pa.RecordBatch]:
    """Preserve every source event, in order, and return bounded batches."""
    if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
        raise QuoteStandardizationError("batch_size must be a positive integer")
    source = _trade_source(Path(source_path), ods_schema, price_profiles)
    with _source_line_numbers(
        source, ods_schema, source_csv_path, source_encoding, batch_size
    ) as f:
        yield from _trade_batches(source, price_profiles, batch_size, f)


def write_standardized_trades(
    source_path: str | Path,
    output_path: str | Path,
    *,
    ods_schema: OdsSchema,
    price_profiles: PriceProfiles,
    batch_size: int = 4096,
    source_csv_path: str | Path | None = None,
    source_encoding: str | None = None,
) -> int:
    """Write one new, row-reconciled DWD file without overwriting the ODS."""
    if not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size <= 0:
        raise QuoteStandardizationError("batch_size must be a positive integer")
    source_path = Path(source_path)
    _check_output_location(source_path, Path(output_path))
    source = _trade_source(source_path, ods_schema, price_profiles)
    with _source_line_numbers(
        source, ods_schema, source_csv_path, source_encoding, batch_size
    ) as f:
        return _write_new_parquet(
            source_path,
            Path(output_path),
            source.schema,
            _trade_batches(source, price_profiles, batch_size, f),
        )
