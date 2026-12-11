import csv
import hashlib
from datetime import date, time
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ashare_warehouse.dwd.quotes import (
    PriceEvidence,
    PriceProfile,
    PriceProfiles,
    QuoteStandardizationError,
    _parse_quote_time,
    iter_standardized_quotes,
    write_standardized_quotes,
)
from ashare_warehouse.ods.schema import load_ods_schema, to_pyarrow_schema

ROOT = Path(__file__).resolve().parents[2]
MAPPING = ROOT / "configs" / "schema" / "field_mapping.yaml"


@pytest.fixture
def ods_schema():
    return load_ods_schema(MAPPING)


@pytest.fixture
def empty_profiles():
    return PriceProfiles(profile_version="1.0.0", profiles=())


def quote_profile(field_name, *, status="VERIFIED", factor=Decimal("0.5")):
    evidence = PriceEvidence(
        reference="synthetic test evidence",
        scope="SECURITY",
        market="SZ",
        symbol="000001.SZ",
        data_type="market_snapshot",
        field_name=field_name,
        effective_from=date(2026, 10, 30),
        effective_to=date(2026, 10, 30),
    )
    return PriceProfile(
        market="SZ",
        data_type="market_snapshot",
        field_name=field_name,
        scope="SECURITY",
        symbol="000001.SZ",
        effective_from=date(2026, 10, 30),
        effective_to=date(2026, 10, 30),
        scale_factor=factor,
        validation_status=status,
        evidence=evidence,
    )


def make_ods_file(tmp_path, ods_schema, rows, *, omit_metadata=None, metadata_override=None):
    dataset = ods_schema.datasets["market_snapshot"]
    schema = to_pyarrow_schema(
        dataset, schema_version=ods_schema.schema_version, trade_date=ods_schema.trade_date
    )
    prepared = []
    for changes in rows:
        row = dict.fromkeys(schema.names, "0")
        row.update(
            wind_code="000001.SZ",
            exchange_code="000001",
            trade_date="20261030",
            event_time_raw="93000000",
            trailing_empty_field="",
        )
        row.update(changes)
        prepared.append(row)
    source = tmp_path / "ods" / "000001.SZ.parquet"
    source.parent.mkdir(parents=True, exist_ok=True)
    source_identity = "\0".join(
        ("source/000001.SZ/quotes.csv", "b" * 64, ods_schema.schema_version)
    )
    lineage = {
        "ods.source_file_id": hashlib.sha256(source_identity.encode("utf-8")).hexdigest(),
        "ods.source_file_path": "source/000001.SZ/quotes.csv",
        "ods.source_file_size_bytes": "1000",
        "ods.source_sha256": "b" * 64,
        "ods.security_code": "000001.SZ",
        "ods.data_type": "market_snapshot",
        "ods.batch_id": "batch-001",
        "ods.ingestion_timestamp": "2026-10-30T12:00:00+00:00",
        "ods.row_count": str(len(rows)),
        "ods.column_count": str(len(schema)),
        "ods.schema_version": ods_schema.schema_version,
        "ods.trade_date": ods_schema.trade_date,
    }
    if omit_metadata:
        del lineage[omit_metadata]
    if metadata_override:
        lineage.update(metadata_override)
    with pq.ParquetWriter(source, schema) as writer:
        writer.write_table(pa.Table.from_pylist(prepared, schema=schema))
        writer.add_key_value_metadata(lineage)
    return source, prepared


def make_ods_and_csv(tmp_path, ods_schema, rows):
    _, prepared = make_ods_file(tmp_path, ods_schema, rows)
    csv_path = tmp_path / "source" / "quotes.csv"
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    fields = ods_schema.datasets["market_snapshot"].fields
    with csv_path.open("w", encoding="gb18030", newline="") as file:
        writer = csv.writer(file)
        writer.writerow([field.source_name for field in fields])
        writer.writerows([[row[field.target_name] for field in fields] for row in prepared])
    digest = hashlib.sha256(csv_path.read_bytes()).hexdigest()
    source_path = csv_path.resolve().as_posix()
    identity = "\0".join((source_path, digest, ods_schema.schema_version))
    source, _ = make_ods_file(
        tmp_path,
        ods_schema,
        rows,
        metadata_override={
            "ods.source_file_path": source_path,
            "ods.source_file_id": hashlib.sha256(identity.encode("utf-8")).hexdigest(),
            "ods.source_file_size_bytes": str(csv_path.stat().st_size),
            "ods.source_sha256": digest,
        },
    )
    return source, csv_path


@pytest.mark.parametrize(
    ("raw", "expected", "status"),
    [
        ("81618000", time(8, 16, 18), "VALID"),
        ("91500000", time(9, 15), "VALID"),
        ("93000000", time(9, 30), "VALID"),
        ("113000000", time(11, 30), "VALID"),
        ("120000000", time(12), "VALID"),
        ("130000000", time(13), "VALID"),
        ("145700000", time(14, 57), "VALID"),
        ("150000000", time(15), "VALID"),
        ("153018123", time(15, 30, 18, 123000), "VALID"),
        ("", None, "EMPTY"),
        (None, None, "EMPTY"),
        ("9300000", None, "INVALID_FORMAT"),
        (" 93000000", None, "INVALID_FORMAT"),
        ("09x000000", None, "INVALID_FORMAT"),
        ("246000000", None, "OUT_OF_RANGE"),
        ("096000000", None, "OUT_OF_RANGE"),
        ("095960000", None, "OUT_OF_RANGE"),
    ],
)
def test_quote_time_parsing_keeps_session_classification_out_of_scope(raw, expected, status):
    assert _parse_quote_time(raw) == (expected, status)


def test_streaming_preserves_all_raw_fields_lineage_and_ten_levels(
    tmp_path, ods_schema, empty_profiles
):
    source, original = make_ods_file(
        tmp_path,
        ods_schema,
        [
            {"event_time_raw": "91500000", "ask_price_1_raw": "1001", "ask_volume_2_raw": "9"},
            {"event_time_raw": "bad", "bid_price_10_raw": "850", "bid_volume_10_raw": "22"},
            {"event_time_raw": "150000000", "last_price_raw": "1000"},
        ],
    )
    batches = list(
        iter_standardized_quotes(
            source, ods_schema=ods_schema, price_profiles=empty_profiles, batch_size=2
        )
    )
    assert [batch.num_rows for batch in batches] == [2, 1]
    output = pa.Table.from_batches(batches).to_pylist()
    for actual, expected in zip(output, original, strict=True):
        assert {key: actual[key] for key in expected} == expected
        assert len(actual["source_file_id"]) == 64
        assert actual["source_sha256"] == "b" * 64
        assert actual["source_file_path"] == "source/000001.SZ/quotes.csv"
        assert actual["ingestion_batch_id"] == "batch-001"
        assert actual["source_row_number"] is None
        assert actual["source_row_number_status"] == "NOT_RECORDED_IN_ODS"
        assert actual["price_profile_version"] == "1.0.0"
        assert actual["price_semantics_status"] == "UNCONFIRMED"
        assert actual["volume_unit_status"] == "UNCONFIRMED"
        assert actual["amount_unit_status"] == "UNCONFIRMED"
        for side in ("ask", "bid"):
            for level in range(1, 11):
                assert actual[f"{side}_price_{level}"] is None
                assert actual[f"{side}_price_{level}_unit_status"] == "NO_MATCH"
    assert [row["source_record_ordinal"] for row in output] == [1, 2, 3]
    assert all(row["trade_date_standard"] == date(2026, 10, 30) for row in output)
    assert [row["time_parse_status"] for row in output] == ["VALID", "INVALID_FORMAT", "VALID"]
    assert output[0]["event_time"] == time(9, 15)
    assert output[1]["event_time"] is None
    assert output[0]["ask_volume_2_raw"] == "9"
    assert output[0]["ask_volume_2_numeric_unscaled"] == Decimal("9")
    assert output[0]["ask_volume_2_numeric_parse_status"] == "VALID"
    assert output[0]["ask_volume_2_numeric_unit_status"] == "UNCONFIRMED"
    assert output[1]["bid_volume_10_raw"] == "22"
    assert output[1]["bid_volume_10_numeric_unscaled"] == Decimal("22")


def test_only_verified_matching_price_is_converted_without_losing_raw(tmp_path, ods_schema):
    source, _ = make_ods_file(
        tmp_path,
        ods_schema,
        [{"last_price_raw": "1001", "ask_price_1_raw": "1010", "ask_price_10_raw": "1100"}],
    )
    profiles = PriceProfiles(
        profile_version="2.0.0",
        profiles=(
            quote_profile("last_price_raw"),
            quote_profile("ask_price_1_raw", status="UNCONFIRMED"),
        ),
    )
    row = next(
        iter_standardized_quotes(source, ods_schema=ods_schema, price_profiles=profiles)
    ).to_pylist()[0]
    assert row["last_price_raw"] == "1001"
    assert row["last_price"] == Decimal("500.5")
    assert row["last_price_unit_status"] == "VERIFIED"
    assert row["last_price_parse_status"] == "VALID"
    assert row["price_profile_version"] == "2.0.0"
    assert row["ask_price_1_raw"] == "1010"
    assert row["ask_price_1"] is None
    assert row["ask_price_1_unit_status"] == "UNCONFIRMED"
    assert row["ask_price_10"] is None
    assert row["ask_price_10_unit_status"] == "NO_MATCH"
    assert row["price_semantics_status"] == "UNCONFIRMED"


def test_conflict_and_identity_mismatch_cannot_produce_a_price(tmp_path, ods_schema):
    source, _ = make_ods_file(
        tmp_path,
        ods_schema,
        [{"last_price_raw": "1000"}, {"wind_code": "000002.SZ", "last_price_raw": "1000"}],
    )
    profile = quote_profile("last_price_raw")
    conflict = PriceProfiles("1.0.0", (profile, profile))
    rows = next(iter_standardized_quotes(source, ods_schema=ods_schema, price_profiles=conflict))
    rows = rows.to_pylist()
    assert rows[0]["last_price"] is None
    assert rows[0]["last_price_unit_status"] == "CONFLICT"
    assert rows[1]["identity_status"] == "MISMATCH"
    assert rows[1]["trade_date_standard"] is None
    assert rows[1]["last_price_unit_status"] == "NOT_EVALUATED_IDENTITY"

    verified = PriceProfiles("1.0.0", (profile,))
    rows = next(iter_standardized_quotes(source, ods_schema=ods_schema, price_profiles=verified))
    assert rows.to_pylist()[1]["last_price"] is None


def test_invalid_or_unrepresentable_price_is_explicit_and_never_rounded(tmp_path, ods_schema):
    source, _ = make_ods_file(
        tmp_path,
        ods_schema,
        [
            {
                "last_price_raw": "",
                "trade_volume_raw": "bad",
                "trade_amount_raw": "1e-19",
            },
            {"last_price_raw": "bad"},
            {"last_price_raw": "NaN"},
            {"last_price_raw": "1e-19"},
            {"last_price_raw": "0"},
        ],
    )
    profiles = PriceProfiles("1.0.0", (quote_profile("last_price_raw"),))
    rows = next(
        iter_standardized_quotes(source, ods_schema=ods_schema, price_profiles=profiles)
    ).to_pylist()
    assert [row["last_price_parse_status"] for row in rows] == [
        "EMPTY",
        "INVALID",
        "INVALID",
        "PRECISION_EXCEEDED",
        "VALID",
    ]
    assert [row["last_price"] for row in rows] == [None, None, None, None, Decimal("0")]
    assert all(row["price_semantics_status"] == "UNCONFIRMED" for row in rows)
    assert rows[0]["trade_volume_raw"] == "bad"
    assert rows[0]["trade_volume_numeric_unscaled"] is None
    assert rows[0]["trade_volume_numeric_parse_status"] == "INVALID"
    assert rows[0]["trade_volume_numeric_unit_status"] == "UNCONFIRMED"
    assert rows[0]["trade_amount_raw"] == "1e-19"
    assert rows[0]["trade_amount_numeric_unscaled"] is None
    assert rows[0]["trade_amount_numeric_parse_status"] == "PRECISION_EXCEEDED"


def test_write_new_dwd_file_and_never_overwrite_source(tmp_path, ods_schema, empty_profiles):
    source, original = make_ods_file(tmp_path, ods_schema, [{"last_price_raw": "1000"}])
    original_bytes = source.read_bytes()
    output = tmp_path / "dwd" / "quotes.parquet"
    count = write_standardized_quotes(
        source, output, ods_schema=ods_schema, price_profiles=empty_profiles, batch_size=1
    )
    assert count == 1
    assert source.read_bytes() == original_bytes
    result = pq.ParquetFile(output)
    row = result.read().to_pylist()[0]
    assert row["last_price_raw"] == original[0]["last_price_raw"]
    assert row["last_price"] is None
    assert result.schema_arrow.metadata[b"dwd.ods.source_file_id"] == row["source_file_id"].encode()
    assert result.schema_arrow.metadata[b"dwd.ods.source_file_size_bytes"] == b"1000"
    assert result.schema_arrow.field("last_price_raw").metadata[b"source_name"] == (
        "成交价".encode()
    )
    with pytest.raises(QuoteStandardizationError, match="already exists"):
        write_standardized_quotes(
            source, output, ods_schema=ods_schema, price_profiles=empty_profiles
        )
    with pytest.raises(QuoteStandardizationError, match="already exists"):
        write_standardized_quotes(
            source, source, ods_schema=ods_schema, price_profiles=empty_profiles
        )
    with pytest.raises(QuoteStandardizationError, match="outside"):
        write_standardized_quotes(
            source,
            source.parent / "new.parquet",
            ods_schema=ods_schema,
            price_profiles=empty_profiles,
        )
    assert source.read_bytes() == original_bytes


def test_verified_price_parquet_round_trip_is_exact(tmp_path, ods_schema):
    source, _ = make_ods_file(
        tmp_path, ods_schema, [{"last_price_raw": "1001", "event_time_raw": "93000123"}]
    )
    profiles = PriceProfiles("1.0.0", (quote_profile("last_price_raw"),))
    output = tmp_path / "dwd" / "verified.parquet"
    assert (
        write_standardized_quotes(source, output, ods_schema=ods_schema, price_profiles=profiles)
        == 1
    )
    row = pq.ParquetFile(output).read().to_pylist()[0]
    assert row["last_price"] == Decimal("500.5")
    assert row["last_price_raw"] == "1001"
    assert row["last_price_unit_status"] == "VERIFIED"
    assert row["event_time"] == time(9, 30, 0, 123000)
    assert row["price_semantics_status"] == "UNCONFIRMED"


def test_missing_lineage_fails_without_publishing(tmp_path, ods_schema, empty_profiles):
    source, _ = make_ods_file(
        tmp_path, ods_schema, [{"last_price_raw": "1000"}], omit_metadata="ods.batch_id"
    )
    output = tmp_path / "dwd" / "quotes.parquet"
    with pytest.raises(QuoteStandardizationError, match="ods.batch_id"):
        write_standardized_quotes(
            source, output, ods_schema=ods_schema, price_profiles=empty_profiles
        )
    assert not output.exists()


def test_inconsistent_source_identity_is_rejected(tmp_path, ods_schema, empty_profiles):
    source, _ = make_ods_file(
        tmp_path, ods_schema, [{}], metadata_override={"ods.source_file_id": "c" * 64}
    )
    with pytest.raises(QuoteStandardizationError, match="does not match source lineage"):
        list(iter_standardized_quotes(source, ods_schema=ods_schema, price_profiles=empty_profiles))


def test_source_physical_lines_are_verified_including_multiline_csv(
    tmp_path, ods_schema, empty_profiles
):
    source, csv_path = make_ods_and_csv(
        tmp_path,
        ods_schema,
        [{"trade_flag": "first\nsecond"}, {"trade_flag": "third"}],
    )
    output = tmp_path / "dwd" / "quotes.parquet"
    assert (
        write_standardized_quotes(
            source,
            output,
            ods_schema=ods_schema,
            price_profiles=empty_profiles,
            batch_size=1,
            source_csv_path=csv_path,
            source_encoding="gb18030",
        )
        == 2
    )
    rows = pq.ParquetFile(output).read().to_pylist()
    assert [row["source_row_number"] for row in rows] == [2, 4]
    assert [row["source_record_ordinal"] for row in rows] == [1, 2]
    assert all(row["source_row_number_status"] == "VERIFIED_FROM_SOURCE" for row in rows)


def test_source_mismatch_fails_before_output_is_published(tmp_path, ods_schema, empty_profiles):
    source, csv_path = make_ods_and_csv(tmp_path, ods_schema, [{"last_price_raw": "1001"}])
    content = csv_path.read_bytes().replace(b"1001", b"1002")
    csv_path.write_bytes(content)
    output = tmp_path / "dwd" / "quotes.parquet"
    with pytest.raises(QuoteStandardizationError, match="does not match ODS"):
        write_standardized_quotes(
            source,
            output,
            ods_schema=ods_schema,
            price_profiles=empty_profiles,
            source_csv_path=csv_path,
            source_encoding="gb18030",
        )
    assert not output.exists()


def test_source_line_reconstruction_requires_explicit_encoding(
    tmp_path, ods_schema, empty_profiles
):
    source, csv_path = make_ods_and_csv(tmp_path, ods_schema, [{}])
    with pytest.raises(QuoteStandardizationError, match="source_encoding is required"):
        list(
            iter_standardized_quotes(
                source,
                ods_schema=ods_schema,
                price_profiles=empty_profiles,
                source_csv_path=csv_path,
            )
        )


def test_failed_conversion_does_not_publish_or_leave_temporary_file(
    tmp_path, ods_schema, empty_profiles, monkeypatch
):
    import ashare_warehouse.dwd.quotes as quotes

    source, _ = make_ods_file(tmp_path, ods_schema, [{}])
    output = tmp_path / "dwd" / "quotes.parquet"
    original = quotes._standardize_quote_batches

    def fail_after_batch(*args, **kwargs):
        yield from original(*args, **kwargs)
        raise RuntimeError("synthetic write interruption")

    monkeypatch.setattr(quotes, "_standardize_quote_batches", fail_after_batch)
    with pytest.raises(RuntimeError, match="synthetic write interruption"):
        write_standardized_quotes(
            source, output, ods_schema=ods_schema, price_profiles=empty_profiles
        )
    assert not output.exists()
    assert list(output.parent.iterdir()) == []


def test_empty_ods_file_produces_empty_dwd_with_schema(tmp_path, ods_schema, empty_profiles):
    source, _ = make_ods_file(tmp_path, ods_schema, [])
    output = tmp_path / "dwd" / "quotes.parquet"
    assert (
        write_standardized_quotes(
            source, output, ods_schema=ods_schema, price_profiles=empty_profiles
        )
        == 0
    )
    parquet = pq.ParquetFile(output)
    assert parquet.metadata.num_rows == 0
    assert "event_time" in parquet.schema_arrow.names
    assert "last_price_unit_status" in parquet.schema_arrow.names
