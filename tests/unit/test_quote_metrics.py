import hashlib
import sqlite3
from dataclasses import asdict, replace
from datetime import date, time
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from ashare_warehouse.dwd.quotes import PriceEvidence, PriceProfile, PriceProfiles
from ashare_warehouse.dws.quote_metric_rules import (
    BookRule,
    MetricEvidence,
    QuoteMetricRuleError,
    QuoteMetricRules,
    VolumeRule,
    load_quote_metric_rules,
)
from ashare_warehouse.dws.quote_metrics import QuoteMetricCalculator, QuoteMetricError
from ashare_warehouse.dws.quote_metrics_io import write_quote_metrics

ROOT = Path(__file__).resolve().parents[2]
DAY = date(2026, 10, 30)
SYMBOL = "000001.SZ"


def _evidence(fields):
    return MetricEvidence(
        reference="synthetic test evidence only",
        market="SZ",
        scope="SECURITY",
        symbol=SYMBOL,
        effective_from=DAY,
        effective_to=DAY,
        data_type="market_snapshot",
        fields=tuple(fields),
    )


def _book(max_level=2, *, zero_price="MISSING", zero_volume="VALID"):
    fields = [
        f"{side}_{kind}_{level}_raw"
        for side in ("bid", "ask")
        for kind in ("price", "volume")
        for level in range(1, max_level + 1)
    ]
    return BookRule(
        market="SZ",
        scope="SECURITY",
        symbol=SYMBOL,
        effective_from=DAY,
        effective_to=DAY,
        validation_status="VERIFIED",
        max_level=max_level,
        level_order="LEVEL_1_BEST",
        price_unit="TEST_PRICE",
        zero_price=zero_price,
        zero_volume=zero_volume,
        evidence=_evidence(fields),
    )


def _volume(field_name, unit="TEST_VOLUME", factor=Decimal(1)):
    return VolumeRule(
        market="SZ",
        scope="SECURITY",
        symbol=SYMBOL,
        effective_from=DAY,
        effective_to=DAY,
        field_name=field_name,
        validation_status="VERIFIED",
        unit=unit,
        scale_factor=factor,
        evidence=_evidence([field_name]),
    )


def _price(field_name, factor=Decimal(1), status="VERIFIED"):
    evidence = PriceEvidence(
        reference="synthetic test evidence only",
        scope="SECURITY",
        market="SZ",
        symbol=SYMBOL,
        data_type="market_snapshot",
        field_name=field_name,
        effective_from=DAY,
        effective_to=DAY,
    )
    return PriceProfile(
        market="SZ",
        scope="SECURITY",
        symbol=SYMBOL,
        data_type="market_snapshot",
        field_name=field_name,
        effective_from=DAY,
        effective_to=DAY,
        scale_factor=factor,
        validation_status=status,
        evidence=evidence,
    )


def _profiles(levels=2):
    return PriceProfiles(
        "1.0.0",
        tuple(
            _price(f"{side}_price_{level}_raw")
            for side in ("bid", "ask")
            for level in range(1, levels + 1)
        ),
    )


def _rules(levels=2, **book_options):
    return QuoteMetricRules(
        "1.0.0",
        (_book(levels, **book_options),),
        tuple(
            _volume(f"{side}_volume_{level}_raw")
            for side in ("bid", "ask")
            for level in range(1, levels + 1)
        ),
    )


def _row():
    row = {
        "symbol": SYMBOL,
        "market": "SZ",
        "trade_date_standard": DAY,
        "event_time": time(9, 30),
        "time_parse_status": "VALID",
        "identity_status": "VALID",
        "source_file_id": "a" * 64,
        "source_file_path": "synthetic/quotes.csv",
        "source_sha256": "b" * 64,
        "source_row_number": None,
        "source_row_number_status": "NOT_RECORDED_IN_ODS",
        "source_record_ordinal": 1,
        "ingestion_batch_id": "synthetic",
        "price_profile_version": "1.0.0",
    }
    for side, prices, volumes in (
        ("bid", ("10", "9"), ("10", "20")),
        ("ask", ("10.2", "11"), ("30", "40")),
    ):
        for level, (price, volume) in enumerate(zip(prices, volumes, strict=True), 1):
            name, qty = f"{side}_price_{level}", f"{side}_volume_{level}"
            row.update(
                {
                    f"{name}_raw": price,
                    name: Decimal(price),
                    f"{name}_unit_status": "VERIFIED",
                    f"{name}_parse_status": "VALID",
                    f"{qty}_raw": volume,
                    f"{qty}_numeric_unscaled": Decimal(volume),
                    f"{qty}_numeric_parse_status": "VALID",
                }
            )
    return row


def _calculator(*, levels=2, profiles=None, rules=None):
    return QuoteMetricCalculator(
        symbol=SYMBOL,
        trade_date=DAY,
        levels=levels,
        price_profiles=profiles if profiles is not None else _profiles(levels),
        rules=rules if rules is not None else _rules(levels),
    )


def test_synthetic_verified_metrics_and_lineage_are_recomputable():
    result = _calculator().calculate(_row())
    assert result["best_bid"] == Decimal("10")
    assert result["best_ask"] == Decimal("10.2")
    assert result["spread"] == Decimal("0.2")
    assert result["mid_price"] == Decimal("10.1")
    assert result["relative_spread"] == Decimal("0.019801980198019802")
    assert (result["bid_depth"], result["ask_depth"]) == (Decimal("30"), Decimal("70"))
    assert result["depth_imbalance"] == Decimal("-0.4")
    assert result["source_file_id"] == "a" * 64
    assert result["source_record_ordinal"] == 1
    assert result["price_unit"] == "TEST_PRICE"
    assert result["bid_depth_unit"] == result["ask_depth_unit"] == "TEST_VOLUME"


def test_independently_verified_price_and_volume_scales_are_applied():
    row = _row()
    row["bid_price_1_raw"], row["bid_price_1"] = "101", Decimal("10.1")
    row["ask_price_1_raw"], row["ask_price_1"] = "102", Decimal("10.2")
    prices = PriceProfiles(
        "1.0.0",
        (
            _price("bid_price_1_raw", Decimal("0.1")),
            _price("ask_price_1_raw", Decimal("0.1")),
        ),
    )
    rules = replace(
        _rules(1),
        volume_rules=(
            _volume("bid_volume_1_raw", factor=Decimal("0.1")),
            _volume("ask_volume_1_raw", factor=Decimal("0.1")),
        ),
    )
    result = _calculator(levels=1, profiles=prices, rules=rules).calculate(row)
    assert result["spread"] == Decimal("0.1")
    assert result["bid_depth"] == Decimal("1")
    assert result["ask_depth"] == Decimal("3")
    assert result["depth_imbalance"] == Decimal("-0.5")


def test_unverified_book_price_and_volume_never_reach_metrics():
    row = _row()
    empty_rules = QuoteMetricRules("1.0.0", (), ())
    empty_profiles = PriceProfiles("1.0.0", ())
    unapproved = _calculator(rules=empty_rules, profiles=empty_profiles).calculate(row)
    assert all(
        unapproved[name] is None
        for name in (
            "best_bid",
            "best_ask",
            "spread",
            "mid_price",
            "relative_spread",
            "bid_depth",
            "ask_depth",
            "depth_imbalance",
        )
    )
    assert unapproved["best_bid_status"] == "BOOK_NO_MATCH"
    no_price = _calculator(profiles=empty_profiles).calculate(row)
    assert no_price["spread"] is None
    assert "PRICE_PROFILE_NO_MATCH" in no_price["spread_status"]
    no_volumes = _calculator(rules=replace(_rules(), volume_rules=())).calculate(row)
    assert no_volumes["spread"] == Decimal("0.2")
    assert no_volumes["bid_depth"] is None
    assert no_volumes["bid_depth_status"] == "VOLUME_PROFILE_NO_MATCH"


def test_conflicting_and_unconfirmed_rules_fail_closed():
    rule = _book()
    duplicate = replace(_rules(), book_rules=(rule, rule))
    result = _calculator(rules=duplicate).calculate(_row())
    assert result["spread"] is None and result["best_bid_status"] == "BOOK_CONFLICT"
    unconfirmed = replace(rule, validation_status="UNCONFIRMED")
    result = _calculator(rules=replace(_rules(), book_rules=(unconfirmed,))).calculate(_row())
    assert result["spread"] is None and result["best_bid_status"] == "BOOK_UNCONFIRMED"
    volume = _rules().volume_rules[0]
    rules = replace(_rules(), volume_rules=(*_rules().volume_rules, volume))
    result = _calculator(rules=rules).calculate(_row())
    assert result["bid_depth"] is None and result["bid_depth_status"] == "VOLUME_PROFILE_CONFLICT"
    first = _profiles().profiles[0]
    conflicting_prices = PriceProfiles("1.0.0", (*_profiles().profiles, first))
    result = _calculator(profiles=conflicting_prices).calculate(_row())
    assert result["best_bid"] is None
    assert result["best_bid_status"] == "PRICE_PROFILE_CONFLICT"
    unconfirmed_prices = PriceProfiles("1.0.0", (_price("bid_price_1_raw", status="UNCONFIRMED"),))
    result = _calculator(profiles=unconfirmed_prices).calculate(_row())
    assert result["best_bid"] is None
    assert result["best_bid_status"] == "PRICE_PROFILE_UNCONFIRMED"


def test_scope_and_evidence_cannot_be_broadened():
    rule = _book()
    with pytest.raises(QuoteMetricRuleError, match="evidence"):
        replace(rule, scope="MARKET", symbol=None)
    with pytest.raises(QuoteMetricRuleError, match="evidence"):
        replace(rule, effective_to=date(2026, 10, 31))
    with pytest.raises(QuoteMetricRuleError, match="evidence"):
        replace(rule, evidence=replace(rule.evidence, fields=("ask_price_1_raw",)))
    with pytest.raises(QuoteMetricRuleError, match="scale_factor"):
        replace(_volume("bid_volume_1_raw"), scale_factor=None)
    other = QuoteMetricCalculator(
        symbol="000002.SZ", trade_date=DAY, levels=2, price_profiles=_profiles(), rules=_rules()
    )
    row = _row()
    row["symbol"] = "000002.SZ"
    assert other.calculate(row)["best_bid_status"] == "BOOK_NO_MATCH"


@pytest.mark.parametrize("price", ["10000", "10000.0", "2748800", "2.7488e6"])
def test_special_raw_prices_are_preserved_but_not_admitted(price):
    row = _row()
    row["bid_price_1_raw"] = price
    row["bid_price_1"] = Decimal(price)
    result = _calculator().calculate(row)
    assert result["best_bid"] is None
    assert result["best_bid_status"] == "SPECIAL_PRICE_UNCONFIRMED"
    assert result["spread"] is None


def test_invalid_mismatched_and_zero_price_policies():
    row = _row()
    row["bid_price_1"] = Decimal("99")
    assert _calculator().calculate(row)["best_bid_status"] == "DWD_PRICE_MISMATCH"
    row = _row()
    row["bid_price_1_unit_status"] = "UNCONFIRMED"
    assert _calculator().calculate(row)["best_bid_status"] == "DWD_PRICE_UNIT_UNVERIFIED"
    row = _row()
    row["bid_price_1"] = 10.0
    assert _calculator().calculate(row)["best_bid_status"] == "DWD_PRICE_MISMATCH"
    row = _row()
    row["bid_price_1_raw"], row["bid_price_1"] = "-1", Decimal(-1)
    assert _calculator().calculate(row)["best_bid_status"] == "NEGATIVE_PRICE"
    row = _row()
    row["bid_price_1_raw"], row["bid_price_1"] = "0", Decimal(0)
    assert _calculator().calculate(row)["best_bid_status"] == "ZERO_PRICE_MISSING"
    row["ask_price_1_raw"], row["ask_price_1"] = "0", Decimal(0)
    for side in ("bid", "ask"):
        row[f"{side}_volume_1_raw"] = "0"
        row[f"{side}_volume_1_numeric_unscaled"] = Decimal(0)
    result = _calculator(levels=1, rules=_rules(1, zero_price="VALID")).calculate(row)
    assert result["mid_price"] == 0 and result["relative_spread"] is None
    assert result["relative_spread_status"] == "ZERO_DENOMINATOR"
    assert result["bid_depth"] == result["ask_depth"] == 0
    assert result["depth_imbalance"] is None
    assert result["depth_imbalance_status"] == "ZERO_DENOMINATOR"


def test_crossed_and_unsorted_book_are_not_silently_normalized():
    row = _row()
    row["ask_price_1_raw"], row["ask_price_1"] = "9.5", Decimal("9.5")
    crossed = _calculator().calculate(row)
    assert crossed["spread"] == Decimal("-0.5")
    assert crossed["book_observation"] == "CROSSED"
    row = _row()
    row["bid_price_2_raw"], row["bid_price_2"] = "11", Decimal("11")
    unsorted = _calculator().calculate(row)
    assert unsorted["best_bid"] is None and unsorted["spread"] is None
    assert unsorted["best_bid_status"] == "LEVEL_ORDER_INCONSISTENT"
    assert unsorted["bid_depth_status"] == "LEVEL_ORDER_INCONSISTENT"


def test_volume_unit_mismatch_missing_levels_and_negative_values():
    rules = _rules()
    changed = tuple(
        replace(rule, unit="OTHER_UNIT") if rule.field_name.startswith("ask_") else rule
        for rule in rules.volume_rules
    )
    result = _calculator(rules=replace(rules, volume_rules=changed)).calculate(_row())
    assert result["bid_depth"] == 30 and result["ask_depth"] == 70
    assert result["depth_imbalance"] is None
    assert result["depth_imbalance_status"] == "VOLUME_UNIT_MISMATCH"
    one_level_book = replace(rules, book_rules=(_book(1),))
    result = _calculator(rules=one_level_book).calculate(_row())
    assert result["spread"] == Decimal("0.2") and result["bid_depth"] is None
    assert result["bid_depth_status"] == "BOOK_LEVEL_OUT_OF_SCOPE"
    row = _row()
    row["bid_volume_1_raw"], row["bid_volume_1_numeric_unscaled"] = "-1", Decimal("-1")
    assert _calculator().calculate(row)["bid_depth_status"] == "NEGATIVE_VOLUME"
    row["bid_volume_1_numeric_unscaled"] = -1.0
    assert _calculator().calculate(row)["bid_depth_status"] == "INVALID_VOLUME"
    row["bid_volume_1_raw"], row["bid_volume_1_numeric_unscaled"] = "0", Decimal(0)
    rules = _rules(2, zero_volume="MISSING")
    assert _calculator(rules=rules).calculate(row)["bid_depth_status"] == "ZERO_VOLUME_MISSING"


def test_depth_overflow_is_explicitly_null():
    row = _row()
    large = "9" * 58 + "." + "9" * 18
    for level in (1, 2):
        row[f"bid_volume_{level}_raw"] = large
        row[f"bid_volume_{level}_numeric_unscaled"] = Decimal(large)
    result = _calculator().calculate(row)
    assert result["bid_depth"] is None
    assert result["bid_depth_status"] == "ARITHMETIC_OVERFLOW"


def test_rounding_uses_exact_mid_and_allows_explicit_zero_denominator():
    row = _row()
    row["bid_price_1_raw"] = "0.000000000000000001"
    row["bid_price_1"] = Decimal("0.000000000000000001")
    row["ask_price_1_raw"] = "0.000000000000000002"
    row["ask_price_1"] = Decimal("0.000000000000000002")
    result = _calculator(levels=1).calculate(row)
    assert result["mid_price"] == Decimal("0.000000000000000002")
    assert result["relative_spread"] == Decimal("0.666666666666666667")


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({"identity_status": "MISMATCH"}, "INVALID_IDENTITY"),
        ({"time_parse_status": "OUT_OF_RANGE", "event_time": None}, "INVALID_TIME"),
        ({"price_profile_version": "2.0.0"}, "PRICE_PROFILE_VERSION_MISMATCH"),
    ],
)
def test_invalid_row_states_never_produce_metrics(change, expected):
    row = _row() | change
    result = _calculator().calculate(row)
    assert result["spread"] is None and result["spread_status"] == expected


def test_quarantine_keeps_row_and_blocks_all_metrics():
    result = _calculator().calculate(_row(), quarantined=True)
    assert result["source_record_ordinal"] == 1
    assert result["spread"] is None and result["spread_status"] == "QUARANTINED"
    assert result["depth_imbalance_status"] == "QUARANTINED"


@pytest.mark.parametrize(
    "content",
    [
        "rules_version: '1.0.0'\nbook_rules: []\nvolume_rules: []\nunknown: true\n",
        "rules_version: '1.0.0'\nbook_rules: []\n",
        "rules_version: '1.0.0'\nbook_rules: nope\nvolume_rules: []\n",
        "rules_version: 'bad'\nbook_rules: []\nvolume_rules: []\n",
        "rules_version: '1.0.0'\nrules_version: '2.0.0'\nbook_rules: []\nvolume_rules: []\n",
    ],
)
def test_invalid_rule_configuration_is_rejected(tmp_path, content):
    path = tmp_path / "rules.yaml"
    path.write_text(content, encoding="utf-8")
    with pytest.raises(QuoteMetricRuleError):
        load_quote_metric_rules(path)


def _make_committed_batch(tmp_path):
    root = tmp_path / "batch"
    source = root / "dwd" / "trade_date=20261030" / "market_snapshot" / f"{SYMBOL}.parquet"
    quarantine = (
        root / "quarantine" / "trade_date=20261030" / "market_snapshot" / f"{SYMBOL}.parquet"
    )
    source.parent.mkdir(parents=True)
    quarantine.parent.mkdir(parents=True)
    data = [_row(), _row() | {"source_record_ordinal": 2}]
    table = pa.Table.from_pylist(data)
    metadata = {
        b"dwd.ods.security_code": SYMBOL.encode(),
        b"dwd.ods.trade_date": b"20261030",
        b"dwd.ods.data_type": b"market_snapshot",
        b"dwd.ods.source_file_id": ("a" * 64).encode(),
        b"dwd.price_profile_version": b"1.0.0",
    }
    pq.write_table(table.replace_schema_metadata(metadata), source)
    pq.write_table(
        pa.Table.from_pylist(
            [
                {"source_file_id": "a" * 64, "source_record_ordinal": 2, "rule_id": "RULE_A"},
                {"source_file_id": "a" * 64, "source_record_ordinal": 2, "rule_id": "RULE_B"},
            ]
        ),
        quarantine,
    )
    sqlite3.connect(root / ".run_lock.sqlite3").close()
    with sqlite3.connect(root / "state.sqlite3") as db:
        db.execute(
            "CREATE TABLE tasks(task_key TEXT PRIMARY KEY, status TEXT, "
            "dwd_sha256 TEXT, quarantine_sha256 TEXT)"
        )
        db.execute(
            "INSERT INTO tasks VALUES (?, 'SUCCESS', ?, ?)",
            (
                f"20261030/market_snapshot/{SYMBOL}",
                hashlib.sha256(source.read_bytes()).hexdigest(),
                hashlib.sha256(quarantine.read_bytes()).hexdigest(),
            ),
        )
    return root, source, quarantine


def _empty_configs(tmp_path):
    price = tmp_path / "prices.yaml"
    rules = tmp_path / "rules.yaml"
    price.write_text(yaml.safe_dump({"profile_version": "1.0.0", "profiles": []}), encoding="utf-8")
    rules.write_text(
        yaml.safe_dump({"rules_version": "1.0.0", "book_rules": [], "volume_rules": []}),
        encoding="utf-8",
    )
    return price, rules


def _yaml_values(value):
    if isinstance(value, date):
        return value.strftime("%Y%m%d")
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dict):
        return {key: _yaml_values(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_yaml_values(item) for item in value]
    return value


def _verified_configs(tmp_path):
    price_path, rule_path = _empty_configs(tmp_path)
    prices = []
    for item in _profiles().profiles:
        raw = asdict(item)
        raw["scale_factor"] = raw.pop("_scale_factor")
        prices.append(_yaml_values(raw))
    price_path.write_text(
        yaml.safe_dump({"profile_version": "1.0.0", "profiles": prices}), encoding="utf-8"
    )
    rules = _rules()
    rules_data = {
        "rules_version": rules.rules_version,
        "book_rules": [_yaml_values(asdict(item)) for item in rules.book_rules],
        "volume_rules": [_yaml_values(asdict(item)) for item in rules.volume_rules],
    }
    rule_path.write_text(yaml.safe_dump(rules_data), encoding="utf-8")
    return price_path, rule_path


def test_streaming_writer_keeps_quarantined_rows_and_does_not_overwrite(tmp_path):
    root, source, quarantine = _make_committed_batch(tmp_path)
    price, rules = _empty_configs(tmp_path)
    before = (source.read_bytes(), quarantine.read_bytes())
    output = tmp_path / "dws" / "metrics.parquet"
    args = dict(
        symbol=SYMBOL,
        trade_date="20261030",
        price_profiles_path=price,
        rules_path=rules,
        levels=2,
        batch_size=1,
    )
    summary = write_quote_metrics(root, output, **args)
    rows = pq.ParquetFile(output).read().to_pylist()
    assert summary["input_rows"] == summary["output_rows"] == 2
    assert summary["quarantined_rows"] == 1
    assert [row["spread_status"] for row in rows] == ["BID_BOOK_NO_MATCH", "QUARANTINED"]
    assert all(row["spread"] is None and row["depth_imbalance"] is None for row in rows)
    assert [row["source_record_ordinal"] for row in rows] == [1, 2]
    assert (source.read_bytes(), quarantine.read_bytes()) == before
    metadata = pq.ParquetFile(output).schema_arrow.metadata
    assert metadata[b"dws.source_dwd_sha256"] == hashlib.sha256(before[0]).hexdigest().encode()
    with pytest.raises(QuoteMetricError, match="already exists"):
        write_quote_metrics(root, output, **args)


def test_verified_synthetic_yaml_recomputes_full_metrics_and_preserves_quarantine(tmp_path):
    root, _, _ = _make_committed_batch(tmp_path)
    price, rules = _verified_configs(tmp_path)
    output = tmp_path / "verified.parquet"
    summary = write_quote_metrics(
        root,
        output,
        symbol=SYMBOL,
        trade_date="20261030",
        price_profiles_path=price,
        rules_path=rules,
        levels=2,
        batch_size=1,
    )
    rows = pq.ParquetFile(output).read().to_pylist()
    assert summary["metric_status_counts"]["spread"] == {"OK": 1, "QUARANTINED": 1}
    assert rows[0]["spread"] == Decimal("0.2")
    assert rows[0]["mid_price"] == Decimal("10.1")
    assert rows[0]["depth_imbalance"] == Decimal("-0.4")
    assert rows[1]["spread"] is None and rows[1]["spread_status"] == "QUARANTINED"


def test_prepared_task_and_concurrent_batch_are_rejected(tmp_path):
    root, _, _ = _make_committed_batch(tmp_path)
    price, rules = _empty_configs(tmp_path)
    output = tmp_path / "metrics.parquet"
    args = dict(symbol=SYMBOL, trade_date="20261030", price_profiles_path=price, rules_path=rules)
    with sqlite3.connect(root / ".run_lock.sqlite3") as lock:
        lock.execute("BEGIN EXCLUSIVE")
        with pytest.raises(QuoteMetricError, match="currently running"):
            write_quote_metrics(root, output, **args)
    with sqlite3.connect(root / "state.sqlite3") as db:
        db.execute("UPDATE tasks SET status='PREPARED'")
    with pytest.raises(QuoteMetricError, match="not committed"):
        write_quote_metrics(root, output, **args)
    assert not output.exists()


def test_invalid_quarantine_locator_is_not_silently_discarded(tmp_path):
    root, _, quarantine = _make_committed_batch(tmp_path)
    price, rules = _empty_configs(tmp_path)
    pq.write_table(
        pa.Table.from_pylist(
            [{"source_file_id": "a" * 64, "source_record_ordinal": 99, "rule_id": "RULE_A"}]
        ),
        quarantine,
    )
    with sqlite3.connect(root / "state.sqlite3") as db:
        db.execute(
            "UPDATE tasks SET quarantine_sha256=?",
            (hashlib.sha256(quarantine.read_bytes()).hexdigest(),),
        )
    output = tmp_path / "metrics.parquet"
    with pytest.raises(QuoteMetricError, match="Invalid quarantine"):
        write_quote_metrics(
            root,
            output,
            symbol=SYMBOL,
            trade_date="20261030",
            price_profiles_path=price,
            rules_path=rules,
        )
    assert not output.exists()


def test_dangling_output_symlink_is_not_followed(tmp_path):
    root, _, _ = _make_committed_batch(tmp_path)
    price, rules = _empty_configs(tmp_path)
    output = tmp_path / "metrics.parquet"
    victim = tmp_path / "victim.parquet"
    output.symlink_to(victim)
    with pytest.raises(QuoteMetricError, match="already exists"):
        write_quote_metrics(
            root,
            output,
            symbol=SYMBOL,
            trade_date="20261030",
            price_profiles_path=price,
            rules_path=rules,
        )
    assert not victim.exists()


@pytest.mark.parametrize("folder", ["dwd", "quarantine"])
def test_writer_rejects_changed_or_uncommitted_inputs(tmp_path, folder):
    root, source, quarantine = _make_committed_batch(tmp_path)
    price, rules = _empty_configs(tmp_path)
    (source if folder == "dwd" else quarantine).write_bytes(b"corrupt")
    output = tmp_path / "metrics.parquet"
    with pytest.raises(QuoteMetricError, match="changed committed file"):
        write_quote_metrics(
            root,
            output,
            symbol=SYMBOL,
            trade_date="20261030",
            price_profiles_path=price,
            rules_path=rules,
        )
    assert not output.exists()
