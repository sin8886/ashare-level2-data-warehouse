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
from ashare_warehouse.dws.quote_metric_rules import QuoteMetricRuleError
from ashare_warehouse.dws.quote_metrics import QuoteMetricError
from ashare_warehouse.dws.trade_metric_rules import (
    AmountRule,
    EventRule,
    QuantityRule,
    TradeEvidence,
    TradeMetricRuleError,
    TradeMetricRules,
    load_trade_metric_rules,
)
from ashare_warehouse.dws.trade_metrics import (
    MinuteAccumulator,
    TradeMetricCalculator,
    TradeMetricError,
)
from ashare_warehouse.dws.trade_metrics_io import write_trade_metrics

ROOT = Path(__file__).resolve().parents[2]
DAY = date(2026, 10, 30)
SYMBOL = "000001.SZ"
SCOPE = {
    "market": "SZ", "scope": "SECURITY", "symbol": SYMBOL,
    "effective_from": DAY, "effective_to": DAY,
}


def _evidence(fields):
    return TradeEvidence(
        reference="synthetic test evidence only", data_type="tick_trade",
        fields=tuple(fields), **SCOPE,
    )


def _rules():
    event = EventRule(
        validation_status="VERIFIED", field_name="trade_code",
        execution_values=("EXEC",), non_execution_values=("OTHER",),
        evidence=_evidence(["trade_code"]), **SCOPE,
    )
    quantity = QuantityRule(
        validation_status="VERIFIED", field_name="trade_quantity_raw",
        unit="TEST_QUANTITY", scale_factor=Decimal("0.5"), zero_quantity="VALID",
        evidence=_evidence(["trade_quantity_raw"]), **SCOPE,
    )
    amount = AmountRule(
        validation_status="VERIFIED", formula="PRICE_X_QUANTITY",
        price_unit="TEST_PRICE", quantity_unit="TEST_QUANTITY", amount_unit="TEST_AMOUNT",
        amount_factor=Decimal("2"), zero_price="MISSING",
        evidence=_evidence(["trade_price_raw", "trade_quantity_raw"]), **SCOPE,
    )
    return TradeMetricRules("1.0.0", (event,), (quantity,), (amount,))


def _profiles():
    evidence = PriceEvidence(
        reference="synthetic test evidence only", data_type="tick_trade",
        field_name="trade_price_raw", **SCOPE,
    )
    profile = PriceProfile(
        data_type="tick_trade", field_name="trade_price_raw", scale_factor=Decimal("0.1"),
        validation_status="VERIFIED", evidence=evidence, **SCOPE,
    )
    return PriceProfiles("1.0.0", (profile,))


def _row(**changes):
    return {
        "symbol": SYMBOL, "market": "SZ", "trade_date_standard": DAY,
        "event_time": time(9, 30), "event_time_raw": "093000000",
        "time_parse_status": "VALID", "identity_status": "VALID",
        "source_file_id": "a" * 64, "source_file_path": "synthetic.csv",
        "source_sha256": "b" * 64, "source_row_number": None,
        "source_row_number_status": "NOT_RECORDED_IN_ODS", "source_record_ordinal": 1,
        "ingestion_batch_id": "synthetic", "price_profile_version": "1.0.0",
        "trade_id": "1", "wind_code": SYMBOL, "trade_date": "20261030",
        "trade_code": "EXEC", "order_code": "x", "bs_flag": "x",
        "ask_order_ref": "a", "bid_order_ref": "b",
        "trade_price_raw": "101", "trade_price": Decimal("10.1"),
        "trade_price_unit_status": "VERIFIED", "trade_price_parse_status": "VALID",
        "trade_quantity_raw": "4", "trade_quantity_numeric_unscaled": Decimal("4"),
        "trade_quantity_numeric_parse_status": "VALID",
        "trade_quantity_numeric_unit_status": "UNCONFIRMED",
        "event_semantics_status": "UNCONFIRMED",
        "duplicate_status": "RAW_EXACT_FIRST_OBSERVED",
        **changes,
    }


def _calculator(*, rules=None, profiles=None, symbol=SYMBOL, day=DAY):
    return TradeMetricCalculator(
        symbol=symbol, trade_date=day,
        price_profiles=profiles if profiles is not None else _profiles(),
        rules=rules if rules is not None else _rules(),
    )


def _minute(calculator, rows):
    aggregate = MinuteAccumulator()
    decisions = []
    for row in rows:
        decision = calculator.decide(row)
        aggregate.add(decision)
        decisions.append(decision)
    return aggregate.finish(calculator), decisions


def test_synthetic_verified_metrics_recompute_from_decisions_without_deduplication():
    calculator = _calculator()
    result, rows = _minute(
        calculator,
        [_row(), _row(duplicate_status="RAW_EXACT_REPEAT_CANDIDATE"), _row(trade_code="OTHER")],
    )
    executions = [row for row in rows if row["event_class"] == "EXECUTION"]
    assert result["trade_count"] == len(executions) == 2
    assert result["trade_volume"] == sum(row["quantity"] for row in executions) == Decimal(4)
    assert result["trade_amount"] == sum(row["amount"] for row in executions) == Decimal("80.8")
    assert result["quantity_unit"] == "TEST_QUANTITY"
    assert result["amount_unit"] == "TEST_AMOUNT"
    assert result["classified_non_execution_count"] == 1
    assert rows[1]["duplicate_status"] == "RAW_EXACT_REPEAT_CANDIDATE"


@pytest.mark.parametrize(
    ("timestamp", "minute"),
    [
        (time(9, 29, 59, 999000), time(9, 29)),
        (time(9, 30), time(9, 30)),
        (time(12, 0), time(12, 0)),
        (time(23, 59, 59, 999000), time(23, 59)),
    ],
)
def test_minute_boundaries_and_no_session_filter(timestamp, minute):
    assert _calculator().decide(_row(event_time=timestamp))["minute_start"] == minute


@pytest.mark.parametrize("kind", ["missing", "unconfirmed", "conflict", "unknown"])
def test_unapproved_or_unknown_event_blocks_all_core_metrics(kind):
    rules = _rules()
    if kind == "missing":
        rules = replace(rules, event_rules=())
    elif kind == "unconfirmed":
        rules = replace(
            rules, event_rules=(replace(rules.event_rules[0], validation_status="UNCONFIRMED"),)
        )
    elif kind == "conflict":
        rules = replace(rules, event_rules=rules.event_rules * 2)
    calculator = _calculator(rules=rules)
    result, _ = _minute(calculator, [_row(), _row(trade_code="UNKNOWN")])
    assert all(result[name] is None for name in ("trade_count", "trade_volume", "trade_amount"))
    assert result["trade_count_status"] == "UNKNOWN_EVENT_SEMANTICS"


@pytest.mark.parametrize("kind", ["missing", "unconfirmed", "conflict"])
def test_quantity_rule_failures_do_not_block_verified_count_but_block_volume_and_amount(kind):
    rules = _rules()
    if kind == "missing":
        rules = replace(rules, quantity_rules=())
    elif kind == "unconfirmed":
        rules = replace(
            rules,
            quantity_rules=(replace(rules.quantity_rules[0], validation_status="UNCONFIRMED"),),
        )
    else:
        rules = replace(rules, quantity_rules=rules.quantity_rules * 2)
    result, _ = _minute(_calculator(rules=rules), [_row()])
    assert result["trade_count"] == 1
    assert result["trade_volume"] is None and result["trade_amount"] is None


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        (
            {"trade_quantity_raw": "-1", "trade_quantity_numeric_unscaled": Decimal(-1)},
            "NEGATIVE_QUANTITY",
        ),
        ({"trade_quantity_raw": None, "trade_quantity_numeric_unscaled": None}, "INVALID_QUANTITY"),
        ({"trade_quantity_numeric_unscaled": Decimal(999)}, "INVALID_QUANTITY"),
        ({"trade_quantity_numeric_parse_status": "INVALID"}, "INVALID_QUANTITY"),
    ],
)
def test_bad_quantity_blocks_complete_volume_and_amount(change, expected):
    result, rows = _minute(_calculator(), [_row(), _row(**change)])
    assert rows[1]["quantity_status"] == expected
    assert result["trade_count"] == 2
    assert result["trade_volume"] is None and result["trade_amount"] is None


@pytest.mark.parametrize("special", ["10000", "2748800"])
def test_special_prices_are_never_interpreted(special):
    raw = Decimal(special)
    result, rows = _minute(
        _calculator(), [_row(trade_price_raw=special, trade_price=raw * Decimal("0.1"))]
    )
    assert rows[0]["amount_status"] == "SPECIAL_PRICE_UNCONFIRMED"
    assert result["trade_volume"] == Decimal(2) and result["trade_amount"] is None


@pytest.mark.parametrize(
    ("change", "status"),
    [
        ({"trade_price": Decimal("9")}, "DWD_PRICE_MISMATCH"),
        ({"trade_price_unit_status": "NO_MATCH"}, "DWD_PRICE_UNIT_UNVERIFIED"),
        ({"price_profile_version": "2.0.0"}, "PRICE_PROFILE_VERSION_MISMATCH"),
        ({"trade_price_raw": "-10", "trade_price": Decimal("-1")}, "NEGATIVE_PRICE"),
        ({"trade_price_raw": "0", "trade_price": Decimal(0)}, "ZERO_PRICE_MISSING"),
    ],
)
def test_invalid_price_blocks_amount_without_blocking_quantity(change, status):
    result, rows = _minute(_calculator(), [_row(), _row(**change)])
    assert rows[1]["amount_status"] == status
    assert result["trade_count"] == 2 and result["trade_volume"] == Decimal(4)
    assert result["trade_amount"] is None


def test_amount_needs_independent_rule_price_and_matching_units():
    rules = _rules()
    cases = [
        (replace(rules, amount_rules=()), _profiles()),
        (replace(rules, amount_rules=rules.amount_rules * 2), _profiles()),
        (rules, PriceProfiles("1.0.0", ())),
        (
            replace(rules, amount_rules=(replace(rules.amount_rules[0], quantity_unit="OTHER"),)),
            _profiles(),
        ),
    ]
    for candidate, prices in cases:
        result, _ = _minute(_calculator(rules=candidate, profiles=prices), [_row()])
        assert result["trade_count"] == 1 and result["trade_volume"] == Decimal(2)
        assert result["trade_amount"] is None


def test_zero_policies_and_unknown_events():
    rules = _rules()
    row = _row(trade_quantity_raw="0", trade_quantity_numeric_unscaled=Decimal(0))
    assert _calculator().decide(row)["quantity"] == 0
    rules = replace(
        rules, quantity_rules=(replace(rules.quantity_rules[0], zero_quantity="MISSING"),)
    )
    assert _calculator(rules=rules).decide(row)["quantity_status"] == "ZERO_QUANTITY_MISSING"
    assert _calculator().decide(_row(trade_code="anything"))["event_class"] == "UNKNOWN"


def test_amount_rounds_each_record_half_even_and_overflow_is_rejected():
    rules = _rules()
    amount = replace(rules.amount_rules[0], amount_factor=Decimal("0.0000000000000000005"))
    calculator = _calculator(rules=replace(rules, amount_rules=(amount,)))
    row = _row(
        trade_price_raw="10", trade_price=Decimal(1),
        trade_quantity_raw="6", trade_quantity_numeric_unscaled=Decimal(6),
    )
    result, decisions = _minute(calculator, [row, row])
    assert decisions[0]["amount"] == Decimal("0.000000000000000002")
    assert result["trade_amount"] == Decimal("0.000000000000000004")
    amount = replace(amount, amount_factor=Decimal("1e100"))
    result, decisions = _minute(_calculator(rules=replace(rules, amount_rules=(amount,))), [row])
    assert decisions[0]["amount_status"] == "ARITHMETIC_OVERFLOW"
    assert result["trade_amount"] is None


def test_invalid_time_is_retained_and_cannot_enter_core_metrics():
    decision = _calculator().decide(_row(event_time=None, time_parse_status="INVALID"))
    assert decision["minute_start"] is None
    assert decision["eligibility_status"] == "INVALID_TIME"
    assert decision["event_class"] == "NOT_EVALUATED"
    assert decision["quantity"] is None and decision["amount"] is None


def test_date_scope_and_overlapping_market_security_conflict():
    rules = _rules()
    assert _calculator(day=DAY).event_status == "VERIFIED"
    assert _calculator(day=date(2026, 10, 31)).event_status == "NO_MATCH"
    assert _calculator(symbol="000002.SZ").event_status == "NO_MATCH"
    event = rules.event_rules[0]
    evidence = replace(event.evidence, scope="MARKET", symbol=None)
    market_rule = replace(event, scope="MARKET", symbol=None, evidence=evidence)
    assert (
        _calculator(rules=replace(rules, event_rules=(event, market_rule))).event_status
        == "CONFLICT"
    )


def test_non_execution_does_not_require_price_or_quantity_and_empty_set_can_sum_zero():
    result, decisions = _minute(
        _calculator(),
        [_row(trade_code="OTHER", trade_price_raw=None, trade_quantity_raw=None)],
    )
    assert decisions[0]["event_class"] == "NON_EXECUTION"
    assert result["trade_count"] == 0
    assert result["trade_volume"] == 0 and result["trade_amount"] == 0


def test_evidence_cannot_broaden_scope_or_use_other_data_type():
    event = _rules().event_rules[0]
    with pytest.raises(TradeMetricRuleError, match="evidence"):
        replace(event, scope="MARKET", symbol=None)
    with pytest.raises(TradeMetricRuleError, match="evidence"):
        replace(event, evidence=replace(event.evidence, fields=("order_code",)))
    with pytest.raises(TradeMetricRuleError, match="tick_trade"):
        replace(event.evidence, data_type="market_snapshot")


def test_quantity_aggregate_overflow_never_returns_a_partial_sum():
    rules = _rules()
    quantity = replace(rules.quantity_rules[0], scale_factor=Decimal(1))
    calculator = _calculator(rules=replace(rules, quantity_rules=(quantity,)))
    raw = "9" * 58
    result, _ = _minute(
        calculator, [_row(trade_quantity_raw=raw, trade_quantity_numeric_unscaled=Decimal(raw))] * 2
    )
    assert result["trade_count"] == 2
    assert result["trade_volume"] is None
    assert result["trade_volume_status"] == "ARITHMETIC_OVERFLOW"
    assert result["trade_amount"] is None


@pytest.mark.parametrize(
    "change",
    [
        {"effective_from": date(2026, 10, 31)},
        {"validation_status": "MAYBE"},
        {"execution_values": ("EXEC", "OTHER")},
        {"execution_values": ()},
        {"field_name": "trade_quantity_raw"},
    ],
)
def test_invalid_event_rules_are_rejected(change):
    with pytest.raises((TradeMetricRuleError, QuoteMetricRuleError)):
        replace(_rules().event_rules[0], **change)


@pytest.mark.parametrize("factor", [Decimal(0), Decimal(-1), Decimal("NaN"), None])
def test_invalid_verified_quantity_factors_are_rejected(factor):
    with pytest.raises(TradeMetricRuleError):
        replace(_rules().quantity_rules[0], scale_factor=factor)


@pytest.mark.parametrize(
    "content",
    [
        "rules_version: '1.0.0'\nevent_rules: []\nquantity_rules: []\namount_rules: []\nextra: 1\n",
        "rules_version: '1.0.0'\nevent_rules: []\nquantity_rules: []\n",
        "rules_version: 'bad'\nevent_rules: []\nquantity_rules: []\namount_rules: []\n",
        "rules_version: '1.0.0'\nevent_rules: []\nevent_rules: []\n"
        "quantity_rules: []\namount_rules: []\n",
        "rules_version: '1.0.0'\nevent_rules: not-a-list\nquantity_rules: []\namount_rules: []\n",
    ],
)
def test_invalid_rule_config_is_rejected(tmp_path, content):
    path = tmp_path / "rules.yaml"
    path.write_text(content, encoding="utf-8")
    with pytest.raises(TradeMetricRuleError):
        load_trade_metric_rules(path)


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


def _configs(tmp_path, verified):
    price = tmp_path / "prices.yaml"
    rule_path = tmp_path / "rules.yaml"
    prices = []
    if verified:
        item = asdict(_profiles().profiles[0])
        item["scale_factor"] = item.pop("_scale_factor")
        prices.append(_yaml_values(item))
    price.write_text(
        yaml.safe_dump({"profile_version": "1.0.0", "profiles": prices}), encoding="utf-8"
    )
    rules = _rules() if verified else TradeMetricRules("1.0.0", (), (), ())
    rule_path.write_text(yaml.safe_dump(_yaml_values(asdict(rules))), encoding="utf-8")
    return price, rule_path


def _batch(tmp_path):
    root = tmp_path / "batch"
    relative = Path("trade_date=20261030") / "tick_trade" / f"{SYMBOL}.parquet"
    source, quarantine = root / "dwd" / relative, root / "quarantine" / relative
    source.parent.mkdir(parents=True)
    quarantine.parent.mkdir(parents=True)
    rows = [
        _row(event_time=time(9, 29, 59, 999000)),
        _row(source_record_ordinal=2),
        _row(source_record_ordinal=3, duplicate_status="RAW_EXACT_REPEAT_CANDIDATE"),
        _row(source_record_ordinal=4, trade_code="OTHER"),
        _row(source_record_ordinal=5, event_time=None, time_parse_status="INVALID"),
        _row(source_record_ordinal=6, event_time=time(23, 59)),
    ]
    metadata = {
        b"dwd.ods.security_code": SYMBOL.encode(),
        b"dwd.ods.trade_date": b"20261030",
        b"dwd.ods.data_type": b"tick_trade",
        b"dwd.ods.source_file_id": ("a" * 64).encode(),
        b"dwd.price_profile_version": b"1.0.0",
    }
    pq.write_table(pa.Table.from_pylist(rows).replace_schema_metadata(metadata), source)
    pq.write_table(
        pa.Table.from_pylist([
            {"source_file_id": "a" * 64, "source_record_ordinal": 2, "rule_id": "A"},
            {"source_file_id": "a" * 64, "source_record_ordinal": 2, "rule_id": "B"},
        ]),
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
            (f"20261030/tick_trade/{SYMBOL}", hashlib.sha256(source.read_bytes()).hexdigest(),
             hashlib.sha256(quarantine.read_bytes()).hexdigest()),
        )
    return root, source, quarantine


@pytest.mark.parametrize("verified", [False, True])
def test_writer_reconciles_every_record_and_preserves_input(tmp_path, verified):
    root, source, quarantine = _batch(tmp_path)
    prices, rules = _configs(tmp_path, verified)
    before = (source.read_bytes(), quarantine.read_bytes())
    output = tmp_path / "result"
    args = dict(
        symbol=SYMBOL, trade_date="20261030", price_profiles_path=prices, rules_path=rules,
        batch_size=2,
    )
    summary = write_trade_metrics(root, output, **args)
    decisions = pq.read_table(output / "record_decisions.parquet").to_pylist()
    minutes = pq.read_table(output / "minute_metrics.parquet").to_pylist()
    assert summary["input_rows"] == len(decisions) == 6
    assert summary["unbucketed_rows"] == 1
    assert sum(row["raw_record_count"] for row in minutes) + summary["unbucketed_rows"] == 6
    assert summary["eligibility_counts"]["QUARANTINED"] == 1
    assert [row["source_record_ordinal"] for row in decisions] == list(range(1, 7))
    assert (source.read_bytes(), quarantine.read_bytes()) == before
    assert (output / "summary.json").is_file()
    if verified:
        minute = next(row for row in minutes if row["minute_start"] == time(9, 30))
        chosen = [
            row for row in decisions
            if row["minute_start"] == time(9, 30) and row["event_class"] == "EXECUTION"
        ]
        assert minute["trade_count"] == len(chosen) == 1
        assert minute["trade_volume"] == sum(row["quantity"] for row in chosen)
        assert minute["trade_amount"] == sum(row["amount"] for row in chosen)
        assert minute["trade_count_status"] == "OK_FILTERED"
    else:
        assert all(
            minute[name] is None
            for minute in minutes for name in ("trade_count", "trade_volume", "trade_amount")
        )
    with pytest.raises(TradeMetricError, match="exists"):
        write_trade_metrics(root, output, **args)


def test_writer_rejects_locked_uncommitted_and_corrupt_inputs(tmp_path):
    root, source, _ = _batch(tmp_path)
    prices, rules = _configs(tmp_path, False)
    args = dict(symbol=SYMBOL, trade_date="20261030", price_profiles_path=prices, rules_path=rules)
    output = tmp_path / "result"
    with sqlite3.connect(root / ".run_lock.sqlite3") as lock:
        lock.execute("BEGIN EXCLUSIVE")
        with pytest.raises(TradeMetricError, match="currently running"):
            write_trade_metrics(root, output, **args)
    with sqlite3.connect(root / "state.sqlite3") as db:
        db.execute("UPDATE tasks SET status='PREPARED'")
    with pytest.raises(TradeMetricError, match="not committed"):
        write_trade_metrics(root, output, **args)
    with sqlite3.connect(root / "state.sqlite3") as db:
        db.execute("UPDATE tasks SET status='SUCCESS'")
    source.write_bytes(b"corrupt")
    with pytest.raises(QuoteMetricError, match="changed committed file"):
        write_trade_metrics(root, output, **args)
    assert not output.exists()
