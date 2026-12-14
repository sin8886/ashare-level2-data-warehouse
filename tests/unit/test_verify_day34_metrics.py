import importlib.util
from datetime import date, time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "verify_day34_metrics", ROOT / "scripts" / "verify_day34_metrics.py"
)
assert SPEC is not None and SPEC.loader is not None
verify = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(verify)


def _row(ordinal, *, identity="VALID", event_time=time(9, 30, 2), status="VALID"):
    return {
        "source_record_ordinal": ordinal,
        "source_file_id": "file-1",
        "symbol": "000001.SZ",
        "market": "SZ",
        "trade_date_standard": date(2026, 10, 30),
        "event_time": event_time,
        "time_parse_status": status,
        "identity_status": identity,
    }


def _trade_minute():
    return {
        "symbol": "000001.SZ",
        "trade_date": date(2026, 10, 30),
        "minute_start": time(9, 30),
        "raw_record_count": 3,
        "quarantined_count": 1,
        "invalid_identity_count": 1,
        "eligible_count": 1,
        "classified_execution_count": 0,
        "classified_non_execution_count": 0,
        "unknown_event_count": 1,
        "invalid_quantity_count": 0,
        "invalid_amount_count": 0,
        "trade_count": None,
        "trade_volume": None,
        "trade_amount": None,
        "quantity_unit": None,
        "amount_unit": None,
        "trade_count_status": "UNKNOWN_EVENT_SEMANTICS",
        "trade_volume_status": "UNKNOWN_EVENT_SEMANTICS",
        "trade_amount_status": "UNKNOWN_EVENT_SEMANTICS",
    }


def _counts():
    rows = [
        _row(1),
        _row(2),
        _row(3, identity="INVALID"),
        _row(4, event_time=None, status="INVALID"),
    ]
    return verify._recompute_minutes(iter(rows), {2}, "000001.SZ", "20261030", "file-1")


def test_independent_minute_counts_handle_quarantine_and_invalid_rows():
    counts = _counts()
    assert verify._verify_minutes(
        counts, iter([_trade_minute()]), "tick_trade", "000001.SZ", "20261030"
    ) == 1
    order = {
        "symbol": "000001.SZ",
        "trade_date": date(2026, 10, 30),
        "minute_start": time(9, 30),
        "raw_record_count": 3,
        "quarantined_count": 1,
        "invalid_identity_count": 1,
        "eligible_record_count": 1,
        "verified_buy_record_count": 0,
        "verified_sell_record_count": 0,
        "unverified_direction_record_count": 1,
        "cancel_count": None,
        "cancel_rate": None,
        "cancel_status": "UNCONFIRMED_MARKET_SEMANTICS",
    }
    assert verify._verify_minutes(
        counts, iter([order]), "tick_order", "000001.SZ", "20261030"
    ) == 1


@pytest.mark.parametrize(
    ("field", "incorrect"),
    [("trade_count", 1), ("unknown_event_count", 0), ("quarantined_count", 0)],
)
def test_changed_dws_metrics_or_unconfirmed_financial_value_are_rejected(field, incorrect):
    row = _trade_minute()
    row[field] = incorrect
    with pytest.raises(verify.VerificationError, match=field):
        verify._verify_minutes(_counts(), iter([row]), "tick_trade", "000001.SZ", "20261030")


def test_missing_minute_and_invalid_quarantine_are_rejected():
    with pytest.raises(verify.VerificationError, match="coverage"):
        verify._verify_minutes(_counts(), iter([]), "tick_trade", "000001.SZ", "20261030")
    with pytest.raises(verify.VerificationError, match="outside DWD"):
        verify._recompute_minutes(iter([_row(1)]), {2}, "000001.SZ", "20261030", "file-1")


def _quote_rows():
    dwd = {
        **_row(1),
        "source_file_path": "source.csv",
        "source_sha256": "hash",
        "source_row_number": None,
        "source_row_number_status": "NOT_RECORDED_IN_ODS",
        "ingestion_batch_id": "batch",
        "price_profile_version": "1.0.0",
    }
    output = {
        **dwd,
        "price_unit": None,
        "bid_depth_unit": None,
        "ask_depth_unit": None,
        "book_observation": "NOT_EVALUATED",
    }
    for metric in (
        "best_bid", "best_ask", "spread", "mid_price", "relative_spread",
        "bid_depth", "ask_depth", "depth_imbalance",
    ):
        output[metric] = None
        output[f"{metric}_status"] = (
            "BOOK_NO_MATCH"
            if metric in {"best_bid", "best_ask", "bid_depth", "ask_depth"}
            else "BID_BOOK_NO_MATCH"
        )
    return dwd, output


def test_quote_unverified_price_must_remain_null():
    dwd, output = _quote_rows()
    assert verify._verify_quotes(
        iter([dwd]), iter([output]), set(), "000001.SZ", "20261030", "file-1", "1.0.0"
    ) == 1
    output["mid_price"] = 1
    with pytest.raises(verify.VerificationError, match="mid_price"):
        verify._verify_quotes(
            iter([dwd]), iter([output]), set(), "000001.SZ", "20261030", "file-1", "1.0.0"
        )
