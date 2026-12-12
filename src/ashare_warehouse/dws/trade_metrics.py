"""Recomputable minute trade metrics with explicit, evidence-gated admissions."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, time
from decimal import Decimal, DecimalException, localcontext
from typing import Any

from ashare_warehouse.dwd.quotes import PriceProfiles, _parse_quote_decimal
from ashare_warehouse.dws.quote_metrics import (
    _UNCONFIRMED_SPECIAL_PRICES,
    QuoteMetricError,
    _rounded,
    _status_and_rule,
)
from ashare_warehouse.dws.trade_metric_rules import TradeMetricRules


class TradeMetricError(ValueError):
    """Trade metric input, rule, or output is inconsistent."""


_SOURCE_FIELDS = (
    "symbol",
    "market",
    "trade_date_standard",
    "event_time",
    "event_time_raw",
    "time_parse_status",
    "identity_status",
    "source_file_id",
    "source_file_path",
    "source_sha256",
    "source_row_number",
    "source_row_number_status",
    "source_record_ordinal",
    "ingestion_batch_id",
    "price_profile_version",
    "trade_id",
    "wind_code",
    "trade_date",
    "trade_code",
    "order_code",
    "bs_flag",
    "ask_order_ref",
    "bid_order_ref",
    "trade_price_raw",
    "trade_quantity_raw",
    "trade_price",
    "trade_price_unit_status",
    "trade_price_parse_status",
    "trade_quantity_numeric_unscaled",
    "trade_quantity_numeric_parse_status",
    "trade_quantity_numeric_unit_status",
    "event_semantics_status",
    "duplicate_status",
)
_REQUIRED = set(_SOURCE_FIELDS)


class TradeMetricCalculator:
    """Classify raw records and admit units only within verified rule scopes."""

    def __init__(
        self, *, symbol: str, trade_date: date, price_profiles: PriceProfiles,
        rules: TradeMetricRules,
    ) -> None:
        if not isinstance(symbol, str) or not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol):
            raise TradeMetricError("Invalid security symbol")
        if type(trade_date) is not date:
            raise TradeMetricError("trade_date must be a date")
        if not isinstance(price_profiles, PriceProfiles) or not isinstance(rules, TradeMetricRules):
            raise TradeMetricError("Valid price profiles and trade rules are required")
        price_profiles.__post_init__()
        rules.__post_init__()
        self.symbol = symbol
        self.market = symbol.rsplit(".", 1)[1]
        self.trade_date = trade_date
        self.price_profile_version = price_profiles.profile_version
        self.rules_version = rules.rules_version
        self.event_status, self.event = _status_and_rule(
            rules.matching(rules.event_rules, self.market, symbol, trade_date)
        )
        self.quantity_status, self.quantity = _status_and_rule(
            rules.matching(rules.quantity_rules, self.market, symbol, trade_date)
        )
        self.amount_status, self.amount = _status_and_rule(
            rules.matching(rules.amount_rules, self.market, symbol, trade_date)
        )
        scope = {
            "market": self.market,
            "symbol": symbol,
            "data_type": "tick_trade",
            "field_name": "trade_price_raw",
            "trade_date": trade_date.strftime("%Y%m%d"),
        }
        price = price_profiles.match(**scope)
        self.price_status = price.status
        self.price_factor = (
            price_profiles.require_core_metric_profile(**scope).scale_factor
            if price.status == "VERIFIED"
            else None
        )

    def _quantity(self, row: dict[str, Any]) -> tuple[Decimal | None, str]:
        if self.quantity is None or self.quantity.scale_factor is None:
            return None, f"QUANTITY_RULE_{self.quantity_status}"
        raw = row["trade_quantity_raw"]
        if raw is not None and not isinstance(raw, str):
            return None, "INVALID_QUANTITY"
        unscaled, status = _parse_quote_decimal(raw, Decimal(1))
        actual = row["trade_quantity_numeric_unscaled"]
        if (
            status != "VALID"
            or row["trade_quantity_numeric_parse_status"] != "VALID"
            or not isinstance(actual, Decimal)
            or actual != unscaled
        ):
            return None, "INVALID_QUANTITY"
        value, status = _parse_quote_decimal(raw, self.quantity.scale_factor)
        if status != "VALID" or value is None:
            return None, "INVALID_QUANTITY"
        if value < 0:
            return None, "NEGATIVE_QUANTITY"
        if value == 0 and self.quantity.zero_quantity == "MISSING":
            return None, "ZERO_QUANTITY_MISSING"
        return value, "OK"

    def _price(self, row: dict[str, Any]) -> tuple[Decimal | None, str]:
        if self.amount is None:
            return None, f"AMOUNT_RULE_{self.amount_status}"
        if self.price_status != "VERIFIED" or self.price_factor is None:
            return None, f"PRICE_PROFILE_{self.price_status}"
        if row["price_profile_version"] != self.price_profile_version:
            return None, "PRICE_PROFILE_VERSION_MISMATCH"
        if row["trade_price_unit_status"] != "VERIFIED":
            return None, "DWD_PRICE_UNIT_UNVERIFIED"
        if row["trade_price_parse_status"] != "VALID":
            return None, "INVALID_PRICE"
        raw = row["trade_price_raw"]
        if raw is not None and not isinstance(raw, str):
            return None, "INVALID_PRICE"
        value, status = _parse_quote_decimal(raw, self.price_factor)
        actual = row["trade_price"]
        if status != "VALID" or value is None or not isinstance(actual, Decimal) or value != actual:
            return None, "DWD_PRICE_MISMATCH"
        if raw is not None and Decimal(raw) in _UNCONFIRMED_SPECIAL_PRICES:
            return None, "SPECIAL_PRICE_UNCONFIRMED"
        if value < 0:
            return None, "NEGATIVE_PRICE"
        if value == 0 and self.amount.zero_price == "MISSING":
            return None, "ZERO_PRICE_MISSING"
        return value, "OK"

    def decide(self, row: dict[str, Any], *, quarantined: bool = False) -> dict[str, Any]:
        """Return one decision per DWD record without treating unknown codes as executions."""
        if not isinstance(row, dict) or type(quarantined) is not bool:
            raise TradeMetricError("Invalid row or quarantine flag")
        missing = _REQUIRED - row.keys()
        if missing:
            raise TradeMetricError(f"DWD row is missing required fields: {sorted(missing)}")
        output = {name: row[name] for name in _SOURCE_FIELDS}
        event_time = row["event_time"]
        valid_time = (
            row["time_parse_status"] == "VALID"
            and isinstance(event_time, time)
            and event_time.tzinfo is None
        )
        output.update(
            minute_start=time(event_time.hour, event_time.minute) if valid_time else None,
            eligibility_status="ELIGIBLE",
            event_class="NOT_EVALUATED",
            event_status="NOT_EVALUATED",
            quantity=None,
            quantity_status="NOT_EVALUATED",
            price=None,
            price_status="NOT_EVALUATED",
            amount=None,
            amount_status="NOT_EVALUATED",
        )
        if quarantined:
            output["eligibility_status"] = "QUARANTINED"
        elif row["identity_status"] != "VALID":
            output["eligibility_status"] = "INVALID_IDENTITY"
        elif (
            row["symbol"] != self.symbol
            or row["market"] != self.market
            or row["trade_date_standard"] != self.trade_date
        ):
            raise TradeMetricError("Valid DWD identity does not match the requested scope")
        elif not valid_time:
            output["eligibility_status"] = "INVALID_TIME"
        if output["eligibility_status"] != "ELIGIBLE":
            return output
        if self.event is None:
            output.update(event_class="UNKNOWN", event_status=f"EVENT_RULE_{self.event_status}")
            return output
        raw_event = row[self.event.field_name]
        if raw_event in self.event.execution_values:
            output.update(event_class="EXECUTION", event_status="OK")
        elif raw_event in self.event.non_execution_values:
            output.update(event_class="NON_EXECUTION", event_status="OK")
            return output
        else:
            output.update(event_class="UNKNOWN", event_status="UNMAPPED_EVENT_VALUE")
            return output
        quantity, quantity_status = self._quantity(row)
        output.update(quantity=quantity, quantity_status=quantity_status)
        if quantity_status != "OK" or quantity is None:
            output["amount_status"] = "QUANTITY_UNAVAILABLE"
            return output
        if self.amount is None or self.amount.amount_factor is None:
            output["amount_status"] = f"AMOUNT_RULE_{self.amount_status}"
            return output
        if self.quantity is None or self.amount.quantity_unit != self.quantity.unit:
            output["amount_status"] = "QUANTITY_UNIT_MISMATCH"
            return output
        price, price_status = self._price(row)
        output.update(price=price, price_status=price_status)
        if price_status != "OK" or price is None:
            output["amount_status"] = price_status
            return output
        try:
            with localcontext() as context:
                context.prec = 250
                output["amount"] = _rounded(price * quantity * self.amount.amount_factor)
            output["amount_status"] = "OK"
        except (DecimalException, QuoteMetricError):
            output["amount_status"] = "ARITHMETIC_OVERFLOW"
        return output


@dataclass(slots=True)
class MinuteAccumulator:
    """One source-file minute, retaining exclusion and unknown-event counts."""

    raw_record_count: int = 0
    quarantined_count: int = 0
    invalid_identity_count: int = 0
    eligible_count: int = 0
    execution_record_count: int = 0
    non_execution_record_count: int = 0
    unknown_event_count: int = 0
    invalid_quantity_count: int = 0
    invalid_amount_count: int = 0
    quantity_sum: Decimal = Decimal(0)
    amount_sum: Decimal = Decimal(0)

    def add(self, decision: dict[str, Any]) -> None:
        self.raw_record_count += 1
        if decision["eligibility_status"] == "QUARANTINED":
            self.quarantined_count += 1
            return
        if decision["eligibility_status"] == "INVALID_IDENTITY":
            self.invalid_identity_count += 1
            return
        if decision["eligibility_status"] != "ELIGIBLE":
            raise TradeMetricError("Invalid minute eligibility status")
        self.eligible_count += 1
        event = decision["event_class"]
        if event == "UNKNOWN":
            self.unknown_event_count += 1
        elif event == "NON_EXECUTION":
            self.non_execution_record_count += 1
        elif event == "EXECUTION":
            self.execution_record_count += 1
            with localcontext() as context:
                context.prec = 120
                if decision["quantity_status"] == "OK":
                    self.quantity_sum += decision["quantity"]
                else:
                    self.invalid_quantity_count += 1
                if decision["amount_status"] == "OK":
                    self.amount_sum += decision["amount"]
                else:
                    self.invalid_amount_count += 1
        else:
            raise TradeMetricError(f"Unknown decision event class: {event}")

    def finish(self, calculator: TradeMetricCalculator) -> dict[str, Any]:
        """Return complete-or-null metrics for eligible, non-deduplicated records."""
        result = {
            "raw_record_count": self.raw_record_count,
            "quarantined_count": self.quarantined_count,
            "invalid_identity_count": self.invalid_identity_count,
            "eligible_count": self.eligible_count,
            "classified_execution_count": self.execution_record_count,
            "classified_non_execution_count": self.non_execution_record_count,
            "unknown_event_count": self.unknown_event_count,
            "invalid_quantity_count": self.invalid_quantity_count,
            "invalid_amount_count": self.invalid_amount_count,
            "trade_count": None,
            "trade_volume": None,
            "trade_amount": None,
            "quantity_unit": None,
            "amount_unit": None,
            "trade_count_status": "NOT_EVALUATED",
            "trade_volume_status": "NOT_EVALUATED",
            "trade_amount_status": "NOT_EVALUATED",
        }
        if not self.eligible_count:
            reason = "NO_ELIGIBLE_RECORDS"
        elif self.unknown_event_count:
            reason = "UNKNOWN_EVENT_SEMANTICS"
        else:
            reason = ""
        if reason:
            for name in ("trade_count", "trade_volume", "trade_amount"):
                result[f"{name}_status"] = reason
            return result
        ok = "OK_FILTERED" if self.quarantined_count or self.invalid_identity_count else "OK"
        result["trade_count"] = self.execution_record_count
        result["trade_count_status"] = ok
        if calculator.quantity is None:
            result["trade_volume_status"] = f"QUANTITY_RULE_{calculator.quantity_status}"
        elif self.invalid_quantity_count:
            result["trade_volume_status"] = "INVALID_QUANTITY_RECORDS"
        else:
            try:
                result["trade_volume"] = _rounded(self.quantity_sum)
                result["quantity_unit"] = calculator.quantity.unit
                result["trade_volume_status"] = ok
            except (DecimalException, QuoteMetricError):
                result["trade_volume_status"] = "ARITHMETIC_OVERFLOW"
        if result["trade_volume"] is None:
            result["trade_amount_status"] = "VOLUME_UNAVAILABLE"
        elif calculator.amount is None:
            result["trade_amount_status"] = f"AMOUNT_RULE_{calculator.amount_status}"
        elif calculator.amount.quantity_unit != calculator.quantity.unit:
            result["trade_amount_status"] = "QUANTITY_UNIT_MISMATCH"
        elif calculator.price_status != "VERIFIED":
            result["trade_amount_status"] = f"PRICE_PROFILE_{calculator.price_status}"
        elif self.invalid_amount_count:
            result["trade_amount_status"] = "INVALID_AMOUNT_RECORDS"
        else:
            try:
                result["trade_amount"] = _rounded(self.amount_sum)
                result["amount_unit"] = calculator.amount.amount_unit
                result["trade_amount_status"] = ok
            except (DecimalException, QuoteMetricError):
                result["trade_amount_status"] = "ARITHMETIC_OVERFLOW"
        return result
