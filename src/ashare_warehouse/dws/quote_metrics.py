"""Evidence-gated snapshot-grain quote metrics and bounded Parquet output."""

from __future__ import annotations

import re
from datetime import date, time
from decimal import ROUND_HALF_EVEN, Decimal, DecimalException, localcontext
from typing import Any

from ashare_warehouse.dwd.quotes import (
    PriceProfiles,
    _parse_quote_decimal,
)
from ashare_warehouse.dws.quote_metric_rules import (
    QuoteMetricRules,
    VolumeRule,
)


class QuoteMetricError(ValueError):
    """Input, lineage, or metric output is inconsistent."""


_METRICS = (
    "best_bid",
    "best_ask",
    "spread",
    "mid_price",
    "relative_spread",
    "bid_depth",
    "ask_depth",
    "depth_imbalance",
)
_QUANTUM = Decimal("1e-18")
_ONE = Decimal(1)
_UNCONFIRMED_SPECIAL_PRICES = frozenset({Decimal("10000"), Decimal("2748800")})
_SOURCE_FIELDS = (
    "symbol",
    "market",
    "trade_date_standard",
    "event_time",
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
)


def _rounded(value: Decimal) -> Decimal:
    with localcontext() as context:
        context.prec = 120
        result = value.quantize(_QUANTUM, rounding=ROUND_HALF_EVEN)
    if not result.is_finite() or len(result.as_tuple().digits) > 76:
        raise QuoteMetricError("Metric value exceeds decimal256(76,18)")
    return result


def _status_and_rule(matches: list[Any]) -> tuple[str, Any | None]:
    if not matches:
        return "NO_MATCH", None
    if len(matches) != 1:
        return "CONFLICT", None
    if matches[0].validation_status != "VERIFIED":
        return "UNCONFIRMED", None
    return "VERIFIED", matches[0]


class QuoteMetricCalculator:
    """Calculate one row only after scoped price, book and volume admissions."""

    def __init__(
        self,
        *,
        symbol: str,
        trade_date: date,
        levels: int,
        price_profiles: PriceProfiles,
        rules: QuoteMetricRules,
    ) -> None:
        if not isinstance(symbol, str) or not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol):
            raise QuoteMetricError("Invalid security symbol")
        if type(trade_date) is not date:
            raise QuoteMetricError("trade_date must be a date")
        if type(levels) is not int or not 1 <= levels <= 10:
            raise QuoteMetricError("levels must be an integer from 1 to 10")
        if not isinstance(price_profiles, PriceProfiles) or not isinstance(rules, QuoteMetricRules):
            raise QuoteMetricError("Valid price profiles and quote metric rules are required")
        price_profiles.__post_init__()
        rules.__post_init__()
        self.symbol = symbol
        self.market = symbol.rsplit(".", 1)[1]
        self.trade_date = trade_date
        self.levels = levels
        self.price_profile_version = price_profiles.profile_version
        self.rules_version = rules.rules_version
        book_matches = rules.matching(rules.book_rules, self.market, symbol, trade_date)
        self.book_status, self.book = _status_and_rule(book_matches)
        self.prices: dict[str, tuple[str, Decimal | None]] = {}
        self.volumes: dict[str, tuple[str, VolumeRule | None]] = {}
        for side in ("bid", "ask"):
            for level in range(1, levels + 1):
                price_name = f"{side}_price_{level}_raw"
                scope = {
                    "market": self.market,
                    "symbol": symbol,
                    "data_type": "market_snapshot",
                    "field_name": price_name,
                    "trade_date": trade_date.strftime("%Y%m%d"),
                }
                match = price_profiles.match(**scope)
                factor = None
                if match.status == "VERIFIED":
                    factor = price_profiles.require_core_metric_profile(**scope).scale_factor
                self.prices[price_name] = (match.status, factor)
                volume_name = f"{side}_volume_{level}_raw"
                volume_matches = [
                    item
                    for item in rules.matching(rules.volume_rules, self.market, symbol, trade_date)
                    if item.field_name == volume_name
                ]
                self.volumes[volume_name] = _status_and_rule(volume_matches)

    def _price(self, row: dict[str, Any], side: str, level: int) -> tuple[Decimal | None, str]:
        if self.book is None:
            return None, f"BOOK_{self.book_status}"
        if level > self.book.max_level:
            return None, "BOOK_LEVEL_OUT_OF_SCOPE"
        raw_name = f"{side}_price_{level}_raw"
        name = raw_name.removesuffix("_raw")
        status, factor = self.prices[raw_name]
        if status != "VERIFIED" or factor is None:
            return None, f"PRICE_PROFILE_{status}"
        if row[f"{name}_unit_status"] != "VERIFIED":
            return None, "DWD_PRICE_UNIT_UNVERIFIED"
        if row[f"{name}_parse_status"] != "VALID":
            return None, "INVALID_PRICE"
        raw = row[raw_name]
        if raw is not None and not isinstance(raw, str):
            return None, "INVALID_PRICE"
        normalized, parse_status = _parse_quote_decimal(raw, factor)
        actual = row[name]
        if (
            parse_status != "VALID"
            or normalized is None
            or not isinstance(actual, Decimal)
            or actual != normalized
        ):
            return None, "DWD_PRICE_MISMATCH"
        if raw is not None and Decimal(raw) in _UNCONFIRMED_SPECIAL_PRICES:
            return None, "SPECIAL_PRICE_UNCONFIRMED"
        if normalized < 0:
            return None, "NEGATIVE_PRICE"
        if normalized == 0 and self.book.zero_price == "MISSING":
            return None, "ZERO_PRICE_MISSING"
        return normalized, "OK"

    def _volume(
        self, row: dict[str, Any], side: str, level: int
    ) -> tuple[Decimal | None, str | None, str]:
        if self.book is None:
            return None, None, f"BOOK_{self.book_status}"
        raw_name = f"{side}_volume_{level}_raw"
        name = raw_name.removesuffix("_raw")
        status, rule = self.volumes[raw_name]
        if status != "VERIFIED" or rule is None or rule.scale_factor is None:
            return None, None, f"VOLUME_PROFILE_{status}"
        raw = row[raw_name]
        if raw is not None and not isinstance(raw, str):
            return None, None, "INVALID_VOLUME"
        unscaled, raw_status = _parse_quote_decimal(raw, _ONE)
        if (
            raw_status != "VALID"
            or row[f"{name}_numeric_parse_status"] != "VALID"
            or not isinstance(row[f"{name}_numeric_unscaled"], Decimal)
            or unscaled != row[f"{name}_numeric_unscaled"]
        ):
            return None, None, "INVALID_VOLUME"
        value, parse_status = _parse_quote_decimal(raw, rule.scale_factor)
        if parse_status != "VALID" or value is None:
            return None, None, "INVALID_VOLUME"
        if value < 0:
            return None, None, "NEGATIVE_VOLUME"
        if value == 0 and self.book.zero_volume == "MISSING":
            return None, None, "ZERO_VOLUME_MISSING"
        return value, rule.unit, "OK"

    def _depth(self, row: dict[str, Any], side: str) -> tuple[Decimal | None, str | None, str]:
        total = Decimal(0)
        unit = None
        previous = None
        try:
            with localcontext() as context:
                context.prec = 120
                for level in range(1, self.levels + 1):
                    price, price_status = self._price(row, side, level)
                    if price_status != "OK":
                        return None, None, price_status
                    if (
                        previous is not None
                        and price is not None
                        and (
                            (side == "bid" and price > previous)
                            or (side == "ask" and price < previous)
                        )
                    ):
                        return None, None, "LEVEL_ORDER_INCONSISTENT"
                    previous = price
                    volume, current_unit, status = self._volume(row, side, level)
                    if status != "OK" or volume is None:
                        return None, None, status
                    if unit is not None and unit != current_unit:
                        return None, None, "VOLUME_UNIT_MISMATCH"
                    unit = current_unit
                    total += volume
                return _rounded(total), unit, "OK"
        except (DecimalException, QuoteMetricError):
            return None, None, "ARITHMETIC_OVERFLOW"

    def calculate(self, row: dict[str, Any], *, quarantined: bool = False) -> dict[str, Any]:
        """Return one metric record, with explicit null reasons and source lineage."""
        if not isinstance(row, dict) or type(quarantined) is not bool:
            raise QuoteMetricError("Invalid row or quarantine flag")
        required = set(_SOURCE_FIELDS)
        for side in ("bid", "ask"):
            for level in range(1, self.levels + 1):
                price = f"{side}_price_{level}"
                volume = f"{side}_volume_{level}"
                required.update(
                    {
                        f"{price}_raw",
                        price,
                        f"{price}_unit_status",
                        f"{price}_parse_status",
                        f"{volume}_raw",
                        f"{volume}_numeric_unscaled",
                        f"{volume}_numeric_parse_status",
                    }
                )
        missing = required - row.keys()
        if missing:
            raise QuoteMetricError(f"DWD row is missing required fields: {sorted(missing)}")
        output = {name: row[name] for name in _SOURCE_FIELDS}
        output.update(
            levels=self.levels,
            quote_metric_rules_version=self.rules_version,
            price_unit=None,
            bid_depth_unit=None,
            ask_depth_unit=None,
            book_observation="NOT_EVALUATED",
        )
        for name in _METRICS:
            output[name] = None
            output[f"{name}_status"] = "NOT_EVALUATED"
        if quarantined:
            blocked = "QUARANTINED"
        elif row["identity_status"] != "VALID":
            blocked = "INVALID_IDENTITY"
        elif (
            row["symbol"] != self.symbol
            or row["market"] != self.market
            or row["trade_date_standard"] != self.trade_date
        ):
            raise QuoteMetricError("Valid DWD identity does not match the requested scope")
        elif (
            row["time_parse_status"] != "VALID"
            or not isinstance(row["event_time"], time)
            or row["event_time"].tzinfo is not None
        ):
            blocked = "INVALID_TIME"
        elif row["price_profile_version"] != self.price_profile_version:
            blocked = "PRICE_PROFILE_VERSION_MISMATCH"
        else:
            blocked = ""
        if blocked:
            for name in _METRICS:
                output[f"{name}_status"] = blocked
            return output
        bid, bid_status = self._price(row, "bid", 1)
        ask, ask_status = self._price(row, "ask", 1)
        for side in ("bid", "ask"):
            first = bid if side == "bid" else ask
            previous = first
            for level in range(2, self.levels + 1):
                current, status = self._price(row, side, level)
                if status != "OK" or previous is None or current is None:
                    break
                if (side == "bid" and current > previous) or (side == "ask" and current < previous):
                    if side == "bid":
                        bid, bid_status = None, "LEVEL_ORDER_INCONSISTENT"
                    else:
                        ask, ask_status = None, "LEVEL_ORDER_INCONSISTENT"
                    break
                previous = current
        output.update(
            best_bid=bid,
            best_bid_status=bid_status,
            best_ask=ask,
            best_ask_status=ask_status,
        )
        if self.book is not None and (bid is not None or ask is not None):
            output["price_unit"] = self.book.price_unit
        if bid_status != "OK" or ask_status != "OK" or bid is None or ask is None:
            reason = f"BID_{bid_status}" if bid_status != "OK" else f"ASK_{ask_status}"
            for name in ("spread", "mid_price", "relative_spread"):
                output[f"{name}_status"] = reason
        else:
            output["book_observation"] = "CROSSED" if bid > ask else "NOT_CROSSED"
            try:
                with localcontext() as context:
                    context.prec = 120
                    spread = _rounded(ask - bid)
                    exact_mid = (ask + bid) / 2
                    mid = _rounded(exact_mid)
                    output.update(
                        spread=spread, spread_status="OK", mid_price=mid, mid_price_status="OK"
                    )
                    if mid == 0:
                        output["relative_spread_status"] = (
                            "ZERO_DENOMINATOR" if exact_mid == 0 else "MID_ROUNDED_TO_ZERO"
                        )
                    else:
                        output["relative_spread"] = _rounded(spread / exact_mid)
                        output["relative_spread_status"] = "OK"
            except (DecimalException, QuoteMetricError):
                for name in ("spread", "mid_price", "relative_spread"):
                    output[name] = None
                    output[f"{name}_status"] = "ARITHMETIC_OVERFLOW"
        bid_depth, bid_unit, bid_depth_status = self._depth(row, "bid")
        ask_depth, ask_unit, ask_depth_status = self._depth(row, "ask")
        output.update(
            bid_depth=bid_depth,
            bid_depth_unit=bid_unit,
            bid_depth_status=bid_depth_status,
            ask_depth=ask_depth,
            ask_depth_unit=ask_unit,
            ask_depth_status=ask_depth_status,
        )
        if bid_depth_status != "OK" or ask_depth_status != "OK":
            output["depth_imbalance_status"] = (
                f"BID_{bid_depth_status}" if bid_depth_status != "OK" else f"ASK_{ask_depth_status}"
            )
        elif bid_unit != ask_unit:
            output["depth_imbalance_status"] = "VOLUME_UNIT_MISMATCH"
        else:
            try:
                with localcontext() as context:
                    context.prec = 120
                    assert bid_depth is not None and ask_depth is not None
                    denominator = bid_depth + ask_depth
                    if denominator == 0:
                        output["depth_imbalance_status"] = "ZERO_DENOMINATOR"
                    else:
                        output["depth_imbalance"] = _rounded((bid_depth - ask_depth) / denominator)
                        output["depth_imbalance_status"] = "OK"
            except (DecimalException, QuoteMetricError):
                output["depth_imbalance_status"] = "ARITHMETIC_OVERFLOW"
        return output
