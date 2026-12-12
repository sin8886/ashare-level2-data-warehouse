"""Evidence-scoped event, quantity and amount rules for trade metrics."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import yaml

from ashare_warehouse.dwd.quotes import PriceProfileError, _UniqueKeyLoader
from ashare_warehouse.dws.quote_metric_rules import (
    QuoteMetricRuleError,
    _date,
    _keys,
    _scope,
    _text,
    _unit,
)


class TradeMetricRuleError(ValueError):
    """Trade metric evidence or configuration is invalid."""


@dataclass(frozen=True, slots=True)
class TradeEvidence:
    reference: str
    market: str
    scope: str
    symbol: str | None
    effective_from: date
    effective_to: date
    data_type: str
    fields: tuple[str, ...]

    def __post_init__(self) -> None:
        _text(self.reference, "evidence.reference")
        _scope(self.market, self.scope, self.symbol, self.effective_from, self.effective_to)
        if self.data_type != "tick_trade":
            raise TradeMetricRuleError("evidence must be for tick_trade")
        if (
            not isinstance(self.fields, tuple)
            or not self.fields
            or any(not isinstance(item, str) or not item for item in self.fields)
            or len(set(self.fields)) != len(self.fields)
        ):
            raise TradeMetricRuleError("evidence fields must be unique non-empty strings")


def _validate_rule(rule: Any, fields: set[str]) -> None:
    _scope(rule.market, rule.scope, rule.symbol, rule.effective_from, rule.effective_to)
    if rule.validation_status not in ("VERIFIED", "UNCONFIRMED"):
        raise TradeMetricRuleError("invalid validation_status")
    evidence = rule.evidence
    if not isinstance(evidence, TradeEvidence):
        raise TradeMetricRuleError("trade rule requires TradeEvidence")
    evidence.__post_init__()
    if (
        evidence.market != rule.market
        or evidence.scope != rule.scope
        or evidence.symbol != rule.symbol
        or evidence.effective_from > rule.effective_from
        or evidence.effective_to < rule.effective_to
        or set(evidence.fields) != fields
    ):
        raise TradeMetricRuleError("evidence must cover the exact rule scope, dates and fields")


def _factor(value: Any, verified: bool) -> None:
    if value is None:
        if verified:
            raise TradeMetricRuleError("VERIFIED rule requires a scale factor")
        return
    if not isinstance(value, Decimal) or not value.is_finite() or value <= 0:
        raise TradeMetricRuleError("scale factor must be a finite positive Decimal")


def _zero(value: Any, verified: bool) -> None:
    if value not in (("VALID", "MISSING") if verified else ("VALID", "MISSING", None)):
        raise TradeMetricRuleError("zero policy must be VALID or MISSING")


@dataclass(frozen=True, slots=True)
class EventRule:
    market: str
    scope: str
    symbol: str | None
    effective_from: date
    effective_to: date
    validation_status: str
    field_name: str
    execution_values: tuple[str, ...]
    non_execution_values: tuple[str, ...]
    evidence: TradeEvidence

    def __post_init__(self) -> None:
        if self.field_name not in ("trade_code", "order_code", "bs_flag"):
            raise TradeMetricRuleError("event field must be an original trade flag")
        _validate_rule(self, {self.field_name})
        for values in (self.execution_values, self.non_execution_values):
            if not isinstance(values, tuple):
                raise TradeMetricRuleError("event values must be tuples")
            for value in values:
                _text(value, "event value")
            if len(set(values)) != len(values):
                raise TradeMetricRuleError("event values must be unique")
        if set(self.execution_values) & set(self.non_execution_values):
            raise TradeMetricRuleError("event value classifications overlap")
        if self.validation_status == "VERIFIED" and not self.execution_values:
            raise TradeMetricRuleError("VERIFIED event rule requires execution values")


@dataclass(frozen=True, slots=True)
class QuantityRule:
    market: str
    scope: str
    symbol: str | None
    effective_from: date
    effective_to: date
    validation_status: str
    field_name: str
    unit: str | None
    scale_factor: Decimal | None
    zero_quantity: str | None
    evidence: TradeEvidence

    def __post_init__(self) -> None:
        if self.field_name != "trade_quantity_raw":
            raise TradeMetricRuleError("quantity rule must cover trade_quantity_raw")
        _validate_rule(self, {self.field_name})
        verified = self.validation_status == "VERIFIED"
        _unit(self.unit, "quantity unit", verified)
        _factor(self.scale_factor, verified)
        _zero(self.zero_quantity, verified)


@dataclass(frozen=True, slots=True)
class AmountRule:
    market: str
    scope: str
    symbol: str | None
    effective_from: date
    effective_to: date
    validation_status: str
    formula: str | None
    price_unit: str | None
    quantity_unit: str | None
    amount_unit: str | None
    amount_factor: Decimal | None
    zero_price: str | None
    evidence: TradeEvidence

    def __post_init__(self) -> None:
        _validate_rule(self, {"trade_price_raw", "trade_quantity_raw"})
        verified = self.validation_status == "VERIFIED"
        if self.formula not in (("PRICE_X_QUANTITY",) if verified else ("PRICE_X_QUANTITY", None)):
            raise TradeMetricRuleError("amount formula must be PRICE_X_QUANTITY")
        for name in ("price_unit", "quantity_unit", "amount_unit"):
            _unit(getattr(self, name), name, verified)
        _factor(self.amount_factor, verified)
        _zero(self.zero_price, verified)


@dataclass(frozen=True, slots=True)
class TradeMetricRules:
    rules_version: str
    event_rules: tuple[EventRule, ...]
    quantity_rules: tuple[QuantityRule, ...]
    amount_rules: tuple[AmountRule, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.rules_version, str) or not re.fullmatch(
            r"[0-9]+\.[0-9]+\.[0-9]+", self.rules_version
        ):
            raise TradeMetricRuleError("rules_version must use MAJOR.MINOR.PATCH")
        for rules, expected in (
            (self.event_rules, EventRule),
            (self.quantity_rules, QuantityRule),
            (self.amount_rules, AmountRule),
        ):
            if not isinstance(rules, tuple):
                raise TradeMetricRuleError("trade rules must be tuples")
            for rule in rules:
                if not isinstance(rule, expected):
                    raise TradeMetricRuleError("invalid trade rule")
                rule.__post_init__()

    def matching(self, rules: tuple[Any, ...], market: str, symbol: str, day: date) -> list[Any]:
        self.__post_init__()
        _scope(market, "SECURITY", symbol, day, day)
        return [
            item
            for item in rules
            if item.market == market
            and (item.scope == "MARKET" or item.symbol == symbol)
            and item.effective_from <= day <= item.effective_to
        ]


_COMMON = {"market", "scope", "symbol", "effective_from", "effective_to"}
_EVIDENCE = _COMMON | {"reference", "data_type", "fields"}
_EVENT = _COMMON | {
    "validation_status", "field_name", "execution_values", "non_execution_values", "evidence"
}
_QUANTITY = _COMMON | {
    "validation_status", "field_name", "unit", "scale_factor", "zero_quantity", "evidence"
}
_AMOUNT = _COMMON | {
    "validation_status", "formula", "price_unit", "quantity_unit", "amount_unit",
    "amount_factor", "zero_price", "evidence",
}


def _parse_scope(value: dict[str, Any]) -> dict[str, Any]:
    result = dict(value)
    result["effective_from"] = _date(result["effective_from"], "effective_from")
    result["effective_to"] = _date(result["effective_to"], "effective_to")
    return result


def _evidence(value: Any) -> TradeEvidence:
    parsed = _parse_scope(_keys(value, _EVIDENCE, "trade evidence"))
    if not isinstance(parsed["fields"], list):
        raise TradeMetricRuleError("evidence.fields must be a list")
    parsed["fields"] = tuple(parsed["fields"])
    return TradeEvidence(**parsed)


def _parse_factor(value: Any) -> Decimal | None:
    if value is None:
        return None
    try:
        return Decimal(_text(value, "scale factor"))
    except InvalidOperation as exc:
        raise TradeMetricRuleError("scale factor must be a decimal string") from exc


def load_trade_metric_rules(path: str | Path) -> TradeMetricRules:
    """Load strict rules; no unconfigured semantic scope is admitted."""
    try:
        with Path(path).open(encoding="utf-8") as file:
            root = _keys(
                yaml.load(file, Loader=_UniqueKeyLoader),
                {"rules_version", "event_rules", "quantity_rules", "amount_rules"},
                "trade metric rules",
            )
        for name in ("event_rules", "quantity_rules", "amount_rules"):
            if not isinstance(root[name], list):
                raise TradeMetricRuleError(f"{name} must be a list")
        events = []
        quantities = []
        amounts = []
        for value in root["event_rules"]:
            item = _parse_scope(_keys(value, _EVENT, "event rule"))
            item["evidence"] = _evidence(item["evidence"])
            for name in ("execution_values", "non_execution_values"):
                if not isinstance(item[name], list):
                    raise TradeMetricRuleError(f"{name} must be a list")
                item[name] = tuple(item[name])
            events.append(EventRule(**item))
        for value in root["quantity_rules"]:
            item = _parse_scope(_keys(value, _QUANTITY, "quantity rule"))
            item["evidence"] = _evidence(item["evidence"])
            item["scale_factor"] = _parse_factor(item["scale_factor"])
            quantities.append(QuantityRule(**item))
        for value in root["amount_rules"]:
            item = _parse_scope(_keys(value, _AMOUNT, "amount rule"))
            item["evidence"] = _evidence(item["evidence"])
            item["amount_factor"] = _parse_factor(item["amount_factor"])
            amounts.append(AmountRule(**item))
        return TradeMetricRules(
            root["rules_version"], tuple(events), tuple(quantities), tuple(amounts)
        )
    except (OSError, UnicodeError, yaml.YAMLError, PriceProfileError, QuoteMetricRuleError) as exc:
        raise TradeMetricRuleError(f"Invalid trade metric rules: {exc}") from exc
