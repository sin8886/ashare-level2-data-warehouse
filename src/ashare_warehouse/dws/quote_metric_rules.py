"""Strict, evidence-scoped admission rules for quote metrics."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import yaml

from ashare_warehouse.dwd.quotes import PriceProfileError, _UniqueKeyLoader


class QuoteMetricRuleError(ValueError):
    """A quote metric rule or its evidence is invalid."""


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise QuoteMetricRuleError(f"{name} must be a non-empty string without outer whitespace")
    return value


def _scope(market: Any, scope: Any, symbol: Any, start: Any, end: Any) -> None:
    if not isinstance(market, str) or not re.fullmatch(r"[A-Z]{2,8}", market):
        raise QuoteMetricRuleError("market must be an uppercase market code")
    if scope == "MARKET":
        if symbol is not None:
            raise QuoteMetricRuleError("MARKET scope cannot have a symbol")
    elif scope == "SECURITY":
        if (
            not isinstance(symbol, str)
            or not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol)
            or symbol.rsplit(".", 1)[1] != market
        ):
            raise QuoteMetricRuleError("SECURITY scope requires a symbol in the market")
    else:
        raise QuoteMetricRuleError("scope must be MARKET or SECURITY")
    if type(start) is not date or type(end) is not date or start > end:
        raise QuoteMetricRuleError("effective dates must be valid and ordered")


def _date(value: Any, name: str) -> date:
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{8}", value):
        raise QuoteMetricRuleError(f"{name} must be a quoted YYYYMMDD string")
    try:
        return date(int(value[:4]), int(value[4:6]), int(value[6:]))
    except ValueError as exc:
        raise QuoteMetricRuleError(f"{name} must be a valid date") from exc


def _keys(value: Any, expected: set[str], context: str) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != expected:
        raise QuoteMetricRuleError(f"{context} must contain exactly {sorted(expected)}")
    return value


@dataclass(frozen=True, slots=True)
class MetricEvidence:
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
        if self.data_type != "market_snapshot":
            raise QuoteMetricRuleError("evidence must be for market_snapshot")
        if (
            not isinstance(self.fields, tuple)
            or not self.fields
            or any(not isinstance(field, str) or not field for field in self.fields)
            or len(set(self.fields)) != len(self.fields)
        ):
            raise QuoteMetricRuleError("evidence fields must be unique non-empty strings")


def _evidence_covers(rule: Any, expected_fields: set[str]) -> None:
    evidence = rule.evidence
    if not isinstance(evidence, MetricEvidence):
        raise QuoteMetricRuleError("rule requires MetricEvidence")
    evidence.__post_init__()
    if (
        evidence.market != rule.market
        or evidence.scope != rule.scope
        or evidence.symbol != rule.symbol
        or evidence.effective_from > rule.effective_from
        or evidence.effective_to < rule.effective_to
        or set(evidence.fields) != expected_fields
    ):
        raise QuoteMetricRuleError("evidence must cover the exact rule scope, dates and fields")


def _unit(value: Any, name: str, verified: bool) -> None:
    if value is None and not verified:
        return
    if not isinstance(value, str) or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,31}", value):
        raise QuoteMetricRuleError(f"{name} must be an uppercase unit identifier")


@dataclass(frozen=True, slots=True)
class BookRule:
    market: str
    scope: str
    symbol: str | None
    effective_from: date
    effective_to: date
    validation_status: str
    max_level: int
    level_order: str | None
    price_unit: str | None
    zero_price: str | None
    zero_volume: str | None
    evidence: MetricEvidence

    def __post_init__(self) -> None:
        _scope(self.market, self.scope, self.symbol, self.effective_from, self.effective_to)
        if self.validation_status not in ("VERIFIED", "UNCONFIRMED"):
            raise QuoteMetricRuleError("invalid book validation_status")
        if type(self.max_level) is not int or not 1 <= self.max_level <= 10:
            raise QuoteMetricRuleError("max_level must be an integer from 1 to 10")
        verified = self.validation_status == "VERIFIED"
        if self.level_order not in (("LEVEL_1_BEST",) if verified else ("LEVEL_1_BEST", None)):
            raise QuoteMetricRuleError("level_order must explicitly confirm LEVEL_1_BEST")
        for value in (self.zero_price, self.zero_volume):
            if value not in (("VALID", "MISSING") if verified else ("VALID", "MISSING", None)):
                raise QuoteMetricRuleError("zero policy must be VALID or MISSING")
        _unit(self.price_unit, "price_unit", verified)
        fields = {
            f"{side}_{kind}_{level}_raw"
            for side in ("bid", "ask")
            for kind in ("price", "volume")
            for level in range(1, self.max_level + 1)
        }
        _evidence_covers(self, fields)


@dataclass(frozen=True, slots=True)
class VolumeRule:
    market: str
    scope: str
    symbol: str | None
    effective_from: date
    effective_to: date
    field_name: str
    validation_status: str
    unit: str | None
    scale_factor: Decimal | None
    evidence: MetricEvidence

    def __post_init__(self) -> None:
        _scope(self.market, self.scope, self.symbol, self.effective_from, self.effective_to)
        if not isinstance(self.field_name, str) or not re.fullmatch(
            r"(bid|ask)_volume_([1-9]|10)_raw", self.field_name
        ):
            raise QuoteMetricRuleError("volume field must identify a quote side and level")
        if self.validation_status not in ("VERIFIED", "UNCONFIRMED"):
            raise QuoteMetricRuleError("invalid volume validation_status")
        verified = self.validation_status == "VERIFIED"
        _unit(self.unit, "volume unit", verified)
        if self.scale_factor is not None and (
            not isinstance(self.scale_factor, Decimal)
            or not self.scale_factor.is_finite()
            or self.scale_factor <= 0
        ):
            raise QuoteMetricRuleError("volume scale_factor must be a finite positive Decimal")
        if verified and self.scale_factor is None:
            raise QuoteMetricRuleError("VERIFIED volume requires a scale_factor")
        _evidence_covers(self, {self.field_name})


@dataclass(frozen=True, slots=True)
class QuoteMetricRules:
    rules_version: str
    book_rules: tuple[BookRule, ...]
    volume_rules: tuple[VolumeRule, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.rules_version, str) or not re.fullmatch(
            r"[0-9]+\.[0-9]+\.[0-9]+", self.rules_version
        ):
            raise QuoteMetricRuleError("rules_version must use MAJOR.MINOR.PATCH")
        if not isinstance(self.book_rules, tuple) or not isinstance(self.volume_rules, tuple):
            raise QuoteMetricRuleError("rules must be tuples")
        for rule in self.book_rules:
            if not isinstance(rule, BookRule):
                raise QuoteMetricRuleError("invalid book rule")
            rule.__post_init__()
        for rule in self.volume_rules:
            if not isinstance(rule, VolumeRule):
                raise QuoteMetricRuleError("invalid volume rule")
            rule.__post_init__()

    def matching(self, rules: tuple[Any, ...], market: str, symbol: str, day: date) -> list[Any]:
        self.__post_init__()
        _scope(market, "SECURITY", symbol, day, day)
        return [
            rule
            for rule in rules
            if rule.market == market
            and (rule.scope == "MARKET" or rule.symbol == symbol)
            and rule.effective_from <= day <= rule.effective_to
        ]


_COMMON = {"market", "scope", "symbol", "effective_from", "effective_to"}
_EVIDENCE = _COMMON | {"reference", "data_type", "fields"}
_BOOK = _COMMON | {
    "validation_status",
    "max_level",
    "level_order",
    "price_unit",
    "zero_price",
    "zero_volume",
    "evidence",
}
_VOLUME = _COMMON | {"field_name", "validation_status", "unit", "scale_factor", "evidence"}


def _parse_scope(item: dict[str, Any]) -> dict[str, Any]:
    result = dict(item)
    result["effective_from"] = _date(result["effective_from"], "effective_from")
    result["effective_to"] = _date(result["effective_to"], "effective_to")
    return result


def _parse_evidence(value: Any) -> MetricEvidence:
    parsed = _parse_scope(_keys(value, _EVIDENCE, "evidence"))
    if not isinstance(parsed["fields"], list):
        raise QuoteMetricRuleError("evidence.fields must be a list")
    parsed["fields"] = tuple(parsed["fields"])
    return MetricEvidence(**parsed)


def load_quote_metric_rules(path: str | Path) -> QuoteMetricRules:
    """Read rules without assigning validation to any unconfigured scope."""
    try:
        with Path(path).open(encoding="utf-8") as file:
            root = _keys(
                yaml.load(file, Loader=_UniqueKeyLoader),
                {"rules_version", "book_rules", "volume_rules"},
                "quote metric rules",
            )
        if not isinstance(root["book_rules"], list) or not isinstance(root["volume_rules"], list):
            raise QuoteMetricRuleError("book_rules and volume_rules must be lists")
        books = []
        volumes = []
        for value in root["book_rules"]:
            item = _parse_scope(_keys(value, _BOOK, "book rule"))
            item["evidence"] = _parse_evidence(item["evidence"])
            books.append(BookRule(**item))
        for value in root["volume_rules"]:
            item = _parse_scope(_keys(value, _VOLUME, "volume rule"))
            item["evidence"] = _parse_evidence(item["evidence"])
            if item["scale_factor"] is not None:
                try:
                    item["scale_factor"] = Decimal(_text(item["scale_factor"], "scale_factor"))
                except InvalidOperation as exc:
                    raise QuoteMetricRuleError("scale_factor must be a decimal string") from exc
            volumes.append(VolumeRule(**item))
        return QuoteMetricRules(root["rules_version"], tuple(books), tuple(volumes))
    except (OSError, UnicodeError, yaml.YAMLError) as exc:
        raise QuoteMetricRuleError(f"Unable to load quote metric rules: {path}") from exc
    except PriceProfileError as exc:
        raise QuoteMetricRuleError(f"Invalid quote metric rules: {exc}") from exc
