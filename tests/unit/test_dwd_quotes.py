from copy import deepcopy
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
import yaml

from ashare_warehouse.dwd.quotes import (
    PriceEvidence,
    PriceProfile,
    PriceProfileError,
    PriceProfiles,
    load_price_profiles,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PRICE_PROFILES_PATH = PROJECT_ROOT / "configs" / "schema" / "price_profiles.yaml"
SCOPE = {
    "market": "SZ",
    "symbol": "000001.SZ",
    "data_type": "market_snapshot",
    "field_name": "last_price_raw",
    "trade_date": "20261030",
}


@pytest.fixture
def rule():
    return {
        "market": "SZ",
        "data_type": "market_snapshot",
        "field_name": "last_price_raw",
        "scope": "SECURITY",
        "symbol": "000001.SZ",
        "effective_from": "20261001",
        "effective_to": "20261031",
        "scale_factor": "0.5",
        "validation_status": "VERIFIED",
        "evidence": {
            "reference": "synthetic test evidence",
            "scope": "SECURITY",
            "market": "SZ",
            "symbol": "000001.SZ",
            "data_type": "market_snapshot",
            "field_name": "last_price_raw",
            "effective_from": "20260101",
            "effective_to": "20261231",
        },
    }


@pytest.fixture
def direct_rule():
    evidence = PriceEvidence(
        reference="synthetic test evidence",
        scope="SECURITY",
        market="SZ",
        symbol="000001.SZ",
        data_type="market_snapshot",
        field_name="last_price_raw",
        effective_from=date(2026, 1, 1),
        effective_to=date(2026, 12, 31),
    )
    return {
        "market": "SZ",
        "data_type": "market_snapshot",
        "field_name": "last_price_raw",
        "scope": "SECURITY",
        "symbol": "000001.SZ",
        "effective_from": date(2026, 10, 1),
        "effective_to": date(2026, 10, 31),
        "scale_factor": Decimal("0.5"),
        "validation_status": "VERIFIED",
        "evidence": evidence,
    }


def write_config(tmp_path, rules, version="1.0.0"):
    path = tmp_path / "profiles.yaml"
    path.write_text(
        yaml.safe_dump({"profile_version": version, "profiles": rules}),
        encoding="utf-8",
    )
    return path


def test_repository_config_does_not_authorize_prices():
    profiles = load_price_profiles(PRICE_PROFILES_PATH)
    result = profiles.match(**SCOPE)

    assert result.status == "NO_MATCH"
    assert result.validation_status == "UNCONFIRMED"
    assert result.match_count == 0
    assert not hasattr(result, "scale_factor")
    assert not hasattr(result, "profiles")
    with pytest.raises(PriceProfileError, match="NO_MATCH"):
        profiles.require_core_metric_profile(**SCOPE)


def test_verified_profile_matches_and_passes_unit_gate(tmp_path, rule):
    profiles = load_price_profiles(write_config(tmp_path, [rule]))

    result = profiles.require_core_metric_profile(**SCOPE)

    assert result.profile_version == "1.0.0"
    assert result.scale_factor == Decimal("0.5")
    assert result.symbol == "000001.SZ"
    assert result.evidence.reference == "synthetic test evidence"
    match = profiles.match(**SCOPE)
    assert match.status == "VERIFIED"
    assert not hasattr(match, "scale_factor")
    assert not hasattr(match, "profiles")


@pytest.mark.parametrize(
    "scope_change",
    [
        {"market": "SH", "symbol": "600000.SH"},
        {"field_name": "ask_price_1_raw"},
        {"trade_date": "20260930"},
        {"trade_date": "20261101"},
    ],
)
def test_nonmatching_scope_is_unconfirmed_and_blocked(tmp_path, rule, scope_change):
    profiles = load_price_profiles(write_config(tmp_path, [rule]))
    scope = {**SCOPE, **scope_change}

    result = profiles.match(**scope)
    assert result.status == "NO_MATCH"
    assert result.validation_status == "UNCONFIRMED"
    with pytest.raises(PriceProfileError, match="NO_MATCH"):
        profiles.require_core_metric_profile(**scope)


@pytest.mark.parametrize("factor", [None, "0.5"])
def test_unconfirmed_profile_is_blocked_even_with_factor(tmp_path, rule, factor):
    rule.update(validation_status="UNCONFIRMED", scale_factor=factor)
    profiles = load_price_profiles(write_config(tmp_path, [rule]))

    result = profiles.match(**SCOPE)
    assert result.status == "UNCONFIRMED"
    assert result.validation_status == "UNCONFIRMED"
    assert not hasattr(result, "scale_factor")
    assert not hasattr(result, "profiles")
    with pytest.raises(PriceProfileError, match="UNCONFIRMED"):
        profiles.require_core_metric_profile(**SCOPE)


def test_overlapping_profiles_conflict_even_if_only_one_is_verified(tmp_path, rule):
    other = {**rule, "validation_status": "UNCONFIRMED", "scale_factor": None}
    profiles = load_price_profiles(write_config(tmp_path, [rule, other]))

    result = profiles.match(**SCOPE)
    assert result.status == "CONFLICT"
    assert result.validation_status == "UNCONFIRMED"
    assert result.match_count == 2
    assert not hasattr(result, "scale_factor")
    assert not hasattr(result, "profiles")
    with pytest.raises(PriceProfileError, match="CONFLICT"):
        profiles.require_core_metric_profile(**SCOPE)


@pytest.mark.parametrize(
    ("trade_date", "expected"),
    [
        ("20260930", "NO_MATCH"),
        ("20261001", "VERIFIED"),
        ("20261031", "CONFLICT"),
        ("20261101", "VERIFIED"),
        ("20261102", "NO_MATCH"),
    ],
)
def test_inclusive_date_boundaries_and_shared_endpoint(tmp_path, rule, trade_date, expected):
    other = {**rule, "effective_from": "20261031", "effective_to": "20261101"}
    profiles = load_price_profiles(write_config(tmp_path, [rule, other]))

    result = profiles.match(**{**SCOPE, "trade_date": trade_date})
    assert result.status == expected


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("market", ""),
        ("market", "sz"),
        ("data_type", "tick_trade"),
        ("field_name", "trade_volume_raw"),
        ("field_name", "ask_price_11_raw"),
        ("effective_from", "2026-10-01"),
        ("effective_from", "20260230"),
        ("effective_to", "20260930"),
        ("scale_factor", 0.5),
        ("scale_factor", "0"),
        ("scale_factor", "-1"),
        ("scale_factor", "NaN"),
        ("scale_factor", "Infinity"),
        ("scale_factor", "not-a-number"),
        ("scale_factor", None),
        ("validation_status", "UNKNOWN"),
        ("evidence", ""),
    ],
)
def test_invalid_rule_is_rejected(tmp_path, rule, field, value):
    rule[field] = value
    with pytest.raises(PriceProfileError):
        load_price_profiles(write_config(tmp_path, [rule]))


@pytest.mark.parametrize("change", ["missing", "unknown"])
def test_missing_or_unknown_rule_key_is_rejected(tmp_path, rule, change):
    if change == "missing":
        del rule["evidence"]
    else:
        rule["evidnce"] = "typo"
    with pytest.raises(PriceProfileError):
        load_price_profiles(write_config(tmp_path, [rule]))


@pytest.mark.parametrize("version", ["1.0", "v1.0.0", "", 1])
def test_invalid_profile_version_is_rejected(tmp_path, version):
    with pytest.raises(PriceProfileError):
        load_price_profiles(write_config(tmp_path, [], version))


@pytest.mark.parametrize(
    "content",
    [
        "profile_version: '1.0.0'\nprofiles: []\nprofiles: []\n",
        "profile_version: '1.0.0'\nprofiles: null\n",
        "profile_version: '1.0.0'\nprofiles: []\nextra: true\n",
        "profile_version: [\n",
    ],
)
def test_invalid_configuration_structure_is_rejected(tmp_path, content):
    path = tmp_path / "invalid.yaml"
    path.write_text(content, encoding="utf-8")
    with pytest.raises(PriceProfileError):
        load_price_profiles(path)


def test_duplicate_rule_keys_are_rejected(tmp_path, rule):
    content = yaml.safe_dump({"profile_version": "1.0.0", "profiles": [rule]})
    content += "  validation_status: UNCONFIRMED\n"
    path = tmp_path / "duplicate.yaml"
    path.write_text(content, encoding="utf-8")
    with pytest.raises(PriceProfileError, match="Duplicate configuration key"):
        load_price_profiles(path)


@pytest.mark.parametrize(
    "scope_change",
    [
        {"market": ""},
        {"data_type": "tick_order"},
        {"field_name": "trade_amount_raw"},
        {"trade_date": "20260229"},
        {"trade_date": 20261030},
        {"symbol": ""},
        {"symbol": "600000.SH"},
    ],
)
def test_invalid_match_input_raises_instead_of_silent_fallback(tmp_path, rule, scope_change):
    profiles = load_price_profiles(write_config(tmp_path, [deepcopy(rule)]))
    with pytest.raises(PriceProfileError):
        profiles.match(**{**SCOPE, **scope_change})


def test_missing_config_is_rejected(tmp_path):
    with pytest.raises(PriceProfileError, match="Unable to load"):
        load_price_profiles(tmp_path / "missing.yaml")


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("scale_factor", None),
        ("scale_factor", Decimal("NaN")),
        ("scale_factor", Decimal("-1")),
        ("scale_factor", "0.5"),
        ("validation_status", "UNKNOWN"),
        ("evidence", ""),
        ("scope", "MARKET"),
        ("symbol", "000002.SZ"),
        ("effective_from", "20261001"),
        ("effective_to", date(2025, 1, 1)),
    ],
)
def test_direct_profile_construction_rejects_invalid_values(direct_rule, field, value):
    direct_rule[field] = value
    with pytest.raises(PriceProfileError):
        PriceProfile(**direct_rule)


@pytest.mark.parametrize("version,entries", [("invalid", ()), ("1.0.0", []), ("1.0.0", (None,))])
def test_direct_profiles_construction_rejects_invalid_values(version, entries):
    with pytest.raises(PriceProfileError):
        PriceProfiles(profile_version=version, profiles=entries)


def test_direct_unconfirmed_profile_with_factor_does_not_expose_it(direct_rule):
    direct_rule["validation_status"] = "UNCONFIRMED"
    profile = PriceProfile(**direct_rule)
    profiles = PriceProfiles(profile_version="1.0.0", profiles=(profile,))

    assert not hasattr(profile, "scale_factor")
    assert "0.5" not in repr(profile)
    result = profiles.match(**SCOPE)
    assert result.status == "UNCONFIRMED"
    assert not hasattr(result, "scale_factor")
    assert not hasattr(result, "profiles")
    with pytest.raises(PriceProfileError, match="UNCONFIRMED"):
        profiles.require_core_metric_profile(**SCOPE)


def test_admission_revalidates_profiles(direct_rule):
    profile = PriceProfile(**direct_rule)
    profiles = PriceProfiles(profile_version="1.0.0", profiles=(profile,))
    object.__setattr__(profile, "_scale_factor", None)

    with pytest.raises(PriceProfileError, match="requires a scale_factor"):
        profiles.require_core_metric_profile(**SCOPE)
    with pytest.raises(PriceProfileError, match="requires a scale_factor"):
        PriceProfiles(profile_version="1.0.0", profiles=(profile,))


def test_admission_revalidates_evidence(direct_rule):
    profile = PriceProfile(**direct_rule)
    profiles = PriceProfiles(profile_version="1.0.0", profiles=(profile,))
    object.__setattr__(profile.evidence, "reference", "")
    with pytest.raises(PriceProfileError, match="evidence.reference"):
        profiles.require_core_metric_profile(**SCOPE)


def test_admission_revalidates_version(direct_rule):
    profile = PriceProfile(**direct_rule)
    profiles = PriceProfiles(profile_version="1.0.0", profiles=(profile,))
    object.__setattr__(profiles, "profile_version", "invalid")
    with pytest.raises(PriceProfileError, match="profile_version"):
        profiles.require_core_metric_profile(**SCOPE)


def test_security_scope_does_not_authorize_another_security(tmp_path, rule):
    profiles = load_price_profiles(write_config(tmp_path, [rule]))
    other_scope = {**SCOPE, "symbol": "000002.SZ"}

    assert profiles.require_core_metric_profile(**SCOPE).scale_factor == Decimal("0.5")
    result = profiles.match(**other_scope)
    assert result.status == "NO_MATCH"
    assert not hasattr(result, "scale_factor")
    with pytest.raises(PriceProfileError, match="NO_MATCH"):
        profiles.require_core_metric_profile(**other_scope)


def test_market_scope_requires_explicit_matching_market_evidence(tmp_path, rule):
    rule.update(scope="MARKET", symbol=None)
    with pytest.raises(PriceProfileError, match="Evidence scope"):
        load_price_profiles(write_config(tmp_path, [rule]))

    rule["evidence"].update(scope="MARKET", symbol=None)
    profiles = load_price_profiles(write_config(tmp_path, [rule]))
    result = profiles.require_core_metric_profile(**{**SCOPE, "symbol": "000002.SZ"})
    assert result.scale_factor == Decimal("0.5")
    assert result.evidence.scope == "MARKET"


@pytest.mark.parametrize("change", ["missing", "unknown"])
def test_evidence_structure_must_be_explicit(tmp_path, rule, change):
    if change == "missing":
        del rule["evidence"]["scope"]
    else:
        rule["evidence"]["unknown"] = "value"
    with pytest.raises(PriceProfileError):
        load_price_profiles(write_config(tmp_path, [rule]))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("market", "SH"),
        ("scope", "MARKET"),
        ("symbol", "000002.SZ"),
        ("field_name", "high_price_raw"),
        ("effective_from", "20261002"),
        ("effective_to", "20261030"),
        ("reference", ""),
    ],
)
def test_evidence_must_cover_profile(tmp_path, rule, field, value):
    rule["evidence"][field] = value
    with pytest.raises(PriceProfileError):
        load_price_profiles(write_config(tmp_path, [rule]))


def test_market_and_security_overlap_is_a_conflict(tmp_path, rule):
    market_rule = deepcopy(rule)
    market_rule.update(scope="MARKET", symbol=None)
    market_rule["evidence"].update(scope="MARKET", symbol=None)
    profiles = load_price_profiles(write_config(tmp_path, [rule, market_rule]))

    assert profiles.match(**SCOPE).status == "CONFLICT"
    with pytest.raises(PriceProfileError, match="CONFLICT"):
        profiles.require_core_metric_profile(**SCOPE)
    assert profiles.match(**{**SCOPE, "symbol": "000002.SZ"}).status == "VERIFIED"
