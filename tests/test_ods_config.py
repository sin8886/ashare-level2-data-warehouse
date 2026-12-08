"""Tests for ODS conversion configuration."""

from dataclasses import FrozenInstanceError

import pytest

from ashare_warehouse.ods.config import OdsConversionConfig


def test_default_config() -> None:
    config = OdsConversionConfig()

    assert config.encoding == "gb18030"
    assert config.batch_size_rows == 50_000
    assert config.compression == "zstd"
    assert config.row_group_size == 50_000
    assert config.csv_parser == "python_csv"


def test_custom_config() -> None:
    config = OdsConversionConfig(
        encoding="gb18030",
        batch_size_rows=10_000,
        compression="zstd",
        row_group_size=20_000,
    )

    assert config.batch_size_rows == 10_000
    assert config.row_group_size == 20_000


@pytest.mark.parametrize(
    "field_name",
    ["batch_size_rows", "row_group_size"],
)
@pytest.mark.parametrize("value", [0, -1, True, 1.5, "50000"])
def test_invalid_positive_integer_fields(
    field_name: str,
    value: object,
) -> None:
    with pytest.raises(ValueError):
        OdsConversionConfig(**{field_name: value})


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("encoding", ""),
        ("encoding", "   "),
        ("compression", ""),
        ("compression", "   "),
        ("csv_parser", "pandas"),
    ],
)
def test_invalid_string_config(field_name: str, value: str) -> None:
    with pytest.raises(ValueError):
        OdsConversionConfig(**{field_name: value})


def test_config_is_immutable() -> None:
    config = OdsConversionConfig()

    with pytest.raises(FrozenInstanceError):
        config.batch_size_rows = 1000  # type: ignore[misc]
