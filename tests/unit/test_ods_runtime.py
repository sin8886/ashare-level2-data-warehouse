from pathlib import Path

import pytest
import yaml

from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.runtime import (
    RuntimeConfigError,
    load_runtime_config,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RUNTIME_PATH = PROJECT_ROOT / "configs" / "runtime.yaml"


def write_config(tmp_path, config):
    path = tmp_path / "runtime.yaml"
    path.write_text(
        yaml.safe_dump(config, sort_keys=False),
        encoding="utf-8",
    )
    return path


def read_default_config():
    return yaml.safe_load(RUNTIME_PATH.read_text(encoding="utf-8"))


def test_load_valid_runtime_config():
    config = load_runtime_config(RUNTIME_PATH)

    assert config == OdsConversionConfig(
        encoding="gb18030",
        batch_size_rows=50000,
        compression="zstd",
        row_group_size=50000,
        csv_parser="python_csv",
    )


def test_missing_runtime_file_is_rejected(tmp_path):
    with pytest.raises(RuntimeConfigError, match="Cannot load runtime"):
        load_runtime_config(tmp_path / "missing.yaml")


def test_invalid_yaml_is_rejected(tmp_path):
    path = tmp_path / "invalid.yaml"
    path.write_text("input: [invalid yaml", encoding="utf-8")

    with pytest.raises(RuntimeConfigError, match="Cannot load runtime"):
        load_runtime_config(path)


def test_non_mapping_root_is_rejected(tmp_path):
    path = write_config(tmp_path, ["invalid", "root"])

    with pytest.raises(RuntimeConfigError, match="must be a YAML mapping"):
        load_runtime_config(path)


@pytest.mark.parametrize(
    ("section", "key"),
    [
        ("input", "encoding"),
        ("input", "parser"),
        ("input", "streaming"),
        ("input", "raw_data_read_only"),
        ("processing", "batch_size_rows"),
        ("processing", "workers"),
        ("output", "format"),
        ("output", "compression"),
        ("output", "row_group_size"),
    ],
)
def test_missing_required_config_value_is_rejected(tmp_path, section, key):
    config = read_default_config()
    del config[section][key]
    path = write_config(tmp_path, config)

    with pytest.raises(RuntimeConfigError, match="Missing required"):
        load_runtime_config(path)


@pytest.mark.parametrize(
    ("section", "key", "value", "error"),
    [
        ("input", "encoding", "", "input.encoding"),
        ("input", "parser", "polars", "input.parser"),
        ("input", "streaming", False, "input.streaming"),
        ("input", "raw_data_read_only", False, "input.raw_data_read_only"),
        ("processing", "batch_size_rows", 0, "batch_size_rows"),
        ("processing", "batch_size_rows", True, "batch_size_rows"),
        ("processing", "workers", 2, "processing.workers"),
        ("processing", "workers", True, "processing.workers"),
        ("output", "format", "csv", "output.format"),
        ("output", "compression", "", "output.compression"),
        ("output", "row_group_size", -1, "row_group_size"),
        ("output", "row_group_size", True, "row_group_size"),
    ],
)
def test_invalid_runtime_values_are_rejected(
    tmp_path,
    section,
    key,
    value,
    error,
):
    config = read_default_config()
    config[section][key] = value
    path = write_config(tmp_path, config)

    with pytest.raises(RuntimeConfigError, match=error):
        load_runtime_config(path)
