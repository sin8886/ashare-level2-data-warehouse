import csv
import hashlib
import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest
import yaml

from ashare_warehouse.cli import main
from ashare_warehouse.ods.schema import load_ods_schema

PROJECT_ROOT = Path(__file__).resolve().parents[2]
MAPPING_PATH = PROJECT_ROOT / "configs" / "schema" / "field_mapping.yaml"
RUNTIME_PATH = PROJECT_ROOT / "configs" / "runtime.yaml"


@pytest.fixture
def ods_schema():
    return load_ods_schema(MAPPING_PATH)


def create_source_csv(tmp_path, dataset, filename=None):
    security_dir = tmp_path / "000001.SZ"
    security_dir.mkdir(parents=True, exist_ok=True)

    source_path = security_dir / (filename or dataset.source_file)
    header = [field.source_name for field in dataset.fields]

    rows = [
        [f"row1_{index}" for index in range(dataset.expected_column_count)],
        [f"row2_{index}" for index in range(dataset.expected_column_count)],
    ]

    with source_path.open("w", encoding="gb18030", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(header)
        writer.writerows(rows)

    return source_path


def build_cli_args(source_path, output_root):
    return [
        "ods",
        "convert",
        "--source",
        str(source_path),
        "--batch-id",
        "cli-test-batch",
        "--runtime-config",
        str(RUNTIME_PATH),
        "--mapping",
        str(MAPPING_PATH),
        "--output-root",
        str(output_root),
    ]


def test_cli_convert_success(tmp_path, ods_schema, capsys):
    dataset = ods_schema.datasets["tick_trade"]
    source_path = create_source_csv(tmp_path, dataset)
    original_hash = hashlib.sha256(source_path.read_bytes()).hexdigest()
    output_root = tmp_path / "ods"

    exit_code = main(build_cli_args(source_path, output_root))

    captured = capsys.readouterr()
    result = json.loads(captured.out)

    expected_output = (
        output_root / f"trade_date={ods_schema.trade_date}" / "tick_trade" / "000001.SZ.parquet"
    )

    assert exit_code == 0
    assert captured.err == ""
    assert result["status"] == "SUCCESS"
    assert result["security_code"] == "000001.SZ"
    assert result["data_type"] == "tick_trade"
    assert result["trade_date"] == ods_schema.trade_date
    assert result["rows"] == 2
    assert result["columns"] == dataset.expected_column_count
    assert result["sha256"] == original_hash
    assert result["batch_id"] == "cli-test-batch"
    assert Path(result["output"]) == expected_output
    assert expected_output.is_file()

    parquet_file = pq.ParquetFile(expected_output)
    assert parquet_file.metadata.num_rows == 2
    assert parquet_file.metadata.num_columns == dataset.expected_column_count

    assert hashlib.sha256(source_path.read_bytes()).hexdigest() == original_hash


def test_cli_refuses_to_overwrite_existing_output(
    tmp_path,
    ods_schema,
    capsys,
):
    dataset = ods_schema.datasets["tick_trade"]
    source_path = create_source_csv(tmp_path, dataset)
    output_root = tmp_path / "ods"

    first_exit_code = main(build_cli_args(source_path, output_root))
    assert first_exit_code == 0
    capsys.readouterr()

    output_path = (
        output_root / f"trade_date={ods_schema.trade_date}" / "tick_trade" / "000001.SZ.parquet"
    )
    original_output = output_path.read_bytes()

    second_exit_code = main(build_cli_args(source_path, output_root))

    captured = capsys.readouterr()

    assert second_exit_code == 1
    assert "already exists" in captured.err
    assert output_path.read_bytes() == original_output


def test_cli_rejects_unknown_source_filename(tmp_path, capsys):
    source_path = tmp_path / "000001.SZ" / "unknown.csv"
    source_path.parent.mkdir(parents=True)
    source_path.write_text("a,b,c\n1,2,3\n", encoding="utf-8")

    args = build_cli_args(source_path, tmp_path / "ods")
    exit_code = main(args)

    captured = capsys.readouterr()

    assert exit_code == 1
    assert "Cannot uniquely identify data type" in captured.err
    assert not (tmp_path / "ods").exists()


def test_cli_rejects_invalid_runtime_config(tmp_path, capsys):
    config = yaml.safe_load(RUNTIME_PATH.read_text(encoding="utf-8"))
    config["processing"]["workers"] = 2

    invalid_config = tmp_path / "invalid_runtime.yaml"
    invalid_config.write_text(
        yaml.safe_dump(config, sort_keys=False),
        encoding="utf-8",
    )

    source_path = tmp_path / "000001.SZ" / "逐笔成交.csv"
    source_path.parent.mkdir(parents=True)
    source_path.write_text("", encoding="utf-8")

    args = build_cli_args(source_path, tmp_path / "ods")
    args[args.index("--runtime-config") + 1] = str(invalid_config)

    exit_code = main(args)
    captured = capsys.readouterr()

    assert exit_code == 1
    assert "workers" in captured.err
    assert not (tmp_path / "ods").exists()


def test_cli_missing_required_arguments_returns_argparse_exit_code():
    with pytest.raises(SystemExit) as exc_info:
        main(["ods", "convert"])

    assert exc_info.value.code == 2
