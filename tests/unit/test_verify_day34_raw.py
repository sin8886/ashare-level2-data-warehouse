import csv
import hashlib
import importlib.util
import json
import sqlite3
from datetime import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "verify_day34_raw", ROOT / "scripts" / "verify_day34_raw.py"
)
assert SPEC is not None and SPEC.loader is not None
verify = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(verify)


def _hash(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def raw_scope(tmp_path):
    root = tmp_path / "pipeline"
    data = tmp_path / "raw"
    symbol = "000001.SZ"
    source = data / symbol / "source.csv"
    source.parent.mkdir(parents=True)
    with source.open("w", encoding="gb18030", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["raw", "time", ""])
        writer.writerows([
            ["first", "93000000", ""],
            ["multi\nline", "93000001", ""],
            ["third", "93000002", ""],
        ])
    mapping = tmp_path / "mapping.yaml"
    mapping.write_text(
        yaml.safe_dump(
            {
                "datasets": {
                    "tick_trade": {
                        "source_file": "source.csv",
                        "fields": [
                            {"source": "raw", "target": "value", "source_index": 0},
                            {"source": "time", "target": "event_time_raw", "source_index": 1},
                            {"source": "", "target": "tail", "source_index": 2},
                        ],
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    (root / "checkpoints").mkdir(parents=True)
    (root / "input_versions.json").write_text(
        json.dumps({"configs/schema/field_mapping.yaml": _hash(mapping)}), encoding="utf-8"
    )
    folder = Path("attempts") / symbol / ("a" * 32)
    rel = Path("trade_date=20261030") / "tick_trade" / f"{symbol}.parquet"
    ods_key, dwd_key = folder / "ods" / rel, folder / "dwd" / "dwd" / rel
    ods_path, dwd_path = root / ods_key, root / dwd_key
    ods_path.parent.mkdir(parents=True)
    dwd_path.parent.mkdir(parents=True)
    sqlite3.connect(root / folder / "dwd" / ".run_lock.sqlite3").close()
    values = ["first", "multi\nline", "third"]
    raw_times = ["93000000", "93000001", "93000002"]
    pq.write_table(
        pa.table({"value": values, "event_time_raw": raw_times, "tail": [""] * 3}),
        ods_path,
        row_group_size=2,
    )
    source_hash = _hash(source)
    metadata = {
        b"dwd.ods.source_file_id": b"file-1",
        b"dwd.ods.source_file_path": b"original/source.csv",
        b"dwd.ods.source_sha256": source_hash.encode(),
        b"dwd.ods.batch_id": b"batch-1",
        b"dwd.ods.security_code": symbol.encode(),
        b"dwd.ods.trade_date": b"20261030",
        b"dwd.ods.data_type": b"tick_trade",
    }
    table = pa.table(
        {
            "value": values,
            "event_time_raw": raw_times,
            "tail": [""] * 3,
            "source_record_ordinal": [1, 2, 3],
            "source_file_id": ["file-1"] * 3,
            "source_file_path": ["original/source.csv"] * 3,
            "source_sha256": [source_hash] * 3,
            "source_row_number": [2, 4, 5],
            "ingestion_batch_id": ["batch-1"] * 3,
            "event_time": [time(9, 30), time(9, 30, 0, 1000), time(9, 30, 0, 2000)],
            "time_parse_status": ["VALID"] * 3,
        }
    ).replace_schema_metadata(metadata)
    pq.write_table(table, dwd_path, row_group_size=2)
    checkpoint_path = root / "checkpoints" / f"{symbol}.json"
    checkpoint = {
        "symbol": symbol,
        "folder": folder.as_posix(),
        "source_sha256": {f"{symbol}/source.csv": source_hash},
        "artifacts": {ods_key.as_posix(): _hash(ods_path), dwd_key.as_posix(): _hash(dwd_path)},
    }
    checkpoint_path.write_text(json.dumps(checkpoint), encoding="utf-8")
    return {
        "pipeline_root": root,
        "data_root": data,
        "mapping_path": mapping,
        "symbol": symbol,
        "data_type": "tick_trade",
        "trade_date": "20261030",
        "sample_size": 3,
        "seed": "fixed",
    }, source, dwd_path, dwd_key, checkpoint_path


def test_raw_sample_checks_all_columns_and_multiline_lineage(raw_scope):
    kwargs, *_ = raw_scope
    result = verify.verify_raw(**kwargs)
    assert result["status"] == "MATCHED"
    assert result["sampled_rows"] == [
        {"ordinal": 1, "csv_ending_physical_line": 2},
        {"ordinal": 2, "csv_ending_physical_line": 4},
        {"ordinal": 3, "csv_ending_physical_line": 5},
    ]


def test_raw_difference_fails_even_with_matching_artifact_hash(raw_scope):
    kwargs, _, path, key, checkpoint_path = raw_scope
    table = pq.ParquetFile(path).read()
    table = table.set_column(0, "value", pa.array(["first", "changed", "third"]))
    pq.write_table(table, path)
    checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    checkpoint["artifacts"][key.as_posix()] = _hash(path)
    checkpoint_path.write_text(json.dumps(checkpoint), encoding="utf-8")
    with pytest.raises(verify.VerificationError, match="Raw fields differ"):
        verify.verify_raw(**kwargs)


def test_changed_source_is_rejected(raw_scope):
    kwargs, source, *_ = raw_scope
    with source.open("a", encoding="gb18030") as stream:
        stream.write("changed")
    with pytest.raises(verify.VerificationError, match="changed input"):
        verify.verify_raw(**kwargs)


def test_running_dwd_batch_is_rejected(raw_scope):
    kwargs, _, _, _, checkpoint_path = raw_scope
    checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    lock_path = kwargs["pipeline_root"] / checkpoint["folder"] / "dwd" / ".run_lock.sqlite3"
    with sqlite3.connect(lock_path) as lock:
        lock.execute("BEGIN EXCLUSIVE")
        with pytest.raises(verify.VerificationError, match="currently locked"):
            verify.verify_raw(**kwargs)


def test_sampling_is_deterministic_and_rejects_empty():
    assert verify._select_positions(100, 10, "seed") == verify._select_positions(100, 10, "seed")
    with pytest.raises(verify.VerificationError, match="Empty file"):
        verify._select_positions(0, 10, "seed")


def test_explicit_ordinal_is_verified_in_addition_to_random_sample(raw_scope):
    kwargs, *_ = raw_scope
    kwargs["sample_size"] = 1
    kwargs["include_ordinals"] = (2,)
    result = verify.verify_raw(**kwargs)
    assert 2 in [row["ordinal"] for row in result["sampled_rows"]]
    assert result["included_ordinals"] == [2]
    with pytest.raises(verify.VerificationError, match="ordinal"):
        verify._select_positions(3, 1, "seed", (4,))


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("93000001", (time(9, 30, 0, 1000), "VALID")),
        ("", (None, "EMPTY")),
        ("93060000", (None, "OUT_OF_RANGE")),
        ("96000000", (None, "OUT_OF_RANGE")),
        ("240000000", (None, "OUT_OF_RANGE")),
        ("9:30", (None, "INVALID_FORMAT")),
    ],
)
def test_independent_time_parsing(raw, expected):
    assert verify._parse_time(raw) == expected
