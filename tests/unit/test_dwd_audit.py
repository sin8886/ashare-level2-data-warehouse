import csv
import hashlib
import importlib.util
import json
import sqlite3
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ashare_warehouse.quality.dwd_audit as dwd_audit
from ashare_warehouse.ods.config import OdsConversionConfig
from ashare_warehouse.ods.load_orders import load_orders
from ashare_warehouse.ods.load_quotes import load_quotes
from ashare_warehouse.ods.load_trades import load_trades
from ashare_warehouse.ods.schema import load_ods_schema
from ashare_warehouse.quality.dwd_audit import (
    _ASSOCIATION_SCHEMA,
    AuditError,
    _association_candidates,
    run_dwd_audit,
)

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("day24_run_dwd", ROOT / "scripts" / "run_dwd.py")
assert SPEC is not None and SPEC.loader is not None
run_dwd = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = run_dwd
SPEC.loader.exec_module(run_dwd)


@pytest.fixture(params=["000001.SZ", "600000.SH"])
def sample(tmp_path, request):
    symbol = request.param
    schema = load_ods_schema(ROOT / "configs" / "schema" / "field_mapping.yaml")
    ods_root = tmp_path / "ods"
    source_dir = tmp_path / "source" / symbol
    source_dir.mkdir(parents=True)
    manifest_rows = []
    baseline_rows = []
    cases = (
        (
            "行情",
            "market_snapshot",
            load_quotes,
            [
                {"last_price_raw": "10000"},
                {"last_price_raw": "10000"},
                {
                    "wind_code": "",
                    "trade_date": "",
                    "event_time_raw": "",
                    "last_price_raw": "2748800",
                },
                {"event_time_raw": "250000000", "last_price_raw": "bad"},
            ],
        ),
        (
            "逐笔成交",
            "tick_trade",
            load_trades,
            [
                {"trade_id": "1", "ask_order_ref": "100", "bid_order_ref": "0"},
                {"trade_id": "2", "ask_order_ref": "999", "bid_order_ref": ""},
                {"trade_id": "3", "ask_order_ref": "200", "bid_order_ref": "100"},
                {
                    "trade_id": "4",
                    "wind_code": "999999.SZ",
                    "ask_order_ref": "100",
                    "bid_order_ref": "0",
                },
            ],
        ),
        (
            "逐笔委托",
            "tick_order",
            load_orders,
            [
                {"order_id": "100", "exchange_order_id": "200"},
                {"order_id": "100", "exchange_order_id": "201"},
                {"order_id": "300", "exchange_order_id": "100"},
                {"order_id": "999", "exchange_order_id": "999", "wind_code": "999999.SZ"},
            ],
        ),
    )
    for label, kind, loader, overrides in cases:
        dataset = schema.datasets[kind]
        base = dict.fromkeys((field.target_name for field in dataset.fields), "0")
        base.update(
            wind_code=symbol,
            trade_date="20261030",
            event_time_raw="93000000",
            trailing_empty_field="",
        )
        path = source_dir / dataset.source_file
        with path.open("w", encoding="gb18030", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow([field.source_name for field in dataset.fields])
            for override in overrides:
                row = base | override
                writer.writerow([row[field.target_name] for field in dataset.fields])
        loader(
            path,
            ods_root,
            ods_schema=schema,
            batch_id="batch-1",
            config=OdsConversionConfig(batch_size_rows=2),
        )
        manifest_rows.append(["20261030", symbol, label, "True"])
        baseline_rows.append(
            [
                "20261030",
                symbol,
                label,
                f"{symbol}/{dataset.source_file}",
                str(len(overrides)),
                "SUCCESS",
            ]
        )
    manifest = tmp_path / "manifest.csv"
    baseline = tmp_path / "baseline.csv"
    with manifest.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["trade_date", "security_code", "file_type", "file_exists"])
        writer.writerows(manifest_rows)
    with baseline.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(
            ["trade_date", "security_code", "file_type", "relative_path", "data_rows", "status"]
        )
        writer.writerows(baseline_rows)
    args = run_dwd.build_parser().parse_args(
        [
            "--manifest",
            str(manifest),
            "--ods-root",
            str(ods_root),
            "--output-root",
            str(tmp_path / "batch"),
            "--limit-securities",
            "1",
            "--batch-size",
            "2",
        ]
    )
    assert run_dwd.run_batch(args) == 0
    return args.output_root, baseline, tmp_path / "report", symbol


def _file(report, kind):
    return next(item for item in report["files"] if item["data_type"] == kind)


def _state_update(root, kind, sql, values):
    with sqlite3.connect(root / "state.sqlite3") as conn:
        conn.execute(f"UPDATE tasks SET {sql} WHERE task_key LIKE ?", (*values, f"%/{kind}/%"))


def _published(root, kind, symbol, folder="dwd"):
    return root / folder / "trade_date=20261030" / kind / f"{symbol}.parquet"


def _rewrite_and_record_hash(root, kind, symbol, table, folder="dwd"):
    path = _published(root, kind, symbol, folder)
    pq.write_table(table, path)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    column = "dwd_sha256" if folder == "dwd" else "quarantine_sha256"
    _state_update(root, kind, f"{column}=?", (digest,))


def test_real_pipeline_audit_reports_evidence_without_promoting_candidates(sample):
    root, baseline, output, symbol = sample
    report = run_dwd_audit(root, baseline, output, limit_securities=1, batch_size=1)
    assert report["status"] == "SUCCESS"
    assert report["scope"] == "sample"
    assert report["audited_totals"]["dwd_rows"] == 12
    assert report["association_rows"] == 8
    quote = _file(report, "market_snapshot")
    assert (quote["ods_rows"], quote["dwd_rows"], quote["quarantined_rows"]) == (4, 4, 2)
    assert quote["quarantine_violations"] > quote["quarantined_rows"]
    assert quote["raw_exact_repeat_candidates"] == 1
    assert quote["null_and_empty_by_raw_field"]["trailing_empty_field"]["empty"] == 4
    assert quote["null_and_empty_by_dwd_field"]["last_price"]["null"] == 4
    assert quote["time"]["parse_status_counts"]["VALID"] == 2
    assert quote["time"]["parse_status_counts"]["OUT_OF_RANGE"] == 1
    price = quote["prices"]["last_price_raw"]
    assert (price["raw_special_10000_count"], price["raw_special_2748800_count"]) == (2, 1)
    assert price["raw_invalid_count"] == 1
    assert sum(price["parse_status_counts"].values()) == 4
    assert price["raw_max"] == Decimal("2748800")
    assert price["normalized_min"] is None
    refs = pq.ParquetFile(output / "association_candidates.parquet").read().to_pylist()
    first = next(row for row in refs if row["trade_id"] == "1" and row["direction"] == "ASK")
    assert first["symbol"] == symbol
    assert first["match_status"] == "UNKNOWN_ID_NAMESPACE"
    assert first["order_id_candidate_status"] == "AMBIGUOUS_CANDIDATE"
    assert first["order_id_candidate_count"] == 2
    assert first["exchange_order_id_candidate_status"] == "SINGLE_CANDIDATE"
    missing = next(row for row in refs if row["trade_id"] == "2" and row["direction"] == "ASK")
    assert missing["match_status"] == "UNKNOWN_ID_NAMESPACE"
    assert missing["order_id_candidate_status"] == "NO_CANDIDATE"
    assert sum(row["match_status"] == "EMPTY_REFERENCE" for row in refs) == 1
    assert sum(row["match_status"] == "ZERO_REFERENCE" for row in refs) == 2
    assert sum(row["match_status"] == "INVALID_IDENTITY" for row in refs) == 1
    assert all(row["match_status"] not in ("MATCHED", "UNMATCHED") for row in refs)
    saved = json.loads((output / "dwd_quality_report.json").read_text(encoding="utf-8"))
    assert saved["files"][0]["prices"]["last_price_raw"]["raw_max"] == "2748800"


def test_uncommitted_order_is_not_read_and_trade_references_are_preserved(sample):
    root, baseline, output, symbol = sample
    _state_update(root, "tick_order", "status=?", ("PREPARED",))
    _published(root, "tick_order", symbol).write_bytes(b"unfinished")
    report = run_dwd_audit(root, baseline, output, batch_size=2)
    assert report["status"] == "INCOMPLETE_OR_DIFFERENCES"
    assert _file(report, "tick_order")["status"] == "TASK_NOT_SUCCESS"
    refs = pq.ParquetFile(output / "association_candidates.parquet").read().to_pylist()
    assert len(refs) == 8
    row = next(item for item in refs if item["trade_id"] == "1" and item["direction"] == "ASK")
    assert row["match_status"] == "ORDER_DATA_UNAVAILABLE"
    assert row["order_id_candidate_count"] is None


def test_changed_dwd_hash_fails_closed(sample):
    root, baseline, output, symbol = sample
    _published(root, "tick_trade", symbol).write_bytes(b"corrupt")
    report = run_dwd_audit(root, baseline, output)
    assert _file(report, "tick_trade")["status"] == "AUDIT_FAILED"
    assert "Missing or changed input" in _file(report, "tick_trade")["error"]
    assert report["association_rows"] == 0


def test_row_count_mismatch_and_unprocessed_dataset_are_explicit(sample):
    root, baseline, output, _ = sample
    with baseline.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.reader(stream))
    rows[1][4] = "5"
    with baseline.open("w", encoding="utf-8", newline="") as stream:
        csv.writer(stream).writerows(rows)
    with sqlite3.connect(root / "state.sqlite3") as conn:
        conn.execute("DELETE FROM tasks WHERE task_key LIKE '%/tick_order/%'")
    report = run_dwd_audit(root, baseline, output)
    assert _file(report, "market_snapshot")["differences"]["baseline_vs_ods_rows"] == -1
    assert _file(report, "market_snapshot")["status"] == "DIFFERENCES"
    assert _file(report, "tick_order")["status"] == "NOT_PROCESSED"


def test_nonverified_normalized_price_is_a_difference(sample):
    root, baseline, output, symbol = sample
    path = _published(root, "tick_trade", symbol)
    table = pq.ParquetFile(path).read()
    index = table.schema.get_field_index("trade_price")
    values = pa.array([Decimal("1"), None, None, None], type=table.schema.field(index).type)
    table = table.set_column(index, table.schema.field(index), values)
    _rewrite_and_record_hash(root, "tick_trade", symbol, table)
    report = run_dwd_audit(root, baseline, output)
    assert _file(report, "tick_trade")["differences"]["nonverified_normalized_price_values"] == 1
    refs = pq.ParquetFile(output / "association_candidates.parquet").read().to_pylist()
    assert len(refs) == 8
    assert refs[0]["match_status"] == "TRADE_AUDIT_DIFFERENCES"


def test_quarantine_payload_mismatch_is_counted(sample):
    root, baseline, output, symbol = sample
    path = _published(root, "market_snapshot", symbol, "quarantine")
    table = pq.ParquetFile(path).read()
    index = table.schema.get_field_index("last_price_raw")
    table = table.set_column(index, table.schema.field(index), pa.array(["changed"] * len(table)))
    _rewrite_and_record_hash(root, "market_snapshot", symbol, table, "quarantine")
    report = run_dwd_audit(root, baseline, output)
    assert _file(report, "market_snapshot")["differences"]["quarantine_payload_mismatches"] > 0


def test_quarantine_reconciliation_preserves_duplicate_and_out_of_range_rules(sample):
    root, baseline, output, symbol = sample
    path = _published(root, "market_snapshot", symbol, "quarantine")
    original = pq.ParquetFile(path).read()
    first = original.to_pylist()[0]
    changed = {**first, "rule_id": first["rule_id"] + "_different", "last_price_raw": "changed"}
    duplicate = {**first, "last_price_raw": "ignored_duplicate"}
    out_of_range = {**first, "source_record_ordinal": 99}
    invalid = {**first, "source_record_ordinal": 0}
    table = pa.Table.from_pylist(
        [first, changed, duplicate, out_of_range, invalid], schema=original.schema
    )
    _rewrite_and_record_hash(root, "market_snapshot", symbol, table, "quarantine")

    report = run_dwd_audit(root, baseline, output, batch_size=1)
    quote = _file(report, "market_snapshot")
    assert quote["quarantine_violations"] == 5
    assert quote["quarantined_rows"] == 1
    assert quote["differences"]["quarantine_payload_mismatches"] == 1
    assert quote["differences"]["quarantine_out_of_range_violations"] == 1
    assert quote["differences"]["quarantine_metadata_errors"] == {
        "duplicate_rule_per_row": 1,
        "invalid_locator_or_rule": 1,
    }


def test_quarantine_reconciliation_does_not_depend_on_file_order(sample):
    root, baseline, output, symbol = sample
    before = run_dwd_audit(root, baseline, output, batch_size=1)
    path = _published(root, "market_snapshot", symbol, "quarantine")
    original = pq.ParquetFile(path).read()
    ordinals = original.column("source_record_ordinal").to_pylist()
    assert len(set(ordinals)) >= 2
    indices = pa.array(list(reversed(range(original.num_rows))), type=pa.int64())
    reversed_rows = original.take(indices)
    _rewrite_and_record_hash(root, "market_snapshot", symbol, reversed_rows, "quarantine")

    after = run_dwd_audit(root, baseline, output.with_name("reordered"), batch_size=1)
    assert before["status"] == after["status"] == "SUCCESS"
    assert _file(before, "market_snapshot") == _file(after, "market_snapshot")


def test_quarantine_queries_do_not_scale_with_audited_rows(sample, monkeypatch):
    root, baseline, output, _ = sample
    original_connect = sqlite3.connect
    statements = []

    def connect(database, *args, **kwargs):
        connection = original_connect(database, *args, **kwargs)
        if str(database).endswith("audit.sqlite3"):
            connection.set_trace_callback(statements.append)
        return connection

    monkeypatch.setattr(sqlite3, "connect", connect)
    report = run_dwd_audit(root, baseline, output, batch_size=1)
    quarantine_selects = [
        sql for sql in statements if sql.startswith("SELECT ") and "FROM quarantine" in sql
    ]
    assert report["status"] == "SUCCESS"
    assert report["audited_totals"]["dwd_rows"] == 12
    assert len(quarantine_selects) == 6


def test_missing_dwd_row_is_quantified_and_remaining_trade_references_are_retained(sample):
    root, baseline, output, symbol = sample
    path = _published(root, "tick_trade", symbol)
    table = pq.ParquetFile(path).read().slice(0, 3)
    _rewrite_and_record_hash(root, "tick_trade", symbol, table)
    report = run_dwd_audit(root, baseline, output)
    trade = _file(report, "tick_trade")
    assert trade["status"] == "DIFFERENCES"
    assert trade["differences"]["ods_vs_dwd_rows"] == -1
    assert trade["differences"]["rows_missing_from_dwd"] == 1
    assert trade["differences"]["quarantine_out_of_range_violations"] == 1
    assert report["association_rows"] == 6
    refs = pq.ParquetFile(output / "association_candidates.parquet").read().to_pylist()
    assert refs[0]["match_status"] == "TRADE_AUDIT_DIFFERENCES"


def test_raw_data_modification_is_quantified(sample):
    root, baseline, output, symbol = sample
    path = _published(root, "tick_trade", symbol)
    table = pq.ParquetFile(path).read()
    index = table.schema.get_field_index("ask_order_ref")
    values = table.column(index).to_pylist()
    values[0] = "changed"
    table = table.set_column(index, table.schema.field(index), pa.array(values))
    _rewrite_and_record_hash(root, "tick_trade", symbol, table)
    report = run_dwd_audit(root, baseline, output)
    assert _file(report, "tick_trade")["differences"]["raw_field_mismatch_rows"] == 1


def test_candidate_indexes_do_not_leak_between_securities(tmp_path, monkeypatch):
    projections = []
    original_rows = dwd_audit._rows

    def track_rows(parquet, batch_size, columns=None):
        projections.append((set(parquet.schema_arrow.names), set(columns) if columns else None))
        return original_rows(parquet, batch_size, columns)

    monkeypatch.setattr(dwd_audit, "_rows", track_rows)
    pairs = []
    for symbol, order_id in (("000001.SZ", "100"), ("600000.SH", "200")):
        order_path = tmp_path / f"{symbol}-order.parquet"
        trade_path = tmp_path / f"{symbol}-trade.parquet"
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "order_id": order_id,
                        "exchange_order_id": order_id,
                        "identity_status": "VALID",
                        "unused_order_field": "ignored",
                    }
                ]
            ),
            order_path,
        )
        pq.write_table(
            pa.Table.from_pylist(
                [
                    {
                        "trade_id": "1",
                        "ask_order_ref": "100",
                        "bid_order_ref": "0",
                        "identity_status": "VALID",
                        "source_file_id": "source",
                        "source_record_ordinal": 1,
                        "source_row_number": 2,
                        "unused_trade_field": "ignored",
                    }
                ]
            ),
            trade_path,
        )
        trade = {
            "dwd_path": str(trade_path),
            "dwd_sha256": hashlib.sha256(trade_path.read_bytes()).hexdigest(),
            "trade_date": "20261030",
            "symbol": symbol,
            "market": symbol[-2:],
            "status": "AUDITED",
        }
        order = {
            "dwd_path": str(order_path),
            "dwd_sha256": hashlib.sha256(order_path.read_bytes()).hexdigest(),
        }
        pairs.append((trade, order))
    output = tmp_path / "candidates.parquet"
    with sqlite3.connect(":memory:") as db:
        db.execute(
            "CREATE TABLE order_ids (namespace TEXT, value TEXT, n INTEGER,"
            " PRIMARY KEY(namespace,value)) WITHOUT ROWID"
        )
        with pq.ParquetWriter(output, _ASSOCIATION_SCHEMA) as writer:
            for trade, order in pairs:
                _association_candidates(trade, order, writer, db, 1)
    rows = pq.ParquetFile(output).read().to_pylist()
    asks = [row for row in rows if row["direction"] == "ASK"]
    assert [row["order_id_candidate_count"] for row in asks] == [1, 0]
    assert all(row["match_status"] == "UNKNOWN_ID_NAMESPACE" for row in asks)
    assert len(projections) == 4
    for schema_names, columns in projections:
        assert columns is not None
        assert columns < schema_names
        assert "unused_order_field" not in columns
        assert "unused_trade_field" not in columns


def test_missing_baseline_dataset_and_existing_output_are_rejected(sample):
    root, baseline, output, _ = sample
    with baseline.open(encoding="utf-8", newline="") as stream:
        rows = list(csv.reader(stream))
    with baseline.open("w", encoding="utf-8", newline="") as stream:
        csv.writer(stream).writerows(rows[:-1])
    report = run_dwd_audit(root, baseline, output)
    assert _file(report, "tick_order")["status"] == "BASELINE_MISSING_DATASET"
    assert report["unexpected_tasks"][0]["task_key"].endswith("/tick_order/" + sample[3])
    with pytest.raises(AuditError, match="already exists"):
        run_dwd_audit(root, baseline, output)


def test_batch_lock_blocks_audit(sample):
    root, baseline, output, _ = sample
    with sqlite3.connect(root / ".run_lock.sqlite3") as lock:
        lock.execute("BEGIN EXCLUSIVE")
        with pytest.raises(AuditError, match="currently running"):
            run_dwd_audit(root, baseline, output)
    assert not output.exists()


def test_cli_returns_nonzero_for_incomplete_audit(sample):
    root, baseline, output, _ = sample
    _state_update(root, "tick_order", "status=?", ("FAILED",))
    result = subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts" / "audit_dwd.py"),
            "--batch-root",
            str(root),
            "--baseline",
            str(baseline),
            "--output-dir",
            str(output),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1
    assert "INCOMPLETE_OR_DIFFERENCES" in result.stdout
    assert (output / "dwd_quality_report.json").is_file()
