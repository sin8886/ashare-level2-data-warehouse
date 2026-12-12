import hashlib
import json
import sqlite3
from datetime import date, time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from ashare_warehouse.dwd.orders import load_order_enum_mappings
from ashare_warehouse.dws.order_metrics import (
    OrderMetricError,
    _association,
    _mapped,
    write_order_metrics,
)
from ashare_warehouse.dws.quote_metrics import QuoteMetricError

SYMBOL = "000001.SZ"
DAY = "20261030"
SOURCE_ID = "a" * 64


def _row(ordinal, **changes):
    return {
        "symbol": SYMBOL,
        "market": "SZ",
        "trade_date_standard": date(2026, 10, 30),
        "event_time": time(9, 30),
        "event_time_raw": "093000000",
        "time_parse_status": "VALID",
        "identity_status": "VALID",
        "source_file_id": SOURCE_ID,
        "source_record_ordinal": ordinal,
        "order_type": "L",
        "order_code": "B",
        "order_price_raw": "10000",
        "order_quantity_raw": "5",
        "order_type_standard": None,
        "order_type_status": "NO_MATCH",
        "order_direction": "BUY",
        "order_direction_status": "VERIFIED",
        "order_enum_mapping_version": "1.0.0",
        "order_id": str(ordinal),
        **changes,
    }


def _mappings(tmp_path):
    common = {
        "market": "SZ",
        "scope": "SECURITY",
        "symbol": SYMBOL,
        "field_name": "order_code",
        "raw_value": "B",
        "standard_value": "BUY",
        "effective_from": DAY,
        "effective_to": DAY,
    }
    data = {
        "mapping_version": "1.0.0",
        "rules": [
            {
                **common,
                "validation_status": "VERIFIED",
                "evidence": {"reference": "synthetic evidence only", **common},
            }
        ],
    }
    path = tmp_path / "mappings.yaml"
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    return path


def _batch(tmp_path):
    root = tmp_path / "batch"
    sources = {}
    quarantines = {}
    rows = [
        _row(1, event_time=time(9, 29, 59, 999000)),
        _row(
            2,
            order_code="X",
            order_direction=None,
            order_direction_status="NO_MATCH",
            order_price_raw="",
            order_quantity_raw=None,
        ),
        _row(3),
        _row(4, identity_status="MISMATCH"),
        _row(5, event_time=None, time_parse_status="INVALID"),
        _row(6, event_time=time(23, 59, 59), order_direction="SELL"),
    ]
    for kind in ("tick_order", "tick_trade"):
        relative = Path("trade_date=20261030") / kind / f"{SYMBOL}.parquet"
        source, quarantine = root / "dwd" / relative, root / "quarantine" / relative
        source.parent.mkdir(parents=True)
        quarantine.parent.mkdir(parents=True)
        metadata = {
            b"dwd.ods.security_code": SYMBOL.encode(),
            b"dwd.ods.trade_date": DAY.encode(),
            b"dwd.ods.data_type": kind.encode(),
            b"dwd.ods.source_file_id": SOURCE_ID.encode(),
            b"dwd.order_enum_mapping_version": b"1.0.0",
        }
        data = rows if kind == "tick_order" else [{"id": "1"}, {"id": "2"}]
        pq.write_table(pa.Table.from_pylist(data).replace_schema_metadata(metadata), source)
        rejected = (
            [
                {"source_file_id": SOURCE_ID, "source_record_ordinal": 3, "rule_id": "A"},
                {"source_file_id": SOURCE_ID, "source_record_ordinal": 3, "rule_id": "B"},
            ]
            if kind == "tick_order"
            else []
        )
        schema = pa.schema(
            [
                pa.field("source_file_id", pa.string()),
                pa.field("source_record_ordinal", pa.int64()),
                pa.field("rule_id", pa.string()),
            ]
        )
        pq.write_table(pa.Table.from_pylist(rejected, schema=schema), quarantine)
        sources[kind], quarantines[kind] = source, quarantine
    sqlite3.connect(root / ".run_lock.sqlite3").close()
    with sqlite3.connect(root / "state.sqlite3") as db:
        db.execute(
            "CREATE TABLE tasks(task_key TEXT PRIMARY KEY, status TEXT, "
            "dwd_sha256 TEXT, quarantine_sha256 TEXT)"
        )
        for kind in sources:
            db.execute(
                "INSERT INTO tasks VALUES (?, 'SUCCESS', ?, ?)",
                (
                    f"{DAY}/{kind}/{SYMBOL}",
                    hashlib.sha256(sources[kind].read_bytes()).hexdigest(),
                    hashlib.sha256(quarantines[kind].read_bytes()).hexdigest(),
                ),
            )
    direction = {
        "match_status": {"ZERO_REFERENCE": 1, "UNKNOWN_ID_NAMESPACE": 1},
        "order_id": {"NOT_EVALUATED": 1, "NO_CANDIDATE": 1},
        "exchange_order_id": {"NOT_EVALUATED": 1, "SINGLE_CANDIDATE": 1},
    }
    report = {
        "files": [
            {
                "symbol": SYMBOL,
                "trade_date": DAY,
                "market": "SZ",
                "data_type": kind,
                "status": "AUDITED",
                "dwd_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
                "dwd_rows": 6 if kind == "tick_order" else 2,
            }
            for kind, source in sources.items()
        ],
        "associations": [
            {
                "symbol": SYMBOL,
                "trade_date": DAY,
                "market": "SZ",
                "order_data_available": True,
                "invalid_order_identity_rows": 1,
                "directions": {"ASK": direction, "BID": direction},
            }
        ],
    }
    report_path = tmp_path / "audit.json"
    report_path.write_text(json.dumps(report), encoding="utf-8")
    return root, sources, quarantines, report_path, _mappings(tmp_path)


def _run(root, report, mapping, output):
    return write_order_metrics(
        root,
        output,
        symbol=SYMBOL,
        trade_date=DAY,
        audit_report_path=report,
        mappings_path=mapping,
        batch_size=2,
    )


def test_writer_reconciles_every_row_and_never_computes_cancellation(tmp_path):
    root, sources, quarantines, report, mapping = _batch(tmp_path)
    before = {kind: path.read_bytes() for kind, path in sources.items()}
    output = tmp_path / "output"
    summary = _run(root, report, mapping, output)
    decisions = pq.read_table(output / "record_decisions.parquet").to_pylist()
    minutes = pq.read_table(output / "minute_metrics.parquet").to_pylist()
    distributions = pq.read_table(output / "raw_distributions.parquet").to_pylist()
    assert summary["input_rows"] == len(decisions) == 6
    assert summary["unbucketed_rows"] == 1
    assert sum(row["raw_record_count"] for row in minutes) + summary["unbucketed_rows"] == 6
    assert summary["eligibility_counts"] == {
        "ELIGIBLE": 3,
        "QUARANTINED": 1,
        "INVALID_IDENTITY": 1,
        "INVALID_TIME": 1,
    }
    assert all(row["cancel_count"] is None and row["cancel_rate"] is None for row in minutes)
    assert all(row["cancel_status"] == "UNCONFIRMED_MARKET_SEMANTICS" for row in minutes)
    assert decisions[0]["minute_start"] == time(9, 29)
    assert decisions[0]["verified_order_direction"] == "BUY"
    assert decisions[1]["verified_order_direction"] is None
    assert decisions[5]["verified_order_direction_status"] == "DWD_MAPPING_MISMATCH"
    assert decisions[2]["eligibility_status"] == "QUARANTINED"
    assert decisions[4]["minute_start"] is None
    assert decisions[0]["order_price_raw"] == "10000"
    assert (
        next(row for row in minutes if row["minute_start"] == time(9, 29))[
            "verified_buy_record_count"
        ]
        == 1
    )
    for field in ("order_type", "order_code", "order_price_raw", "order_quantity_raw"):
        assert sum(row["record_count"] for row in distributions if row["field_name"] == field) == 6
    assert any(row["raw_value"] is None for row in distributions)
    assert any(row["raw_value"] == "" for row in distributions)
    assert summary["association_quality"]["verified_match_rate"] is None
    assert summary["association_quality"]["verified_direction_consistency"] is None
    assert (output / "summary.json").is_file()
    assert {kind: path.read_bytes() for kind, path in sources.items()} == before
    assert all(path.is_file() for path in quarantines.values())
    with pytest.raises(OrderMetricError, match="Output exists"):
        _run(root, report, mapping, output)


def test_mapping_revalidation_fails_closed_for_mismatch_and_unconfirmed(tmp_path):
    root, _, _, report, mapping = _batch(tmp_path)
    mappings = load_order_enum_mappings(mapping)
    value, status = _mapped(mappings, _row(1), symbol=SYMBOL, day=DAY, field="order_code")
    assert (value, status) == ("BUY", "VERIFIED")
    assert _mapped(
        mappings,
        _row(1, order_enum_mapping_version="2.0.0"),
        symbol=SYMBOL,
        day=DAY,
        field="order_code",
    ) == (None, "MAPPING_VERSION_MISMATCH")
    data = yaml.safe_load(mapping.read_text(encoding="utf-8"))
    data["rules"][0]["validation_status"] = "UNCONFIRMED"
    mapping.write_text(yaml.safe_dump(data), encoding="utf-8")
    summary = _run(root, report, mapping, tmp_path / "unconfirmed")
    assert summary["mapping_status_counts"]["order_code"]["DWD_MAPPING_MISMATCH"] == 2
    rows = pq.read_table(tmp_path / "unconfirmed" / "record_decisions.parquet").to_pylist()
    assert all(row["verified_order_direction"] is None for row in rows)


@pytest.mark.parametrize("status", ["UNCONFIRMED", "CONFLICT"])
def test_unverified_and_conflicting_mappings_never_output_direction(tmp_path, status):
    mapping = _mappings(tmp_path)
    data = yaml.safe_load(mapping.read_text(encoding="utf-8"))
    if status == "UNCONFIRMED":
        data["rules"][0]["validation_status"] = status
    else:
        data["rules"].append(data["rules"][0].copy())
    mapping.write_text(yaml.safe_dump(data), encoding="utf-8")
    mappings = load_order_enum_mappings(mapping)
    row = _row(1, order_direction=None, order_direction_status=status)
    assert _mapped(mappings, row, symbol=SYMBOL, day=DAY, field="order_code") == (None, status)


@pytest.mark.parametrize("change", ["sha", "count", "namespace", "scope", "duplicate"])
def test_audit_summary_requires_matching_input_and_complete_candidate_counts(tmp_path, change):
    _, sources, _, report_path, _ = _batch(tmp_path)
    report = json.loads(report_path.read_text(encoding="utf-8"))
    if change == "sha":
        report["files"][0]["dwd_sha256"] = "wrong"
    elif change == "count":
        report["associations"][0]["directions"]["ASK"]["order_id"]["NO_CANDIDATE"] = 2
    elif change == "namespace":
        report["associations"][0]["directions"]["ASK"]["match_status"] = {"MATCHED": 2}
    elif change == "scope":
        report["associations"][0]["symbol"] = "000002.SZ"
    else:
        report["files"].append(report["files"][0])
    with pytest.raises(OrderMetricError):
        _association(
            report,
            symbol=SYMBOL,
            day=DAY,
            market="SZ",
            hashes={
                kind: hashlib.sha256(path.read_bytes()).hexdigest()
                for kind, path in sources.items()
            },
            counts={"tick_order": 6, "tick_trade": 2},
        )


def test_locked_uncommitted_and_corrupt_inputs_are_rejected(tmp_path):
    root, sources, _, report, mapping = _batch(tmp_path)
    output = tmp_path / "output"
    with sqlite3.connect(root / ".run_lock.sqlite3") as lock:
        lock.execute("BEGIN EXCLUSIVE")
        with pytest.raises(OrderMetricError, match="currently running"):
            _run(root, report, mapping, output)
    with sqlite3.connect(root / "state.sqlite3") as state:
        state.execute("UPDATE tasks SET status='PREPARED' WHERE task_key LIKE '%tick_trade%'")
    with pytest.raises(OrderMetricError, match="not committed"):
        _run(root, report, mapping, output)
    with sqlite3.connect(root / "state.sqlite3") as state:
        state.execute("UPDATE tasks SET status='SUCCESS'")
    sources["tick_order"].write_bytes(b"corrupt")
    with pytest.raises(QuoteMetricError, match="changed committed file"):
        _run(root, report, mapping, output)
    assert not output.exists()


def test_invalid_quarantine_locator_is_not_silently_discarded(tmp_path):
    root, _, quarantines, report, mapping = _batch(tmp_path)
    quarantine = quarantines["tick_order"]
    pq.write_table(
        pa.Table.from_pylist(
            [{"source_file_id": SOURCE_ID, "source_record_ordinal": 99, "rule_id": "A"}]
        ),
        quarantine,
    )
    with sqlite3.connect(root / "state.sqlite3") as state:
        state.execute(
            "UPDATE tasks SET quarantine_sha256=? WHERE task_key LIKE '%tick_order%'",
            (hashlib.sha256(quarantine.read_bytes()).hexdigest(),),
        )
    output = tmp_path / "output"
    with pytest.raises(OrderMetricError, match="Invalid quarantine record"):
        _run(root, report, mapping, output)
    assert not output.exists()
