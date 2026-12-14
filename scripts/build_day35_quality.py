"""Publish a run-level quality summary without changing historical ADS data."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import re
import sys
import tempfile
from datetime import datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq


class QualitySummaryError(ValueError):
    """Run evidence is missing, invalid, inconsistent, or changed."""


_TOPICS = frozenset({"quote", "trade", "order"})
_COUNTS = (
    "input_rows", "unbucketed_rows", "quarantined_rows", "invalid_identity_rows",
    "invalid_time_rows", "unknown_trade_event_rows",
)
_SUMMARY_SCHEMA = pa.schema(
    [
        pa.field("run_id", pa.string()),
        pa.field("trade_date", pa.date32()),
        pa.field("run_status", pa.string()),
        pa.field("failure", pa.string()),
        pa.field("expected_securities", pa.int64()),
        pa.field("workers", pa.int64()),
        pa.field("run_elapsed_seconds", pa.float64()),
        pa.field("quality_status", pa.string()),
        pa.field("scope_label", pa.string()),
        pa.field("scope_interpretation", pa.string()),
        pa.field("quality_rows", pa.int64()),
        pa.field("observed_securities", pa.int64()),
        pa.field("provided_topics", pa.int64()),
        pa.field("not_provided_topics", pa.int64()),
        *[pa.field(f"observed_{name}", pa.int64()) for name in _COUNTS],
        pa.field("failed_file_count", pa.int64()),
        pa.field("failed_file_count_status", pa.string()),
        pa.field("events_status", pa.string()),
        pa.field("events_count", pa.int64()),
        pa.field("run_report_path", pa.string()),
        pa.field("run_report_sha256", pa.string()),
        pa.field("quality_path", pa.string()),
        pa.field("quality_sha256", pa.string()),
        pa.field("events_path", pa.string()),
        pa.field("events_sha256", pa.string()),
    ]
)
_EVENT_SCHEMA = pa.schema(
    [
        pa.field("run_id", pa.string()),
        pa.field("stage", pa.string()),
        pa.field("symbol", pa.string()),
        pa.field("status", pa.string()),
        pa.field("started_at", pa.string()),
        pa.field("elapsed_seconds", pa.float64()),
        pa.field("peak_rss_mib", pa.float64()),
        pa.field("output_free_bytes", pa.int64()),
        pa.field("temp_free_bytes", pa.int64()),
        pa.field("exit_code", pa.int64()),
        pa.field("error", pa.string()),
        pa.field("log", pa.string()),
    ]
)


def _hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _input(path: Path, tracked: dict[Path, str]) -> str:
    if path.is_symlink() or not path.is_file():
        raise QualitySummaryError(f"Missing or unsafe input: {path}")
    digest = _hash(path)
    tracked[path] = digest
    return digest


def _object(path: Path) -> dict[str, Any]:
    with path.open(encoding="utf-8") as stream:
        value = json.load(stream)
    if not isinstance(value, dict):
        raise QualitySummaryError(f"Expected a JSON object: {path}")
    return value


def _nonnegative(value: Any, label: str, *, optional: bool = False) -> int | None:
    if optional and value is None:
        return None
    if type(value) is not int or value < 0:
        raise QualitySummaryError(f"Invalid {label}")
    return value


def _duration(value: Any, label: str, *, optional: bool = False) -> float | None:
    if optional and value is None:
        return None
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise QualitySummaryError(f"Invalid {label}")
    return float(value)


def _events(path: Path, run_id: str) -> list[dict[str, Any]]:
    result = []
    with path.open(encoding="utf-8") as stream:
        for number, line in enumerate(stream, 1):
            try:
                event = json.loads(line)
            except json.JSONDecodeError as exc:
                raise QualitySummaryError(f"Invalid event at line {number}") from exc
            if not isinstance(event, dict):
                raise QualitySummaryError(f"Invalid event at line {number}")
            stage, status = event.get("stage"), event.get("status")
            if (
                not isinstance(stage, str)
                or not stage
                or not isinstance(status, str)
                or status not in {"SUCCESS", "FAILED", "INTERRUPTED"}
            ):
                raise QualitySummaryError(f"Invalid event stage or status at line {number}")
            row = {
                "run_id": run_id,
                "stage": stage,
                "status": status,
                "elapsed_seconds": _duration(event.get("elapsed_seconds"), "event duration"),
                "peak_rss_mib": _duration(event.get("peak_rss_mib"), "event RSS", optional=True),
                "output_free_bytes": _nonnegative(
                    event.get("output_free_bytes"), "output free bytes", optional=True
                ),
                "temp_free_bytes": _nonnegative(
                    event.get("temp_free_bytes"), "temporary free bytes", optional=True
                ),
                "exit_code": event.get("exit_code"),
            }
            if row["exit_code"] is not None and type(row["exit_code"]) is not int:
                raise QualitySummaryError("Invalid event exit code")
            for name in ("symbol", "started_at", "error", "log"):
                value = event.get(name)
                if value is not None and not isinstance(value, str):
                    raise QualitySummaryError(f"Invalid event {name}")
                row[name] = value
            result.append(row)
    return result


def _quality(
    path: Path, *, day: Any, expected_securities: int, scope: str
) -> dict[str, int | None]:
    parquet = pq.ParquetFile(path)
    columns = ["scope_label", "market", "symbol", "trade_date", "topic", "input_status", *_COUNTS]
    if len(parquet.schema_arrow.names) != len(set(parquet.schema_arrow.names)) or not set(
        columns
    ).issubset(parquet.schema_arrow.names):
        raise QualitySummaryError("Quality ADS schema is missing required fields")
    seen: set[tuple[str, str]] = set()
    totals = {name: 0 for name in _COUNTS}
    provided = missing = trade_provided = 0
    for batch in parquet.iter_batches(batch_size=4096, columns=columns):
        for row in batch.to_pylist():
            symbol, market, topic = row["symbol"], row["market"], row["topic"]
            if (
                not isinstance(symbol, str)
                or not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol)
                or market != symbol.rsplit(".", 1)[1]
                or not isinstance(topic, str)
                or topic not in _TOPICS
                or row["trade_date"] != day
                or row["scope_label"] != scope
                or (symbol, topic) in seen
            ):
                raise QualitySummaryError("Invalid or duplicate quality ADS scope")
            seen.add((symbol, topic))
            status = row["input_status"]
            if status == "NOT_PROVIDED":
                missing += 1
                if any(row[name] is not None for name in _COUNTS):
                    raise QualitySummaryError("Missing topic has recorded counts")
            elif status == "PROVIDED":
                provided += 1
                trade_provided += int(topic == "trade")
                input_rows = _nonnegative(row["input_rows"], "quality input_rows")
                assert input_rows is not None
                for name in _COUNTS:
                    value = row[name]
                    if name == "unknown_trade_event_rows" and topic != "trade":
                        if value is not None:
                            raise QualitySummaryError("Non-trade topic has trade event count")
                        continue
                    number = _nonnegative(value, f"quality {name}")
                    assert number is not None
                    if name != "input_rows" and number > input_rows:
                        raise QualitySummaryError(f"Quality {name} exceeds input rows")
                    totals[name] += number
            else:
                raise QualitySummaryError("Unknown quality input status")
    symbols = {symbol for symbol, _ in seen}
    if len(symbols) != expected_securities or len(seen) != expected_securities * len(_TOPICS):
        raise QualitySummaryError("Quality ADS does not cover the expected security/topic scope")
    return {
        "quality_rows": len(seen),
        "observed_securities": len(symbols),
        "provided_topics": provided,
        "not_provided_topics": missing,
        **{
            f"observed_{name}": (
                count
                if (trade_provided if name == "unknown_trade_event_rows" else provided)
                else None
            )
            for name, count in totals.items()
        },
    }


def build_quality(run_dir: Path, output: Path) -> dict[str, Any]:
    run = run_dir.resolve()
    resolved_output = output.resolve()
    if (
        output.exists()
        or output.is_symlink()
        or resolved_output.is_relative_to(run)
        or run.is_relative_to(resolved_output)
    ):
        raise QualitySummaryError("Output exists or conflicts with the historical run")
    if not output.parent.is_dir():
        raise QualitySummaryError("Output parent must already exist")
    tracked: dict[Path, str] = {}
    report_path = run / "run_report.json"
    report_hash = _input(report_path, tracked)
    report = _object(report_path)
    run_id, status, date_text = report.get("run_id"), report.get("status"), report.get("trade_date")
    if not isinstance(run_id, str) or not re.fullmatch(r"[a-f0-9]{32}", run_id):
        raise QualitySummaryError("Invalid run ID")
    if not isinstance(status, str) or status not in {"SUCCESS", "FAILED", "INTERRUPTED"}:
        raise QualitySummaryError("Run must have a final status")
    if not isinstance(date_text, str) or not re.fullmatch(r"[0-9]{8}", date_text):
        raise QualitySummaryError("Invalid run trade date")
    try:
        day = datetime.strptime(date_text, "%Y%m%d").date()
    except ValueError as exc:
        raise QualitySummaryError("Invalid run trade date") from exc
    expected = _nonnegative(report.get("expected_securities"), "expected securities")
    if not expected:
        raise QualitySummaryError("Expected securities must be positive")
    workers = _nonnegative(report.get("workers"), "workers", optional=True)
    if workers == 0:
        raise QualitySummaryError("Workers must be positive")
    failure = report.get("failure")
    if (status == "SUCCESS" and failure is not None) or (
        status != "SUCCESS" and (not isinstance(failure, str) or not failure)
    ):
        raise QualitySummaryError("Failure information contradicts run status")
    event_path = run / "events.jsonl"
    if event_path.is_symlink():
        raise QualitySummaryError("Unsafe event path")
    if event_path.exists() and not event_path.is_file():
        raise QualitySummaryError("Event path is not a file")
    events_present = event_path.is_file()
    event_hash = _input(event_path, tracked) if events_present else None
    events = _events(event_path, run_id) if events_present else []
    result: dict[str, Any] = {
        "run_id": run_id,
        "trade_date": day,
        "run_status": status,
        "failure": failure,
        "expected_securities": expected,
        "workers": workers,
        "run_elapsed_seconds": _duration(report.get("elapsed_seconds"), "run duration"),
        "quality_status": "NOT_PUBLISHED_FOR_VERIFIED_RUN",
        "scope_label": None,
        "scope_interpretation": None,
        "quality_rows": None,
        "observed_securities": None,
        "provided_topics": None,
        "not_provided_topics": None,
        **{f"observed_{name}": None for name in _COUNTS},
        "failed_file_count": None,
        "failed_file_count_status": "NOT_COLLECTED",
        "events_status": "RECORDED" if events_present else "NOT_RECORDED",
        "events_count": len(events) if events_present else None,
        "run_report_path": str(report_path),
        "run_report_sha256": report_hash,
        "quality_path": None,
        "quality_sha256": None,
        "events_path": str(event_path) if events_present else None,
        "events_sha256": event_hash,
    }
    if status == "SUCCESS":
        summary_path, quality_path = run / "ads" / "summary.json", (
            run / "ads" / "ads_data_quality_overview.parquet"
        )
        _input(summary_path, tracked)
        summary = _object(summary_path)
        quality_hash = _input(quality_path, tracked)
        datasets = summary.get("datasets")
        info = datasets.get(quality_path.name) if isinstance(datasets, dict) else None
        scope, interpretation = summary.get("scope_label"), summary.get("scope_interpretation")
        if (
            not isinstance(info, dict)
            or info.get("sha256") != quality_hash
            or summary.get("version") != "1.0.0"
            or summary.get("trade_date") != date_text
            or summary.get("expected_securities") != expected
            or not isinstance(scope, str)
            or not scope
            or not isinstance(interpretation, str)
            or not interpretation
        ):
            raise QualitySummaryError("ADS summary does not match run or quality data")
        counts = _quality(quality_path, day=day, expected_securities=expected, scope=scope)
        run_counts = report.get("counts")
        if (
            info.get("rows") != counts["quality_rows"]
            or not isinstance(run_counts, dict)
            or run_counts.get(f"ads/{quality_path.name}") != counts["quality_rows"]
        ):
            raise QualitySummaryError("Quality ADS row counts do not reconcile")
        if not counts["not_provided_topics"] and (
            run_counts.get("audit_dwd_rows") != counts["observed_input_rows"]
            or run_counts.get("audit_quarantined_rows") != counts["observed_quarantined_rows"]
        ):
            raise QualitySummaryError("Quality ADS counts do not match the run audit")
        result.update(
            quality_status=(
                "COMPLETE_INPUTS" if not counts["not_provided_topics"] else "PARTIAL_INPUTS"
            ),
            scope_label=scope,
            scope_interpretation=interpretation,
            quality_path=str(quality_path),
            quality_sha256=quality_hash,
            **counts,
        )
    for path, digest in tracked.items():
        if path.is_symlink() or not path.is_file() or _hash(path) != digest:
            raise QualitySummaryError(f"Input changed during verification: {path}")
    if not events_present and (event_path.exists() or event_path.is_symlink()):
        raise QualitySummaryError("Event file appeared during verification")

    with tempfile.TemporaryDirectory(prefix=".day35-quality-", dir=output.parent) as temp:
        stage = Path(temp)
        data_files = {
            "ads_data_quality_run.parquet": pa.Table.from_pylist(
                [result], schema=_SUMMARY_SCHEMA
            ),
            "ads_data_quality_run_events.parquet": (
                pa.Table.from_pylist(events, schema=_EVENT_SCHEMA)
            ),
        }
        for name, table in data_files.items():
            pq.write_table(table, stage / name, compression="zstd")
        manifest = {
            "version": "1.0.0",
            "run_id": run_id,
            "run_status": status,
            "inputs": {str(path): digest for path, digest in tracked.items()},
            "datasets": {
                name: {"rows": table.num_rows, "sha256": _hash(stage / name)}
                for name, table in data_files.items()
            },
            "limitations": [
                "Coverage is the recorded manifest scope, not authoritative market coverage.",
                "Events are only from this run's top-level events file.",
                "Child-process peak RSS is not total system or concurrent worker memory.",
                "File-level failures are not collected; null does not mean zero.",
            ],
        }
        (stage / "summary.json").write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        output.mkdir()
        for name in [*data_files, "summary.json"]:
            os.link(stage / name, output / name)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = build_quality(args.run_dir, args.output)
        print(
            f"run_status={result['run_status']} quality={result['quality_status']} "
            f"output={args.output}"
        )
        return 0
    except (QualitySummaryError, OSError, json.JSONDecodeError, pa.ArrowException) as exc:
        print(f"Quality summary failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
