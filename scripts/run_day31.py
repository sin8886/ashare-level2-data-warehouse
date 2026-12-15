"""Run an explicit manifest scope through the existing single-day pipeline."""

from __future__ import annotations

import argparse
import csv
import hashlib
import importlib.metadata
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
KINDS = {"行情", "逐笔成交", "逐笔委托"}
DATASETS = {"行情": "market_snapshot", "逐笔成交": "tick_trade", "逐笔委托": "tick_order"}


class PipelineError(ValueError):
    """The input scope or a pipeline stage cannot be safely processed."""


def _hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _read_csv(path: Path, required: set[str]) -> tuple[list[str], list[dict[str, str]]]:
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        fields = reader.fieldnames or []
        if len(fields) != len(set(fields)) or not required.issubset(fields):
            raise PipelineError(f"Invalid columns in {path}")
        rows = list(reader)
    if not rows or any(None in row or None in row.values() for row in rows):
        raise PipelineError(f"Empty or malformed CSV: {path}")
    return fields, rows


def _scope(
    manifest: list[dict[str, str]], baseline: list[dict[str, str]], limit: int | None
) -> tuple[str, list[str], dict[str, list[dict[str, str]]], dict[str, list[dict[str, str]]]]:
    source: dict[str, list[dict[str, str]]] = {}
    seen: set[tuple[str, str]] = set()
    dates: set[str] = set()
    for row in manifest:
        symbol, kind, day = row["security_code"], row["file_type"], row["trade_date"]
        if not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol) or kind not in KINDS:
            raise PipelineError(f"Invalid manifest identity: {symbol}/{kind}")
        try:
            datetime.strptime(day, "%Y%m%d")
        except ValueError as exc:
            raise PipelineError(f"Invalid trade date: {day!r}") from exc
        if not re.fullmatch(r"[0-9]{8}", day) or (symbol, kind) in seen:
            raise PipelineError(f"Invalid or duplicate manifest entry: {symbol}/{kind}")
        seen.add((symbol, kind))
        dates.add(day)
        source.setdefault(symbol, []).append(row)
    if len(dates) != 1 or any({r["file_type"] for r in rows} != KINDS for rows in source.values()):
        raise PipelineError("Manifest must contain one date and exactly three types per security")
    symbols = list(source)
    if limit is not None:
        if limit <= 0 or limit > len(symbols):
            raise PipelineError("Requested security limit is outside the manifest scope")
        symbols = symbols[:limit]
    selected = set(symbols)
    expected: dict[str, list[dict[str, str]]] = {symbol: [] for symbol in symbols}
    baseline_seen: set[tuple[str, str]] = set()
    day = next(iter(dates))
    for row in baseline:
        symbol, kind = row["security_code"], row["file_type"]
        if symbol not in selected:
            continue
        key = (symbol, kind)
        if kind not in KINDS or key in baseline_seen or row["trade_date"] != day:
            raise PipelineError(f"Invalid baseline entry: {symbol}/{kind}")
        baseline_seen.add(key)
        try:
            count = int(row["data_rows"])
        except ValueError as exc:
            raise PipelineError(f"Invalid baseline row count: {symbol}/{kind}") from exc
        matching = next(item for item in source[symbol] if item["file_type"] == kind)
        if (
            count < 0
            or row["status"] != "SUCCESS"
            or matching["file_exists"].lower() != "true"
            or row["relative_path"] != matching["relative_path"]
        ):
            raise PipelineError(f"Unavailable or inconsistent input: {symbol}/{kind}")
        expected[symbol].append(row)
    if any({row["file_type"] for row in rows} != KINDS for rows in expected.values()):
        raise PipelineError("Baseline is incomplete for selected securities")
    return day, symbols, source, expected


def _write_csv(path: Path, fields: list[str], rows: list[dict[str, str]]) -> None:
    with path.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def _write_json(path: Path, value: Any) -> None:
    with path.open("x", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def _versions() -> dict[str, str]:
    files = [
        *ROOT.joinpath("src", "ashare_warehouse").rglob("*.py"),
        *ROOT.joinpath("scripts").glob("*.py"),
        *ROOT.joinpath("configs").rglob("*.yaml"),
        ROOT / "pyproject.toml",
    ]
    return {str(path.relative_to(ROOT)): _hash(path) for path in sorted(files)}


def _read_json(path: Path) -> dict[str, Any]:
    with path.open(encoding="utf-8") as stream:
        value = json.load(stream)
    if not isinstance(value, dict):
        raise PipelineError(f"Expected a JSON object: {path}")
    return value


def _source_hashes(
    folder: Path,
    data_root: Path,
    rows: list[dict[str, str]],
    day: str,
    symbol: str,
    ods_root: Path | None = None,
) -> dict[str, str]:
    result = {}
    for row in rows:
        relative = Path(row["relative_path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise PipelineError(f"Unsafe source path: {relative}")
        source = (data_root / relative).resolve()
        if not source.is_relative_to(data_root) or not source.is_file():
            raise PipelineError(f"Missing or unsafe source: {source}")
        ods_base = ods_root if ods_root is not None else folder / "ods"
        ods = ods_base / f"trade_date={day}" / DATASETS[row["file_type"]] / f"{symbol}.parquet"
        metadata = pq.ParquetFile(ods).metadata.metadata or {}
        expected = metadata.get(b"ods.source_sha256", b"").decode("ascii")
        observed = _hash(source)
        if observed != expected:
            raise PipelineError(f"Source changed after ODS ingestion: {source}")
        result[relative.as_posix()] = observed
    return result


def _checkpoint(
    folder: Path,
    output: Path,
    data_root: Path,
    rows: list[dict[str, str]],
    day: str,
    symbol: str,
    ods_root: Path | None = None,
) -> dict[str, Any]:
    source_hashes = _source_hashes(folder, data_root, rows, day, symbol, ods_root)
    audit = _read_json(folder / "audit" / "dwd_quality_report.json")
    if (
        audit.get("status") != "SUCCESS"
        or audit.get("expected_files") != 3
        or audit.get("file_status_counts") != {"AUDITED": 3}
    ):
        raise PipelineError(f"Audit is incomplete for {symbol}")
    totals = audit.get("audited_totals")
    if not isinstance(totals, dict) or any(
        not isinstance(key, str) or type(value) is not int or value < 0
        for key, value in totals.items()
    ):
        raise PipelineError(f"Invalid audited totals for {symbol}")
    counts = {f"audit_{name}": value for name, value in totals.items()}
    counts["quote_snapshot_rows"] = pq.ParquetFile(folder / "quote.parquet").metadata.num_rows
    for topic in ("trade", "order"):
        counts[f"{topic}_minute_rows"] = pq.ParquetFile(
            folder / topic / "minute_metrics.parquet"
        ).metadata.num_rows
    artifacts = {}
    for path in sorted(folder.rglob("*")):
        if path.is_symlink():
            raise PipelineError(f"Symlink in security output: {path}")
        if path.is_file():
            artifacts[str(path.relative_to(output))] = _hash(path)
    return {
        "symbol": symbol,
        "folder": str(folder.relative_to(output)),
        "source_sha256": source_hashes,
        "artifacts": artifacts,
        "counts": counts,
    }


def _publish_checkpoint(path: Path, value: dict[str, Any]) -> None:
    temporary = path.parent / f".{path.name}.{uuid.uuid4().hex}.tmp"
    try:
        _write_json(temporary, value)
        with temporary.open("rb") as stream:
            os.fsync(stream.fileno())
        os.link(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def _verify_checkpoint(
    path: Path,
    output: Path,
    data_root: Path,
    rows: list[dict[str, str]],
    day: str,
    symbol: str,
    ods_root: Path | None = None,
) -> dict[str, Any]:
    if path.is_symlink():
        raise PipelineError(f"Checkpoint cannot be a symlink: {path}")
    stored = _read_json(path)
    if stored.get("symbol") != symbol or not isinstance(stored.get("folder"), str):
        raise PipelineError(f"Invalid checkpoint identity: {path}")
    relative = Path(stored["folder"])
    if (
        len(relative.parts) != 3
        or relative.parts[:2] != ("attempts", symbol)
        or not re.fullmatch(r"[a-f0-9]{32}", relative.parts[2])
    ):
        raise PipelineError(f"Invalid checkpoint folder: {relative}")
    folder = output / relative
    if any(part.is_symlink() for part in (output / "attempts", folder.parent, folder)):
        raise PipelineError(f"Symlink in checkpoint folder: {folder}")
    if not folder.is_dir():
        raise PipelineError(f"Invalid checkpoint folder: {folder}")
    counts = stored.get("counts")
    if not isinstance(counts, dict) or any(
        not isinstance(key, str) or type(value) is not int or value < 0
        for key, value in counts.items()
    ):
        raise PipelineError(f"Invalid checkpoint counts: {path}")
    actual = _checkpoint(folder, output, data_root, rows, day, symbol, ods_root)
    if actual != stored:
        raise PipelineError(f"Checkpoint artifacts or source changed: {path}")
    return stored


def _write_report(path: Path, report: dict[str, Any], events: list[dict[str, Any]]) -> None:
    stages: dict[str, dict[str, Any]] = {}
    for event in events:
        item = stages.setdefault(
            event["stage"], {"success": 0, "failed": 0, "seconds": 0.0, "peak": None}
        )
        item["success" if event["status"] == "SUCCESS" else "failed"] += 1
        item["seconds"] += event["elapsed_seconds"]
        peak = event.get("peak_rss_mib")
        if peak is not None:
            item["peak"] = max(item["peak"] or 0, peak)
    with path.open("x", encoding="utf-8") as stream:
        stream.write("# Day 31 pipeline run\n\n")
        for key in (
            "status",
            "scope",
            "trade_date",
            "expected_securities",
            "expected_files",
            "baseline_rows",
            "manifest_sha256",
            "baseline_sha256",
            "started_at",
            "ended_at",
            "elapsed_seconds",
            "failure",
        ):
            stream.write(f"- {key}: {report[key]}\n")
        stream.write("\n## Observed rows\n\n")
        for name, count in report["counts"].items():
            stream.write(f"- {name}: {count}\n")
        stream.write("\n## Stages\n\n")
        stream.write("| Stage | Success | Failed/interrupted | Seconds | Max child RSS MiB |\n")
        stream.write("|---|---:|---:|---:|---:|\n")
        for stage, item in stages.items():
            stream.write(
                f"| {stage} | {item['success']} | {item['failed']} | "
                f"{item['seconds']:.3f} | {item['peak']} |\n"
            )
        stream.write(
            "\nRSS is the Linux wait4 peak for an individual child, not total system memory. "
            "Stage durations are for this invocation; previous attempts have separate reports. "
            "Disk reserve is checked before each stage, not continuously. "
            "Baseline counts are historical until audited. This scope is the manifest scope, "
            "not an independently verified complete market. See events.jsonl and stage logs.\n"
        )


def _run_stage(
    stage: str,
    symbol: str | None,
    command: list[str],
    log: Path,
    events: list[dict[str, Any]],
    event_stream: Any,
    output_parent: Path,
    reserve_bytes: int,
    temp_reserve_bytes: int,
) -> None:
    start = time.monotonic()
    event: dict[str, Any] = {
        "stage": stage,
        "symbol": symbol,
        "started_at": datetime.now(UTC).isoformat(),
        "command": command,
        "log": str(log),
        "output_free_bytes": shutil.disk_usage(output_parent).free,
        "temp_free_bytes": shutil.disk_usage(tempfile.gettempdir()).free,
    }
    try:
        if (
            event["output_free_bytes"] < reserve_bytes
            or event["temp_free_bytes"] < temp_reserve_bytes
        ):
            raise PipelineError("Free disk space is below the configured reserve")
        with log.open("x", encoding="utf-8") as stream:
            process = subprocess.Popen(command, cwd=ROOT, stdout=stream, stderr=subprocess.STDOUT)
            try:
                _, status, usage = os.wait4(process.pid, 0)
            except BaseException:
                if process.poll() is None:
                    process.terminate()
                process.wait()
                raise
            process.returncode = os.waitstatus_to_exitcode(status)
        event["exit_code"] = process.returncode
        event["peak_rss_mib"] = round(usage.ru_maxrss / 1024, 2)
        if process.returncode:
            raise PipelineError(f"{stage} failed for {symbol or 'market'}; see {log}")
        event["status"] = "SUCCESS"
    except (OSError, PipelineError) as exc:
        event["status"] = "FAILED"
        event["error"] = f"{type(exc).__name__}: {exc}"
        raise
    except KeyboardInterrupt:
        event["status"] = "INTERRUPTED"
        event["error"] = "Interrupted by user"
        raise
    finally:
        event["elapsed_seconds"] = round(time.monotonic() - start, 3)
        events.append(event)
        event_stream.write(json.dumps(event, ensure_ascii=False) + "\n")
        event_stream.flush()
        os.fsync(event_stream.fileno())


def run(args: argparse.Namespace) -> int:
    if not sys.platform.startswith("linux") or not hasattr(os, "wait4"):
        raise PipelineError("Run this entry point on Linux or WSL")
    import fcntl

    output = args.output.resolve()
    ods_root = args.ods_root.resolve() if args.ods_root else None
    if args.resume:
        if not output.is_dir() or not (output / "run_request.json").is_file():
            raise PipelineError("Resume requires an existing initialized run directory")
    elif output.exists():
        raise PipelineError("Output directory already exists")
    if not args.data_root.resolve().is_dir() or not output.parent.is_dir():
        raise PipelineError("Data root and output parent must exist")
    ods_root = args.ods_root.resolve() if args.ods_root else None
    if ods_root is not None and not ods_root.is_dir():
        raise PipelineError(f"ODS root does not exist: {ods_root}")
    for source in (
        args.manifest.resolve(),
        args.baseline.resolve(),
        args.data_root.resolve(),
        ROOT / "configs",
        *([ods_root] if ods_root is not None else []),
    ):
        if output == source or output.is_relative_to(source) or source.is_relative_to(output):
            raise PipelineError(f"Output overlaps input or configuration: {source}")
    if not args.resume:
        output.mkdir()
    with (output / ".run.lock").open("a+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise PipelineError("Another process is using this run directory") from exc
        return _run_locked(args)


def _run_locked(args: argparse.Namespace) -> int:
    manifest, baseline, data_root = (
        args.manifest.resolve(),
        args.baseline.resolve(),
        args.data_root.resolve(),
    )
    ods_root = args.ods_root.resolve() if args.ods_root else None
    output = args.output.resolve()
    if args.reserve_gib < 0 or args.temp_reserve_gib < 0:
        raise PipelineError("Disk reserves must be nonnegative")
    hashes = {"manifest": _hash(manifest), "baseline": _hash(baseline)}
    manifest_fields, manifest_rows = _read_csv(
        manifest,
        {
            "trade_date",
            "security_code",
            "file_type",
            "relative_path",
            "file_size_bytes",
            "file_exists",
        },
    )
    baseline_fields, baseline_rows = _read_csv(
        baseline,
        {"trade_date", "security_code", "file_type", "relative_path", "data_rows", "status"},
    )
    day, symbols, sources, baselines = _scope(manifest_rows, baseline_rows, args.limit_securities)
    if hashes != {"manifest": _hash(manifest), "baseline": _hash(baseline)}:
        raise PipelineError("Manifest or baseline changed while reading")
    versions = _versions()
    dependencies = {
        name: importlib.metadata.version(name) for name in ("pyarrow", "duckdb", "PyYAML")
    }
    request = {
        "trade_date": day,
        "limit_securities": args.limit_securities,
        "all": args.all,
        "manifest_path": str(manifest),
        "baseline_path": str(baseline),
        "data_root": str(data_root),
        "ods_root": str(ods_root) if ods_root is not None else None,
        "input_sha256": hashes,
        "python": sys.version,
        "dependencies": dependencies,
    }
    if args.resume:
        if _read_json(output / "run_request.json") != request:
            raise PipelineError("Resume request, input files or runtime changed")
        if _read_json(output / "input_versions.json") != versions:
            raise PipelineError("Code or configuration changed since the original run")
    else:
        _write_json(output / "input_versions.json", versions)
        for name in ("attempts", "checkpoints", "runs"):
            (output / name).mkdir()
        _write_json(output / "run_request.json", request)
    run_id = uuid.uuid4().hex
    run_dir = output / "runs" / run_id
    run_dir.mkdir()
    events: list[dict[str, Any]] = []
    started_at = datetime.now(UTC).isoformat()
    start = time.monotonic()
    report: dict[str, Any] = {
        "status": "RUNNING",
        "trade_date": day,
        "scope": "ALL_MANIFEST_SECURITIES" if args.all else "FIRST_N_MANIFEST_SECURITIES",
        "expected_securities": len(symbols),
        "expected_files": len(symbols) * 3,
        "baseline_rows": sum(
            int(row["data_rows"]) for symbol in symbols for row in baselines[symbol]
        ),
        "manifest_path": str(manifest),
        "manifest_sha256": hashes["manifest"],
        "baseline_path": str(baseline),
        "baseline_sha256": hashes["baseline"],
        "data_root": str(data_root),
        "started_at": started_at,
        "failure": None,
        "counts": {},
        "run_id": run_id,
        "resumed": args.resume,
        "reused_securities": 0,
    }
    market_items = []
    counts: Counter[str] = Counter()
    reserve = args.reserve_gib * 1024**3
    temp_reserve = args.temp_reserve_gib * 1024**3
    try:
        with (run_dir / "events.jsonl").open("x", encoding="utf-8") as event_stream:

            def execute(stage: str, symbol: str | None, argv: list[str], log: Path) -> None:
                _run_stage(
                    stage,
                    symbol,
                    [sys.executable, "-B", str(ROOT / "scripts" / argv[0]), *argv[1:]],
                    log,
                    events,
                    event_stream,
                    output,
                    reserve,
                    temp_reserve,
                )
                print(f"SUCCESS {stage} {symbol or 'market'}", flush=True)

            for index, symbol in enumerate(symbols, 1):
                marker = output / "checkpoints" / f"{symbol}.json"
                if marker.exists() or marker.is_symlink():
                    checkpoint = _verify_checkpoint(
                        marker, output, data_root, sources[symbol], day, symbol, ods_root
                    )
                    folder = output / checkpoint["folder"]
                    counts.update(checkpoint["counts"])
                    report["counts"] = dict(counts)
                    report["reused_securities"] += 1
                    market_items.append(
                        {
                            "symbol": symbol,
                            "quote": str(folder / "quote.parquet"),
                            "trade": str(folder / "trade"),
                            "order": str(folder / "order"),
                        }
                    )
                    print(f"[{index}/{len(symbols)}] SKIPPED_VERIFIED {symbol}", flush=True)
                    continue
                folder = output / "attempts" / symbol / run_id
                folder.mkdir(parents=True)
                manifest_part, baseline_part = folder / "manifest.csv", folder / "baseline.csv"
                _write_csv(manifest_part, manifest_fields, sources[symbol])
                _write_csv(baseline_part, baseline_fields, baselines[symbol])
                ods = ods_root if ods_root is not None else folder / "ods"
                dwd, audit = folder / "dwd", folder / "audit"
                quote, trade, order = folder / "quote.parquet", folder / "trade", folder / "order"
                print(f"[{index}/{len(symbols)}] {symbol}", flush=True)
                if ods_root is None:
                    execute(
                        "ods",
                        symbol,
                        [
                            "run_ods.py",
                            "--manifest",
                            str(manifest_part),
                            "--data-root",
                            str(data_root),
                            "--trade-date",
                            day,
                            "--output-root",
                            str(ods),
                            "--batch-id",
                            f"{output.name}-{symbol}",
                            "--limit-securities",
                            "1",
                        ],
                        folder / "ods.log",
                    )
                execute(
                    "dwd",
                    symbol,
                    [
                        "run_dwd.py",
                        "--manifest",
                        str(manifest_part),
                        "--ods-root",
                        str(ods),
                        "--trade-date",
                        day,
                        "--output-root",
                        str(dwd),
                    ],
                    folder / "dwd.log",
                )
                execute(
                    "audit",
                    symbol,
                    [
                        "audit_dwd.py",
                        "--batch-root",
                        str(dwd),
                        "--baseline",
                        str(baseline_part),
                        "--output-dir",
                        str(audit),
                    ],
                    folder / "audit.log",
                )
                common = ["--batch-root", str(dwd), "--trade-date", day, "--symbol", symbol]
                execute(
                    "quote",
                    symbol,
                    [
                        "build_quote_metrics.py",
                        *common,
                        "--levels",
                        "10",
                        "--output",
                        str(quote),
                    ],
                    folder / "quote.log",
                )
                execute(
                    "trade",
                    symbol,
                    [
                        "build_trade_metrics.py",
                        *common,
                        "--output",
                        str(trade),
                    ],
                    folder / "trade.log",
                )
                execute(
                    "order",
                    symbol,
                    [
                        "build_order_metrics.py",
                        *common,
                        "--audit-report",
                        str(audit / "dwd_quality_report.json"),
                        "--output",
                        str(order),
                    ],
                    folder / "order.log",
                )
                if _versions() != versions:
                    raise PipelineError("Code or configuration changed during processing")
                checkpoint = _checkpoint(
                    folder, output, data_root, sources[symbol], day, symbol, ods_root
                )
                _publish_checkpoint(marker, checkpoint)
                counts.update(checkpoint["counts"])
                report["counts"] = dict(counts)
                market_items.append(
                    {
                        "symbol": symbol,
                        "quote": str(quote),
                        "trade": str(trade),
                        "order": str(order),
                    }
                )
            if hashes != {"manifest": _hash(manifest), "baseline": _hash(baseline)}:
                raise PipelineError("Manifest or baseline changed during processing")
            if _versions() != versions:
                raise PipelineError("Code or configuration changed during processing")
            for symbol in symbols:
                _verify_checkpoint(
                    output / "checkpoints" / f"{symbol}.json",
                    output,
                    data_root,
                    sources[symbol],
                    day,
                    symbol,
                    ods_root,
                )
            market_manifest = run_dir / "market_manifest.json"
            _write_json(
                market_manifest,
                {
                    "scope_label": report["scope"],
                    "trade_date": day,
                    "securities": market_items,
                },
            )
            execute(
                "market",
                None,
                [
                    "build_market_metrics.py",
                    "--manifest",
                    str(market_manifest),
                    "--output",
                    str(run_dir / "market"),
                ],
                run_dir / "market.log",
            )
            execute(
                "ads",
                None,
                [
                    "build_ads.py",
                    "--market-dir",
                    str(run_dir / "market"),
                    "--output",
                    str(run_dir / "ads"),
                ],
                run_dir / "ads.log",
            )
            if _versions() != versions:
                raise PipelineError("Code or configuration changed during market or ADS processing")
            with (run_dir / "ads" / "summary.json").open(encoding="utf-8") as stream:
                ads_summary = json.load(stream)
            for name, info in ads_summary["datasets"].items():
                counts[f"ads/{name}"] = info["rows"]
            report["counts"] = dict(counts)
        report["status"] = "SUCCESS"
    except (OSError, ValueError, KeyError, TypeError) as exc:
        report["status"] = "FAILED"
        report["failure"] = f"{type(exc).__name__}: {exc}"
    except KeyboardInterrupt:
        report["status"] = "INTERRUPTED"
        report["failure"] = "Interrupted by user"
    finally:
        report["ended_at"] = datetime.now(UTC).isoformat()
        report["elapsed_seconds"] = round(time.monotonic() - start, 3)
        report["stages"] = dict(Counter(f"{event['stage']}:{event['status']}" for event in events))
        report["python"] = sys.version
        report["dependencies"] = dependencies
        _write_json(run_dir / "run_report.json", report)
        _write_report(run_dir / "full_pipeline_run.md", report, events)
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["status"] == "SUCCESS" else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--manifest", type=Path, default=ROOT / "reports/manifest/file_manifest.csv"
    )
    parser.add_argument("--baseline", type=Path, default=ROOT / "reports/row_count_summary.csv")
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument(
        "--ods-root",
        type=Path,
        help="Reuse a previously completed date-partitioned ODS root instead of rebuilding ODS.",
    )
    parser.add_argument("--output", type=Path, required=True)
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument("--limit-securities", type=int)
    scope.add_argument("--all", action="store_true")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--reserve-gib", type=int, default=10)
    parser.add_argument("--temp-reserve-gib", type=int, default=1)
    try:
        return run(parser.parse_args())
    except (OSError, PipelineError) as exc:
        print(f"PRECHECK ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
