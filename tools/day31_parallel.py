"""Run independent Day 31 shards with bounded concurrency and legacy checkpoint reuse."""

from __future__ import annotations

import argparse
import importlib.metadata
import importlib.util
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from collections import Counter
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("day31_legacy", ROOT / "scripts" / "run_day31.py")
if SPEC is None or SPEC.loader is None:
    raise RuntimeError("Cannot load the existing Day 31 pipeline")
legacy = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(legacy)


def _chunks(symbols: list[str], size: int) -> list[list[str]]:
    return [symbols[index : index + size] for index in range(0, len(symbols), size)]


def _lock(path: Path, shared: bool, stack: ExitStack) -> None:
    import fcntl

    stream = stack.enter_context(path.open("rb" if shared else "a+b"))
    try:
        fcntl.flock(stream, (fcntl.LOCK_SH if shared else fcntl.LOCK_EX) | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        raise legacy.PipelineError(f"Another process is using {path.parent}") from exc


def _check_versions(versions: dict[str, str], self_hash: str) -> None:
    if legacy._versions() != versions or legacy._hash(Path(__file__)) != self_hash:
        raise legacy.PipelineError("Code or configuration changed during the run")


def _validate_csv(path: Path, fields: list[str], rows: list[dict[str, str]], resume: bool) -> None:
    if resume:
        actual_fields, actual_rows = legacy._read_csv(path, set(fields))
        if actual_fields != fields or actual_rows != rows:
            raise legacy.PipelineError(f"Shard input changed: {path}")
    else:
        legacy._write_csv(path, fields, rows)


def _stop_children(running: dict[int, tuple[subprocess.Popen[bytes], Any]]) -> None:
    for process, _ in running.values():
        try:
            os.killpg(process.pid, signal.SIGINT)
        except ProcessLookupError:
            pass
    for process, stream in running.values():
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait()
        finally:
            stream.close()
    running.clear()


def _run_shards(commands: list[tuple[int, list[str]]], run_dir: Path, workers: int) -> None:
    pending = iter(commands)
    running: dict[int, tuple[subprocess.Popen[bytes], Any]] = {}
    exhausted = False
    try:
        while running or not exhausted:
            while len(running) < workers and not exhausted:
                try:
                    index, command = next(pending)
                except StopIteration:
                    exhausted = True
                    break
                log = run_dir / f"shard-{index:04d}.log"
                stream = log.open("xb")
                try:
                    process = subprocess.Popen(
                        command,
                        cwd=ROOT,
                        stdout=stream,
                        stderr=subprocess.STDOUT,
                        start_new_session=True,
                    )
                except BaseException:
                    stream.close()
                    raise
                running[index] = (process, stream)
                print(f"START shard={index:04d} pid={process.pid} log={log}", flush=True)
            for index, (process, stream) in list(running.items()):
                code = process.poll()
                if code is None:
                    continue
                if code:
                    raise legacy.PipelineError(
                        f"Shard {index:04d} failed with exit code {code}; "
                        f"see {run_dir / f'shard-{index:04d}.log'}"
                    )
                stream.close()
                del running[index]
                print(f"SUCCESS shard={index:04d}", flush=True)
            if running:
                time.sleep(0.25)
    finally:
        _stop_children(running)


def _legacy_request(
    root: Path,
    data_root: Path,
    manifest: Path,
    baseline: Path,
    hashes: dict[str, str],
    versions: dict[str, str],
    day: str,
    dependencies: dict[str, str],
) -> None:
    request = legacy._read_json(root / "run_request.json")
    expected = {
        "trade_date": day,
        "limit_securities": None,
        "all": True,
        "manifest_path": str(manifest),
        "baseline_path": str(baseline),
        "data_root": str(data_root),
        "input_sha256": hashes,
        "python": sys.version,
        "dependencies": dependencies,
    }
    if request != expected or legacy._read_json(root / "input_versions.json") != versions:
        raise legacy.PipelineError("Legacy run inputs, runtime, code or configuration changed")


def run(args: argparse.Namespace) -> int:
    if not sys.platform.startswith("linux") or not hasattr(os, "wait4"):
        raise legacy.PipelineError("Run this entry point on Linux or WSL")
    if args.workers not in (1, 2) or args.shard_size < 1:
        raise legacy.PipelineError("Workers must be 1 or 2 and shard size must be positive")
    if args.reserve_gib < 0 or args.temp_reserve_gib < 0:
        raise legacy.PipelineError("Disk reserves must be nonnegative")
    output = args.output.resolve()
    data_root = args.data_root.resolve()
    manifest = args.manifest.resolve()
    baseline = args.baseline.resolve()
    old = args.legacy_output.resolve() if args.legacy_output else None
    if not data_root.is_dir() or not output.parent.is_dir():
        raise legacy.PipelineError("Data root and output parent must exist")
    for source in (data_root, manifest, baseline, ROOT / "configs", old):
        if source is not None and (
            output == source or output.is_relative_to(source) or source.is_relative_to(output)
        ):
            raise legacy.PipelineError(f"Output overlaps input: {source}")
    if args.resume:
        if not (output / "parallel_request.json").is_file():
            raise legacy.PipelineError("Resume requires an initialized parallel output")
    elif output.exists():
        raise legacy.PipelineError("Output directory already exists")
    if old is not None and not (old / ".run.lock").is_file():
        raise legacy.PipelineError("Legacy run lock is missing")

    hashes = {"manifest": legacy._hash(manifest), "baseline": legacy._hash(baseline)}
    manifest_fields, manifest_rows = legacy._read_csv(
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
    baseline_fields, baseline_rows = legacy._read_csv(
        baseline,
        {"trade_date", "security_code", "file_type", "relative_path", "data_rows", "status"},
    )
    day, symbols, sources, baselines = legacy._scope(
        manifest_rows, baseline_rows, args.limit_securities
    )
    if hashes != {"manifest": legacy._hash(manifest), "baseline": legacy._hash(baseline)}:
        raise legacy.PipelineError("Manifest or baseline changed while reading")
    versions = legacy._versions()
    self_hash = legacy._hash(Path(__file__))
    dependencies = {
        name: importlib.metadata.version(name) for name in ("pyarrow", "duckdb", "PyYAML")
    }
    if not args.resume:
        output.mkdir()
    with ExitStack() as stack:
        _lock(output / ".run.lock", False, stack)
        if old is not None:
            _lock(old / ".run.lock", True, stack)
            _legacy_request(old, data_root, manifest, baseline, hashes, versions, day, dependencies)
        legacy_symbols = [
            symbol
            for symbol in symbols
            if old is not None and (old / "checkpoints" / f"{symbol}.json").exists()
        ]
        legacy_set = set(legacy_symbols)
        chunks = _chunks(
            [symbol for symbol in symbols if symbol not in legacy_set], args.shard_size
        )
        request = {
            "manifest": str(manifest),
            "baseline": str(baseline),
            "data_root": str(data_root),
            "legacy_output": str(old) if old else None,
            "hashes": hashes,
            "versions": versions,
            "parallel_code_sha256": self_hash,
            "python": sys.version,
            "dependencies": dependencies,
            "limit_securities": args.limit_securities,
            "all": args.all,
            "shard_size": args.shard_size,
            "legacy_symbols": legacy_symbols,
            "chunks": chunks,
        }
        request_path = output / "parallel_request.json"
        if args.resume:
            if legacy._read_json(request_path) != request:
                raise legacy.PipelineError(
                    "Parallel request, inputs, code, runtime or legacy markers changed"
                )
        else:
            (output / "shards").mkdir()
            (output / "runs").mkdir()
            legacy._write_json(request_path, request)
        return _run_locked(
            args,
            output,
            old,
            data_root,
            day,
            symbols,
            sources,
            baselines,
            chunks,
            manifest_fields,
            baseline_fields,
            hashes,
            manifest,
            baseline,
            versions,
            self_hash,
        )


def _run_locked(
    args: argparse.Namespace,
    output: Path,
    old: Path | None,
    data_root: Path,
    day: str,
    symbols: list[str],
    sources: dict[str, list[dict[str, str]]],
    baselines: dict[str, list[dict[str, str]]],
    chunks: list[list[str]],
    manifest_fields: list[str],
    baseline_fields: list[str],
    hashes: dict[str, str],
    manifest: Path,
    baseline: Path,
    versions: dict[str, str],
    self_hash: str,
) -> int:
    run_id = uuid.uuid4().hex
    run_dir = output / "runs" / run_id
    run_dir.mkdir()
    started = time.monotonic()
    report: dict[str, Any] = {
        "run_id": run_id,
        "status": "RUNNING",
        "started_at": datetime.now(UTC).isoformat(),
        "trade_date": day,
        "expected_securities": len(symbols),
        "workers": args.workers,
        "legacy_securities": 0,
        "shards": len(chunks),
        "failure": None,
    }
    shard_locks = ExitStack()
    try:
        if old is not None:
            new_symbols = {item for chunk in chunks for item in chunk}
            old_symbols = [symbol for symbol in symbols if symbol not in new_symbols]
            for index, symbol in enumerate(old_symbols, 1):
                legacy._verify_checkpoint(
                    old / "checkpoints" / f"{symbol}.json",
                    old,
                    data_root,
                    sources[symbol],
                    day,
                    symbol,
                )
                if index % 100 == 0 or index == len(old_symbols):
                    print(f"LEGACY VERIFIED {index}/{len(old_symbols)}", flush=True)
        shard_roots: dict[str, Path] = {}
        commands = []
        for index, chunk in enumerate(chunks):
            folder = output / "shards" / f"{index:04d}"
            if not folder.exists():
                folder.mkdir()
            part_manifest, part_baseline = folder / "manifest.csv", folder / "baseline.csv"
            _validate_csv(
                part_manifest,
                manifest_fields,
                [row for symbol in chunk for row in sources[symbol]],
                part_manifest.exists(),
            )
            _validate_csv(
                part_baseline,
                baseline_fields,
                [row for symbol in chunk for row in baselines[symbol]],
                part_baseline.exists(),
            )
            shard_output = folder / "pipeline"
            for symbol in chunk:
                shard_roots[symbol] = shard_output
            markers = [shard_output / "checkpoints" / f"{symbol}.json" for symbol in chunk]
            if shard_output.exists() and all(path.is_file() for path in markers):
                _legacy_request(
                    shard_output,
                    data_root,
                    part_manifest,
                    part_baseline,
                    {
                        "manifest": legacy._hash(part_manifest),
                        "baseline": legacy._hash(part_baseline),
                    },
                    versions,
                    day,
                    {
                        name: importlib.metadata.version(name)
                        for name in ("pyarrow", "duckdb", "PyYAML")
                    },
                )
                continue
            command = [
                sys.executable,
                "-B",
                str(ROOT / "scripts" / "run_day31.py"),
                "--manifest",
                str(part_manifest),
                "--baseline",
                str(part_baseline),
                "--data-root",
                str(data_root),
                "--output",
                str(shard_output),
                "--all",
                "--reserve-gib",
                str(args.reserve_gib),
                "--temp-reserve-gib",
                str(args.temp_reserve_gib),
            ]
            if shard_output.exists():
                command.append("--resume")
            commands.append((index, command))
        _check_versions(versions, self_hash)
        _run_shards(commands, run_dir, args.workers)
        for root in sorted(set(shard_roots.values())):
            _lock(root / ".run.lock", True, shard_locks)
        if hashes != {"manifest": legacy._hash(manifest), "baseline": legacy._hash(baseline)}:
            raise legacy.PipelineError("Manifest or baseline changed during processing")
        _check_versions(versions, self_hash)
        counts: Counter[str] = Counter()
        market_items = []
        for index, symbol in enumerate(symbols, 1):
            root = shard_roots.get(symbol, old)
            if root is None:
                raise legacy.PipelineError(f"Missing checkpoint root for {symbol}")
            checkpoint = legacy._verify_checkpoint(
                root / "checkpoints" / f"{symbol}.json",
                root,
                data_root,
                sources[symbol],
                day,
                symbol,
            )
            if root == old:
                report["legacy_securities"] += 1
            folder = root / checkpoint["folder"]
            counts.update(checkpoint["counts"])
            market_items.append(
                {
                    "symbol": symbol,
                    "quote": str(folder / "quote.parquet"),
                    "trade": str(folder / "trade"),
                    "order": str(folder / "order"),
                }
            )
            if index % 100 == 0 or index == len(symbols):
                print(f"VERIFIED {index}/{len(symbols)}", flush=True)
        market_manifest = run_dir / "market_manifest.json"
        legacy._write_json(
            market_manifest,
            {
                "scope_label": "ALL_MANIFEST_SECURITIES"
                if args.all
                else "FIRST_N_MANIFEST_SECURITIES",
                "trade_date": day,
                "securities": market_items,
            },
        )
        events: list[dict[str, Any]] = []
        with (run_dir / "events.jsonl").open("x", encoding="utf-8") as event_stream:
            for stage, argv in (
                (
                    "market",
                    [
                        "build_market_metrics.py",
                        "--manifest",
                        str(market_manifest),
                        "--output",
                        str(run_dir / "market"),
                    ],
                ),
                (
                    "ads",
                    [
                        "build_ads.py",
                        "--market-dir",
                        str(run_dir / "market"),
                        "--output",
                        str(run_dir / "ads"),
                    ],
                ),
            ):
                legacy._run_stage(
                    stage,
                    None,
                    [sys.executable, "-B", str(ROOT / "scripts" / argv[0]), *argv[1:]],
                    run_dir / f"{stage}.log",
                    events,
                    event_stream,
                    output,
                    args.reserve_gib * 1024**3,
                    args.temp_reserve_gib * 1024**3,
                )
        _check_versions(versions, self_hash)
        ads_summary = legacy._read_json(run_dir / "ads" / "summary.json")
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
        shard_locks.close()
        report["ended_at"] = datetime.now(UTC).isoformat()
        report["elapsed_seconds"] = round(time.monotonic() - started, 3)
        legacy._write_json(run_dir / "run_report.json", report)
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
    return 0 if report["status"] == "SUCCESS" else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--legacy-output", type=Path)
    parser.add_argument(
        "--manifest", type=Path, default=ROOT / "reports" / "manifest" / "file_manifest.csv"
    )
    parser.add_argument("--baseline", type=Path, default=ROOT / "reports" / "row_count_summary.csv")
    scope = parser.add_mutually_exclusive_group(required=True)
    scope.add_argument("--all", action="store_true")
    scope.add_argument("--limit-securities", type=int)
    parser.add_argument("--workers", type=int, default=1)
    parser.add_argument("--shard-size", type=int, default=32)
    parser.add_argument("--reserve-gib", type=int, default=10)
    parser.add_argument("--temp-reserve-gib", type=int, default=1)
    parser.add_argument("--resume", action="store_true")
    try:
        return run(parser.parse_args())
    except (OSError, legacy.PipelineError) as exc:
        print(f"PRECHECK ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
