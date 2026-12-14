"""Capture a verifiable single-day run configuration and evidence inventory."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
_SHA = re.compile(r"[a-f0-9]{64}")
_RUN_ID = re.compile(r"[a-f0-9]{32}")


class CaptureError(ValueError):
    """Run evidence is missing, inconsistent, or changed."""


def _hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _track(path: Path, tracked: dict[Path, str]) -> str:
    path = path.resolve() if not path.is_symlink() else path
    if path.is_symlink() or not path.is_file():
        raise CaptureError(f"Missing or unsafe evidence: {path}")
    digest = _hash(path)
    tracked[path] = digest
    return digest


def _json(path: Path, tracked: dict[Path, str]) -> dict[str, Any]:
    _track(path, tracked)
    with path.open(encoding="utf-8") as stream:
        value = json.load(stream)
    if not isinstance(value, dict):
        raise CaptureError(f"Expected a JSON object: {path}")
    return value


def _valid_sha(value: Any) -> bool:
    return isinstance(value, str) and _SHA.fullmatch(value) is not None


def _current_versions(
    historical: dict[str, str], root: Path, tracked: dict[Path, str]
) -> dict[str, Any]:
    if not historical or any(
        not isinstance(name, str)
        or PurePosixPath(name).is_absolute()
        or ".." in PurePosixPath(name).parts
        or not _valid_sha(digest)
        for name, digest in historical.items()
    ):
        raise CaptureError("Invalid historical version manifest")
    files = [
        *root.joinpath("src", "ashare_warehouse").rglob("*.py"),
        *root.joinpath("scripts").glob("*.py"),
        *root.joinpath("configs").rglob("*.yaml"),
        root / "pyproject.toml",
    ]
    current: dict[str, str] = {}
    for path in files:
        if path.is_symlink() or not path.is_file() or not path.resolve().is_relative_to(root):
            raise CaptureError(f"Unsafe current code or configuration path: {path}")
        current[path.relative_to(root).as_posix()] = _track(path, tracked)
    changed = {
        name: {"historical": historical[name], "current": current[name]}
        for name in sorted(historical.keys() & current.keys())
        if historical[name] != current[name]
    }
    return {
        "matched_files": sum(
            historical[name] == current[name] for name in historical.keys() & current.keys()
        ),
        "changed": changed,
        "missing": sorted(historical.keys() - current.keys()),
        "added": {name: current[name] for name in sorted(current.keys() - historical.keys())},
        "scope": "Day 31 version manifest: src Python, top-level scripts, YAML and pyproject",
    }


def _benchmarks(directory: Path, day: str, tracked: dict[Path, str]) -> list[dict[str, Any]]:
    files = sorted(directory.glob("*.json"))
    if not files:
        raise CaptureError("No benchmark evidence found")
    result = []
    for path in files:
        report = _json(path, tracked)
        scenarios = report.get("scenarios")
        if (
            report.get("status") != "RECORDED"
            or report.get("trade_date") != day
            or not isinstance(report.get("symbol"), str)
            or not isinstance(report.get("data_type"), str)
            or not isinstance(report.get("method"), str)
            or not report["method"]
            or not isinstance(report.get("batch_root"), str)
            or not report["batch_root"]
            or not isinstance(scenarios, dict)
        ):
            raise CaptureError(f"Invalid or incomplete benchmark: {path}")
        measures = {}
        for name in ("scan", "symbol", "symbol_time", "bounded_fetch"):
            item = scenarios.get(name)
            if (
                not isinstance(item, dict)
                or type(item.get("elapsed_seconds")) not in (int, float)
                or not 0 <= item["elapsed_seconds"] < float("inf")
                or type(item.get("result_rows")) is not int
                or item["result_rows"] < 0
            ):
                raise CaptureError(f"Invalid benchmark scenario: {path}/{name}")
            measures[name] = {
                "elapsed_seconds": item["elapsed_seconds"],
                "result_rows": item["result_rows"],
                "coverage": item.get("coverage"),
                "filters": item.get("filters"),
            }
        result.append(
            {
                "path": str(path.resolve()),
                "sha256": tracked[path.resolve()],
                "symbol": report["symbol"],
                "data_type": report["data_type"],
                "batch_root": report.get("batch_root"),
                "method": report.get("method"),
                "environment": report.get("environment"),
                "scenarios": measures,
            }
        )
    return result


def _sample_evidence(
    directory: Path,
    day: str,
    manifest_hash: str,
    request_hash: str,
    scope: set[str],
    tracked: dict[Path, str],
) -> dict[str, Any]:
    sample = _json(directory / "sample.json", tracked)
    selected = sample.get("sample")
    if (
        sample.get("status") != "SELECTED"
        or sample.get("trade_date") != day
        or not isinstance(selected, list)
        or not selected
        or sample.get("manifest_sha256") != manifest_hash
        or sample.get("parallel_request_sha256") != request_hash
        or sample.get("population") != len(scope)
    ):
        raise CaptureError("Invalid Day 34 sample selection")
    seen: set[str] = set()
    total_raw = total_quotes = total_trade = total_order = 0
    for item in selected:
        if not isinstance(item, dict):
            raise CaptureError("Invalid sampled security")
        symbol = item.get("symbol")
        if not isinstance(symbol, str) or not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol):
            raise CaptureError("Invalid sampled security")
        if symbol not in scope or symbol in seen or item.get("checkpoint_present") is not True:
            raise CaptureError("Duplicate or incomplete sampled security")
        seen.add(symbol)
        metrics = _json(directory / f"{symbol}_metrics.json", tracked)
        checks = metrics.get("checked")
        if (
            metrics.get("status") != "MATCHED"
            or metrics.get("symbol") != symbol
            or metrics.get("trade_date") != day
            or not isinstance(checks, dict)
        ):
            raise CaptureError(f"Invalid sample metric report: {symbol}")
        for kind in ("market_snapshot", "tick_trade", "tick_order"):
            raw = _json(directory / f"{symbol}_{kind}_raw.json", tracked)
            sampled = raw.get("sampled_rows")
            check = checks.get(kind)
            if (
                raw.get("status") != "MATCHED"
                or raw.get("symbol") != symbol
                or raw.get("trade_date") != day
                or raw.get("data_type") != kind
                or not isinstance(sampled, list)
                or not sampled
                or not isinstance(check, dict)
                or not _valid_sha(raw.get("dwd_sha256"))
                or not _valid_sha(raw.get("checkpoint_sha256"))
                or raw.get("dwd_sha256") != check.get("dwd_sha256")
                or raw.get("checkpoint_sha256") != metrics.get("checkpoint_sha256")
            ):
                raise CaptureError(f"Inconsistent sampled evidence: {symbol}/{kind}")
            count_name = "checked_snapshots" if kind == "market_snapshot" else "checked_minutes"
            count = check.get(count_name)
            if type(count) is not int or count < 0:
                raise CaptureError(f"Invalid sampled metric count: {symbol}/{kind}")
            total_raw += len(sampled)
            if kind == "market_snapshot":
                total_quotes += count
            elif kind == "tick_trade":
                total_trade += count
            else:
                total_order += count
    return {
        "selection_path": str((directory / "sample.json").resolve()),
        "selection_sha256": tracked[(directory / "sample.json").resolve()],
        "seed": sample.get("seed"),
        "selected_securities": len(seen),
        "raw_records": total_raw,
        "quote_snapshots": total_quotes,
        "trade_minutes": total_trade,
        "order_minutes": total_order,
        "scope": (
            "Reports checked for consistency; underlying sample data not rechecked during capture"
        ),
    }


def capture(
    *,
    parallel_root: Path,
    run_id: str,
    manifest: Path,
    baseline: Path,
    quality_dir: Path,
    sample_dir: Path,
    benchmark_dir: Path,
    output: Path,
    project_root: Path = ROOT,
) -> dict[str, Any]:
    if not isinstance(run_id, str) or not _RUN_ID.fullmatch(run_id):
        raise CaptureError("Invalid run ID")
    root = parallel_root.resolve()
    project = project_root.resolve()
    out = output.resolve()
    if (
        output.exists()
        or output.is_symlink()
        or out.is_relative_to(root)
        or out.is_relative_to(quality_dir.resolve())
        or out.is_relative_to(sample_dir.resolve())
        or out.is_relative_to(benchmark_dir.resolve())
    ):
        raise CaptureError("Output exists or conflicts with evidence")
    if not output.parent.is_dir():
        raise CaptureError("Output parent must already exist")
    tracked: dict[Path, str] = {}
    request_path = root / "parallel_request.json"
    run_dir = root / "runs" / run_id
    report_path = run_dir / "run_report.json"
    ads_path = run_dir / "ads" / "summary.json"
    request, report, ads = (
        _json(request_path, tracked),
        _json(report_path, tracked),
        _json(ads_path, tracked),
    )
    if (
        request.get("all") is not True
        or request.get("limit_securities") is not None
        or report.get("run_id") != run_id
        or report.get("status") != "SUCCESS"
        or report.get("failure") is not None
        or not isinstance(report.get("trade_date"), str)
        or not re.fullmatch(r"[0-9]{8}", report["trade_date"])
        or type(report.get("expected_securities")) is not int
        or report["expected_securities"] <= 0
        or ads.get("trade_date") != report["trade_date"]
        or ads.get("expected_securities") != report["expected_securities"]
    ):
        raise CaptureError("Historical request, run report, or ADS scope does not match")
    legacy = request.get("legacy_symbols")
    chunks = request.get("chunks")
    if (
        not isinstance(legacy, list)
        or not isinstance(chunks, list)
        or any(not isinstance(chunk, list) for chunk in chunks)
    ):
        raise CaptureError("Historical security scope is missing")
    symbols = [*legacy, *(symbol for chunk in chunks for symbol in chunk)]
    if (
        any(not isinstance(symbol, str) or not symbol for symbol in symbols)
        or len(symbols) != len(set(symbols))
        or len(symbols) != report["expected_securities"]
        or len(legacy) != report.get("legacy_securities")
        or len(chunks) != report.get("shards")
    ):
        raise CaptureError("Historical request and reported security scope do not match")
    day = report["trade_date"]
    try:
        datetime.strptime(day, "%Y%m%d")
    except ValueError as exc:
        raise CaptureError("Invalid trade date") from exc
    input_hashes = request.get("hashes")
    if (
        not isinstance(input_hashes, dict)
        or _track(manifest, tracked) != input_hashes.get("manifest")
        or _track(baseline, tracked) != input_hashes.get("baseline")
    ):
        raise CaptureError("Manifest or baseline differs from the historical run")
    versions = request.get("versions")
    if not isinstance(versions, dict):
        raise CaptureError("Historical version manifest is missing")
    version_comparison = _current_versions(versions, project, tracked)
    parallel_path = project / "tools" / "day31_parallel.py"
    parallel_current = _track(parallel_path, tracked)
    parallel_historical = request.get("parallel_code_sha256")
    if not _valid_sha(parallel_historical):
        raise CaptureError("Historical parallel entrypoint hash is missing")
    version_comparison["parallel_entrypoint"] = {
        "historical": parallel_historical,
        "current": parallel_current,
    }
    version_comparison["status"] = (
        "MATCHES_RECORDED_SCOPE"
        if not version_comparison["changed"]
        and not version_comparison["missing"]
        and not version_comparison["added"]
        and parallel_current == parallel_historical
        else "DIFFERS_FROM_HISTORICAL"
    )
    quality_manifest = _json(quality_dir / "summary.json", tracked)
    inputs = quality_manifest.get("inputs")
    datasets = quality_manifest.get("datasets")

    def matching_input(suffix: str, expected_hash: str) -> bool:
        matches = [
            value
            for name, value in inputs.items()
            if isinstance(name, str) and name.replace("\\", "/").endswith(suffix)
        ]
        return matches == [expected_hash]

    events_path = run_dir / "events.jsonl"
    events_hash = _track(events_path, tracked)
    original_quality = run_dir / "ads" / "ads_data_quality_overview.parquet"
    original_hash = _track(original_quality, tracked)
    prefix = f"/runs/{run_id}/"
    if (
        quality_manifest.get("run_id") != run_id
        or quality_manifest.get("run_status") != "SUCCESS"
        or not isinstance(inputs, dict)
        or not isinstance(datasets, dict)
        or not matching_input(prefix + "run_report.json", tracked[report_path.resolve()])
        or not matching_input(prefix + "ads/summary.json", tracked[ads_path.resolve()])
        or not matching_input(prefix + "events.jsonl", events_hash)
        or not matching_input(prefix + "ads/ads_data_quality_overview.parquet", original_hash)
    ):
        raise CaptureError("Day 35 quality evidence belongs to a different run")
    for name in ("ads_data_quality_run.parquet", "ads_data_quality_run_events.parquet"):
        path = quality_dir / name
        digest = _track(path, tracked)
        item = datasets.get(name)
        if (
            not isinstance(item, dict)
            or item.get("sha256") != digest
            or item.get("rows") != pq.ParquetFile(path).metadata.num_rows
        ):
            raise CaptureError(f"Day 35 dataset differs: {name}")
    quality_file = quality_dir / "ads_data_quality_run.parquet"
    table = pq.ParquetFile(quality_file).read()
    if table.num_rows != 1:
        raise CaptureError("Day 35 run quality must contain one row")
    quality = table.to_pylist()[0]
    counts = report.get("counts")
    ads_datasets = ads.get("datasets")
    original_info = (
        ads_datasets.get(original_quality.name) if isinstance(ads_datasets, dict) else None
    )
    if (
        not isinstance(counts, dict)
        or not isinstance(original_info, dict)
        or original_info.get("sha256") != original_hash
        or quality.get("run_id") != run_id
        or quality.get("run_status") != "SUCCESS"
        or quality.get("trade_date") != datetime.strptime(day, "%Y%m%d").date()
        or quality.get("quality_sha256") != original_hash
        or quality.get("run_report_sha256") != tracked[report_path.resolve()]
        or quality.get("events_sha256") != events_hash
        or quality.get("expected_securities") != report["expected_securities"]
        or quality.get("quality_rows") != original_info.get("rows")
        or quality.get("observed_securities") != report["expected_securities"]
        or quality.get("observed_input_rows") != counts.get("audit_dwd_rows")
        or quality.get("observed_quarantined_rows") != counts.get("audit_quarantined_rows")
    ):
        raise CaptureError("Historical run and quality summary do not reconcile")
    with events_path.open(encoding="utf-8") as stream:
        events = [json.loads(line) for line in stream if line.strip()]
    if len(events) != quality.get("events_count") or any(
        not isinstance(event, dict) for event in events
    ):
        raise CaptureError("Historical event count does not match the quality summary")
    sample = _sample_evidence(
        sample_dir,
        day,
        input_hashes["manifest"],
        tracked[request_path.resolve()],
        set(symbols),
        tracked,
    )
    benchmarks = _benchmarks(benchmark_dir, day, tracked)
    for path, digest in tracked.items():
        if not path.is_file() or path.is_symlink() or _hash(path) != digest:
            raise CaptureError(f"Evidence changed during capture: {path}")
    output_data = {
        "version": "1.0.0",
        "captured_at": datetime.now(UTC).isoformat(),
        "run_id": run_id,
        "trade_date": day,
        "historical_run": report,
        "historical_request": request,
        "historical_git_commit": None,
        "historical_git_commit_status": "NOT_RECORDED",
        "current_version_comparison": version_comparison,
        "ads_scope_label": ads.get("scope_label"),
        "ads_scope_interpretation": ads.get("scope_interpretation"),
        "ads_dataset_manifest": ads_datasets,
        "ads_dataset_hash_scope": (
            "Quality ADS rechecked; remaining ADS hashes are recorded but not rechecked"
        ),
        "run_quality": {
            "status": quality.get("quality_status"),
            "quality_rows": quality.get("quality_rows"),
            "observed_securities": quality.get("observed_securities"),
            "provided_topics": quality.get("provided_topics"),
            "not_provided_topics": quality.get("not_provided_topics"),
            "observed_input_rows": quality.get("observed_input_rows"),
            "observed_quarantined_rows": quality.get("observed_quarantined_rows"),
            "observed_unknown_trade_event_rows": quality.get("observed_unknown_trade_event_rows"),
            "failed_file_count": quality.get("failed_file_count"),
            "failed_file_count_status": quality.get("failed_file_count_status"),
        },
        "sample_verification": sample,
        "historical_top_level_events": events,
        "query_benchmarks": benchmarks,
        "evidence": {str(path): digest for path, digest in tracked.items()},
        "limitations": [
            "The manifest scope does not establish complete market coverage.",
            "Unverified price, quantity, amount and event semantics remain unapproved.",
            "Historical git commit was not recorded; file hashes identify the recorded scope.",
            "Existing historical batches cannot be resumed with changed code or configuration.",
            "Sample and benchmark reports were checked, but their underlying data was not reread.",
            "Benchmark results are bounded samples and do not establish whole-market performance.",
        ],
    }
    with tempfile.TemporaryDirectory(prefix=".day36-capture-", dir=output.parent) as temp:
        staged = Path(temp) / "state.json"
        staged.write_text(
            json.dumps(output_data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        os.link(staged, output)
    return output_data


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parallel-root", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--quality-dir", type=Path, required=True)
    parser.add_argument("--sample-dir", type=Path, required=True)
    parser.add_argument("--benchmark-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = capture(
            parallel_root=args.parallel_root,
            run_id=args.run_id,
            manifest=args.manifest,
            baseline=args.baseline,
            quality_dir=args.quality_dir,
            sample_dir=args.sample_dir,
            benchmark_dir=args.benchmark_dir,
            output=args.output,
        )
        print(
            f"status=CAPTURED run={result['run_id']} "
            f"current_versions={result['current_version_comparison']['status']} "
            f"output={args.output}"
        )
        return 0
    except (CaptureError, OSError, json.JSONDecodeError, ValueError) as exc:
        print(f"Capture failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
