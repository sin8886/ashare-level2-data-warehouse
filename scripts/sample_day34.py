"""Select a reproducible, stratified sample from a Day 31 parallel run."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import re
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path


class SamplingError(ValueError):
    """The manifest, run scope, or requested sample is invalid."""


KINDS = frozenset({"行情", "逐笔成交", "逐笔委托"})
SYMBOL = re.compile(r"[0-9]{6}\.[A-Z]{2,8}")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _manifest(path: Path) -> tuple[str, dict[str, int]]:
    files: dict[str, dict[str, int]] = defaultdict(dict)
    days: set[str] = set()
    required = {"trade_date", "security_code", "file_type", "file_size_bytes", "file_exists"}
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        fields = reader.fieldnames or []
        if len(fields) != len(set(fields)) or not required.issubset(fields):
            raise SamplingError("Manifest columns are missing or duplicated")
        for row in reader:
            if None in row or any(value is None for value in row.values()):
                raise SamplingError("Malformed manifest row")
            symbol, kind, day = row["security_code"], row["file_type"], row["trade_date"]
            if not SYMBOL.fullmatch(symbol) or kind not in KINDS or kind in files[symbol]:
                raise SamplingError(f"Invalid or duplicate manifest entry: {symbol}/{kind}")
            if not re.fullmatch(r"[0-9]{8}", day):
                raise SamplingError(f"Invalid trade date: {day!r}")
            try:
                datetime.strptime(day, "%Y%m%d")
                size = int(row["file_size_bytes"])
            except ValueError as exc:
                raise SamplingError(f"Invalid date or file size for {symbol}/{kind}") from exc
            if size < 0 or row["file_exists"].lower() != "true":
                raise SamplingError(f"Unavailable source for {symbol}/{kind}")
            files[symbol][kind] = size
            days.add(day)
    if len(days) != 1 or not files or any(set(kinds) != KINDS for kinds in files.values()):
        raise SamplingError("Manifest must have one date and exactly three files per security")
    return next(iter(days)), {symbol: sum(kinds.values()) for symbol, kinds in files.items()}


def select_sample(
    manifest: Path, run_root: Path, legacy_root: Path, *, seed: str, per_stratum: int
) -> dict:
    """Stratify manifest securities by market and within-market source-size tertile."""
    if not isinstance(seed, str) or not seed or len(seed) > 256:
        raise SamplingError("Seed must be a non-empty string of at most 256 characters")
    if type(per_stratum) is not int or not 1 <= per_stratum <= 100:
        raise SamplingError("per-stratum must be between 1 and 100")
    manifest_hash = _sha256(manifest)
    day, sizes = _manifest(manifest)
    request_path = run_root / "parallel_request.json"
    request_hash = _sha256(request_path)
    request = json.loads(request_path.read_text(encoding="utf-8"))
    if not isinstance(request, dict) or not isinstance(request.get("hashes"), dict):
        raise SamplingError("Invalid parallel run request")
    if request.get("all") is not True or request.get("limit_securities") is not None:
        raise SamplingError("Run request is not an unlimited manifest-scope run")
    if request.get("hashes", {}).get("manifest") != manifest_hash:
        raise SamplingError("Manifest hash does not match the parallel run")
    chunks, legacy = request.get("chunks"), request.get("legacy_symbols")
    if not isinstance(chunks, list) or not isinstance(legacy, list):
        raise SamplingError("Run request lacks its shard or legacy scope")
    locations: dict[str, Path] = {}
    for symbol in legacy:
        if not isinstance(symbol, str) or symbol in locations:
            raise SamplingError("Invalid or duplicate legacy symbol")
        locations[symbol] = legacy_root
    for number, chunk in enumerate(chunks):
        if not isinstance(chunk, list):
            raise SamplingError("Invalid shard scope")
        for symbol in chunk:
            if not isinstance(symbol, str) or symbol in locations:
                raise SamplingError("Invalid or duplicate shard symbol")
            locations[symbol] = run_root / "shards" / f"{number:04d}" / "pipeline"
    if set(locations) != set(sizes):
        raise SamplingError("Run request and manifest security scopes differ")

    markets: dict[str, list[str]] = defaultdict(list)
    for symbol in sizes:
        markets[symbol.rsplit(".", 1)[1]].append(symbol)
    strata = []
    selection = []
    for market, symbols in sorted(markets.items()):
        ordered = sorted(symbols, key=lambda symbol: (sizes[symbol], symbol))
        groups: dict[str, list[str]] = defaultdict(list)
        for index, symbol in enumerate(ordered):
            groups[("small", "medium", "large")[min(index * 3 // len(ordered), 2)]].append(symbol)
        for size_class, group in groups.items():
            ranked = sorted(
                group,
                key=lambda symbol: hashlib.sha256(
                    f"{seed}\0{market}\0{size_class}\0{symbol}".encode("utf-8")
                ).digest(),
            )
            chosen = ranked[:per_stratum]
            strata.append(
                {
                    "market": market,
                    "size_class": size_class,
                    "population": len(group),
                    "selected": len(chosen),
                }
            )
            for symbol in chosen:
                checkpoint = locations[symbol] / "checkpoints" / f"{symbol}.json"
                selection.append(
                    {
                        "symbol": symbol,
                        "market": market,
                        "size_class": size_class,
                        "source_bytes": sizes[symbol],
                        "pipeline_root": str(locations[symbol].resolve()),
                        "checkpoint": str(checkpoint.resolve()),
                        "checkpoint_present": checkpoint.is_file() and not checkpoint.is_symlink(),
                    }
                )
    if _sha256(manifest) != manifest_hash or _sha256(request_path) != request_hash:
        raise SamplingError("Manifest or run request changed during sampling")
    return {
        "version": "1.0.0",
        "trade_date": day,
        "manifest_path": str(manifest.resolve()),
        "manifest_sha256": manifest_hash,
        "parallel_request_path": str(request_path.resolve()),
        "parallel_request_sha256": request_hash,
        "seed": seed,
        "per_stratum": per_stratum,
        "population": len(sizes),
        "method": "within-market rank tertiles of total manifest source bytes; SHA-256 ranking",
        "coverage": "MANIFEST_SCOPE_ONLY",
        "status": (
            "SELECTED" if all(item["checkpoint_present"] for item in selection) else "INCOMPLETE"
        ),
        "strata": strata,
        "sample": selection,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--run-root", type=Path, required=True)
    parser.add_argument("--legacy-root", type=Path, required=True)
    parser.add_argument("--seed", default="day34-v1")
    parser.add_argument("--per-stratum", type=int, default=1)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        output = args.output.resolve()
        if output.is_relative_to(args.run_root.resolve()) or output.is_relative_to(
            args.legacy_root.resolve()
        ):
            raise SamplingError("Output must be outside historical run directories")
        report = select_sample(
            args.manifest,
            args.run_root,
            args.legacy_root,
            seed=args.seed,
            per_stratum=args.per_stratum,
        )
        with args.output.open("x", encoding="utf-8", newline="\n") as stream:
            json.dump(report, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        print(
            f"status={report['status']} population={report['population']} "
            f"sample={len(report['sample'])} output={args.output}"
        )
        return 0 if report["status"] == "SELECTED" else 1
    except (SamplingError, OSError, json.JSONDecodeError) as exc:
        print(f"Sampling failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
