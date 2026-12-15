"""Independently compare selected CSV records with ODS and DWD raw fields."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import random
import re
import sqlite3
import sys
from contextlib import closing
from datetime import datetime, time
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import yaml


class VerificationError(ValueError):
    """The selected input or its recorded provenance is inconsistent."""


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _verify(path: Path, expected: str) -> None:
    if path.is_symlink() or not path.is_file() or _sha256(path) != expected:
        raise VerificationError(f"Missing, unsafe or changed input: {path}")


def _select_positions(
    count: int, limit: int, seed: str, include_ordinals: tuple[int, ...] = ()
) -> list[int]:
    if type(count) is not int or count < 0 or type(limit) is not int or not 1 <= limit <= 1000:
        raise VerificationError("Invalid row count or sample size")
    if count == 0:
        raise VerificationError("Empty file: no raw rows can be verified")
    if (
        not isinstance(include_ordinals, tuple)
        or len(include_ordinals) > 1000
        or any(type(value) is not int or not 1 <= value <= count for value in include_ordinals)
        or len(set(include_ordinals)) != len(include_ordinals)
    ):
        raise VerificationError("Invalid explicitly included record ordinal")
    rng = random.Random(int.from_bytes(hashlib.sha256(seed.encode("utf-8")).digest(), "big"))
    return sorted(set(rng.sample(range(1, count + 1), min(count, limit))) | set(include_ordinals))


def _parse_time(raw: str) -> tuple[time | None, str]:
    if not raw:
        return None, "EMPTY"
    if len(raw) not in (8, 9) or any(character not in "0123456789" for character in raw):
        return None, "INVALID_FORMAT"
    clock_value, milliseconds = divmod(int(raw), 1000)
    hours, minute_second = divmod(clock_value, 10000)
    minutes, seconds = divmod(minute_second, 100)
    if hours > 23 or minutes > 59 or seconds > 59:
        return None, "OUT_OF_RANGE"
    return time(hours, minutes, seconds, milliseconds * 1000), "VALID"


def _selected_parquet_rows(
    parquet: pq.ParquetFile, positions: list[int], columns: list[str]
) -> dict[int, dict[str, Any]]:
    result: dict[int, dict[str, Any]] = {}
    offset = 0
    for group in range(parquet.num_row_groups):
        length = parquet.metadata.row_group(group).num_rows
        selected = [value for value in positions if offset < value <= offset + length]
        if selected:
            table = parquet.read_row_group(group, columns=columns)
            for value in selected:
                result[value] = table.slice(value - offset - 1, 1).to_pylist()[0]
        offset += length
    if set(result) != set(positions):
        raise VerificationError("Selected Parquet rows are missing")
    return result


def _verify_raw_locked(
    *,
    pipeline_root: Path,
    data_root: Path,
    mapping_path: Path,
    symbol: str,
    data_type: str,
    trade_date: str,
    sample_size: int,
    seed: str,
    include_ordinals: tuple[int, ...] = (),
) -> dict[str, Any]:
    if not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol):
        raise VerificationError("Invalid security symbol")
    if data_type not in {"market_snapshot", "tick_trade", "tick_order"}:
        raise VerificationError("Invalid data type")
    if not re.fullmatch(r"[0-9]{8}", trade_date):
        raise VerificationError("Invalid trade date")
    try:
        datetime.strptime(trade_date, "%Y%m%d")
    except ValueError as exc:
        raise VerificationError("Invalid trade date") from exc
    if not isinstance(seed, str) or not seed or len(seed) > 256:
        raise VerificationError("Invalid sampling seed")
    root = pipeline_root.resolve()
    checkpoint_path = root / "checkpoints" / f"{symbol}.json"
    versions_path = root / "input_versions.json"
    checkpoint_hash, versions_hash = _sha256(checkpoint_path), _sha256(versions_path)
    checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    versions = json.loads(versions_path.read_text(encoding="utf-8"))
    if not isinstance(checkpoint, dict) or checkpoint.get("symbol") != symbol:
        raise VerificationError("Checkpoint identity does not match symbol")
    if not isinstance(versions, dict):
        raise VerificationError("Invalid historical input versions")
    mapping_hash = versions.get("configs/schema/field_mapping.yaml")
    if not isinstance(mapping_hash, str):
        raise VerificationError("Historical mapping hash is missing")
    _verify(mapping_path, mapping_hash)
    mapping = yaml.safe_load(mapping_path.read_text(encoding="utf-8"))
    if not isinstance(mapping, dict) or not isinstance(mapping.get("datasets"), dict):
        raise VerificationError("Invalid field mapping")
    dataset = mapping["datasets"].get(data_type)
    if not isinstance(dataset, dict):
        raise VerificationError("Dataset mapping is missing")
    fields = dataset.get("fields")
    if (
        not isinstance(fields, list)
        or any(not isinstance(field, dict) for field in fields)
        or [field.get("source_index") for field in fields] != list(range(len(fields)))
        or any(not isinstance(field.get("source"), str) for field in fields)
        or any(not isinstance(field.get("target"), str) for field in fields)
    ):
        raise VerificationError("Invalid field mapping")
    source_names = [field["source"] for field in fields]
    target_names = [field["target"] for field in fields]
    if len(set(target_names)) != len(target_names) or "event_time_raw" not in target_names:
        raise VerificationError("Duplicate mapped fields or missing raw event time")
    source_name = dataset.get("source_file")
    if not isinstance(source_name, str) or Path(source_name).name != source_name:
        raise VerificationError("Unsafe source filename")
    relative = Path(symbol) / source_name
    source = data_root / relative
    if not source.resolve().is_relative_to(data_root.resolve()):
        raise VerificationError("Source path escapes data root")
    sources = checkpoint.get("source_sha256")
    if not isinstance(sources, dict):
        raise VerificationError("Checkpoint source hashes are missing")
    source_hash = sources.get(relative.as_posix())
    if not isinstance(source_hash, str):
        raise VerificationError("Checkpoint source hash is missing")
    folder_name = checkpoint.get("folder")
    if not isinstance(folder_name, str):
        raise VerificationError("Checkpoint folder is missing")
    folder = Path(folder_name)
    if (
        len(folder.parts) != 3
        or folder.parts[:2] != ("attempts", symbol)
        or not re.fullmatch(r"[a-f0-9]{32}", folder.parts[2])
    ):
        raise VerificationError("Invalid checkpoint folder")
    relative_file = Path(f"trade_date={trade_date}") / data_type / f"{symbol}.parquet"
    ods_key = folder / "ods" / relative_file
    dwd_key = folder / "dwd" / "dwd" / relative_file
    artifacts = checkpoint.get("artifacts")
    if not isinstance(artifacts, dict):
        raise VerificationError("Checkpoint artifacts are missing")
    ods_hash, dwd_hash = artifacts.get(ods_key.as_posix()), artifacts.get(dwd_key.as_posix())
    if not isinstance(ods_hash, str) or not isinstance(dwd_hash, str):
        raise VerificationError("Checkpoint Parquet hashes are missing")
    ods_path, dwd_path = root / ods_key, root / dwd_key
    for path in (ods_path, dwd_path):
        if not path.resolve().is_relative_to(root):
            raise VerificationError("Parquet path escapes pipeline root")
    inputs = ((source, source_hash), (ods_path, ods_hash), (dwd_path, dwd_hash))
    for path, digest in inputs:
        _verify(path, digest)
    ods, dwd = pq.ParquetFile(ods_path), pq.ParquetFile(dwd_path)
    if ods.schema_arrow.names != target_names:
        raise VerificationError("ODS schema differs from historical mapping")
    lineage = [
        "source_record_ordinal",
        "source_file_id",
        "source_file_path",
        "source_sha256",
        "source_row_number",
        "ingestion_batch_id",
        "event_time",
        "time_parse_status",
    ]
    if not set(target_names + lineage).issubset(dwd.schema_arrow.names):
        raise VerificationError("DWD raw fields or lineage are missing")
    if ods.metadata.num_rows != dwd.metadata.num_rows:
        raise VerificationError("ODS and DWD row counts differ")
    metadata = dwd.schema_arrow.metadata or {}
    source_id = metadata.get(b"dwd.ods.source_file_id")
    source_path = metadata.get(b"dwd.ods.source_file_path")
    batch_id = metadata.get(b"dwd.ods.batch_id")
    if (
        not source_id
        or not source_path
        or not batch_id
        or metadata.get(b"dwd.ods.source_sha256") != source_hash.encode()
        or metadata.get(b"dwd.ods.security_code") != symbol.encode()
        or metadata.get(b"dwd.ods.trade_date") != trade_date.encode()
        or metadata.get(b"dwd.ods.data_type") != data_type.encode()
    ):
        raise VerificationError("DWD metadata does not match source")
    positions = _select_positions(
        ods.metadata.num_rows,
        sample_size,
        f"{seed}\0{symbol}\0{data_type}",
        include_ordinals,
    )
    ods_rows = _selected_parquet_rows(ods, positions, target_names)
    dwd_rows = _selected_parquet_rows(dwd, positions, target_names + lineage)
    observed = []
    csv_rows = 0
    with source.open("r", encoding="gb18030", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        if next(reader, None) != source_names:
            raise VerificationError("CSV header differs from historical mapping")
        for ordinal, raw in enumerate(reader, 1):
            csv_rows = ordinal
            if ordinal not in ods_rows:
                continue
            if len(raw) != len(target_names):
                raise VerificationError(f"CSV field count differs at record {ordinal}")
            expected = dict(zip(target_names, raw, strict=True))
            dwd_row = dwd_rows[ordinal]
            if ods_rows[ordinal] != expected or any(
                dwd_row[name] != expected[name] for name in target_names
            ):
                raise VerificationError(f"Raw fields differ at record {ordinal}")
            parsed_time, parsed_status = _parse_time(expected["event_time_raw"])
            if (
                dwd_row["event_time"] != parsed_time
                or dwd_row["time_parse_status"] != parsed_status
            ):
                raise VerificationError(f"DWD event time differs at record {ordinal}")
            if (
                dwd_row["source_record_ordinal"] != ordinal
                or dwd_row["source_file_id"] != source_id.decode("utf-8")
                or dwd_row["source_file_path"] != source_path.decode("utf-8")
                or dwd_row["source_sha256"] != source_hash
                or dwd_row["ingestion_batch_id"] != batch_id.decode("utf-8")
                or (
                    dwd_row["source_row_number"] is not None
                    and dwd_row["source_row_number"] != reader.line_num
                )
            ):
                raise VerificationError(f"Source lineage differs at record {ordinal}")
            observed.append({"ordinal": ordinal, "csv_ending_physical_line": reader.line_num})
        if csv_rows != ods.metadata.num_rows or len(observed) != len(positions):
            raise VerificationError("CSV row count or selected records differ from ODS")
    for path, digest in inputs:
        _verify(path, digest)
    _verify(mapping_path, mapping_hash)
    _verify(checkpoint_path, checkpoint_hash)
    _verify(versions_path, versions_hash)
    return {
        "symbol": symbol,
        "trade_date": trade_date,
        "data_type": data_type,
        "source_path": str(source.resolve()),
        "source_sha256": source_hash,
        "checkpoint_path": str(checkpoint_path),
        "checkpoint_sha256": checkpoint_hash,
        "input_versions_path": str(versions_path),
        "input_versions_sha256": versions_hash,
        "mapping_path": str(mapping_path.resolve()),
        "mapping_sha256": mapping_hash,
        "source_file_id": source_id.decode("utf-8"),
        "ods_path": str(ods_path),
        "ods_sha256": ods_hash,
        "dwd_path": str(dwd_path),
        "dwd_sha256": dwd_hash,
        "total_rows": ods.metadata.num_rows,
        "seed": seed,
        "included_ordinals": list(include_ordinals),
        "sampled_rows": observed,
        "status": "MATCHED",
    }


def verify_raw(
    *,
    pipeline_root: Path,
    data_root: Path,
    mapping_path: Path,
    symbol: str,
    data_type: str,
    trade_date: str,
    sample_size: int,
    seed: str,
    include_ordinals: tuple[int, ...] = (),
) -> dict[str, Any]:
    lock_path = pipeline_root.resolve() / "attempts"
    if not lock_path.is_dir():
        raise VerificationError("Historical attempts directory is missing")
    if not re.fullmatch(r"[0-9]{6}\.[A-Z]{2,8}", symbol):
        raise VerificationError("Invalid security symbol")
    checkpoint_path = pipeline_root.resolve() / "checkpoints" / f"{symbol}.json"
    checkpoint = json.loads(checkpoint_path.read_text(encoding="utf-8"))
    folder_name = checkpoint.get("folder") if isinstance(checkpoint, dict) else None
    if not isinstance(folder_name, str):
        raise VerificationError("Checkpoint folder is missing")
    folder = Path(folder_name)
    if (
        len(folder.parts) != 3
        or folder.parts[:2] != ("attempts", symbol)
        or not re.fullmatch(r"[a-f0-9]{32}", folder.parts[2])
    ):
        raise VerificationError("Invalid checkpoint folder")
    lock_path = pipeline_root.resolve() / folder / "dwd" / ".run_lock.sqlite3"
    if (
        lock_path.is_symlink()
        or not lock_path.is_file()
        or not lock_path.resolve().is_relative_to(pipeline_root.resolve())
    ):
        raise VerificationError("Historical DWD lock is missing or unsafe")
    with closing(
        sqlite3.connect(lock_path.resolve().as_uri() + "?mode=rw", uri=True, timeout=0)
    ) as lock:
        try:
            lock.execute("BEGIN EXCLUSIVE")
        except sqlite3.OperationalError as exc:
            raise VerificationError("Historical DWD batch is currently locked") from exc
        if json.loads(checkpoint_path.read_text(encoding="utf-8")).get("folder") != folder_name:
            raise VerificationError("Checkpoint changed while acquiring the DWD lock")
        return _verify_raw_locked(
            pipeline_root=pipeline_root,
            data_root=data_root,
            mapping_path=mapping_path,
            symbol=symbol,
            data_type=data_type,
            trade_date=trade_date,
            sample_size=sample_size,
            seed=seed,
            include_ordinals=include_ordinals,
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pipeline-root", type=Path, required=True)
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--mapping", type=Path, required=True)
    parser.add_argument("--symbol", required=True)
    parser.add_argument("--trade-date", required=True)
    parser.add_argument("--data-type", required=True)
    parser.add_argument("--sample-size", type=int, default=10)
    parser.add_argument("--seed", default="day34-v1")
    parser.add_argument("--include-ordinal", type=int, action="append", default=[])
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        output = args.output.resolve()
        if output.is_relative_to(args.pipeline_root.resolve()) or output.is_relative_to(
            args.data_root.resolve()
        ):
            raise VerificationError("Output must be outside source and historical batch roots")
        result = verify_raw(
            pipeline_root=args.pipeline_root,
            data_root=args.data_root,
            mapping_path=args.mapping,
            symbol=args.symbol,
            data_type=args.data_type,
            trade_date=args.trade_date,
            sample_size=args.sample_size,
            seed=args.seed,
            include_ordinals=tuple(args.include_ordinal),
        )
        with args.output.open("x", encoding="utf-8", newline="\n") as stream:
            json.dump(result, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        print(f"status=MATCHED sampled={len(result['sampled_rows'])} output={args.output}")
        return 0
    except (
        VerificationError,
        OSError,
        sqlite3.Error,
        json.JSONDecodeError,
        csv.Error,
        yaml.YAMLError,
    ) as exc:
        print(f"Verification failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
