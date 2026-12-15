"""Measure local FastAPI endpoint latency against a completed ADS directory."""

from __future__ import annotations

import argparse
import json
import os
import platform
import socket
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from typing import Any

import duckdb
import httpx
import uvicorn

from ashare_warehouse.api.data import Settings
from ashare_warehouse.api.main import create_app


def _percentile(samples: list[float], percentile: float) -> float:
    ordered = sorted(samples)
    position = (len(ordered) - 1) * percentile
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return round(ordered[lower] + (ordered[upper] - ordered[lower]) * fraction, 6)


@contextmanager
def _local_http_client(app: Any) -> Iterator[httpx.Client]:
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen()
    port = listener.getsockname()[1]
    server = uvicorn.Server(
        uvicorn.Config(
            app,
            host="127.0.0.1",
            port=port,
            log_level="error",
            access_log=False,
        )
    )
    thread = threading.Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
    thread.start()
    try:
        deadline = time.monotonic() + 10
        while not server.started and thread.is_alive() and time.monotonic() < deadline:
            time.sleep(0.01)
        if not server.started:
            raise RuntimeError("Local API server did not start within 10 seconds")
        with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=30) as client:
            response = client.get("/health")
            if response.status_code != 200:
                raise RuntimeError(f"Local API health check returned HTTP {response.status_code}")
            yield client
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        listener.close()
        if thread.is_alive():
            raise RuntimeError("Local API server did not stop within 10 seconds")


def _measure_endpoint(
    client: httpx.Client,
    name: str,
    path: str,
    params: dict[str, Any],
    warmups: int,
    iterations: int,
) -> dict[str, Any]:
    def request() -> tuple[int, int | None, int]:
        response = client.get(path, params=params)
        if response.status_code != 200:
            raise RuntimeError(
                f"{name} returned HTTP {response.status_code}: {response.text[:500]}"
            )
        payload = response.json()
        items = payload.get("items")
        if isinstance(items, list):
            item_count = len(items)
        else:
            item_count = 1 if payload.get("data") is not None else None
        return response.status_code, item_count, len(response.content)

    for _ in range(warmups):
        request()

    samples = []
    status_code = 0
    item_count = None
    response_bytes = 0
    for _ in range(iterations):
        started = perf_counter()
        status_code, item_count, response_bytes = request()
        samples.append(perf_counter() - started)

    return {
        "name": name,
        "path": path,
        "params": params,
        "status_code": status_code,
        "returned_items": item_count,
        "response_bytes": response_bytes,
        "warmup_requests": warmups,
        "measured_requests": iterations,
        "latency_seconds": {
            "min": round(min(samples), 6),
            "p50": _percentile(samples, 0.50),
            "p95": _percentile(samples, 0.95),
            "max": round(max(samples), 6),
        },
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ads-dir", type=Path, required=True)
    parser.add_argument("--trade-date", required=True, help="YYYYMMDD")
    parser.add_argument("--symbol", default="000001.SZ")
    parser.add_argument("--warmups", type=int, default=3)
    parser.add_argument("--iterations", type=int, default=20)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    if args.warmups < 0 or args.iterations < 1:
        parser.error("--warmups must be non-negative and --iterations must be positive")
    ads_dir = args.ads_dir.resolve()
    if not ads_dir.is_dir():
        parser.error(f"ADS directory does not exist: {ads_dir}")
    if args.output.exists() or args.output.is_symlink():
        parser.error(f"Output already exists: {args.output}")
    output = args.output.resolve()
    if output.is_relative_to(ads_dir):
        parser.error("Output must be outside the ADS directory")

    summary_path = ads_dir / "summary.json"
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    if summary.get("trade_date") != args.trade_date:
        parser.error("Requested trade date does not match the ADS completion summary")

    queries = [
        (
            "market_overview",
            "/api/market/overview",
            {"trade_date": args.trade_date},
        ),
        (
            "market_minute_timeseries",
            "/api/market/timeseries",
            {"trade_date": args.trade_date, "resolution": "minute"},
        ),
        (
            "security_search",
            "/api/securities/search",
            {"trade_date": args.trade_date, "q": args.symbol[:6], "limit": 1},
        ),
        (
            "security_detail",
            f"/api/securities/{args.symbol}/detail",
            {"trade_date": args.trade_date},
        ),
    ]
    app = create_app(Settings(ads_dir=ads_dir))
    with _local_http_client(app) as client:
        endpoints = [
            _measure_endpoint(client, name, path, params, args.warmups, args.iterations)
            for name, path, params in queries
        ]

    datasets = summary.get("datasets", {})
    report = {
        "version": "1.0.0",
        "generated_at": datetime.now(UTC).isoformat(),
        "status": "RECORDED",
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "logical_cpus": os.cpu_count(),
            "duckdb": duckdb.__version__,
            "duckdb_threads": 1,
            "duckdb_memory_limit": "512MB",
        },
        "method": (
            "Sequential HTTPX requests over loopback to a temporary Uvicorn server; timing "
            "includes local TCP, endpoint handling, DuckDB query and response serialization, "
            "but excludes external network latency and server startup. Each endpoint is warmed "
            "before measurement; OS cache is not controlled."
        ),
        "scope": {
            "ads_dir": str(ads_dir),
            "trade_date": args.trade_date,
            "scope_label": summary.get("scope_label"),
            "scope_interpretation": summary.get("scope_interpretation"),
            "datasets": {
                name: {
                    "rows": value.get("rows"),
                    "bytes": (
                        (ads_dir / name).stat().st_size if (ads_dir / name).is_file() else None
                    ),
                }
                for name, value in datasets.items()
                if isinstance(value, dict)
            },
        },
        "endpoints": endpoints,
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".api-benchmark-", dir=output.parent) as directory:
        staged = Path(directory) / "benchmark.json"
        with staged.open("w", encoding="utf-8", newline="\n") as stream:
            json.dump(report, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        os.link(staged, output)
    print(f"status={report['status']} output={output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
