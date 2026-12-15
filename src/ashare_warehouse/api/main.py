"""Read-only FastAPI application for explicitly configured warehouse results."""

from __future__ import annotations

import json
import logging
import os
from datetime import time
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any, Literal

from fastapi import FastAPI, Query, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from ashare_warehouse.api.data import (
    DataError,
    DaySettings,
    Settings,
    Warehouse,
    parse_date,
    validate_symbol,
    validate_time_range,
)

logger = logging.getLogger(__name__)


class Page(BaseModel):
    items: list[dict[str, Any]]
    limit: int
    offset: int
    has_more: bool
    scope: dict[str, Any]


class CursorPage(BaseModel):
    items: list[dict[str, Any]]
    limit: int
    next_cursor: int | None
    scope: dict[str, Any]
    symbol: str
    data_type: str
    start_inclusive: str
    end_exclusive: str
    includes_quarantined_rows: bool
    value_semantics: str


def _json(value: Any) -> Any:
    return jsonable_encoder(value, custom_encoder={Decimal: str})


def _settings() -> Settings:
    def path(name: str) -> Path | None:
        value = os.environ.get(name)
        return Path(value).expanduser().resolve() if value else None

    raw_days = os.environ.get("ASHARE_API_DAYS_JSON")
    if raw_days:
        if path("ASHARE_API_ADS_DIR") or path("ASHARE_API_RUN_ROOT") or path(
            "ASHARE_API_PARALLEL_ROOT"
        ):
            raise DataError("Use ASHARE_API_DAYS_JSON or single-date path settings, not both")
        try:
            config = json.loads(raw_days)
        except json.JSONDecodeError as exc:
            raise DataError("ASHARE_API_DAYS_JSON must contain valid JSON") from exc
        if not isinstance(config, dict) or not config:
            raise DataError("ASHARE_API_DAYS_JSON must be a non-empty date mapping")

        days: dict[str, DaySettings] = {}
        allowed = {"ads_dir", "run_root", "parallel_root", "legacy_root"}

        def configured_path(
            value: Any, key: str, day: str, *, required: bool = False
        ) -> Path | None:
            if value is None and not required:
                return None
            if not isinstance(value, str) or not value.strip():
                raise DataError(f"Invalid {key} for trade_date {day}")
            return Path(value).expanduser().resolve()

        for day, paths in config.items():
            try:
                parse_date(day)
            except (TypeError, ValueError) as exc:
                raise DataError(f"Invalid date key in ASHARE_API_DAYS_JSON: {day!r}") from exc
            if not isinstance(paths, dict) or "ads_dir" not in paths:
                raise DataError(f"Each date requires an ads_dir mapping: {day}")
            if set(paths) - allowed:
                raise DataError(f"Unknown path settings for trade_date {day}")

            ads_dir = configured_path(paths.get("ads_dir"), "ads_dir", day, required=True)
            assert ads_dir is not None
            day_settings = DaySettings(
                ads_dir=ads_dir,
                run_root=configured_path(paths.get("run_root"), "run_root", day),
                parallel_root=configured_path(
                    paths.get("parallel_root"), "parallel_root", day
                ),
                legacy_root=configured_path(paths.get("legacy_root"), "legacy_root", day),
            )
            if day_settings.run_root is not None and day_settings.parallel_root is not None:
                raise DataError(f"Configure only one event root for trade_date {day}")
            days[day] = day_settings
        return Settings(days=days, legacy_root=path("ASHARE_API_LEGACY_ROOT"))

    return Settings(
        ads_dir=path("ASHARE_API_ADS_DIR"),
        run_root=path("ASHARE_API_RUN_ROOT"),
        parallel_root=path("ASHARE_API_PARALLEL_ROOT"),
        legacy_root=path("ASHARE_API_LEGACY_ROOT"),
    )


def create_app(settings: Settings | None = None) -> FastAPI:
    store = Warehouse(settings if settings is not None else _settings())
    app = FastAPI(title="A-share Level-2 Warehouse", version="0.1.0")

    @app.exception_handler(DataError)
    async def data_error(_request: Request, exc: DataError) -> JSONResponse:
        logger.error("Warehouse data error: %s", exc)
        return JSONResponse(
            status_code=503, content={"error": "DATA_UNAVAILABLE", "detail": str(exc)}
        )

    @app.exception_handler(ValueError)
    async def value_error(_request: Request, exc: ValueError) -> JSONResponse:
        return JSONResponse(status_code=422, content={"error": "INVALID_INPUT", "detail": str(exc)})

    @app.get("/health", tags=["system"])
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/api/dates", tags=["market"])
    def dates() -> dict[str, Any]:
        days = store.dates()
        summaries = [store.summary(day) for day in days]
        labels = {summary["trade_date"]: summary["scope_label"] for summary in summaries}
        return {
            "items": days,
            "scope_label": summaries[0]["scope_label"],
            "scope_labels": labels,
        }

    @app.get("/api/market/overview", tags=["market"])
    def market_overview(trade_date: str) -> dict[str, Any]:
        scope = store.scope(trade_date)
        items = (
            store.rows(
                "ads_market_overview",
                where="trade_date = ?",
                params=(parse_date(trade_date),),
                order="market",
                limit=100,
                trade_date=trade_date,
            )
            if scope["available"]
            else []
        )
        return _json({"scope": scope, "items": items})

    @app.get("/api/market/timeseries", tags=["market"])
    def market_timeseries(
        trade_date: str,
        resolution: Literal["minute", "hour"] = "minute",
    ) -> dict[str, Any]:
        scope = store.scope(trade_date)
        dataset = f"ads_market_{'minute' if resolution == 'minute' else 'hourly'}_timeseries"
        # The minute dataset uses "minute", while the hourly dataset uses "hourly".
        column = "minute_start" if resolution == "minute" else "hour_start"
        items = (
            store.rows(
                dataset,
                where="trade_date = ?",
                params=(parse_date(trade_date),),
                order=f"market, {column}",
                limit=3001,
                trade_date=trade_date,
            )
            if scope["available"]
            else []
        )
        return _json(
            {
                "scope": scope,
                "resolution": resolution,
                "items": items[:3000],
                "truncated": len(items) > 3000,
            }
        )

    @app.get("/api/quality/overview", tags=["quality"])
    def quality_overview(trade_date: str) -> dict[str, Any]:
        scope = store.scope(trade_date)
        items = (
            store.rows(
                "ads_data_quality_overview",
                projection=(
                    "market, topic, input_status, COUNT(*) AS securities, "
                    "CASE WHEN COUNT(input_rows) = COUNT(*) THEN SUM(input_rows) END "
                    "AS input_rows, "
                    "CASE WHEN COUNT(unbucketed_rows) = COUNT(*) THEN SUM(unbucketed_rows) END "
                    "AS unbucketed_rows, "
                    "CASE WHEN COUNT(quarantined_rows) = COUNT(*) THEN SUM(quarantined_rows) END "
                    "AS quarantined_rows, "
                    "CASE WHEN COUNT(unknown_trade_event_rows) = COUNT(*) "
                    "THEN SUM(unknown_trade_event_rows) END AS unknown_trade_event_rows"
                ),
                where="trade_date = ?",
                params=(parse_date(trade_date),),
                group="market, topic, input_status",
                order="market, topic, input_status",
                limit=100,
                trade_date=trade_date,
            )
            if scope["available"]
            else []
        )
        return _json({"scope": scope, "items": items})

    @app.get("/api/securities/search", response_model=Page, tags=["securities"])
    def search(
        trade_date: str,
        q: Annotated[str, Query(max_length=16, pattern=r"^[A-Za-z0-9.]*$")] = "",
        limit: Annotated[int, Query(ge=1, le=100)] = 20,
        offset: Annotated[int, Query(ge=0, le=100000)] = 0,
    ) -> dict[str, Any]:
        scope = store.scope(trade_date)
        rows = (
            store.rows(
                "ads_security_summary",
                where="trade_date = ? AND upper(symbol) LIKE ?",
                params=(parse_date(trade_date), f"%{q.upper()}%"),
                order="symbol",
                limit=limit + 1,
                offset=offset,
                trade_date=trade_date,
            )
            if scope["available"]
            else []
        )
        return _json(
            {
                "scope": scope,
                "items": rows[:limit],
                "limit": limit,
                "offset": offset,
                "has_more": len(rows) > limit,
            }
        )

    @app.get("/api/securities/{symbol}/dates", tags=["securities"])
    def security_dates(symbol: str) -> dict[str, Any]:
        validate_symbol(symbol)
        items = []
        for day in store.dates():
            rows = store.rows(
                "ads_security_summary",
                projection="symbol",
                where="symbol = ? AND trade_date = ?",
                params=(symbol, parse_date(day)),
                limit=1,
                trade_date=day,
            )
            if rows:
                items.append(day)
        return {"symbol": symbol, "items": items}

    @app.get("/api/securities/{symbol}/detail", tags=["securities"])
    def security_detail(symbol: str, trade_date: str) -> dict[str, Any]:
        validate_symbol(symbol)
        scope = store.scope(trade_date)
        rows = (
            store.rows(
                "ads_security_summary",
                where="symbol = ? AND trade_date = ?",
                params=(symbol, parse_date(trade_date)),
                limit=2,
                trade_date=trade_date,
            )
            if scope["available"]
            else []
        )
        if len(rows) > 1:
            raise DataError("Duplicate security summary")
        return _json({"scope": scope, "symbol": symbol, "data": rows[0] if rows else None})

    @app.get("/api/securities/{symbol}/quality", tags=["securities", "quality"])
    def security_quality(symbol: str, trade_date: str) -> dict[str, Any]:
        validate_symbol(symbol)
        scope = store.scope(trade_date)
        rows = (
            store.rows(
                "ads_data_quality_overview",
                projection=(
                    "topic, input_status, input_rows, unbucketed_rows, eligible_rows, "
                    "quarantined_rows, invalid_identity_rows, invalid_time_rows, "
                    "unknown_trade_event_rows"
                ),
                where="symbol = ? AND trade_date = ?",
                params=(symbol, parse_date(trade_date)),
                order="topic",
                limit=4,
                trade_date=trade_date,
            )
            if scope["available"]
            else []
        )
        if len(rows) > 3:
            raise DataError("Duplicate security quality topics")
        return _json({"scope": scope, "symbol": symbol, "items": rows})

    @app.get("/api/securities/{symbol}/metrics", tags=["securities"])
    def security_metrics(
        symbol: str,
        trade_date: str,
        start: time,
        end: time,
        limit: Annotated[int, Query(ge=1, le=5000)] = 1000,
    ) -> dict[str, Any]:
        validate_symbol(symbol)
        validate_time_range(start, end)
        scope = store.scope(trade_date)
        data: dict[str, Any] = {}
        specifications = (
            ("activity", "ads_security_timeseries", "trade_date", "minute_start"),
            ("book", "ads_orderbook_snapshot_metrics", "trade_date_standard", "event_time"),
            ("trades", "ads_trade_activity_timeseries", "trade_date", "minute_start"),
            ("orders", "ads_order_flow_summary", "trade_date", "minute_start"),
        )
        for key, dataset, day_column, time_column in specifications:
            order = f"{time_column}, source_record_ordinal" if key == "book" else time_column
            rows = (
                store.rows(
                    dataset,
                    where=f"symbol = ? AND {day_column} = ? AND "
                    f"{time_column} >= ? AND {time_column} < ?",
                    params=(symbol, parse_date(trade_date), start, end),
                    order=order,
                    limit=limit + 1,
                    trade_date=trade_date,
                )
                if scope["available"]
                else []
            )
            data[key] = {"items": rows[:limit], "truncated": len(rows) > limit}
        return _json(
            {
                "scope": scope,
                "symbol": symbol,
                "start_inclusive": start,
                "end_exclusive": end,
                "limit": limit,
                "units": "Use each value's unit and status columns; null means unavailable.",
                **data,
            }
        )

    def event_result(
        kind: str, symbol: str, trade_date: str, start: time, end: time, limit: int, after: int
    ) -> dict[str, Any]:
        validate_symbol(symbol)
        validate_time_range(start, end)
        scope = store.scope(trade_date)
        exists = (
            store.rows(
                "ads_security_summary",
                projection="symbol",
                where="symbol = ? AND trade_date = ?",
                params=(symbol, parse_date(trade_date)),
                limit=1,
                trade_date=trade_date,
            )
            if scope["available"]
            else []
        )
        result = (
            store.events(
                symbol=symbol,
                day=trade_date,
                kind=kind,
                start=start,
                end=end,
                limit=limit,
                after=after,
            )
            if exists
            else {"items": [], "next_cursor": None}
        )
        return _json(
            {
                "scope": scope,
                "symbol": symbol,
                "data_type": kind,
                "start_inclusive": start,
                "end_exclusive": end,
                "limit": limit,
                "includes_quarantined_rows": True,
                "value_semantics": "Raw values; units and event meaning may be unverified.",
                **result,
            }
        )

    @app.get("/api/events/trades", response_model=CursorPage, tags=["events"])
    def trades(
        symbol: str,
        trade_date: str,
        start: time,
        end: time,
        limit: Annotated[int, Query(ge=1, le=999)] = 100,
        after: Annotated[int, Query(ge=0, le=9223372036854775807)] = 0,
    ) -> dict[str, Any]:
        return event_result("tick_trade", symbol, trade_date, start, end, limit, after)

    @app.get("/api/events/orders", response_model=CursorPage, tags=["events"])
    def orders(
        symbol: str,
        trade_date: str,
        start: time,
        end: time,
        limit: Annotated[int, Query(ge=1, le=999)] = 100,
        after: Annotated[int, Query(ge=0, le=9223372036854775807)] = 0,
    ) -> dict[str, Any]:
        return event_result("tick_order", symbol, trade_date, start, end, limit, after)

    return app


app = create_app()
