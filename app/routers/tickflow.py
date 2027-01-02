"""Isolated TickFlow v1 API; legacy route handlers and error handlers are untouched."""
from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from typing import Literal

from fastapi import APIRouter, Depends, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, Field, ValidationError, model_validator
from starlette.exceptions import HTTPException

from ..services.on_demand import OnDemandCache
from ..services.realtime_service import DEFAULT_INDEX_UNIVERSE
from ..sources.errors import ProviderRequestError
from ..sources.symbols import normalize_symbol
from ..storage.atomic_parquet import CacheNotReadyError
from .tickflow_contracts import (
    adjusted,
    beijing,
    compact,
    from_ms,
    objects,
    resample,
    utc_ms,
)

logger = logging.getLogger(__name__)
UNIVERSES = {"CN_Equity_A": ("A股", "equity", "stock"),
             "CN_ETF": ("ETF", "etf", "etf"), "CN_Index": ("指数", "index", "index")}


class TickFlowError(Exception):
    def __init__(self, code: str, message: str, status: int = 400):
        self.code, self.message, self.status = code, message, status


class TickFlowRoute(APIRoute):
    def get_route_handler(self):
        handler = super().get_route_handler()

        async def isolated(request: Request):
            try:
                return await handler(request)
            except TickFlowError as exc:
                return JSONResponse({"code": exc.code, "message": exc.message}, status_code=exc.status)
            except (RequestValidationError, ValidationError, ValueError, TypeError, OverflowError):
                return JSONResponse({"code": "INVALID_ARGUMENT", "message": "Invalid request parameters"}, status_code=400)
            except HTTPException as exc:
                code = {401: "UNAUTHORIZED", 403: "FORBIDDEN", 429: "RATE_LIMIT_EXCEEDED"}.get(exc.status_code, "REQUEST_ERROR")
                # Never reflect input, headers, upstream bodies, or exception strings.
                return JSONResponse({"code": code, "message": code.replace("_", " ").capitalize()},
                                    status_code=exc.status_code, headers=exc.headers)
            except CacheNotReadyError as exc:
                return JSONResponse({"code": "SERVICE_UNAVAILABLE", "message": "Dataset not ready"},
                                    status_code=503, headers={"Retry-After": str(exc.retry_after)})
            except ProviderRequestError:
                return JSONResponse({"code": "UPSTREAM_ERROR", "message": "Market data source unavailable"}, status_code=502)
            except Exception as exc:  # noqa: BLE001 -- sanitized API boundary logging
                logger.error("TickFlow request failed (%s)", type(exc).__name__)
                return JSONResponse({"code": "INTERNAL_ERROR", "message": "Internal service error"}, status_code=500)
        return isolated


class Selection(BaseModel):
    symbols: list[str] | None = Field(None, max_length=6000)
    universes: list[str] | None = Field(None, max_length=3)


class InstrumentSelection(BaseModel):
    symbols: list[str] | None = Field(None, max_length=6000)
    exchange: Literal["SH", "SZ", "BJ"] | None = None
    type: Literal["stock", "etf", "index"] | None = None


class KlineOptions(BaseModel):
    period: Literal["1d", "1w", "1M", "1m", "5m", "15m", "30m", "60m"] = "1d"
    adjust: Literal["none", "forward", "backward", "qfq", "hfq"] = "forward"
    count: int | None = Field(100, ge=0, le=10000)
    start_time: int | None = None
    end_time: int | None = None

    @model_validator(mode="after")
    def valid_range(self):
        if self.start_time is not None and self.end_time is not None and self.start_time > self.end_time:
            raise ValueError("Invalid time range")
        return self


class BatchKlines(KlineOptions):
    symbols: list[str] = Field(min_length=1, max_length=6000)


class IntradayBatch(BatchKlines):
    period: Literal["1m", "5m", "15m", "30m", "60m"] = "1m"
    count: int | None = Field(None, ge=0, le=10000)
    adjust: Literal["none"] = "none"


def split(value: str | None) -> list[str]:
    return [s.strip() for s in (value or "").split(",") if s.strip()]


def asset(symbol: str) -> str:
    if (symbol in DEFAULT_INDEX_UNIVERSE or symbol.startswith("399")
            or (symbol.endswith(".SH") and symbol.startswith("000"))
            or (symbol.endswith(".BJ") and symbol.startswith("899"))):
        return "index"
    if symbol[:2] in ("50", "51", "52", "56", "58", "15", "16", "18"):
        return "etf"
    return "stock"


def symbols_normalized(raw: list[str], *, allow_universe: bool = False) -> list[str]:
    if not raw or (not allow_universe and len(raw) > 6000):
        raise TickFlowError("INVALID_SYMBOLS", "Provide between 1 and 6000 symbols")
    try:
        return list(dict.fromkeys(normalize_symbol(s, asset_type=asset(s)) for s in raw))
    except ValueError:
        raise TickFlowError("INVALID_SYMBOL", "Invalid CN symbol") from None


class TickFlowAdapter:
    def __init__(self, state):
        self.state = state
        self._stopped = threading.Event()
        self._universes = OnDemandCache(ttl=300, workers=1, capacity=3)

    def universe(self, universe_id: str) -> dict:
        if universe_id not in UNIVERSES:
            raise TickFlowError("UNIVERSE_NOT_FOUND", "Unknown universe", 404)
        name, category, kind = UNIVERSES[universe_id]
        resolver = self.state.universe_resolver
        fetch = {"stock": resolver.discover_stock_universe, "etf": resolver.discover_etf_universe,
                 "index": lambda: list(DEFAULT_INDEX_UNIVERSE)}[kind]
        syms = self._universes.get(universe_id, fetch)
        return {"id": universe_id, "name": name, "region": "CN", "category": category,
                "description": None, "symbol_count": len(syms), "symbols": syms}

    def stop(self):
        self._stopped.set()

    def initialize(self):
        for uid, (_, _, kind) in UNIVERSES.items():
            if self._stopped.is_set():
                return
            try:
                syms = self.universe(uid)["symbols"]
                if self._stopped.is_set():
                    return
                self.state.realtime_service.set_universe(kind, syms)
                if kind != "index" and self.state.settings.collector_enabled:
                    self.state.collector.update_universe(syms)
            except Exception as exc:  # noqa: BLE001 -- sanitized API boundary logging
                logger.warning("Universe initialization failed (%s)", type(exc).__name__)

    def select(self, raw: list[str] | None, universes: list[str] | None) -> list[str]:
        syms = list(raw or [])
        for uid in universes or []:
            syms.extend(self.universe(uid)["symbols"])
        return symbols_normalized(syms, allow_universe=bool(universes))

    def depth(self, syms: list[str]) -> dict:
        result = {}
        for kind in ("stock", "etf"):
            group = [s for s in syms if asset(s) == kind]
            if not group:
                continue
            books = self.state.depth5_cache.get_or_fetch(group, self.state.tencent_client.fetch_depth_batch, asset_type=kind)
            for sym, book in books.items():
                result[sym] = {"symbol": sym, "region": "CN", "timestamp": book["timestamp"],
                               "ask_prices": [p[0] for p in book["asks"]],
                               "bid_prices": [p[0] for p in book["bids"]],
                               "ask_volumes": book["ask_volumes"], "bid_volumes": book["bid_volumes"]}
        return result

    def factors(self, syms: list[str]) -> dict:
        result = {s: [] for s in syms}
        for kind in ("stock", "etf"):
            group = [s for s in syms if asset(s) == kind]
            if group:
                rows = objects(self.state.adj_service.query(symbols=group, start_date=None, end_date=None, asset_type=kind))
                for row in rows:
                    result[row["symbol"]].append(row)
        return result

    def quotes(self, syms: list[str]) -> list[dict]:
        result = []
        for kind in ("stock", "etf", "index"):
            group = [s for s in syms if asset(s) == kind]
            if not group:
                continue
            for row in objects(self.state.realtime_service.query_on_demand(symbols=group, asset_type=kind)):
                ext = {f: row.get(f) for f in ("name", "change_pct", "change_amount", "amplitude", "turnover_rate")}
                result.append({**{f: row.get(f) for f in ("symbol", "last_price", "prev_close", "open", "high", "low", "volume", "amount", "timestamp")},
                               "region": "CN", "session": None, "ext": {"type": "cn_equity", **ext}})
        return result

    def intraday_rows(self, sym: str, options: KlineOptions | None = None) -> list[dict]:
        kind = asset(sym)
        self.state.collector.update_universe([sym])
        # Tencent minute and Sina history are BAR_END; aggregator buckets are
        # BAR_START. Shift aggregator labels once, clamping session endpoints.
        collected = {}
        for row in self.state.collector.get_today([sym]):
            dt = beijing(row["datetime"])
            if (dt.hour, dt.minute) not in ((11, 30), (15, 0)):
                dt += timedelta(minutes=1)
            ts = utc_ms(dt)
            if ts in collected:
                # The exact session-close snapshot and preceding start bucket
                # share a BAR_END label. Retain both deltas and the closing tick.
                prev = collected[ts]
                collected[ts] = {**row, "timestamp": ts, "open": prev["open"],
                                 "high": max(prev["high"], row["high"]),
                                 "low": min(prev["low"], row["low"]),
                                 "volume": prev["volume"] + row["volume"],
                                 "amount": prev["amount"] + row["amount"]
                                 if prev.get("amount") is not None and row.get("amount") is not None else None}
            else:
                collected[ts] = {**row, "timestamp": ts}
        # A warm universe request for a small tail stays entirely in memory.
        # Full-day reads and post-restart short histories still backfill.
        if options is not None and options.count is not None:
            tail = compact(resample(list(collected.values()), options.period), count=None,
                           start_time=options.start_time, end_time=options.end_time)
            if len(tail["timestamp"]) >= options.count:
                return sorted(collected.values(), key=lambda r: r["timestamp"])
        history = self.state.minute_cache.get_today_bars(sym, kind, self.state.tencent_client.fetch_intraday_minute)
        merged = {utc_ms(r["datetime"]): {**r, "timestamp": utc_ms(r["datetime"])} for r in history}
        # Backfilled vendor OHLCV takes precedence over partial collector
        # buckets after restart (collector has no earlier volume baseline).
        for ts, row in collected.items():
            merged.setdefault(ts, row)
        rows = sorted(merged.values(), key=lambda r: r["timestamp"])
        if rows:
            latest_day = from_ms(rows[-1]["timestamp"]).date()
            rows = [r for r in rows if from_ms(r["timestamp"]).date() == latest_day]
        return rows

    def klines(self, sym: str, options: KlineOptions, intraday: bool = False) -> dict:
        period = options.period
        kind = asset(sym)
        adjust = {"qfq": "forward", "hfq": "backward"}.get(options.adjust, options.adjust)
        if intraday and period in ("1d", "1w", "1M"):
            raise TickFlowError("INVALID_PERIOD", "Intraday requires a minute period")
        if period in ("1d", "1w", "1M"):
            raw = objects(self.state.daily_service.query_on_demand(symbols=[sym], asset_type=kind))
            rows = [{**r, "timestamp": utc_ms(r["date"])} for r in raw]
            if adjust != "none" and kind != "index":
                rows = adjusted(rows, self.factors([sym])[sym], adjust)
            rows = resample(rows, period)
        elif intraday:
            rows = resample(self.intraday_rows(sym, options), period)
        else:
            scale = int(period[:-1])
            service = self.state.minute_service
            start, end = from_ms(options.start_time), from_ms(options.end_time)
            if self.state.minute_archive.scan([sym], start, end).limit(1).collect(engine="streaming").height:
                raw = service.query([sym], start, end, kind, scale)
                rows = [{**r, "timestamp": utc_ms(r["datetime"])} for r in raw]
                if adjust != "none" and kind != "index":
                    rows = adjusted(rows, self.factors([sym])[sym], adjust)
                return compact(rows, count=options.count, start_time=options.start_time, end_time=options.end_time)
            prefer = start is not None and start.date() < date.today() - timedelta(days=5)
            history_cache = service.deep_cache if prefer else self.state.minute_cache
            history = history_cache.get_scaled_history(sym, kind,
                lambda s, a, scale=1: service.history(s, a, scale=scale, prefer_tdx=prefer), scale)
            rows = [{**r, "timestamp": utc_ms(r["datetime"])} for r in history]
            # Overlay full current-day buckets, never add 1m bars to a 5m series.
            today = resample(self.intraday_rows(sym), period)
            merged = {r["timestamp"]: r for r in rows}
            merged.update({r["timestamp"]: r for r in today})
            rows = list(merged.values())
            if adjust != "none" and kind != "index":
                rows = adjusted(rows, self.factors([sym])[sym], adjust)
        return compact(rows, count=options.count, start_time=options.start_time, end_time=options.end_time)


def create_router(require_auth: Callable) -> APIRouter:
    router = APIRouter(prefix="/v1", route_class=TickFlowRoute, dependencies=[Depends(require_auth)])

    def adapter(request: Request) -> TickFlowAdapter:
        return request.app.state.tickflow_adapter

    @router.get("/exchanges")
    async def exchanges(request: Request):
        def query():
            if request.app.state.parquet_store.is_ready("instruments"):
                rows = request.app.state.instrument_service.query()
                return {"data": [{"exchange": e, "region": "CN",
                                  "count": sum(r["exchange"] == e for r in rows),
                                  "instrument_count": sum(r["exchange"] == e for r in rows)} for e in ("SH", "SZ", "BJ")]}
            syms = {s for uid in UNIVERSES for s in adapter(request).universe(uid)["symbols"]}
            return {"data": [{"exchange": e, "region": "CN", "count": sum(s.endswith('.' + e) for s in syms),
                              "instrument_count": sum(s.endswith('.' + e) for s in syms)} for e in ("SH", "SZ", "BJ")]}
        return await run_in_threadpool(query)

    @router.post("/instruments")
    async def instruments_post(request: Request, payload: InstrumentSelection):
        rows = await run_in_threadpool(request.app.state.instrument_service.query,
                                      payload.symbols, payload.exchange, payload.type)
        return {"data": rows}

    @router.get("/instruments")
    async def instruments_get(request: Request, symbols: str | None = None,
                              exchange: str | None = None, type: str | None = None):
        return await instruments_post(request, InstrumentSelection(
            symbols=split(symbols) if symbols is not None else None, exchange=exchange, type=type))

    @router.get("/exchanges/{exchange}/instruments")
    async def exchange_instruments(request: Request, exchange: str, type: str | None = None):
        return await instruments_post(request, InstrumentSelection(exchange=exchange, type=type))

    @router.get("/universes")
    async def universes(request: Request):
        def query():
            return {"data": [{k: v for k, v in adapter(request).universe(uid).items() if k != "symbols"} for uid in UNIVERSES]}
        return await run_in_threadpool(query)

    @router.get("/universes/{universe_id}")
    async def universe(request: Request, universe_id: str):
        return {"data": await run_in_threadpool(adapter(request).universe, universe_id)}

    @router.get("/depth")
    async def depth(request: Request, symbol: str):
        sym = symbols_normalized([symbol])[0]
        data = await run_in_threadpool(adapter(request).depth, [sym])
        if sym not in data:
            raise TickFlowError("SYMBOL_NOT_FOUND", "Depth unavailable", 404)
        return {"data": data[sym]}

    @router.post("/depth/batch")
    async def depth_batch(request: Request, payload: Selection):
        syms = symbols_normalized(payload.symbols or [])
        return {"data": await run_in_threadpool(adapter(request).depth, syms)}

    @router.get("/depth/batch")
    async def depth_batch_get(request: Request, symbols: str):
        return await depth_batch(request, Selection(symbols=split(symbols)))

    @router.get("/klines/ex-factors")
    async def factors(request: Request, symbols: str, start_time: int | None = None, end_time: int | None = None):
        opts = KlineOptions(start_time=start_time, end_time=end_time)
        data = await run_in_threadpool(adapter(request).factors, symbols_normalized(split(symbols)))
        return {"data": {s: [{"timestamp": utc_ms(r["trade_date"]), "ex_factor": r["ex_factor"]} for r in rows
                            if (opts.start_time is None or utc_ms(r["trade_date"]) >= opts.start_time)
                            and (opts.end_time is None or utc_ms(r["trade_date"]) <= opts.end_time)] for s, rows in data.items()}}

    @router.get("/financials/{table}")
    async def financials(request: Request, table: str, symbols: str, latest: bool = False,
                         start_date: date | None = None, end_date: date | None = None):
        table = table.replace("-", "_")
        if table not in ("metrics", "income", "balance_sheet", "cash_flow", "shares"):
            raise TickFlowError("INVALID_TABLE", "Unknown financial table", 404)
        if start_date and end_date and start_date > end_date:
            raise TickFlowError("INVALID_ARGUMENT", "Invalid date range")
        syms = symbols_normalized(split(symbols))
        payload = await run_in_threadpool(request.app.state.financial_service.query, table=table, symbols=syms, latest_only=False)
        data = {s: [] for s in syms}
        for row in objects(payload):
            if (start_date is None or row["period_end"] >= start_date.isoformat()) and (end_date is None or row["period_end"] <= end_date.isoformat()):
                sym = row.pop("symbol")
                data[sym].append(row)
        for sym, symbol_rows in data.items():
            symbol_rows.sort(key=lambda r: (r["period_end"], r.get("announce_date") or ""))
            if latest:
                data[sym] = data[sym][-1:]
        # Financial percentages pass through: 12.3 is 12.3%, NOT 0.123.
        return {"data": data}

    @router.post("/quotes")
    async def quotes_post(request: Request, payload: Selection):
        def query():
            a = adapter(request)
            return {"data": a.quotes(a.select(payload.symbols, payload.universes))}
        return await run_in_threadpool(query)

    @router.get("/quotes")
    async def quotes_get(request: Request, symbols: str | None = None, universes: str | None = None):
        return await quotes_post(request, Selection(symbols=split(symbols), universes=split(universes)))

    @router.get("/klines")
    async def klines(request: Request, symbol: str, options: KlineOptions = Depends()):  # noqa: B008 -- FastAPI dependency declaration
        sym = symbols_normalized([symbol])[0]
        return {"data": await run_in_threadpool(adapter(request).klines, sym, options)}

    @router.post("/klines/batch")
    async def klines_batch(request: Request, payload: BatchKlines):
        def query():
            return {"data": {s: adapter(request).klines(s, payload) for s in symbols_normalized(payload.symbols)}}
        return await run_in_threadpool(query)

    @router.get("/klines/batch")
    async def klines_batch_get(request: Request, symbols: str, options: KlineOptions = Depends()):  # noqa: B008 -- FastAPI dependency declaration
        return await klines_batch(request, BatchKlines(**options.model_dump(), symbols=split(symbols)))

    @router.get("/klines/intraday")
    async def intraday(request: Request, symbol: str, period: str = "1m", count: int | None = None):
        opts = KlineOptions(period=period, count=count, adjust="none")
        return {"data": await run_in_threadpool(adapter(request).klines, symbols_normalized([symbol])[0], opts, True)}

    @router.post("/klines/intraday/batch")
    async def intraday_batch(request: Request, payload: IntradayBatch):
        def query():
            return {"data": {s: adapter(request).klines(s, payload, True) for s in symbols_normalized(payload.symbols)}}
        return await run_in_threadpool(query)

    @router.get("/klines/intraday/batch")
    async def intraday_batch_get(request: Request, symbols: str, period: str = "1m", count: int | None = None):
        return await intraday_batch(request, IntradayBatch(symbols=split(symbols), period=period, count=count))

    @router.get("/klines/intraday/universe")
    async def intraday_universe(request: Request, universes: str, period: str = "1m", count: int | None = 2,
                                start_time: int | None = None, end_time: int | None = None):
        def query():
            a = adapter(request)
            opts = KlineOptions(period=period, count=count, start_time=start_time, end_time=end_time, adjust="none")
            syms = a.select(None, split(universes))
            with ThreadPoolExecutor(max_workers=4) as pool:
                values = pool.map(lambda sym: a.klines(sym, opts, True), syms)
                return {"data": dict(zip(syms, values))}
        return await run_in_threadpool(query)

    return router
