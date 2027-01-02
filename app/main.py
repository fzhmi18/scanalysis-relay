"""FastAPI application entrypoint for scanalysis-relay."""
from __future__ import annotations

import hashlib
import logging
import threading
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.concurrency import run_in_threadpool
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from .auth import (
    AuthDecision,
    LicenseGateAuthenticator,
    PerKeyRateLimiter,
    extract_api_key,
    extract_client_ip,
    hash_key,
)
from .cache import (
    Depth5Cache,
    MinuteCache,
    format_beijing_iso,
    normalize_unique_symbols,
    to_beijing_naive,
)
from .collector import FullMinuteCollector, rows_to_columnar
from .config import Settings, load_settings, parse_trusted_proxy_networks
from .releases import (
    CorruptPluginReleaseError,
    InvalidPluginRequestError,
    PluginReleaseNotFoundError,
    PluginReleaseStore,
)
from .scheduler import AfterHoursScheduler
from .schemas import (
    CAPABILITIES,
    AdjFactorRequest,
    AuthVerifyResponse,
    ColumnarMinuteResponse,
    ColumnarResponse,
    DailyRequest,
    Depth5Request,
    FinancialRequest,
    FullMinuteBatchRequest,
    HealthResponse,
    MinuteRequest,
    PluginReleaseManifest,
)
from .services.adj_factor_service import AdjFactorService
from .services.daily_service import DailyService
from .services.financial_service import FinancialService
from .services.instrument_service import InstrumentService
from .services.minute_service import MinuteService
from .services.realtime_service import RealtimeService
from .sources.aggregator import SnapshotToMinuteAggregator
from .sources.circuit_breaker import SourceCircuitBreaker
from .sources.client_sina import SinaClient
from .sources.client_tencent import TencentClient
from .sources.eastmoney_client import EastmoneyClient
from .sources.errors import ProviderRequestError
from .sources.tdx_client import TdxClient
from .storage.atomic_parquet import AtomicParquetStore, CacheNotReadyError
from .storage.minute_archive import MinuteArchiveStore
from .universe import UniverseResolver

logger = logging.getLogger(__name__)
_SMALL_BATCH_BACKFILL_LIMIT = 200


def _configure_app_logging() -> None:
    """Ensure `app.*` INFO logs (e.g. warmup & scheduler progress) emit under uvicorn."""
    app_logger = logging.getLogger("app")
    app_logger.setLevel(logging.INFO)
    if not logging.getLogger().handlers and not app_logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s [%(name)s] %(message)s"))
        app_logger.addHandler(handler)
        app_logger.propagate = False


def _etag_matches(if_none_match: str | None, current_etag: str) -> bool:
    """Return True if an If-None-Match header matches `current_etag`."""
    if not if_none_match:
        return False
    stripped_current = current_etag.strip('"')
    for candidate in if_none_match.split(","):
        token = candidate.strip()
        if not token:
            continue
        if token == "*":
            return True
        if token.startswith("W/"):
            token = token[2:].strip()
        if token == current_etag or token.strip('"') == stripped_current:
            return True
    return False


class _SelectiveGZipMiddleware:
    """Apply GZipMiddleware except for plugin .zip package downloads."""

    def __init__(self, app: ASGIApp, minimum_size: int = 1024) -> None:
        self.app = app
        self.gzip_app = GZipMiddleware(app, minimum_size=minimum_size)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http":
            path = scope.get("path", "")
            if path.startswith("/v1/plugins/") and path.endswith(".zip"):
                await self.app(scope, receive, send)
                return
        await self.gzip_app(scope, receive, send)


def create_app(
    settings: Settings | None = None,
    *,
    auth_http_client: httpx.AsyncClient | None = None,
    tencent_client: TencentClient | None = None,
    sina_client: SinaClient | None = None,
    aggregator: SnapshotToMinuteAggregator | None = None,
    tdx_client: TdxClient | None = None,
    eastmoney_client: EastmoneyClient | None = None,
    parquet_store: AtomicParquetStore | None = None,
) -> FastAPI:
    """Create and configure the scanalysis-relay FastAPI application."""
    _configure_app_logging()
    cfg = settings or load_settings()
    trusted_networks = parse_trusted_proxy_networks(cfg.trusted_proxy_ips)
    rate_limiter = PerKeyRateLimiter(rpm=cfg.per_key_rpm)
    update_rate_limiter = PerKeyRateLimiter(rpm=cfg.plugin_update_rpm)
    authenticator = LicenseGateAuthenticator(cfg, http_client=auth_http_client)
    release_store = PluginReleaseStore(cfg.plugin_releases_dir)
    owns_tencent = tencent_client is None
    owns_sina = sina_client is None
    owns_tdx = tdx_client is None
    owns_em = eastmoney_client is None
    tc = tencent_client or TencentClient(timeout=8.0, max_workers=6, batch_size=80)
    sc = sina_client or SinaClient(timeout=10.0, max_workers=4)
    tdxc = tdx_client or TdxClient(hosts_raw=cfg.tdx_hosts, timeout=cfg.upstream_timeout_seconds)
    emc = eastmoney_client or EastmoneyClient(timeout=cfg.upstream_timeout_seconds)
    agg = aggregator or SnapshotToMinuteAggregator()

    store = parquet_store or AtomicParquetStore(cfg.data_cache_dir)
    breaker = SourceCircuitBreaker(
        threshold=cfg.circuit_breaker_threshold,
        cooldown_seconds=cfg.circuit_breaker_cooldown_seconds,
    )
    adj_service = AdjFactorService(
        store,
        tdxc,
        emc,
        breaker,
        tencent_client=tc,
        sina_client=sc,
        daily_bar_sources=cfg.adj_daily_bar_sources,
    )
    financial_service = FinancialService(store, tdxc, emc, breaker)
    daily_service = DailyService(store, tc, tdxc, emc, breaker)
    realtime_service = RealtimeService(cfg, tc, sc, breaker)
    universe_resolver = UniverseResolver(cfg, store, emc, tdxc)
    instrument_service = InstrumentService(store, emc, tdxc)
    scheduler = AfterHoursScheduler(
        cfg,
        adj_service,
        financial_service,
        daily_service,
        universe_resolver=universe_resolver,
        instrument_service=instrument_service,
    )

    depth5_cache = Depth5Cache(ttl_seconds=cfg.depth5_cache_ttl_seconds)
    minute_cache = MinuteCache(
        history_ttl_seconds=cfg.minute_history_cache_ttl_seconds,
        today_ttl_seconds=cfg.minute_today_cache_ttl_seconds,
    )
    collector = FullMinuteCollector(cfg, tencent_client=tc, aggregator=agg)
    archive = MinuteArchiveStore(store.base_dir / "minute_1m")
    minute_service = MinuteService(archive, minute_cache, collector, tdxc, sc, tc, breaker,
        deep_cache=MinuteCache(history_ttl_seconds=cfg.minute_history_cache_ttl_seconds,
                               today_ttl_seconds=cfg.minute_today_cache_ttl_seconds))
    scheduler.minute_service = minute_service

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if cfg.realtime_poll_enabled or cfg.collector_enabled:
            bootstrap = threading.Thread(target=_app.state.sca_v1_adapter.initialize,
                                         name="scanalysis-universe-bootstrap", daemon=True)
            bootstrap.start()
        collector.start()
        realtime_service.start()
        scheduler.start()
        try:
            yield
        finally:
            _app.state.sca_v1_adapter.stop()
            scheduler.stop()
            realtime_service.stop()
            collector.stop()
            if owns_tencent:
                tc.close()
            if owns_sina:
                sc.close()
            if owns_tdx:
                tdxc.close()
            if owns_em:
                emc.close()
            await authenticator.close()

    app = FastAPI(
        title="scanalysis-relay",
        version="0.2.1",
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
    )
    app.add_middleware(_SelectiveGZipMiddleware, minimum_size=1024)

    app.state.settings = cfg
    app.state.authenticator = authenticator
    app.state.rate_limiter = rate_limiter
    app.state.update_rate_limiter = update_rate_limiter
    app.state.release_store = release_store
    app.state.depth5_cache = depth5_cache
    app.state.minute_cache = minute_cache
    app.state.minute_archive = archive
    app.state.minute_service = minute_service
    app.state.instrument_service = instrument_service
    app.state.collector = collector
    app.state.aggregator = agg
    app.state.parquet_store = store
    app.state.circuit_breaker = breaker
    app.state.adj_service = adj_service
    app.state.financial_service = financial_service
    app.state.daily_service = daily_service
    app.state.realtime_service = realtime_service
    app.state.universe_resolver = universe_resolver
    app.state.scheduler = scheduler
    app.state.tencent_client = tc
    app.state.sina_client = sc

    @app.exception_handler(CacheNotReadyError)
    async def handle_cache_not_ready(_request: Request, exc: CacheNotReadyError) -> JSONResponse:
        return JSONResponse(
            status_code=503,
            content={"detail": str(exc)},
            headers={"Retry-After": str(exc.retry_after)},
        )

    @app.exception_handler(ProviderRequestError)
    async def handle_provider_request_error(_request: Request, exc: ProviderRequestError) -> JSONResponse:
        logger.warning("Upstream provider request failed: %s", type(exc).__name__)
        return JSONResponse(
            status_code=502,
            content={"detail": "上游行情服务暂时不可用，请稍后重试"},
        )

    async def require_auth(request: Request) -> AuthDecision:
        token = extract_api_key(request)
        rate_limiter.check_and_record(hash_key(token))
        client_ip = extract_client_ip(request, trusted_networks)
        return await authenticator.verify(
            token,
            client_ip=client_ip,
            endpoint=request.url.path,
            bypass_cache=False,
        )

    async def require_update_auth(request: Request) -> AuthDecision:
        token = extract_api_key(request)
        update_rate_limiter.check_and_record(hash_key(token))
        client_ip = extract_client_ip(request, trusted_networks)
        return await authenticator.verify(
            token,
            client_ip=client_ip,
            endpoint=request.url.path,
            bypass_cache=False,
        )

    @app.get("/health", response_model=HealthResponse)
    async def health() -> HealthResponse:
        m_stats = minute_cache.stats()
        return HealthResponse(
            status="ok",
            frame_version=collector.frame_version,
            collector=collector.status(),
            cache={
                "auth": authenticator.cache_size(),
                "depth5": depth5_cache.size(),
                "minute_history_days": m_stats["minute_history_days"],
                "minute_today": m_stats["minute_today"],
            },
            datasets_ready={
                "financial_metrics": financial_service.is_ready("metrics"),
                "financial_income": financial_service.is_ready("income"),
                "financial_balance_sheet": financial_service.is_ready("balance_sheet"),
                "financial_cash_flow": financial_service.is_ready("cash_flow"),
                "financial_shares": financial_service.is_ready("shares"),
                "adj_factors_etf": adj_service.is_ready("etf"),
                "adj_factors_stock": adj_service.is_ready("stock"),
                "daily_stock": daily_service.is_ready("stock"),
                "daily_etf": daily_service.is_ready("etf"),
            },
        )

    @app.get("/v1/auth/verify", response_model=AuthVerifyResponse)
    async def verify_auth(request: Request) -> AuthVerifyResponse:
        token = extract_api_key(request)
        rate_limiter.check_and_record(hash_key(token))
        client_ip = extract_client_ip(request, trusted_networks)
        decision = await authenticator.verify(
            token,
            client_ip=client_ip,
            endpoint=request.url.path,
            bypass_cache=True,
        )
        return AuthVerifyResponse(
            valid=decision.valid,
            result=decision.result,
            message=decision.message,
            expires_at=decision.expires_at,
            capabilities=list(CAPABILITIES),
        )

    @app.post("/v1/adj-factors", response_model=ColumnarResponse)
    async def post_adj_factors(
        payload: AdjFactorRequest,
        _auth: AuthDecision = Depends(require_auth),  # noqa: B008 -- FastAPI dependency declaration
    ) -> dict[str, Any]:
        return await run_in_threadpool(
            adj_service.query,
            symbols=payload.symbols,
            start_date=payload.start_date,
            end_date=payload.end_date,
            asset_type=payload.asset_type,
        )

    @app.post("/v1/financials", response_model=ColumnarResponse)
    async def post_financials(
        payload: FinancialRequest,
        _auth: AuthDecision = Depends(require_auth),  # noqa: B008 -- FastAPI dependency declaration
    ) -> dict[str, Any]:
        return await run_in_threadpool(
            financial_service.query,
            table=payload.table,
            symbols=payload.symbols,
            latest_only=payload.latest_only,
        )

    @app.get("/v1/realtime", response_model=ColumnarResponse)
    async def get_realtime(
        request: Request,
        asset_type: str = Query("stock", pattern="^(stock|index|etf)$"),
        symbols: str | None = Query(None),
        on_demand: bool = Query(False),
        _auth: AuthDecision = Depends(require_auth),  # noqa: B008 -- FastAPI dependency declaration
    ) -> Response:
        norm_symbols: list[str] | None = None
        if symbols is not None:
            raw_list = [tok.strip() for tok in symbols.split(",") if tok.strip()]
            norm_symbols = normalize_unique_symbols(raw_list, asset_type=asset_type)

        if on_demand and norm_symbols and len(norm_symbols) <= _SMALL_BATCH_BACKFILL_LIMIT:
            payload = await run_in_threadpool(
                realtime_service.query_on_demand, asset_type=asset_type, symbols=norm_symbols,
            )
            return JSONResponse(content=payload)

        payload = realtime_service.query(asset_type=asset_type, symbols=norm_symbols)
        etag = realtime_service.compute_etag(asset_type, norm_symbols)
        if _etag_matches(request.headers.get("if-none-match"), etag):
            return Response(status_code=304, headers={"ETag": etag})
        return JSONResponse(content=payload, headers={"ETag": etag})

    @app.post("/v1/daily", response_model=ColumnarResponse)
    async def post_daily(
        payload: DailyRequest,
        _auth: AuthDecision = Depends(require_auth),  # noqa: B008 -- FastAPI dependency declaration
    ) -> dict[str, Any]:
        query = daily_service.query
        if payload.on_demand and len(payload.symbols) <= _SMALL_BATCH_BACKFILL_LIMIT:
            query = daily_service.query_on_demand
        return await run_in_threadpool(
            query,
            symbols=payload.symbols,
            start_date=payload.start_date,
            end_date=payload.end_date,
            asset_type=payload.asset_type,
        )

    @app.post("/v1/depth5")
    async def post_depth5(
        payload: Depth5Request,
        _auth: AuthDecision = Depends(require_auth),  # noqa: B008 -- FastAPI dependency declaration
    ) -> dict[str, dict]:
        return await run_in_threadpool(
            depth5_cache.get_or_fetch,
            payload.symbols,
            tc.fetch_depth_batch,
        )

    @app.post("/v1/minute", response_model=ColumnarMinuteResponse)
    async def post_minute(
        payload: MinuteRequest,
        _auth: AuthDecision = Depends(require_auth),  # noqa: B008 -- FastAPI dependency declaration
    ) -> dict:
        rows = await run_in_threadpool(
            minute_service.query,
            payload.symbols,
            payload.start_time,
            payload.end_time,
            payload.asset_type,
        )
        return rows_to_columnar(rows)

    @app.post("/v1/full-minute/batch", response_model=ColumnarMinuteResponse)
    async def post_full_minute_batch(
        payload: FullMinuteBatchRequest,
        _auth: AuthDecision = Depends(require_auth),  # noqa: B008 -- FastAPI dependency declaration
    ) -> dict:
        norm_symbols = collector.update_universe(payload.symbols)
        if not norm_symbols:
            return rows_to_columnar([])

        agg_rows = collector.get_today(norm_symbols)
        if len(norm_symbols) > _SMALL_BATCH_BACKFILL_LIMIT:
            return rows_to_columnar(agg_rows)

        def _supplement_small_batch() -> dict:
            merged: dict[tuple[str, str], dict] = {}
            for sym in norm_symbols:
                for bar in minute_cache.get_today_bars(sym, "stock", tc.fetch_intraday_minute):
                    dt = to_beijing_naive(bar["datetime"])
                    assert dt is not None
                    dt_str = format_beijing_iso(dt)
                    merged[(sym, dt_str)] = {
                        "symbol": sym,
                        "datetime": dt_str,
                        "open": float(bar["open"]),
                        "high": float(bar["high"]),
                        "low": float(bar["low"]),
                        "close": float(bar["close"]),
                        "volume": float(bar["volume"]),
                        "amount": float(bar["amount"]) if bar["amount"] is not None else None,
                    }
            for row in agg_rows:
                merged[(row["symbol"], row["datetime"])] = row
            return rows_to_columnar([merged[k] for k in sorted(merged.keys())])

        return await run_in_threadpool(_supplement_small_batch)

    @app.get("/v1/full-minute/latest", response_model=ColumnarMinuteResponse)
    async def get_full_minute_latest(
        request: Request,
        count: int = Query(3, ge=1, le=240),
        symbols: str | None = Query(None),
        _auth: AuthDecision = Depends(require_auth),  # noqa: B008 -- FastAPI dependency declaration
    ) -> Response:
        norm_symbols: list[str] | None = None
        if symbols:
            raw_list = [tok.strip() for tok in symbols.split(",") if tok.strip()]
            norm_symbols = normalize_unique_symbols(raw_list, asset_type="stock")

        sorted_symbols = sorted(norm_symbols) if norm_symbols is not None else None
        q_key = f"{count}:{','.join(sorted_symbols) if sorted_symbols is not None else '*'}"
        qhash = hashlib.sha256(q_key.encode("utf-8")).hexdigest()[:8]
        etag = f'"v{collector.boot_id}-{collector.frame_version}-{qhash}"'
        if _etag_matches(request.headers.get("if-none-match"), etag):
            return Response(status_code=304, headers={"ETag": etag})

        if norm_symbols is not None and not norm_symbols:
            return JSONResponse(
                content={"columns": ["symbol", "datetime", "open", "high", "low", "close", "volume", "amount"], "rows": []},
                headers={"ETag": etag},
            )

        payload = collector.get_latest_columnar(symbols=norm_symbols, count=count)
        return JSONResponse(content=payload, headers={"ETag": etag})

    @app.get("/v1/plugins/{name}/latest", response_model=PluginReleaseManifest)
    async def get_plugin_latest(
        name: str,
        request: Request,
        _auth: AuthDecision = Depends(require_update_auth),  # noqa: B008 -- FastAPI dependency declaration
    ) -> Response:
        try:
            manifest, etag = await run_in_threadpool(release_store.get_latest, name)
        except InvalidPluginRequestError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        except PluginReleaseNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from None
        except CorruptPluginReleaseError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from None

        headers = {"ETag": etag, "Cache-Control": "no-cache"}
        if _etag_matches(request.headers.get("if-none-match"), etag):
            return Response(status_code=304, headers=headers)
        return JSONResponse(content=manifest, headers=headers)

    @app.get("/v1/plugins/{name}/packages/{version}.zip")
    async def get_plugin_package(
        name: str,
        version: str,
        request: Request,
        _auth: AuthDecision = Depends(require_update_auth),  # noqa: B008 -- FastAPI dependency declaration
    ) -> Response:
        try:
            pkg_path, _size, etag = await run_in_threadpool(release_store.get_package, name, version)
        except InvalidPluginRequestError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from None
        except PluginReleaseNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from None
        except CorruptPluginReleaseError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from None

        headers = {
            "ETag": etag,
            "Cache-Control": "private, max-age=31536000, immutable",
        }
        if _etag_matches(request.headers.get("if-none-match"), etag):
            return Response(status_code=304, headers=headers)
        return FileResponse(
            path=pkg_path,
            media_type="application/zip",
            filename=f"{name}-{version}.zip",
            headers=headers,
        )

    from .routers.sca_v1 import ScaV1Adapter, create_router

    app.state.sca_v1_adapter = ScaV1Adapter(app.state)
    app.include_router(create_router(require_auth))
    return app


app = create_app()
