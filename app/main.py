"""FastAPI application entrypoint for scanalysis-relay."""
from __future__ import annotations

from contextlib import asynccontextmanager

import httpx
from fastapi import Depends, FastAPI, Query, Request
from fastapi.concurrency import run_in_threadpool

from .auth import AuthDecision, LicenseGateAuthenticator, extract_bearer_token
from .cache import Depth5Cache, MinuteCache, format_beijing_iso, to_beijing_naive
from .collector import FullMinuteCollector
from .config import Settings, load_settings
from .schemas import (
    AuthVerifyResponse,
    Depth5Request,
    FullMinuteBatchRequest,
    HealthResponse,
    MinuteBarOut,
    MinuteRequest,
)
from .sources.aggregator import SnapshotToMinuteAggregator
from .sources.client_sina import SinaClient
from .sources.client_tencent import TencentClient

_SMALL_BATCH_BACKFILL_LIMIT = 200


def create_app(
    settings: Settings | None = None,
    *,
    auth_http_client: httpx.AsyncClient | None = None,
    tencent_client: TencentClient | None = None,
    sina_client: SinaClient | None = None,
    aggregator: SnapshotToMinuteAggregator | None = None,
) -> FastAPI:
    """Create and configure the scanalysis-relay FastAPI application."""
    cfg = settings or load_settings()
    authenticator = LicenseGateAuthenticator(cfg, http_client=auth_http_client)
    owns_tencent = tencent_client is None
    owns_sina = sina_client is None
    tc = tencent_client or TencentClient(timeout=8.0, max_workers=6, batch_size=80)
    sc = sina_client or SinaClient(timeout=10.0, max_workers=4)
    agg = aggregator or SnapshotToMinuteAggregator()

    depth5_cache = Depth5Cache(ttl_seconds=cfg.depth5_cache_ttl_seconds)
    minute_cache = MinuteCache(
        history_ttl_seconds=cfg.minute_history_cache_ttl_seconds,
        today_ttl_seconds=cfg.minute_today_cache_ttl_seconds,
    )
    collector = FullMinuteCollector(cfg, tencent_client=tc, aggregator=agg)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        collector.start()
        try:
            yield
        finally:
            collector.stop()
            if owns_tencent:
                tc.close()
            if owns_sina:
                sc.close()
            await authenticator.close()

    app = FastAPI(
        title="scanalysis-relay",
        version="0.1.0",
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
    )

    app.state.settings = cfg
    app.state.authenticator = authenticator
    app.state.depth5_cache = depth5_cache
    app.state.minute_cache = minute_cache
    app.state.collector = collector
    app.state.aggregator = agg

    async def require_auth(request: Request) -> AuthDecision:
        token = extract_bearer_token(request)
        return await authenticator.verify(token, bypass_cache=False)

    @app.get("/health", response_model=HealthResponse)
    async def health() -> HealthResponse:
        m_stats = minute_cache.stats()
        return HealthResponse(
            status="ok",
            collector=collector.status(),
            cache={
                "auth": authenticator.cache_size(),
                "depth5": depth5_cache.size(),
                "minute_history_days": m_stats["minute_history_days"],
                "minute_today": m_stats["minute_today"],
            },
        )

    @app.get("/v1/auth/verify", response_model=AuthVerifyResponse)
    async def verify_auth(request: Request) -> AuthVerifyResponse:
        token = extract_bearer_token(request)
        decision = await authenticator.verify(token, bypass_cache=True)
        return AuthVerifyResponse(
            valid=decision.valid,
            result=decision.result,
            message=decision.message,
        )

    @app.post("/v1/depth5")
    async def post_depth5(
        payload: Depth5Request,
        _auth: AuthDecision = Depends(require_auth),
    ) -> dict[str, dict]:
        return await run_in_threadpool(
            depth5_cache.get_or_fetch,
            payload.symbols,
            tc.fetch_depth_batch,
        )

    @app.post("/v1/minute", response_model=list[MinuteBarOut])
    async def post_minute(
        payload: MinuteRequest,
        _auth: AuthDecision = Depends(require_auth),
    ) -> list[dict]:
        return await run_in_threadpool(
            minute_cache.get_minute_bars,
            payload.symbols,
            payload.start_time,
            payload.end_time,
            payload.asset_type,
            sc.fetch_minute_history,
            tc.fetch_intraday_minute,
        )

    @app.post("/v1/full-minute/batch", response_model=list[MinuteBarOut])
    async def post_full_minute_batch(
        payload: FullMinuteBatchRequest,
        _auth: AuthDecision = Depends(require_auth),
    ) -> list[dict]:
        norm_symbols = collector.update_universe(payload.symbols)
        if not norm_symbols:
            return []

        agg_rows = collector.get_today(norm_symbols)
        if len(norm_symbols) > _SMALL_BATCH_BACKFILL_LIMIT:
            return agg_rows

        def _supplement_small_batch() -> list[dict]:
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
            return [merged[k] for k in sorted(merged.keys())]

        return await run_in_threadpool(_supplement_small_batch)

    @app.get("/v1/full-minute/latest", response_model=list[MinuteBarOut])
    async def get_full_minute_latest(
        count: int = Query(3, ge=1, le=240),
        _auth: AuthDecision = Depends(require_auth),
    ) -> list[dict]:
        return collector.get_latest(count=count)

    return app


app = create_app()
