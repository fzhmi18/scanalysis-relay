"""Unit tests for UniverseResolver, AfterHoursScheduler cold-start warmup, AdjFactorService concurrency, and warmup_cache CLI."""
from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from app.config import Settings
from app.schemas import FINANCIAL_COLUMNS_BY_TABLE
from app.scheduler import AfterHoursScheduler
from app.services.adj_factor_service import AdjFactorService
from app.sources.circuit_breaker import SourceCircuitBreaker
from app.storage.atomic_parquet import AtomicParquetStore, PublishResult
from app.universe import UniverseResolver
from scripts import warmup_cache

_BJ_TZ = timezone(timedelta(hours=8))


class _FakeEm:
    def __init__(
        self,
        *,
        stocks: list[str] | None = None,
        etfs: list[str] | None = None,
        fail_stocks: bool = False,
        fail_etfs: bool = False,
        etf_events: dict[str, list[dict[str, Any]]] | None = None,
        etf_errors: set[str] | None = None,
        daily_bars: dict[str, list[dict[str, Any]]] | None = None,
    ) -> None:
        self.stocks = stocks if stocks is not None else ["600519.SH", "000001.SZ"]
        self.etfs = etfs if etfs is not None else ["510300.SH", "159915.SZ"]
        self.fail_stocks = fail_stocks
        self.fail_etfs = fail_etfs
        self.etf_events = etf_events or {}
        self.etf_errors = etf_errors or set()
        self.daily_bars = daily_bars or {}
        self.daily_calls: list[str] = []
        self.stock_list_calls = 0
        self.etf_list_calls = 0

    def fetch_stock_list(self) -> list[str]:
        self.stock_list_calls += 1
        if self.fail_stocks:
            raise RuntimeError("em stock list down")
        return list(self.stocks)

    def fetch_etf_list(self) -> list[str]:
        self.etf_list_calls += 1
        if self.fail_etfs:
            raise RuntimeError("em etf list down")
        return list(self.etfs)

    def fetch_etf_dividends_and_splits(self, symbol: str) -> list[dict[str, Any]]:
        if symbol in self.etf_errors:
            raise RuntimeError(f"fhsp timeout for {symbol}")
        return list(self.etf_events.get(symbol, []))

    def fetch_daily_unadjusted(
        self,
        symbol: str,
        *,
        asset_type: str = "stock",
        beg: str = "20150101",
        end: str = "20500101",
    ) -> list[dict[str, Any]]:
        self.daily_calls.append(symbol)
        return list(self.daily_bars.get(symbol, []))


class _FakeTdx:
    def __init__(
        self,
        *,
        stocks: list[str] | None = None,
        etfs: list[str] | None = None,
    ) -> None:
        self.stocks = stocks if stocks is not None else ["600000.SH", "000002.SZ"]
        self.etfs = etfs if etfs is not None else ["510050.SH", "159901.SZ"]
        self.stock_list_calls = 0
        self.etf_list_calls = 0

    def fetch_stock_list(self) -> list[str]:
        self.stock_list_calls += 1
        return list(self.stocks)

    def fetch_etf_list(self) -> list[str]:
        self.etf_list_calls += 1
        return list(self.etfs)

    def fetch_xdxr_batch(self, symbols: list[str], asset_type: str = "stock") -> list[Any]:
        return []


class _StubFinancialService:
    def __init__(self, *, initially_ready: bool = False, fail: bool = False) -> None:
        self.ready: dict[str, bool] = {t: initially_ready for t in FINANCIAL_COLUMNS_BY_TABLE}
        self.fail = fail
        self.calls: list[int] = []

    def is_ready(self, table: str) -> bool:
        return self.ready.get(table, False)

    def refresh_all_tables(self, max_periods: int = 12) -> dict[str, PublishResult]:
        self.calls.append(max_periods)
        if self.fail:
            raise RuntimeError("financial upstream error")
        out: dict[str, PublishResult] = {}
        for t in FINANCIAL_COLUMNS_BY_TABLE:
            self.ready[t] = True
            out[t] = PublishResult(
                dataset=f"financial_{t}",
                row_count=100,
                symbol_count=50,
                source="tdx_gpcw",
                published_at="2026-12-28T12:00:00+08:00",
                path=f"/tmp/financial_{t}.parquet",
            )
        return out


class _StubAdjService:
    def __init__(
        self,
        *,
        etf_ready: bool = False,
        stock_ready: bool = False,
        fail_etf: bool = False,
        fail_stock: bool = False,
    ) -> None:
        self.ready = {"etf": etf_ready, "stock": stock_ready}
        self.fail_etf = fail_etf
        self.fail_stock = fail_stock
        self.etf_calls: list[list[str]] = []
        self.stock_calls: list[list[str]] = []

    def is_ready(self, asset_type: str = "stock") -> bool:
        return self.ready.get(asset_type, False)

    def refresh_etf(self, symbols: list[str]) -> PublishResult:
        self.etf_calls.append(list(symbols))
        if self.fail_etf:
            raise RuntimeError("etf adj failed")
        self.ready["etf"] = True
        return PublishResult(
            dataset="adj_factors_etf",
            row_count=len(symbols) * 2,
            symbol_count=len(symbols),
            source="eastmoney_etf_fhsp",
            published_at="2026-12-28T12:00:00+08:00",
            path="/tmp/adj_factors_etf.parquet",
        )

    def refresh_stock(self, symbols: list[str]) -> PublishResult:
        self.stock_calls.append(list(symbols))
        if self.fail_stock:
            raise RuntimeError("stock adj failed")
        self.ready["stock"] = True
        return PublishResult(
            dataset="adj_factors_stock",
            row_count=len(symbols) * 3,
            symbol_count=len(symbols),
            source="tdx_xdxr",
            published_at="2026-12-28T12:00:00+08:00",
            path="/tmp/adj_factors_stock.parquet",
        )


class _StubDailyService:
    def __init__(self, *, stock_ready: bool = False, etf_ready: bool = False) -> None:
        self.ready = {"stock": stock_ready, "etf": etf_ready}
        self.calls: list[tuple[str, list[str]]] = []

    def is_ready(self, asset_type: str = "stock") -> bool:
        return self.ready.get(asset_type, False)

    def refresh(self, symbols: list[str], *, asset_type: str = "stock", limit: int = 800) -> PublishResult:
        self.calls.append((asset_type, list(symbols)))
        self.ready[asset_type] = True
        return PublishResult(
            dataset=f"daily_{asset_type}",
            row_count=len(symbols) * 10,
            symbol_count=len(symbols),
            source="tencent_daily",
            published_at="2026-12-28T12:00:00+08:00",
            path=f"/tmp/daily_{asset_type}.parquet",
        )


class _StubUniverseResolver:
    def __init__(self, stocks: list[str], etfs: list[str]) -> None:
        self.stocks = list(stocks)
        self.etfs = list(etfs)
        self.stock_calls = 0
        self.etf_calls = 0

    def discover_stock_universe(self) -> list[str]:
        self.stock_calls += 1
        return list(self.stocks)

    def discover_etf_universe(self) -> list[str]:
        self.etf_calls += 1
        return list(self.etfs)


def test_universe_resolver_prefers_local_financial_cache_and_merges_config(tmp_path: Path):
    store = AtomicParquetStore(tmp_path / "cache")
    df = pl.DataFrame(
        {
            "symbol": ["600519.SH", "000001.SZ"],
            "period_end": ["2025-12-31", "2025-12-31"],
            "announce_date": ["2026-04-01", "2026-03-20"],
            "total_shares": [1.25e9, 1.94e10],
            "float_shares": [1.25e9, 1.94e10],
        }
    )
    store.publish("financial_shares", df, source="test")

    em = _FakeEm()
    tdx = _FakeTdx()
    cfg = Settings(relay_universe_symbols="300750.SZ,510300.SH")
    resolver = UniverseResolver(cfg, store, em, tdx)  # type: ignore[arg-type]

    stocks = resolver.discover_stock_universe()
    assert stocks == ["000001.SZ", "300750.SZ", "600519.SH"]
    assert em.stock_list_calls == 0
    assert tdx.stock_list_calls == 0

    etfs = resolver.discover_etf_universe()
    assert etfs == ["159915.SZ", "510300.SH"]
    assert em.etf_list_calls == 1
    assert tdx.etf_list_calls == 0


def test_universe_resolver_falls_back_to_tdx_when_eastmoney_fails(tmp_path: Path):
    store = AtomicParquetStore(tmp_path / "cache")
    em = _FakeEm(fail_stocks=True, fail_etfs=True)
    tdx = _FakeTdx(stocks=["600000.SH", "000002.SZ"], etfs=["510050.SH", "159901.SZ"])
    resolver = UniverseResolver(Settings(), store, em, tdx)  # type: ignore[arg-type]

    assert resolver.discover_stock_universe() == ["000002.SZ", "600000.SH"]
    assert resolver.discover_etf_universe() == ["159901.SZ", "510050.SH"]
    assert em.stock_list_calls == 1 and tdx.stock_list_calls == 1
    assert em.etf_list_calls == 1 and tdx.etf_list_calls == 1


def test_scheduler_cold_start_warmup_triggers_automatically_and_skips_ready():
    fin = _StubFinancialService(initially_ready=False)
    adj = _StubAdjService(etf_ready=True, stock_ready=False)
    daily = _StubDailyService()
    resolver = _StubUniverseResolver(["600519.SH", "000001.SZ"], ["510300.SH"])

    # Midday weekday (before 16:05) -> only cold-start warmup should fire
    midday = datetime(2026, 12, 28, 10, 0, 0, tzinfo=_BJ_TZ)
    cfg = Settings(scheduler_enabled=True, scheduler_collect_daily=False)
    scheduler = AfterHoursScheduler(
        cfg,
        adj,  # type: ignore[arg-type]
        fin,  # type: ignore[arg-type]
        daily,  # type: ignore[arg-type]
        universe_resolver=resolver,  # type: ignore[arg-type]
        now_fn=lambda: midday,
        retry_interval_seconds=60.0,
        poll_interval_seconds=0.05,
    )
    scheduler.start()
    try:
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and (not fin.calls or not adj.stock_calls):
            time.sleep(0.02)
    finally:
        scheduler.stop()

    assert len(fin.calls) == 1
    assert len(adj.etf_calls) == 0  # already ready -> skipped
    assert adj.stock_calls == [["600519.SH", "000001.SZ"]]
    assert daily.calls == []  # SCHEDULER_COLLECT_DAILY=false -> skipped


def test_scheduler_cold_start_isolates_failure_and_respects_retry_interval():
    fin = _StubFinancialService(initially_ready=False, fail=True)
    adj = _StubAdjService(etf_ready=False, stock_ready=False)
    daily = _StubDailyService()
    resolver = _StubUniverseResolver(["600519.SH"], ["510300.SH"])

    midday = datetime(2026, 12, 28, 10, 0, 0, tzinfo=_BJ_TZ)
    cfg = Settings(scheduler_enabled=True, scheduler_collect_daily=False)
    scheduler = AfterHoursScheduler(
        cfg,
        adj,  # type: ignore[arg-type]
        fin,  # type: ignore[arg-type]
        daily,  # type: ignore[arg-type]
        universe_resolver=resolver,  # type: ignore[arg-type]
        now_fn=lambda: midday,
        retry_interval_seconds=900.0,
        poll_interval_seconds=0.05,
    )
    scheduler.start()
    try:
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline and not adj.stock_calls:
            time.sleep(0.02)
        # Let a couple of poll ticks elapse to confirm no tight retry loop
        time.sleep(0.15)
    finally:
        scheduler.stop()

    assert len(fin.calls) == 1  # failed once, did not retry within 900s
    assert adj.etf_calls == [["510300.SH"]]  # continued despite financial failure
    assert adj.stock_calls == [["600519.SH"]]


def test_scheduler_run_collection_cycle_auto_discovers_and_respects_collect_daily():
    fin = _StubFinancialService()
    adj = _StubAdjService()
    daily = _StubDailyService()
    resolver = _StubUniverseResolver(["600519.SH", "000001.SZ"], ["510300.SH", "159915.SZ"])

    cfg_no_daily = Settings(scheduler_collect_daily=False)
    sched_no_daily = AfterHoursScheduler(
        cfg_no_daily,
        adj,  # type: ignore[arg-type]
        fin,  # type: ignore[arg-type]
        daily,  # type: ignore[arg-type]
        universe_resolver=resolver,  # type: ignore[arg-type]
    )
    statuses = sched_no_daily.run_collection_cycle()
    assert statuses == {
        "financial": "ok",
        "adj_factors_etf": "ok",
        "adj_factors_stock": "ok",
    }
    assert adj.etf_calls == [["510300.SH", "159915.SZ"]]
    assert adj.stock_calls == [["600519.SH", "000001.SZ"]]
    assert daily.calls == []

    # Now with scheduler_collect_daily=True
    cfg_with_daily = Settings(scheduler_collect_daily=True)
    sched_with_daily = AfterHoursScheduler(
        cfg_with_daily,
        adj,  # type: ignore[arg-type]
        fin,  # type: ignore[arg-type]
        daily,  # type: ignore[arg-type]
        universe_resolver=resolver,  # type: ignore[arg-type]
    )
    statuses2 = sched_with_daily.run_collection_cycle()
    assert statuses2["daily_etf"] == "ok"
    assert statuses2["daily_stock"] == "ok"
    assert ("etf", ["510300.SH", "159915.SZ"]) in daily.calls
    assert ("stock", ["600519.SH", "000001.SZ"]) in daily.calls


def test_adj_factor_etf_skips_daily_fetch_for_no_event_and_isolates_single_error(tmp_path: Path):
    store = AtomicParquetStore(tmp_path / "cache")
    em = _FakeEm(
        etf_events={
            "510300.SH": [
                {
                    "symbol": "510300.SH",
                    "trade_date": "2025-01-15",
                    "dividend": 0.08,
                    "bonus": 0.0,
                    "allot": 0.0,
                    "allot_price": 0.0,
                    "quantity_ratio": 1.0,
                }
            ],
            "510500.SH": [],  # No events -> must NOT trigger daily kline fetch
            "510050.SH": [],  # No events -> keeps single-error ratio at 1/4 (25% <= 30%)
        },
        etf_errors={"159915.SZ"},  # Single symbol failure -> skipped with warning
        daily_bars={
            "510300.SH": [
                {"symbol": "510300.SH", "date": "2025-01-14", "close": 4.080},
                {"symbol": "510300.SH", "date": "2025-01-15", "close": 4.010},
            ]
        },
    )
    tdx = _FakeTdx()
    svc = AdjFactorService(
        store,
        tdx,  # type: ignore[arg-type]
        em,  # type: ignore[arg-type]
        SourceCircuitBreaker(),
        max_workers=4,
        request_delay_seconds=0.0,
    )
    res = svc.refresh_etf(["510300.SH", "510500.SH", "510050.SH", "159915.SZ"])
    assert res.row_count == 1
    assert res.symbol_count == 1
    assert em.daily_calls == ["510300.SH"]  # Only symbol with actual event fetched daily bars


def test_eastmoney_clist_page2_failure_raises_and_triggers_tdx_fallback(tmp_path: Path):
    import httpx
    from app.sources.eastmoney_client import EastmoneyClient
    from app.sources.errors import ProviderRequestError

    def _transport(req: httpx.Request) -> httpx.Response:
        pn = req.url.params.get("pn")
        if pn == "1":
            return httpx.Response(
                200,
                request=req,
                json={
                    "data": {
                        "total": 200,
                        "diff": [
                            {"f12": "510300", "f13": 1},
                            {"f12": "159915", "f13": 0},
                        ],
                    }
                },
            )
        raise httpx.RemoteProtocolError("Server disconnected without sending a response", request=req)

    em = EastmoneyClient(timeout=2.0)
    em._client.close()
    em._client = httpx.Client(transport=httpx.MockTransport(_transport))
    try:
        with pytest.raises(ProviderRequestError, match="page 2 failed"):
            em.fetch_etf_list()

        store = AtomicParquetStore(tmp_path / "cache")
        tdx = _FakeTdx(etfs=["510050.SH", "510300.SH", "159915.SZ", "588000.SH"])
        resolver = UniverseResolver(Settings(), store, em, tdx)  # type: ignore[arg-type]
        discovered = resolver.discover_etf_universe()
        assert discovered == ["159915.SZ", "510050.SH", "510300.SH", "588000.SH"]
        assert tdx.etf_list_calls == 1
    finally:
        em.close()


def test_adj_factor_etf_aborts_publish_when_failure_rate_exceeds_threshold(tmp_path: Path):
    from app.sources.errors import ProviderRequestError

    store = AtomicParquetStore(tmp_path / "cache")
    etf_syms = [f"51030{i}.SH" for i in range(10)]
    failing_syms = set(etf_syms[:4])  # 4/10 = 40% > 30% threshold
    ok_sym = etf_syms[4]

    em = _FakeEm(
        etf_events={
            ok_sym: [
                {
                    "symbol": ok_sym,
                    "trade_date": "2025-01-15",
                    "dividend": 0.08,
                    "bonus": 0.0,
                    "allot": 0.0,
                    "allot_price": 0.0,
                    "quantity_ratio": 1.0,
                }
            ],
        },
        etf_errors=failing_syms,
        daily_bars={
            ok_sym: [
                {"symbol": ok_sym, "date": "2025-01-14", "close": 4.080},
                {"symbol": ok_sym, "date": "2025-01-15", "close": 4.010},
            ]
        },
    )
    tdx = _FakeTdx()
    svc = AdjFactorService(
        store,
        tdx,  # type: ignore[arg-type]
        em,  # type: ignore[arg-type]
        SourceCircuitBreaker(),
        max_workers=4,
        request_delay_seconds=0.0,
    )

    # Seed existing valid cache to verify partial crawl does NOT overwrite it
    svc.publish_events(
        [
            {
                "symbol": "510050.SH",
                "trade_date": "2024-12-01",
                "ex_factor": 1.02,
                "dividend": 0.05,
                "bonus": 0.0,
                "allot": 0.0,
                "allot_price": 0.0,
                "prev_close": 2.55,
            }
        ],
        asset_type="etf",
        source="seed",
    )

    with pytest.raises(ProviderRequestError):
        svc.refresh_etf(etf_syms)

    # Existing cache must remain untouched
    df = store.load_df("adj_factors_etf")
    assert df.height == 1
    assert df["symbol"].to_list() == ["510050.SH"]


def test_warmup_cache_cli_arg_parsing():
    default_args = warmup_cache.parse_args([])
    assert default_args.dataset_list == ["financial", "adj_etf", "adj_stock"]
    assert default_args.max_periods == 12
    assert default_args.force is False

    all_args = warmup_cache.parse_args(["--datasets", "all", "--max-periods", "8", "--force"])
    assert all_args.dataset_list == ["financial", "adj_etf", "adj_stock", "daily"]
    assert all_args.max_periods == 8
    assert all_args.force is True

    sub_args = warmup_cache.parse_args(["--datasets", "adj_stock,financial"])
    # Preserves canonical priority order: financial -> adj_stock
    assert sub_args.dataset_list == ["financial", "adj_stock"]

    with pytest.raises(SystemExit):
        warmup_cache.parse_args(["--datasets", "invalid_ds"])


def test_warmup_cache_run_warmup_respects_force_and_isolates_errors():
    fin = _StubFinancialService(initially_ready=True)
    adj = _StubAdjService(etf_ready=False, stock_ready=False, fail_etf=True)
    daily = _StubDailyService()
    resolver = _StubUniverseResolver(["600519.SH"], ["510300.SH"])

    summary = warmup_cache.run_warmup(
        datasets=["financial", "adj_etf", "adj_stock"],
        max_periods=6,
        force=False,
        settings=Settings(),
        financial_service=fin,  # type: ignore[arg-type]
        adj_service=adj,  # type: ignore[arg-type]
        daily_service=daily,  # type: ignore[arg-type]
        universe_resolver=resolver,  # type: ignore[arg-type]
    )
    assert summary["financial"]["status"] == "skipped_ready"
    assert fin.calls == []
    assert summary["adj_etf"]["status"] == "failed"
    assert summary["adj_stock"]["status"] == "ok"
    assert adj.stock_calls == [["600519.SH"]]

    # With --force, ready financial cache IS re-collected with max_periods=6
    summary_forced = warmup_cache.run_warmup(
        datasets=["financial"],
        max_periods=6,
        force=True,
        settings=Settings(),
        financial_service=fin,  # type: ignore[arg-type]
        adj_service=adj,  # type: ignore[arg-type]
        daily_service=daily,  # type: ignore[arg-type]
        universe_resolver=resolver,  # type: ignore[arg-type]
    )
    assert summary_forced["financial"]["status"] == "ok"
    assert fin.calls == [6]
