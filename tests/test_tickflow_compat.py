"""Offline TickFlow API contract and numerical boundary regression tests."""
from __future__ import annotations

import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta, timezone

import httpx
import pytest
from fastapi.testclient import TestClient

from app.cache import MinuteCache
from app.config import Settings
from app.main import create_app
from app.routers.tickflow_contracts import adjusted, resample, utc_ms
from app.schemas import FINANCIAL_COLUMNS_BY_TABLE
from app.services.on_demand import OnDemandCache
from app.sources.client_sina import SinaClient
from app.sources.errors import ProviderRequestError

KEY = "phase1-secret-do-not-log"
AUTH = {"x-api-key": KEY}
STOCK = "600519.SH"
ETF = "510300.SH"
INDEX = "000001.SH"
DAY = "2026-12-28"


def bar(sym=STOCK, dt=DAY + "T09:31:00", price=10., volume=2., amount=2000.):
    return {"symbol": sym, "datetime": datetime.fromisoformat(dt), "open": price, "high": price+1, "low": price-1,
                "close": price+.5, "volume": volume, "amount": amount}


class FakeMarket:
    def __init__(self):
        self.daily_calls = []
        self.quote_calls = []
        self.minute_calls = []
        self.today_calls = []

    def close(self):
        pass

    def fetch_stock_list(self):
        return [STOCK, "000001.SZ", "920001.BJ"]

    def fetch_etf_list(self):
        return [ETF]

    def fetch_depth_batch(self, symbols):
        return {s: {"asks": [[10.1+i, i+1] for i in range(5)],
                        "bids": [[10.-i, i+2] for i in range(5)],
                        "ask_volumes": [1, 2, 3, 4, 5], "bid_volumes": [2, 3, 4, 5, 6],
                        "timestamp": utc_ms(DAY + "T10:00:00")} for s in symbols}

    def fetch_realtime_batch(self, symbols, *, asset_type="stock"):
        self.quote_calls.append((asset_type, tuple(symbols)))
        return [{"symbol": s, "name": None, "last_price": 10., "prev_close": 9., "open": 9., "high": 11., "low": 8.,
                     "volume": 123, "amount": 123000., "timestamp": utc_ms(DAY + "T10:00:00")} for s in symbols]

    def fetch_quotes_batch(self, symbols, asset_type="stock"):
        return {}

    def fetch_daily_unadjusted(self, symbol, *, asset_type="stock", **kwargs):
        self.daily_calls.append((symbol, asset_type))
        return [{"symbol": symbol, "date": dt, "open": p, "high": p+2, "low": p-1, "close": p+1, "volume": 100, "amount": 100000.}
                for dt, p in [("2026-12-24", 20.), ("2026-12-25", 22.),
                              (DAY, 12.), ("2026-12-29", 14.), ("2027-01-04", 16.)]]

    def fetch_minute_history(self, symbol, asset_type="stock", *, scale=1):
        self.minute_calls.append((symbol, asset_type, scale))
        return [bar(symbol, f"2026-12-25T09:{30+scale if scale < 30 else 30:02}:00", volume=scale)]

    def fetch_intraday_minute(self, symbol, asset_type="stock"):
        self.today_calls.append((symbol, asset_type))
        return [bar(symbol, DAY + f"T09:{m:02}:00", price=float(m-20)) for m in range(31, 41)]


@pytest.fixture
def api(tmp_path):
    market = FakeMarket()
    auth_calls = []

    def auth(req):
        auth_calls.append(req)
        return httpx.Response(200, json={"valid": True, "result": "VALID"})

    app = create_app(Settings(license_gate_base_url="http://license.test", license_gate_user_id="test",
                              data_cache_dir=str(tmp_path), realtime_poll_enabled=False,
                              collector_enabled=False, scheduler_enabled=False),
                     auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(auth)),
                     tencent_client=market, sina_client=market, tdx_client=market, eastmoney_client=market)
    for kind, sym in (("stock", STOCK), ("etf", ETF)):
        app.state.adj_service.publish_events([
            {"symbol": sym, "trade_date": DAY, "ex_factor": 2., "prev_close": 24.,
                 "dividend": 0., "bonus": 1., "allot": 0., "allot_price": 0.}], asset_type=kind, source="test")
    with TestClient(app) as client:
        client.headers.update(AUTH)
        yield client, app, market, auth_calls


def test_metadata_and_universe_contract(api):
    client, app, _, _ = api
    data = client.get("/v1/exchanges").json()["data"]
    assert [x["exchange"] for x in data] == ["SH", "SZ", "BJ"]
    assert all(set(x) == {"exchange", "region", "count", "instrument_count"} for x in data)
    universes = client.get("/v1/universes").json()["data"]
    assert [u["id"] for u in universes] == ["CN_Equity_A", "CN_ETF", "CN_Index"]
    assert all("symbols" not in u for u in universes)
    assert client.get("/v1/universes/CN_ETF").json()["data"]["symbols"] == [ETF]
    app.state.tickflow_adapter.initialize()
    assert app.state.collector.universe_symbols() == []
    assert app.state.realtime_service._universes["stock"] == ["000001.SZ", STOCK, "920001.BJ"]


@pytest.mark.parametrize("symbol", [STOCK, ETF, "510300"])
def test_depth_contract_etf_and_lots(api, symbol):
    client, _, _, _ = api
    r = client.get("/v1/depth", params={"symbol": symbol})
    assert r.status_code == 200, r.text
    book = r.json()["data"]
    assert book["region"] == "CN"
    assert book["ask_prices"] == [10.1+i for i in range(5)]
    assert book["bid_volumes"] == [2, 3, 4, 5, 6]
    assert book["timestamp"] == 1798423200000
    data = client.post("/v1/depth/batch", json={"symbols": [STOCK, ETF]}).json()["data"]
    assert set(data) == {STOCK, ETF}


def test_factors_mixed_dispatch_and_ms_filter(api, monkeypatch):
    client, app, _, _ = api
    calls = []
    original = app.state.adj_service.query

    def query(**kwargs):
        calls.append(kwargs["asset_type"])
        return original(**kwargs)

    monkeypatch.setattr(app.state.adj_service, "query", query)
    r = client.get("/v1/klines/ex-factors", params={"symbols": f"{STOCK},{ETF}"})
    assert r.status_code == 200, r.text
    assert calls == ["stock", "etf"]
    assert r.json()["data"][ETF] == [{"timestamp": utc_ms(DAY), "ex_factor": 2.}]
    assert client.get("/v1/klines/ex-factors", params={"symbols": ETF, "start_time": utc_ms(DAY)+1}).json() == {"data": {ETF: []}}


@pytest.mark.parametrize("table", ["metrics", "income", "balance-sheet", "balance_sheet", "cash-flow", "cash_flow", "shares"])
def test_financials_five_tables_dates_latest_percentage_points(api, table):
    client, app, _, _ = api
    canonical = table.replace("-", "_")
    rows = []
    for period in ("2025-12-31", "2026-03-31", "2026-06-30"):
        row = {c: None for c in FINANCIAL_COLUMNS_BY_TABLE[canonical]}
        row.update(symbol=STOCK, period_end=period, announce_date=None)
        if canonical == "metrics":
            row.update(roe=12.3, roa=.5, gross_margin=40., net_margin=.25,
                       debt_to_asset_ratio=60., revenue_yoy=-2.3, net_income_yoy=.01)
        rows.append(row)
    app.state.financial_service.publish_table(canonical, rows, source="test")
    r = client.get(f"/v1/financials/{table}", params={"symbols": STOCK, "latest": "true",
                                                    "start_date": "2026-01-01", "end_date": "2026-04-01"})
    assert r.status_code == 200, r.text
    records = r.json()["data"][STOCK]
    assert len(records) == 1
    assert records[0]["period_end"] == "2026-03-31"
    assert records[0]["announce_date"] is None
    assert "symbol" not in records[0]
    if canonical == "metrics":
        for field, expected in {"roe": 12.3, "roa": .5, "gross_margin": 40., "net_margin": .25,
                                    "debt_to_asset_ratio": 60., "revenue_yoy": -2.3, "net_income_yoy": .01}.items():
            assert records[0][field] == expected
    legacy = client.post("/v1/financials", json={"table": canonical, "symbols": [STOCK]})
    assert legacy.status_code == 200
    assert legacy.json()["columns"] == FINANCIAL_COLUMNS_BY_TABLE[canonical]


@pytest.mark.parametrize("method", ["get", "post"])
def test_quotes_symbols_universes_misses_and_null_extensions(api, method):
    client, app, market, _ = api
    app.state.realtime_service.ingest_rows("stock", market.fetch_realtime_batch([STOCK]))
    market.quote_calls.clear()
    if method == "get":
        r = client.get("/v1/quotes", params={"symbols": STOCK, "universes": "CN_ETF"})
    else:
        r = client.post("/v1/quotes", json={"symbols": [STOCK], "universes": ["CN_ETF"]})
    assert r.status_code == 200, r.text
    data = {row["symbol"]: row for row in r.json()["data"]}
    assert set(data) == {STOCK, ETF}
    assert market.quote_calls == [("etf", (ETF,))]
    assert data[ETF]["volume"] == 123
    assert data[ETF]["amount"] == 123000.
    assert data[ETF]["ext"]["turnover_rate"] is None
    assert data[ETF]["ext"]["change_pct"] is None
    assert data[ETF]["timestamp"] == utc_ms(DAY + "T10:00:00")
    client.get("/v1/quotes", params={"symbols": ETF})
    assert len(market.quote_calls) == 1


@pytest.mark.parametrize("period", ["1d", "1w", "1M"])
@pytest.mark.parametrize("adjust", ["none", "forward", "backward", "qfq", "hfq"])
def test_daily_weekly_monthly_adjustment_and_raw_immutability(api, period, adjust):
    client, _, market, _ = api
    r = client.get("/v1/klines", params={"symbol": STOCK, "period": period, "adjust": adjust})
    assert r.status_code == 200, r.text
    data = r.json()["data"]
    assert set(data) == {"timestamp", "open", "high", "low", "close", "volume", "amount"}
    multiplier_old = .5 if adjust in ("forward", "qfq") else 1.
    multiplier_new = 2. if adjust in ("backward", "hfq") else 1.
    assert data["open"][0] == 20 * multiplier_old
    assert data["close"][-1] == 17 * multiplier_new
    assert data["volume"][0] == (100 if period == "1d" else 200 if period == "1w" else 400)
    assert data["timestamp"][-1] == utc_ms("2027-01-04")
    raw = client.get("/v1/klines", params={"symbol": STOCK, "adjust": "none"}).json()["data"]
    assert raw["open"] == [20., 22., 12., 14., 16.]
    assert market.daily_calls == [(STOCK, "stock")]
    batch = client.post("/v1/klines/batch", json={"symbols": [STOCK], "period": period, "adjust": adjust})
    assert batch.json()["data"][STOCK] == data


@pytest.mark.parametrize("period", ["1m", "5m", "15m", "30m", "60m"])
def test_minute_periods_history_cache_and_intraday_merge(api, period):
    client, _, market, _ = api
    opts = {"symbol": ETF, "period": period, "adjust": "none"}
    r = client.get("/v1/klines", params=opts)
    assert r.status_code == 200, r.text
    data = r.json()["data"]
    assert len(data["timestamp"]) >= 2
    assert market.minute_calls == [(ETF, "etf", int(period[:-1]))]
    client.get("/v1/klines", params=opts)
    assert len(market.minute_calls) == 1
    batch = client.post("/v1/klines/batch", json={"symbols": [ETF], "period": period, "adjust": "none"})
    assert batch.json()["data"][ETF] == data


@pytest.mark.parametrize("period,size", [("1m", 10), ("5m", 2), ("15m", 1), ("30m", 1), ("60m", 1)])
def test_intraday_single_batch_universe_and_resampling(api, period, size):
    client, _, _, _ = api
    r = client.get("/v1/klines/intraday", params={"symbol": ETF, "period": period})
    assert r.status_code == 200, r.text
    data = r.json()["data"]
    assert len(data["timestamp"]) == size
    assert sum(data["volume"]) == 20.
    assert sum(data["amount"]) == 20000.
    assert data["open"][0] == 11.
    assert data["close"][-1] == 20.5
    batch = client.post("/v1/klines/intraday/batch", json={"symbols": [ETF], "period": period})
    assert batch.json()["data"][ETF] == data
    universe = client.get("/v1/klines/intraday/universe", params={"universes": "CN_ETF", "period": period, "count": 100})
    assert universe.json()["data"][ETF] == data


def test_intraday_restart_backfill_and_collector_bar_end(api, monkeypatch):
    client, app, market, _ = api
    # Authoritative backfill wins on overlap; collector fills later missing minutes.
    monkeypatch.setattr(app.state.collector, "get_today", lambda syms: [bar(ETF, DAY+"T09:39:00", price=999), bar(ETF, DAY+"T09:40:00", price=30)])
    r = client.get("/v1/klines/intraday", params={"symbol": ETF}).json()["data"]
    assert len(r["timestamp"]) == 11
    assert r["timestamp"][-1] == utc_ms(DAY+"T09:41:00")
    assert r["close"][-2:] == [20.5, 30.5]
    assert market.today_calls == [(ETF, "etf")]


@pytest.mark.parametrize("path,params", [("/v1/klines", {"symbol": STOCK, "period": "2d"}),
                                         ("/v1/depth", {}), ("/v1/depth", {"symbol": "bad"}),
                                         ("/v1/universes/missing", {}),
                                         ("/v1/financials/metrics", {"symbols": STOCK, "start_date": "bad"}),
                                         ("/v1/klines", {"symbol": STOCK, "count": -1}),
                                         ("/v1/klines", {"symbol": STOCK, "start_time": 2, "end_time": 1})])
def test_tickflow_validation_error_isolation(api, path, params):
    client, _, _, _ = api
    r = client.get(path, params=params)
    assert r.status_code in (400, 404), r.text
    assert set(r.json()) == {"code", "message"}
    legacy = client.post("/v1/minute", json={"symbols": [STOCK], "freq": "5m"})
    assert legacy.status_code == 422
    assert set(legacy.json()) == {"detail"}


def test_errors_cold_cache_provider_and_legacy_protocol(api, monkeypatch):
    client, app, _, _ = api
    assert client.get("/v1/financials/income", params={"symbols": STOCK}).status_code == 503
    assert set(client.get("/v1/financials/income", params={"symbols": STOCK}).json()) == {"code", "message"}
    legacy = client.post("/v1/daily", json={"symbols": [STOCK]})
    assert legacy.status_code == 503
    assert set(legacy.json()) == {"detail"}
    legacy_minute = client.post("/v1/minute", json={"symbols": [STOCK]})
    assert legacy_minute.status_code == 200
    assert legacy_minute.json()["columns"] == ["symbol", "datetime", "open", "high", "low", "close", "volume", "amount"]

    def fail(*args, **kwargs):
        raise ProviderRequestError(KEY)
    monkeypatch.setattr(app.state.depth5_cache, "get_or_fetch", fail)
    r = client.get("/v1/depth", params={"symbol": STOCK})
    assert r.status_code == 502
    assert set(r.json()) == {"code", "message"}
    assert KEY not in r.text


def test_dual_headers_shared_cache_rate_bucket_and_no_key_logging(api, caplog):
    client, app, _, calls = api
    app.state.rate_limiter._rpm = 2
    with caplog.at_level(logging.DEBUG):
        assert client.get("/v1/depth", params={"symbol": STOCK}).status_code == 200
        assert client.get("/v1/depth", params={"symbol": STOCK}, headers={"Authorization": f"Bearer {KEY}"}).status_code == 200
        assert len(calls) == 1
        r = client.get("/v1/depth", params={"symbol": STOCK})
        assert r.status_code == 429
        assert set(r.json()) == {"code", "message"}
    assert KEY not in caplog.text
    assert app.state.authenticator.cache_size() == 1
    assert app.state.update_rate_limiter is not app.state.rate_limiter


@pytest.mark.parametrize("authorization", ["Basic bad", "Bearer", "Bearer   ", ""])
def test_invalid_authorization_never_falls_back(api, authorization):
    client, _, _, calls = api
    r = client.get("/v1/depth", params={"symbol": STOCK}, headers={"Authorization": authorization})
    assert r.status_code == 401
    assert set(r.json()) == {"code", "message"}
    assert calls == []


def test_index_daily_and_missing_symbol_from_partial_daily_cache(api):
    client, app, market, _ = api
    app.state.daily_service.publish_bars(market.fetch_daily_unadjusted(STOCK), asset_type="stock", source="test")
    market.daily_calls.clear()
    assert client.get("/v1/klines", params={"symbol": INDEX}).status_code == 200
    assert market.daily_calls == [(INDEX, "index")]
    assert client.get("/v1/klines", params={"symbol": "000001.SZ", "adjust": "none"}).status_code == 200
    assert market.daily_calls[-1] == ("000001.SZ", "stock")
    assert app.state.daily_service.query(symbols=[STOCK], start_date=None, end_date=None)["rows"]


def test_beijing_utc_conversion_explicit_and_session_end_resampling():
    assert utc_ms("2026-12-28T09:31:00") == 1798421460000
    assert utc_ms(datetime(2026, 12, 28, 1, 31, tzinfo=UTC)) == 1798421460000
    assert utc_ms(datetime(2026, 12, 28, 9, 31, tzinfo=timezone(timedelta(hours=8)))) == 1798421460000
    rows = [{**bar(dt=DAY+t), "timestamp": utc_ms(DAY+t)} for t in
            ("T10:29:00", "T10:30:00", "T10:31:00", "T11:30:00", "T13:01:00", "T15:00:00")]
    data = resample(rows, "60m")
    assert [r["timestamp"] for r in data] == [utc_ms(DAY+t) for t in
            ("T10:30:00", "T11:30:00", "T14:00:00", "T15:00:00")]
    assert [r["volume"] for r in data] == [4, 4, 2, 2]


def test_full_precision_multiple_action_chain():
    raw = [{"timestamp": utc_ms("2026-01-01"), "open": 30., "high": 31., "low": 29., "close": 30., "volume": 1, "amount": None}]
    events = [{"trade_date": "2026-06-01", "ex_factor": 1.11111111, "prev_close": 10., "dividend": 1., "bonus": 0., "allot": 0., "allot_price": 0.},
              {"trade_date": "2026-09-01", "ex_factor": 1.03092784, "prev_close": 10., "dividend": .3, "bonus": 0., "allot": 0., "allot_price": 0.}]
    qfq = adjusted(raw, events, "forward")
    assert qfq[0]["close"] == pytest.approx(30 * .9 * .97, abs=1e-13)
    assert raw[0]["close"] == 30.
    assert qfq[0]["amount"] is None


def test_singleflight_capacity_and_failure_retry():
    cache = OnDemandCache(ttl=30)
    entered = threading.Event()
    release = threading.Event()
    calls = []
    def fetch():
        calls.append(1)
        entered.set()
        assert release.wait(3)
        return [42]
    with ThreadPoolExecutor(max_workers=4) as pool:
        a = pool.submit(cache.get, "key", fetch)
        assert entered.wait(3)
        b = pool.submit(cache.get, "key", fetch)
        release.set()
        assert a.result() == b.result() == [42]
    assert len(calls) == 1
    with pytest.raises(ValueError):
        cache.get("failed", lambda: (_ for _ in ()).throw(ValueError("failure")))
    assert cache.get("failed", lambda: 1) == 1


def test_sina_scale_and_exact_shares_to_lots_conversion():
    seen = []
    def handler(req):
        seen.append(req.url.params["scale"])
        return httpx.Response(200, json=[{"day": DAY+" 09:35:00", "open": "1", "high": "2", "low": "1", "close": "2", "volume": "250", "amount": "500"}])
    source = SinaClient()
    source._client.close()
    source._client = httpx.Client(transport=httpx.MockTransport(handler))
    try:
        for scale in (1, 5, 15, 30, 60):
            rows = source.fetch_minute_history(ETF, "etf", scale=scale)
            assert rows[0]["volume"] == 2.5
            assert rows[0]["amount"] == 500.
        assert seen == ["1", "5", "15", "30", "60"]
        with pytest.raises(ValueError):
            source.fetch_minute_history(ETF, scale=2)
    finally:
        source.close()


def test_minute_cache_scale_dimension_and_clear():
    cache = MinuteCache()
    calls = []
    def fetch(symbol, asset_type, scale=1):
        calls.append(scale)
        return [bar(dt=DAY+"T09:35:00", volume=scale)]
    for _ in range(2):
        assert cache.get_scaled_history(STOCK, "stock", fetch, 1)[0]["volume"] == 1
        assert cache.get_scaled_history(STOCK, "stock", fetch, 5)[0]["volume"] == 5
    assert calls == [1, 5]
    cache.clear()
    cache.get_scaled_history(STOCK, "stock", fetch, 5)
    assert calls == [1, 5, 5]

@pytest.mark.parametrize("adjust,expected", [("none", 10.), ("forward", 5.), ("backward", 10.)])
def test_minute_adjustment_uses_same_factor_chain(api, adjust, expected):
    client, _, _, _ = api
    data = client.get("/v1/klines", params={"symbol": ETF, "period": "5m", "adjust": adjust}).json()["data"]
    assert data["open"][0] == expected
    assert data["open"][-1] == (32. if adjust == "backward" else 16.)


def test_kline_count_time_filters_and_zero_count(api):
    client, _, _, _ = api
    params = {"symbol": STOCK, "period": "1d", "adjust": "none", "start_time": utc_ms(DAY),
                  "end_time": utc_ms("2026-12-29"), "count": 1}
    data = client.get("/v1/klines", params=params).json()["data"]
    assert data["timestamp"] == [utc_ms("2026-12-29")]
    assert data["open"] == [14.]
    params["count"] = 0
    assert all(v == [] for v in client.get("/v1/klines", params=params).json()["data"].values())


def test_quotes_existing_ratios_remain_fractional(api):
    client, app, market, _ = api
    row = market.fetch_realtime_batch([STOCK])[0]
    row.update(change_pct=.0123, amplitude=.05, turnover_rate=.003, name="测试")
    app.state.realtime_service.ingest_rows("stock", [row])
    ext = client.get("/v1/quotes", params={"symbols": STOCK}).json()["data"][0]["ext"]
    assert ext["change_pct"] == .0123
    assert ext["amplitude"] == .05
    assert ext["turnover_rate"] == .003


def test_realtime_demand_does_not_hold_snapshot_lock(api, monkeypatch):
    _, app, market, _ = api
    entered = threading.Event()
    release = threading.Event()
    original = market.fetch_realtime_batch
    def slow(symbols, *, asset_type="stock"):
        entered.set()
        assert release.wait(3)
        return original(symbols, asset_type=asset_type)
    monkeypatch.setattr(market, "fetch_realtime_batch", slow)
    service = app.state.realtime_service
    with ThreadPoolExecutor(max_workers=3) as pool:
        demand = pool.submit(service.query_on_demand, asset_type="stock", symbols=[STOCK])
        assert entered.wait(3)
        # A poller publish must complete while the demand provider is blocked.
        publish = pool.submit(service.ingest_rows, "etf", original([ETF], asset_type="etf"))
        assert publish.result(timeout=1) == 1
        duplicate = pool.submit(service.query_on_demand, asset_type="stock", symbols=[STOCK])
        release.set()
        assert demand.result()["rows"] == duplicate.result()["rows"]
    assert len([x for x in market.quote_calls if x[0] == "stock"]) == 1


def test_daily_demand_singleflight_and_tdx_fallback(api, monkeypatch):
    _, app, market, _ = api
    original = market.fetch_daily_unadjusted
    entered, release = threading.Event(), threading.Event()
    def slow(symbol, **kwargs):
        entered.set()
        assert release.wait(3)
        return original(symbol, **kwargs)
    monkeypatch.setattr(market, "fetch_daily_unadjusted", slow)
    service = app.state.daily_service
    with ThreadPoolExecutor(max_workers=2) as pool:
        a = pool.submit(service.query_on_demand, symbols=[STOCK])
        assert entered.wait(3)
        b = pool.submit(service.query_on_demand, symbols=[STOCK])
        release.set()
        assert a.result() == b.result()
    assert len(market.daily_calls) == 1
    class Broken:
        def fetch_daily_unadjusted(self, *args, **kwargs):
            raise ProviderRequestError("Unavailable")
    service._tdx = Broken()
    assert service.query_on_demand(symbols=[ETF], asset_type="etf")["rows"]
    assert market.daily_calls[-1] == (ETF, "etf")


def test_intraday_default_batch_period_and_only_latest_day(api, monkeypatch):
    client, app, _, _ = api
    monkeypatch.setattr(app.state.collector, "get_today", lambda syms: [bar(ETF, "2026-12-25T14:00:00")])
    r = client.post("/v1/klines/intraday/batch", json={"symbols": [ETF]})
    assert r.status_code == 200, r.text
    stamps = r.json()["data"][ETF]["timestamp"]
    assert len(stamps) == 10
    assert min(stamps) >= utc_ms(DAY)


def test_update_limiter_remains_independent_for_dual_headers(api):
    client, app, _, calls = api
    app.state.rate_limiter._rpm = 1
    app.state.update_rate_limiter._rpm = 1
    assert client.get("/v1/depth", params={"symbol": STOCK}).status_code == 200
    # A nonexistent release passes auth before returning a legacy 404.
    r = client.get("/v1/plugins/scanalysis/latest", headers={"Authorization": f"Bearer {KEY}"})
    assert r.status_code == 404
    assert set(r.json()) == {"detail"}
    assert len(calls) == 1
    assert len(app.state.update_rate_limiter._windows) == 1
    assert client.get("/v1/depth", params={"symbol": STOCK}).status_code == 429


def test_startup_discovers_universes_without_scheduler(tmp_path, monkeypatch):
    market = FakeMarket()
    app = create_app(Settings(license_gate_base_url="http://auth.test", license_gate_user_id="u",
                              data_cache_dir=str(tmp_path), realtime_poll_enabled=True,
                              collector_enabled=True, scheduler_enabled=False),
                     auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"valid": True, "result": "VALID"}))),
                     tencent_client=market, sina_client=market, tdx_client=market, eastmoney_client=market)
    initialized = threading.Event()
    original = app.state.tickflow_adapter.initialize
    def initialize():
        original()
        initialized.set()
    monkeypatch.setattr(app.state.tickflow_adapter, "initialize", initialize)
    with TestClient(app):
        assert initialized.wait(3)
        assert app.state.realtime_service._universes["etf"] == [ETF]
        assert ETF in app.state.collector.universe_symbols()


def test_bad_body_and_auth_errors_are_isolated(api):
    client, _, _, _ = api
    for path in ("/v1/quotes", "/v1/depth/batch", "/v1/klines/batch", "/v1/klines/intraday/batch"):
        r = client.post(path, content="{", headers={"Content-Type": "application/json"})
        assert r.status_code == 400
        assert set(r.json()) == {"code", "message"}
    client.headers.clear()
    r = client.get("/v1/exchanges")
    assert r.status_code == 401
    assert set(r.json()) == {"code", "message"}


def test_session_close_collector_buckets_are_combined_without_lost_ticks(api, monkeypatch):
    client, app, market, _ = api
    monkeypatch.setattr(market, "fetch_intraday_minute", lambda *args: [])
    monkeypatch.setattr(app.state.collector, "get_today", lambda syms: [
        bar(ETF, DAY+"T11:29:00", price=20, volume=3, amount=300),
        bar(ETF, DAY+"T11:30:00", price=21, volume=2, amount=200),
        bar(ETF, DAY+"T14:59:00", price=22, volume=4, amount=400),
        bar(ETF, DAY+"T15:00:00", price=23, volume=1, amount=100)])
    data = client.get("/v1/klines/intraday", params={"symbol": ETF}).json()["data"]
    assert data["timestamp"] == [utc_ms(DAY+"T11:30:00"), utc_ms(DAY+"T15:00:00")]
    assert data["open"] == [20, 22]
    assert data["close"] == [21.5, 23.5]
    assert data["volume"] == [5, 5]
    assert data["amount"] == [500, 500]


def test_valid_bearer_has_priority_over_different_x_api_key(api):
    client, app, _, calls = api
    response = client.get("/v1/depth", params={"symbol": STOCK}, headers={"Authorization": "Bearer preferred-key"})
    assert response.status_code == 200
    assert "/preferred-key/verify" in calls[0].url.path
    from app.auth import hash_key
    assert list(app.state.rate_limiter._windows) == [hash_key("preferred-key")]


def test_x_api_key_verify_keeps_live_check_semantics(api):
    client, app, _, calls = api
    assert client.get("/v1/depth", params={"symbol": STOCK}).status_code == 200
    assert app.state.authenticator.cache_size() == 1
    response = client.get("/v1/auth/verify")
    assert response.status_code == 200
    assert response.json()["valid"] is True
    assert len(calls) == 2
    assert app.state.authenticator.cache_size() == 1


def test_additional_index_daily_does_not_request_stock_factors(api):
    client, _, market, _ = api
    response = client.get("/v1/klines", params={"symbol": "000906.SH"})
    assert response.status_code == 200, response.text
    assert market.daily_calls == [("000906.SH", "index")]


def test_missing_amount_never_becomes_synthetic_zero():
    rows = [{"timestamp": utc_ms(DAY+"T09:31:00"), "open": 10., "high": 11., "low": 9., "close": 10., "volume": 2.5, "amount": None},
            {"timestamp": utc_ms(DAY+"T09:32:00"), "open": 10., "high": 12., "low": 8., "close": 11., "volume": 1.5, "amount": 1000.}]
    result = resample(rows, "5m")
    assert result[0]["volume"] == 4.
    assert result[0]["amount"] is None
    assert result[0]["close"] == 11.


def test_warm_intraday_universe_tail_uses_collector_without_provider_calls(api, monkeypatch):
    client, app, market, _ = api
    monkeypatch.setattr(app.state.collector, "get_today", lambda syms: [
        bar(ETF, DAY+"T09:39:00"), bar(ETF, DAY+"T09:40:00")])
    response = client.get("/v1/klines/intraday/universe", params={"universes": "CN_ETF"})
    assert response.status_code == 200, response.text
    assert len(response.json()["data"][ETF]["timestamp"]) == 2
    assert market.today_calls == []


def test_universe_expansion_is_not_limited_by_explicit_symbol_batch_size(api, monkeypatch):
    _, app, _, _ = api
    large_universe = [f"{600000+i}.SH" for i in range(6100)]
    monkeypatch.setattr(app.state.universe_resolver, "discover_stock_universe", lambda: large_universe)
    selected = app.state.tickflow_adapter.select(None, ["CN_Equity_A", "CN_ETF"])
    assert len(selected) == 6101
    assert selected[-1] == ETF
