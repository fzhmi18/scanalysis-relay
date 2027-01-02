"""Unit tests for Phase 2 GET /v1/realtime (ETag 304, units) and POST /v1/daily."""
from __future__ import annotations

from datetime import date
from pathlib import Path
from unittest.mock import Mock

import httpx
import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.schemas import DAILY_COLUMNS, REALTIME_COLUMNS
from app.sources.errors import ProviderRequestError


class _DummyClient:
    def fetch_depth_batch(self, symbols: list[str]) -> dict:
        return {}

    def fetch_intraday_minute(self, symbol: str, asset_type: str = "stock") -> list[dict]:
        return []

    def fetch_quotes_batch(self, symbols: list[str], asset_type: str = "stock") -> dict:
        return {}

    def fetch_minute_history(self, symbol: str, asset_type: str = "stock") -> list[dict]:
        return []

    def close(self) -> None:
        pass


def _make_app(tmp_path: Path):
    cfg = Settings(
        license_gate_base_url="http://lg.local:3000",
        license_gate_user_id="u1",
        data_cache_dir=str(tmp_path / "cache"),
        collector_enabled=False,
        realtime_poll_enabled=False,
        scheduler_enabled=False,
    )
    return create_app(
        cfg,
        auth_http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(200, json={"valid": True, "result": "VALID"})
            )
        ),
        tencent_client=_DummyClient(),  # type: ignore[arg-type]
        sina_client=_DummyClient(),  # type: ignore[arg-type]
    )


def test_realtime_and_daily_cold_start_return_503(tmp_path: Path):
    app = _make_app(tmp_path)
    with TestClient(app) as client:
        r_rt = client.get("/v1/realtime?asset_type=stock", headers={"Authorization": "Bearer k1"})
        assert r_rt.status_code == 503
        assert "Retry-After" in r_rt.headers

        r_dy = client.post(
            "/v1/daily",
            headers={"Authorization": "Bearer k1"},
            json={"symbols": ["600519.SH"], "asset_type": "stock"},
        )
        assert r_dy.status_code == 503
        assert "Retry-After" in r_dy.headers


def test_realtime_etag_304_and_avg_price_units(tmp_path: Path):
    app = _make_app(tmp_path)
    rt = app.state.realtime_service
    rt.ingest_rows(
        "stock",
        [
            {
                "symbol": "600519.SH",
                "name": "贵州茅台",
                "last_price": 1500.0,
                "prev_close": 1480.0,
                "open": 1485.0,
                "high": 1510.0,
                "low": 1480.0,
                "volume": 20000,          # lots (手) = 2,000,000 shares
                "amount": 3_000_000_000.0, # yuan (元) -> avg = 1500.0
                "change_pct": 0.013514,
                "change_amount": 20.0,
                "amplitude": 0.02027,
                "turnover_rate": 0.0016,
                "timestamp": 1735276800000,
            }
        ],
    )
    with TestClient(app) as client:
        r1 = client.get(
            "/v1/realtime?asset_type=stock&symbols=600519.SH",
            headers={"Authorization": "Bearer k1"},
        )
        assert r1.status_code == 200
        etag = r1.headers["etag"]
        body = r1.json()
        assert body["columns"] == REALTIME_COLUMNS
        row = dict(zip(body["columns"], body["rows"][0]))
        avg_price = row["amount"] / (row["volume"] * 100)
        assert abs(avg_price - row["last_price"]) / row["last_price"] < 0.01

        r2 = client.get(
            "/v1/realtime?asset_type=stock&symbols=600519.SH",
            headers={"Authorization": "Bearer k1", "If-None-Match": etag},
        )
        assert r2.status_code == 304


def test_daily_query_and_date_filter(tmp_path: Path):
    app = _make_app(tmp_path)
    daily_svc = app.state.daily_service
    daily_svc.publish_bars(
        [
            {"symbol": "510300.SH", "date": "2025-01-02", "open": 3.9, "high": 4.0, "low": 3.88, "close": 3.95, "volume": 100000, "amount": 39500000.0},
            {"symbol": "510300.SH", "date": "2025-01-03", "open": 3.96, "high": 4.02, "low": 3.94, "close": 4.01, "volume": 120000, "amount": 48000000.0},
        ],
        asset_type="etf",
        source="test",
    )
    with TestClient(app) as client:
        resp = client.post(
            "/v1/daily",
            headers={"Authorization": "Bearer k1"},
            json={
                "symbols": ["510300.SH"],
                "start_date": "2025-01-03",
                "end_date": "2025-01-03",
                "asset_type": "etf",
            },
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["columns"] == DAILY_COLUMNS
        assert len(body["rows"]) == 1
        assert body["rows"][0][1] == "2025-01-03"


_ASSETS = [("stock", "600519.SH"), ("etf", "510300.SH"), ("index", "000001.SH")]
_AUTH = {"Authorization": "Bearer k1"}


def _daily_bar(symbol):
    return dict(zip(DAILY_COLUMNS, [symbol, "2025-01-03", 10., 12., 9., 11., 200, 220000.]))


def _quote(symbol):
    return dict(zip(REALTIME_COLUMNS, [
        symbol, "test", 10.366, 10., 10., 10.5, 9.8, 200, 207320.,
        .0366, .366, .07, .0016, 1735891200000,
    ]))


@pytest.mark.parametrize("asset_type,symbol", _ASSETS)
def test_daily_opt_in_cold_start(tmp_path, monkeypatch, asset_type, symbol):
    app = _make_app(tmp_path)
    service = app.state.daily_service
    demand = Mock(wraps=service.query_on_demand)
    monkeypatch.setattr(service, "query_on_demand", demand)
    fetch = Mock(return_value=[_daily_bar(symbol)])
    monkeypatch.setattr(service._tdx, "fetch_daily_unadjusted", fetch)
    payload = {"symbols": [symbol], "asset_type": asset_type, "on_demand": False,
               "start_date": "2025-01-03", "end_date": "2025-01-03"}
    with TestClient(app) as client:
        cold = client.post("/v1/daily", headers=_AUTH, json=payload)
        assert cold.status_code == 503
        assert "Retry-After" in cold.headers
        demand.assert_not_called()
        fetch.assert_not_called()
        payload["on_demand"] = True
        resp = client.post("/v1/daily", headers=_AUTH, json=payload)
        assert resp.status_code == 200
        assert resp.json() == {"columns": DAILY_COLUMNS, "rows": [list(_daily_bar(symbol).values())]}
        demand.assert_called_once_with(symbols=[symbol], start_date=date(2025, 1, 3),
                                       end_date=date(2025, 1, 3), asset_type=asset_type)
        fetch.assert_called_once_with(symbol, asset_type=asset_type)


@pytest.mark.parametrize("warm", [False, True])
@pytest.mark.parametrize("size", [200, 201])
def test_daily_on_demand_batch_limit(tmp_path, monkeypatch, warm, size):
    app = _make_app(tmp_path)
    service = app.state.daily_service
    symbols = [f"{600000 + i}.SH" for i in range(size)]
    if warm:
        service.publish_bars([_daily_bar(symbols[0])], asset_type="stock", source="test")
    demand = Mock(return_value={"columns": DAILY_COLUMNS, "rows": []})
    monkeypatch.setattr(service, "query_on_demand", demand)
    with TestClient(app) as client:
        resp = client.post("/v1/daily", headers=_AUTH,
                           json={"symbols": symbols, "on_demand": True})
    if size == 200:
        assert resp.status_code == 200
        demand.assert_called_once()
    else:
        demand.assert_not_called()
        assert resp.status_code == (200 if warm else 503)
        if warm:
            assert resp.json()["rows"][0][0] == symbols[0]
        else:
            assert "Retry-After" in resp.headers


@pytest.mark.parametrize("asset_type,symbol", _ASSETS)
@pytest.mark.parametrize("warm", [False, True])
def test_realtime_opt_in_missing_symbols(tmp_path, monkeypatch, asset_type, symbol, warm):
    app = _make_app(tmp_path)
    service = app.state.realtime_service
    if warm:
        service.ingest_rows(asset_type, [_quote("000002.SZ")])
    fetch = Mock(return_value=[_quote(symbol)])
    monkeypatch.setattr(service._tencent, "fetch_realtime_batch", fetch, raising=False)
    with TestClient(app) as client:
        params = {"asset_type": asset_type, "symbols": f"{symbol},{symbol}", "on_demand": False}
        default = client.get("/v1/realtime", headers=_AUTH, params=params)
        assert default.status_code == (200 if warm else 503)
        if warm:
            assert default.json()["rows"] == []
        else:
            assert "Retry-After" in default.headers
        fetch.assert_not_called()
        params["on_demand"] = True
        resp = client.get("/v1/realtime", headers={**_AUTH, "If-None-Match": "*"}, params=params)
        assert resp.status_code == 200
        assert resp.json() == {"columns": REALTIME_COLUMNS, "rows": [list(_quote(symbol).values())]}
        assert "etag" not in resp.headers
        fetch.assert_called_once_with([symbol], asset_type=asset_type)


@pytest.mark.parametrize("symbols", [None, "", ", ,", ",".join(f"{600000+i}.SH" for i in range(201))])
@pytest.mark.parametrize("warm", [False, True])
def test_realtime_opt_in_snapshot_and_large_batch_keep_cache_path(tmp_path, monkeypatch, symbols, warm):
    app = _make_app(tmp_path)
    service = app.state.realtime_service
    if warm:
        service.ingest_rows("stock", [_quote("600000.SH")])
    demand = Mock(side_effect=AssertionError("Unexpected backfill"))
    monkeypatch.setattr(service, "query_on_demand", demand)
    params = {"on_demand": True}
    if symbols is not None:
        params["symbols"] = symbols
    with TestClient(app) as client:
        first = client.get("/v1/realtime", headers=_AUTH, params=params)
        assert first.status_code == (200 if warm else 503)
        if warm:
            cached = client.get("/v1/realtime", params=params,
                                headers={**_AUTH, "If-None-Match": first.headers["etag"]})
            assert cached.status_code == 304
        else:
            assert "Retry-After" in first.headers
    demand.assert_not_called()


@pytest.mark.parametrize("size", [200, 201])
def test_realtime_on_demand_limit_counts_normalized_symbols(tmp_path, monkeypatch, size):
    app = _make_app(tmp_path)
    demand = Mock(return_value={"columns": REALTIME_COLUMNS, "rows": []})
    monkeypatch.setattr(app.state.realtime_service, "query_on_demand", demand)
    symbols = [f"{600000+i}.SH" for i in range(size)]
    with TestClient(app) as client:
        resp = client.get("/v1/realtime", headers=_AUTH,
                          params={"symbols": ",".join(symbols * 2), "on_demand": True})
    assert resp.status_code == (200 if size == 200 else 503)
    if size == 200:
        demand.assert_called_once_with(asset_type="stock", symbols=symbols)
    else:
        demand.assert_not_called()


@pytest.mark.parametrize("endpoint", ["daily", "realtime"])
@pytest.mark.parametrize("empty", [False, True])
def test_on_demand_provider_failure_is_sanitized(tmp_path, monkeypatch, caplog, endpoint, empty):
    app = _make_app(tmp_path)
    secret = "Authorization=Bearer upstream-secret API-Key=hidden http://private-provider"
    fetch = Mock(return_value=[]) if empty else Mock(side_effect=ProviderRequestError(secret))
    if endpoint == "daily":
        service = app.state.daily_service
        for provider in (service._tdx, service._tencent, service._em):
            monkeypatch.setattr(provider, "fetch_daily_unadjusted", fetch, raising=False)
    else:
        service = app.state.realtime_service
        for provider in (service._tencent, service._sina):
            monkeypatch.setattr(provider, "fetch_realtime_batch", fetch, raising=False)
    with TestClient(app) as client:
        if endpoint == "daily":
            resp = client.post("/v1/daily", headers=_AUTH,
                               json={"symbols": ["600519.SH"], "on_demand": True})
        else:
            resp = client.get("/v1/realtime", headers=_AUTH,
                              params={"symbols": "600519.SH", "on_demand": True})
        assert resp.status_code == 502
        assert resp.json() == {"detail": "上游行情服务暂时不可用，请稍后重试"}
    for sensitive in ("upstream-secret", "hidden", "private-provider", "Authorization", "API-Key"):
        assert sensitive not in resp.text
        assert sensitive not in caplog.text


def test_health_daily_readiness_tracks_published_datasets(tmp_path):
    app = _make_app(tmp_path)
    with TestClient(app) as client:
        assert client.get("/health").json()["datasets_ready"]["daily_stock"] is False
        assert client.get("/health").json()["datasets_ready"]["daily_etf"] is False
        for asset_type, symbol in _ASSETS[:2]:
            app.state.daily_service.publish_bars([_daily_bar(symbol)], asset_type=asset_type, source="test")
            ready = client.get("/health").json()["datasets_ready"]
            assert ready[f"daily_{asset_type}"] is True
        assert ready["daily_stock"] is True
        assert ready["daily_etf"] is True
