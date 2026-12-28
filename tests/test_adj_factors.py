"""Unit tests for POST /v1/adj-factors, half-up ref_price, ETF splits, limit-check gate, and failover."""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import httpx
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.schemas import ADJ_FACTOR_COLUMNS
from app.services.adj_factor_service import compute_ex_factor_event, round_half_up
from app.sources.circuit_breaker import SourceCircuitBreaker, run_with_failover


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


def _valid_auth_transport() -> httpx.MockTransport:
    return httpx.MockTransport(
        lambda _req: httpx.Response(200, json={"valid": True, "result": "VALID"})
    )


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
        auth_http_client=httpx.AsyncClient(transport=_valid_auth_transport()),
        tencent_client=_DummyClient(),  # type: ignore[arg-type]
        sina_client=_DummyClient(),  # type: ignore[arg-type]
    )


def test_adj_factors_cold_start_returns_503_with_retry_after(tmp_path: Path):
    app = _make_app(tmp_path)
    with TestClient(app) as client:
        resp = client.post(
            "/v1/adj-factors",
            headers={"Authorization": "Bearer k1"},
            json={"symbols": ["600519.SH"], "asset_type": "stock"},
        )
        assert resp.status_code == 503
        assert "Retry-After" in resp.headers


def test_round_half_up_and_stock_etf_ex_factor(tmp_path: Path, caplog: logging.LogCaptureFixture):
    assert round_half_up(10.005, 2) == 10.01
    assert round_half_up(10.004, 2) == 10.00

    # Normal stock dividend: prev_close=100.0, dividend=2.0 -> ref_price=98.00
    ev_ok = compute_ex_factor_event(
        symbol="600519.SH",
        trade_date="2025-06-20",
        prev_close=100.0,
        dividend=2.0,
        ex_close=99.0,
        asset_type="stock",
    )
    assert ev_ok is not None
    assert abs(ev_ok["ex_factor"] - 100.0 / 98.0) < 1e-6

    # Stock outlier (> 12% mainboard limit) rejected by gate
    with caplog.at_level(logging.WARNING):
        ev_bad = compute_ex_factor_event(
            symbol="600519.SH",
            trade_date="2025-06-21",
            prev_close=100.0,
            dividend=2.0,
            ex_close=120.0,
            asset_type="stock",
        )
    assert ev_bad is None

    # ETF 1:2 split with 18% ex-date move (STAR/ChiNext 20% ETF) MUST pass 22% tolerance
    ev_etf = compute_ex_factor_event(
        symbol="588000.SH",
        trade_date="2025-07-01",
        prev_close=2.000,
        quantity_ratio=2.0,
        ex_close=1.180,
        asset_type="etf",
    )
    assert ev_etf is not None
    assert ev_etf["bonus"] == 1.0
    assert abs(ev_etf["ex_factor"] - 2.0) < 1e-6


def test_adj_factors_query_strictly_filters_requested_symbols(tmp_path: Path):
    app = _make_app(tmp_path)
    adj_svc = app.state.adj_service
    adj_svc.publish_events(
        [
            {
                "symbol": "510300.SH",
                "trade_date": "2025-01-15",
                "ex_factor": 1.02,
                "dividend": 0.08,
                "bonus": 0.0,
                "allot": 0.0,
                "allot_price": 0.0,
                "prev_close": 4.08,
            },
            {
                "symbol": "510500.SH",
                "trade_date": "2025-01-15",
                "ex_factor": 1.03,
                "dividend": 0.15,
                "bonus": 0.0,
                "allot": 0.0,
                "allot_price": 0.0,
                "prev_close": 5.15,
            },
        ],
        asset_type="etf",
        source="test",
    )
    with TestClient(app) as client:
        resp = client.post(
            "/v1/adj-factors",
            headers={"Authorization": "Bearer k1"},
            json={
                "symbols": ["510300.SH"],
                "start_date": "2025-01-01",
                "end_date": "2025-12-31",
                "asset_type": "etf",
            },
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["columns"] == ADJ_FACTOR_COLUMNS
        assert len(body["rows"]) == 1
        assert body["rows"][0][0] == "510300.SH"


def test_circuit_breaker_failover():
    breaker = SourceCircuitBreaker(threshold=2, cooldown_seconds=60.0)
    calls: list[str] = []

    def primary_fail():
        calls.append("primary")
        raise RuntimeError("timeout")

    def backup_ok():
        calls.append("backup")
        return [{"ok": 1}]

    src, res = run_with_failover(
        task="adj",
        primary_name="tdx",
        primary_fn=primary_fail,
        backup_name="em",
        backup_fn=backup_ok,
        breaker=breaker,
    )
    assert src == "em"
    assert res == [{"ok": 1}]

    # Second failure opens circuit
    run_with_failover(
        task="adj",
        primary_name="tdx",
        primary_fn=primary_fail,
        backup_name="em",
        backup_fn=backup_ok,
        breaker=breaker,
    )
    assert breaker.is_open("adj", "tdx")
    calls.clear()
    # Third call skips primary directly
    run_with_failover(
        task="adj",
        primary_name="tdx",
        primary_fn=primary_fail,
        backup_name="em",
        backup_fn=backup_ok,
        breaker=breaker,
    )
    assert calls == ["backup"]
