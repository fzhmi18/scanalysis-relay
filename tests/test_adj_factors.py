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


def test_tdx_get_xdxr_info_packet_and_decode(monkeypatch):
    import struct
    from app.sources.tdx_client import TdxTcpSession

    sent_packets: list[bytes] = []
    # Build synthetic TDX xdxr response: 11-byte prefix + 2 * 29-byte records
    # Record 0: category=1 (dividend=276.73/10, allot_price=0, bonus=8/10, allot=1.5/10)
    # Record 1: category=5 (share count change -> must be ignored)
    rec1 = struct.pack("<B6sBIBffff", 1, b"600519", 0, 20250626, 1, 276.73, 14.43, 8.0, 1.5)
    rec2 = struct.pack("<B6sBIBffff", 1, b"600519", 0, 20250901, 5, 1000.0, 1000.0, 1000.0, 1000.0)
    resp_body = struct.pack("<B6sH", 1, b"600519", 2) + b"\x00\x00" + rec1 + rec2
    # Wait: count is at body[9:11] -> B(1) + 6s(6) + 2pad(2) + H(2) = 11 bytes
    resp_body = b"\x01\x00\x01" + b"600519" + struct.pack("<H", 2) + rec1 + rec2

    session = TdxTcpSession((("127.0.0.1", 7709),))

    def fake_request(pkt: bytes) -> bytes:
        sent_packets.append(pkt)
        return resp_body

    monkeypatch.setattr(session, "_request", fake_request)
    events = session.get_xdxr_info("600519.SH", asset_type="stock")

    assert len(sent_packets) == 1
    pkt = sent_packets[0]
    assert len(pkt) == 21
    # Header declares 0x000b (11 bytes) payload: count=1 (0100), market=1 (01), code='600519'
    assert pkt[:12] == bytes.fromhex("0c1f187600010b000b000f00")
    assert pkt[12:14] == b"\x01\x00"
    assert pkt[14:15] == b"\x01"
    assert pkt[15:21] == b"600519"

    assert len(events) == 1
    ev = events[0]
    assert ev.symbol == "600519.SH"
    assert ev.trade_date == "2025-06-26"
    assert abs(ev.dividend - 27.673) < 1e-4
    assert abs(ev.bonus - 0.8) < 1e-5
    assert abs(ev.allot - 0.15) < 1e-5
    assert abs(ev.allot_price - 14.43) < 1e-3


def test_eastmoney_fetch_stock_dividends_filter_and_yearly_pagination(monkeypatch):
    from datetime import date as _date
    from app.sources.eastmoney_client import EastmoneyClient

    captured_calls: list[dict[str, Any]] = []

    def fake_query_datacenter(**kwargs):
        captured_calls.append(kwargs)
        fexpr = kwargs.get("filter_expr", "")
        if "EX_DIVIDEND_DATE>='2025-01-01'" in fexpr:
            return [
                {
                    "SECUCODE": "600519.SH",
                    "EX_DIVIDEND_DATE": "2025-06-26 00:00:00",
                    "PRETAX_BONUS_RMB": 276.73,
                    "BONUS_IT_RATIO": None,
                    "BONUS_RATIO": 0.0,
                    "IT_RATIO": 0.0,
                },
                {
                    "SECUCODE": "300750.SZ",
                    "EX_DIVIDEND_DATE": "2025-04-22 00:00:00",
                    "PRETAX_BONUS_RMB": 45.53,
                    "BONUS_IT_RATIO": 8.0,
                    "BONUS_RATIO": 0.0,
                    "IT_RATIO": 8.0,
                },
            ]
        return []

    em = EastmoneyClient()
    monkeypatch.setattr(em, "_query_datacenter", fake_query_datacenter)
    events = em.fetch_stock_dividends(None, start_year=2024)
    em.close()

    expected_years = (_date.today().year + 1) - 2024 + 1
    assert len(captured_calls) == expected_years
    for call in captured_calls:
        fexpr = call["filter_expr"]
        assert "'" in fexpr and '"' not in fexpr
        assert "ASSIGN_IT_RATIO" not in call["columns"]
        assert "RIGHT_ISSUE_RATIO" not in call["columns"]

    by_sym = {e["symbol"]: e for e in events}
    assert abs(by_sym["600519.SH"]["dividend"] - 27.673) < 1e-6
    assert abs(by_sym["300750.SZ"]["dividend"] - 4.553) < 1e-6
    assert abs(by_sym["300750.SZ"]["bonus"] - 0.8) < 1e-6


def test_tdx_and_eastmoney_ex_factor_parity():
    tdx_ev = compute_ex_factor_event(
        symbol="600519.SH",
        trade_date="2025-06-26",
        prev_close=1435.00,
        dividend=27.673001,
        bonus=0.0,
        allot=0.0,
        allot_price=0.0,
        ex_close=1410.00,
        asset_type="stock",
    )
    em_ev = compute_ex_factor_event(
        symbol="600519.SH",
        trade_date="2025-06-26",
        prev_close=1435.00,
        dividend=27.673,
        bonus=0.0,
        allot=0.0,
        allot_price=0.0,
        ex_close=1410.00,
        asset_type="stock",
    )
    assert tdx_ev is not None and em_ev is not None
    assert tdx_ev["ex_factor"] == em_ev["ex_factor"]
    assert tdx_ev["prev_close"] == em_ev["prev_close"]


def test_adj_service_uses_local_daily_cache_and_tdx_fallback(tmp_path: Path):
    import polars as pl
    from app.services.adj_factor_service import AdjFactorService
    from app.storage.atomic_parquet import AtomicParquetStore

    store = AtomicParquetStore(tmp_path / "cache")
    # Pre-populate daily_stock cache for 600519.SH only
    daily_df = pl.DataFrame(
        {
            "symbol": ["600519.SH", "600519.SH"],
            "date": ["2025-06-25", "2025-06-26"],
            "open": [1430.0, 1408.0],
            "high": [1440.0, 1415.0],
            "low": [1425.0, 1402.0],
            "close": [1435.0, 1410.0],
            "volume": [10000, 12000],
            "amount": [1e9, 1.2e9],
        }
    )
    store.publish("daily_stock", daily_df, source="test")

    em_calls: list[str] = []
    tdx_calls: list[str] = []

    class _FakeEm:
        def fetch_daily_unadjusted(self, sym: str, **_kwargs):
            em_calls.append(sym)
            raise RuntimeError("push2his connection reset")

    class _FakeTdx:
        def fetch_daily_unadjusted(self, sym: str, **_kwargs):
            tdx_calls.append(sym)
            return [
                {"symbol": sym, "date": "2025-06-11", "close": 12.50},
                {"symbol": sym, "date": "2025-06-12", "close": 12.20},
            ]

    svc = AdjFactorService(
        store,
        _FakeTdx(),  # type: ignore[arg-type]
        _FakeEm(),  # type: ignore[arg-type]
        SourceCircuitBreaker(),
        max_workers=2,
        request_delay_seconds=0.0,
    )
    out = svc._build_events_from_raw(
        [
            {"symbol": "600519.SH", "trade_date": "2025-06-26", "dividend": 27.673, "bonus": 0.0, "allot": 0.0, "allot_price": 0.0},
            {"symbol": "000001.SZ", "trade_date": "2025-06-12", "dividend": 0.362, "bonus": 0.0, "allot": 0.0, "allot_price": 0.0},
        ],
        asset_type="stock",
    )
    # 600519.SH resolved from local daily_stock cache (never called EM or TDX)
    assert "600519.SH" not in em_calls
    assert "600519.SH" not in tdx_calls
    # 000001.SZ fell back to TDX after EM failed
    assert "000001.SZ" in em_calls
    assert tdx_calls == ["000001.SZ"]
    assert len(out) == 2
    by_sym = {r["symbol"]: r for r in out}
    assert by_sym["600519.SH"]["prev_close"] == 1435.0
    assert by_sym["000001.SZ"]["prev_close"] == 12.50
