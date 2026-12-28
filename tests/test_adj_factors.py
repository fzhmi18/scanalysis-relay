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


def test_adj_service_uses_local_daily_cache_and_tdx_first_priority(tmp_path: Path):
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
    # 600519.SH resolved from local daily_stock cache (never called TDX or EM)
    assert "600519.SH" not in em_calls
    assert "600519.SH" not in tdx_calls
    # 000001.SZ resolved directly via TDX first (EM never touched)
    assert tdx_calls == ["000001.SZ"]
    assert em_calls == []
    assert len(out) == 2
    by_sym = {r["symbol"]: r for r in out}
    assert by_sym["600519.SH"]["prev_close"] == 1435.0
    assert by_sym["000001.SZ"]["prev_close"] == 12.50


def test_adj_service_incremental_reuse_zero_remote_daily_calls(tmp_path: Path):
    from app.services.adj_factor_service import AdjFactorService
    from app.storage.atomic_parquet import AtomicParquetStore

    store = AtomicParquetStore(tmp_path / "cache")
    tdx_calls: list[tuple[str, str | None]] = []

    class _FakeTdx:
        def fetch_daily_unadjusted(self, sym: str, *, beg: str | None = None, **_kwargs):
            tdx_calls.append((sym, beg))
            if sym == "600519.SH":
                return [
                    {"symbol": sym, "date": "2024-06-19", "close": 1500.0},
                    {"symbol": sym, "date": "2024-06-20", "close": 1475.0},
                    {"symbol": sym, "date": "2025-06-25", "close": 1435.0},
                    {"symbol": sym, "date": "2025-06-26", "close": 1410.0},
                ]
            return [
                {"symbol": sym, "date": "2024-06-11", "close": 11.00},
                {"symbol": sym, "date": "2024-06-12", "close": 10.65},
            ]

    class _FakeEm:
        def fetch_daily_unadjusted(self, sym: str, **_kwargs):
            raise AssertionError(f"Eastmoney should not be called for {sym}")

    svc = AdjFactorService(
        store,
        _FakeTdx(),  # type: ignore[arg-type]
        _FakeEm(),  # type: ignore[arg-type]
        SourceCircuitBreaker(),
        max_workers=2,
        request_delay_seconds=0.0,
    )

    # Pre-persist existing historical events
    existing_events = [
        compute_ex_factor_event(
            symbol="600519.SH",
            trade_date="2024-06-20",
            prev_close=1500.0,
            dividend=30.876,
            ex_close=1475.0,
            asset_type="stock",
        ),
        compute_ex_factor_event(
            symbol="000001.SZ",
            trade_date="2024-06-12",
            prev_close=11.00,
            dividend=0.719,
            ex_close=10.65,
            asset_type="stock",
        ),
    ]
    svc.publish_events([e for e in existing_events if e is not None], asset_type="stock", source="seed")

    # 1. Regular refresh with unchanged events -> ZERO remote daily bar calls
    raw_same = [
        {"symbol": "600519.SH", "trade_date": "2024-06-20", "dividend": 30.876, "bonus": 0.0, "allot": 0.0, "allot_price": 0.0},
        {"symbol": "000001.SZ", "trade_date": "2024-06-12", "dividend": 0.719, "bonus": 0.0, "allot": 0.0, "allot_price": 0.0},
    ]
    out_same = svc._build_events_from_raw(raw_same, asset_type="stock", force=False)
    assert tdx_calls == []
    assert len(out_same) == 2

    # 2. Regular refresh with 1 new event -> ONLY fetches the missing date window for 600519.SH
    raw_with_new = raw_same + [
        {"symbol": "600519.SH", "trade_date": "2025-06-26", "dividend": 27.673, "bonus": 0.0, "allot": 0.0, "allot_price": 0.0},
    ]
    out_inc = svc._build_events_from_raw(raw_with_new, asset_type="stock", force=False)
    assert len(tdx_calls) == 1
    assert tdx_calls[0][0] == "600519.SH"
    # beg should be ~14 days before 2025-06-26 (20250612), NOT 2024!
    assert tdx_calls[0][1] == "20250612"
    assert len(out_inc) == 3

    # 3. Forced refresh (force=True) -> recomputes all symbols from remote daily bars
    tdx_calls.clear()
    out_forced = svc._build_events_from_raw(raw_same, asset_type="stock", force=True)
    assert {sym for sym, _ in tdx_calls} == {"600519.SH", "000001.SZ"}
    assert len(out_forced) == 2


def test_adj_service_tdx_first_and_configurable_failover_chain(tmp_path: Path):
    from app.services.adj_factor_service import AdjFactorService
    from app.storage.atomic_parquet import AtomicParquetStore

    store = AtomicParquetStore(tmp_path / "cache")
    order_log: list[str] = []

    class _FailTdx:
        def fetch_daily_unadjusted(self, sym: str, **_kwargs):
            order_log.append("tdx")
            raise RuntimeError("tdx down")

    class _FailSina:
        def fetch_daily_unadjusted(self, sym: str, **_kwargs):
            order_log.append("sina")
            raise RuntimeError("sina down")

    class _FailEm:
        def fetch_daily_unadjusted(self, sym: str, **_kwargs):
            order_log.append("eastmoney")
            raise RuntimeError("em down")

    class _OkTencent:
        def fetch_daily_unadjusted(self, sym: str, **_kwargs):
            order_log.append("tencent")
            return [
                {"symbol": sym, "date": "2025-06-11", "close": 12.50},
                {"symbol": sym, "date": "2025-06-12", "close": 12.20},
            ]

    svc = AdjFactorService(
        store,
        _FailTdx(),  # type: ignore[arg-type]
        _FailEm(),  # type: ignore[arg-type]
        SourceCircuitBreaker(),
        tencent_client=_OkTencent(),  # type: ignore[arg-type]
        sina_client=_FailSina(),  # type: ignore[arg-type]
        max_workers=1,
        request_delay_seconds=0.0,
    )
    out = svc._build_events_from_raw(
        [{"symbol": "000001.SZ", "trade_date": "2025-06-12", "dividend": 0.362, "bonus": 0.0, "allot": 0.0, "allot_price": 0.0}],
        asset_type="stock",
    )
    assert len(out) == 1
    # Verify exact default failover order: tdx -> sina -> eastmoney (2 attempts) -> tencent
    dedup_order: list[str] = []
    for src in order_log:
        if not dedup_order or dedup_order[-1] != src:
            dedup_order.append(src)
    assert dedup_order == ["tdx", "sina", "eastmoney", "tencent"]

    # Custom order via daily_bar_sources
    order_log.clear()
    svc_custom = AdjFactorService(
        store,
        _FailTdx(),  # type: ignore[arg-type]
        _FailEm(),  # type: ignore[arg-type]
        SourceCircuitBreaker(),
        tencent_client=_OkTencent(),  # type: ignore[arg-type]
        sina_client=_FailSina(),  # type: ignore[arg-type]
        daily_bar_sources="sina,tencent,tdx",
        max_workers=1,
        request_delay_seconds=0.0,
    )
    out2 = svc_custom._build_events_from_raw(
        [{"symbol": "000001.SZ", "trade_date": "2025-06-12", "dividend": 0.362, "bonus": 0.0, "allot": 0.0, "allot_price": 0.0}],
        asset_type="stock",
    )
    assert len(out2) == 1
    assert order_log == ["sina", "tencent"]


def test_tencent_501_aborts_remaining_chunks_and_trips_run_circuit_breaker(tmp_path: Path):
    import pytest
    from app.services.adj_factor_service import AdjFactorService
    from app.sources.client_tencent import TencentClient
    from app.sources.errors import ProviderRequestError
    from app.storage.atomic_parquet import AtomicParquetStore

    # 1. Direct TencentClient test: 2010..2025 spans 4 five-year chunks,
    # but HTTP 501 on chunk 1 must abort retries AND all remaining chunks immediately.
    request_count = 0

    def _transport_501(req: httpx.Request) -> httpx.Response:
        nonlocal request_count
        request_count += 1
        return httpx.Response(501, request=req, text="Not Implemented")

    tc = TencentClient(timeout=2.0)
    tc._client.close()
    tc._client = httpx.Client(transport=httpx.MockTransport(_transport_501))
    try:
        with pytest.raises(ProviderRequestError) as exc_info:
            tc.fetch_daily_unadjusted("000001.SZ", beg="20100101", end="20251231")
        assert exc_info.value.status_code == 501
        assert exc_info.value.permanent is True
        assert request_count == 1
    finally:
        tc.close()

    # 2. AdjFactorService run-level permanent breaker: once Tencent returns 501,
    # remaining symbols in the same run skip Tencent immediately without retrying.
    store = AtomicParquetStore(tmp_path / "cache")
    tc_calls = 0
    sina_calls = 0

    class _FailTdx:
        def fetch_daily_unadjusted(self, sym: str, **_kwargs):
            return []

    class _FailEm:
        def fetch_daily_unadjusted(self, sym: str, **_kwargs):
            return []

    class _Tc501:
        def fetch_daily_unadjusted(self, sym: str, **_kwargs):
            nonlocal tc_calls
            tc_calls += 1
            raise ProviderRequestError(f"HTTP 501 for {sym}", status_code=501, permanent=True)

    class _OkSina:
        def fetch_daily_unadjusted(self, sym: str, **_kwargs):
            nonlocal sina_calls
            sina_calls += 1
            return [
                {"symbol": sym, "date": "2025-06-11", "close": 10.00},
                {"symbol": sym, "date": "2025-06-12", "close": 9.80},
            ]

    svc = AdjFactorService(
        store,
        _FailTdx(),  # type: ignore[arg-type]
        _FailEm(),  # type: ignore[arg-type]
        SourceCircuitBreaker(),
        tencent_client=_Tc501(),  # type: ignore[arg-type]
        sina_client=_OkSina(),  # type: ignore[arg-type]
        daily_bar_sources="tencent,sina",
        max_workers=1,
        request_delay_seconds=0.0,
    )
    raw_events = [
        {"symbol": f"00000{i}.SZ", "trade_date": "2025-06-12", "dividend": 0.2, "bonus": 0.0, "allot": 0.0, "allot_price": 0.0}
        for i in range(1, 7)
    ]
    out = svc._build_events_from_raw(raw_events, asset_type="stock")
    assert len(out) == 6
    assert tc_calls == 1  # Tripped permanently after first 501 -> skipped for all other 5 symbols
    assert sina_calls == 6


def test_adj_service_shared_cooldown_blocks_concurrent_workers():
    from app.services.adj_factor_service import _RunBarFetchContext

    ctx = _RunBarFetchContext(("eastmoney", "sina"), failure_threshold=2, cooldown_seconds=60.0)
    assert ctx.can_try("eastmoney") is True
    ctx.record_failure("eastmoney", RuntimeError("reset 1"))
    assert ctx.can_try("eastmoney") is True
    ctx.record_failure("eastmoney", RuntimeError("reset 2"))
    # Now in shared cooldown: any subsequent worker check returns False immediately
    assert ctx.can_try("eastmoney") is False
    assert ctx.can_try("eastmoney") is False
    assert "skipped={'eastmoney': 2}" in ctx.format_stats()


def test_adj_service_anti_regression_guard_rejects_drop_and_force_overrides(
    tmp_path: Path, caplog: logging.LogCaptureFixture
):
    import pytest
    from app.services.adj_factor_service import AdjFactorService
    from app.storage.atomic_parquet import AtomicParquetStore, QualityGateError

    store = AtomicParquetStore(tmp_path / "cache")
    svc = AdjFactorService(
        store,
        _DummyClient(),  # type: ignore[arg-type]
        _DummyClient(),  # type: ignore[arg-type]
        SourceCircuitBreaker(),
    )

    # Seed valid ETF cache with 10 symbols x 4 rows = 40 rows
    seed_events = [
        {
            "symbol": f"51030{i}.SH",
            "trade_date": f"202{y}-06-15",
            "ex_factor": 1.02,
            "dividend": 0.08,
            "bonus": 0.0,
            "allot": 0.0,
            "allot_price": 0.0,
            "prev_close": 4.08,
        }
        for i in range(10)
        for y in range(1, 5)
    ]
    res = svc.publish_events(seed_events, asset_type="etf", source="seed")
    assert res.symbol_count == 10 and res.row_count == 40

    # 1. Symbol count drops >50% (3 < 5) -> rejected with ERROR, cache preserved
    small_sym_events = [e for e in seed_events if e["symbol"] in ("510300.SH", "510301.SH", "510302.SH")]
    with caplog.at_level(logging.ERROR):
        with pytest.raises(QualityGateError):
            svc.publish_events(small_sym_events, asset_type="etf", source="partial_crawl", force=False)
    assert any("标的数骤降" in rec.message for rec in caplog.records if rec.levelno == logging.ERROR)
    assert store.load_df("adj_factors_etf").height == 40

    # 2. Symbol count stays 10, but row count drops >50% (10 < 20) -> rejected with ERROR
    caplog.clear()
    small_row_events = [e for e in seed_events if e["trade_date"] == "2024-06-15"]
    with caplog.at_level(logging.ERROR):
        with pytest.raises(QualityGateError):
            svc.publish_events(small_row_events, asset_type="etf", source="partial_rows", force=False)
    assert any("有效行数骤降" in rec.message for rec in caplog.records if rec.levelno == logging.ERROR)
    assert store.load_df("adj_factors_etf").height == 40

    # 3. Explicit force=True overrides regression guard
    res_forced = svc.publish_events(small_sym_events, asset_type="etf", source="forced", force=True)
    assert res_forced.symbol_count == 3 and res_forced.row_count == 12
    assert store.load_df("adj_factors_etf").height == 12
