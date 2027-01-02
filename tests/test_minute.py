"""Unit tests for POST /v1/minute layered caching, Beijing naive ISO time, and units."""
from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timedelta, timezone

import httpx
import polars as pl
import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.sources.client_sina import SinaClient
from app.sources.errors import ProviderRequestError


class _MockSina:
    def __init__(self, bars_by_sym: dict[str, list[dict]]) -> None:
        self._bars = bars_by_sym
        self.calls: list[tuple[str, str]] = []

    def fetch_minute_history(self, symbol: str, asset_type: str = "stock") -> list[dict]:
        self.calls.append((symbol, asset_type))
        return list(self._bars.get(symbol, []))

    def close(self) -> None:
        pass


class _MockTencent:
    def __init__(self, bars_by_sym: dict[str, list[dict]]) -> None:
        self._bars = bars_by_sym
        self.calls: list[tuple[str, str]] = []

    def fetch_intraday_minute(self, symbol: str, asset_type: str = "stock") -> list[dict]:
        self.calls.append((symbol, asset_type))
        return list(self._bars.get(symbol, []))

    def fetch_depth_batch(self, symbols: list[str]) -> dict:
        return {}

    def fetch_quotes_batch(self, symbols: list[str], asset_type: str = "stock") -> dict:
        return {}

    def close(self) -> None:
        pass


def _valid_auth_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(200, json={"valid": True, "result": "VALID"})
        )
    )


def test_minute_layered_cache_and_merge_priority(monkeypatch: pytest.MonkeyPatch):
    now_mono = [5000.0]
    monkeypatch.setattr("app.cache.time.monotonic", lambda: now_mono[0])

    bj_tz = timezone(timedelta(hours=8))
    today_bj = datetime.now(bj_tz).date()
    yesterday_bj = today_bj - timedelta(days=1)

    sina_bars = {
        "600519.SH": [
            {
                "symbol": "600519.SH",
                "datetime": datetime(yesterday_bj.year, yesterday_bj.month, yesterday_bj.day, 14, 59),
                "open": 1500.0,
                "high": 1502.0,
                "low": 1499.0,
                "close": 1501.0,
                "volume": 120.0,  # lots (手)
                "amount": None,
            },
            {
                # Overlapping today timestamp: Tencent should overwrite this close=1505.0
                "symbol": "600519.SH",
                "datetime": datetime(today_bj.year, today_bj.month, today_bj.day, 9, 31),
                "open": 1500.0,
                "high": 1505.0,
                "low": 1500.0,
                "close": 1505.0,
                "volume": 50.0,
                "amount": None,
            },
        ]
    }
    tencent_bars = {
        "600519.SH": [
            {
                "symbol": "600519.SH",
                "datetime": datetime(today_bj.year, today_bj.month, today_bj.day, 9, 31),
                "open": 1501.0,
                "high": 1506.0,
                "low": 1500.0,
                "close": 1506.0,
                "volume": 88.0,
                "amount": 13200000.0,
            },
            {
                "symbol": "600519.SH",
                "datetime": datetime(today_bj.year, today_bj.month, today_bj.day, 9, 32),
                "open": 1506.0,
                "high": 1508.0,
                "low": 1505.0,
                "close": 1507.0,
                "volume": 45.0,
                "amount": 6780000.0,
            },
        ]
    }

    sina = _MockSina(sina_bars)
    tencent = _MockTencent(tencent_bars)
    app = create_app(
        Settings(
            license_gate_base_url="http://lg.local:3000",
            license_gate_user_id="u1",
            minute_history_cache_ttl_seconds=600.0,
            minute_today_cache_ttl_seconds=15.0,
            collector_enabled=False,
        ),
        auth_http_client=_valid_auth_client(),
        tencent_client=tencent,  # type: ignore[arg-type]
        sina_client=sina,  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer valid-key"}

    with TestClient(app) as client:
        # First call: fetches both Sina history and Tencent today
        r1 = client.post("/v1/minute", headers=headers, json={"symbols": ["600519.SH"]})
        assert r1.status_code == 200
        payload = r1.json()
        assert payload["columns"] == [
            "symbol",
            "datetime",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "amount",
        ]
        rows = payload["rows"]
        assert len(rows) == 3
        assert len(sina.calls) == 1
        assert len(tencent.calls) == 1

        # Verify Beijing naive ISO string format & Tencent priority on overlapping bar
        col_idx = {name: i for i, name in enumerate(payload["columns"])}
        assert rows[0][col_idx["datetime"]] == f"{yesterday_bj:%Y-%m-%d}T14:59:00"
        assert rows[0][col_idx["amount"]] is None
        assert rows[1][col_idx["datetime"]] == f"{today_bj:%Y-%m-%d}T09:31:00"
        assert rows[1][col_idx["close"]] == 1506.0
        assert rows[1][col_idx["volume"]] == 88.0
        assert rows[1][col_idx["amount"]] == 13200000.0

        # Verify columnar JSON parses cleanly into Polars DataFrame
        df = pl.DataFrame(rows, schema=payload["columns"], orient="row")
        assert df.height == 3
        assert df["close"].to_list() == [1501.0, 1506.0, 1507.0]

        # Second call within 15s: both caches hit (0 additional upstream calls)
        now_mono[0] += 5.0
        r2 = client.post("/v1/minute", headers=headers, json={"symbols": ["600519.SH"]})
        assert r2.status_code == 200
        assert len(sina.calls) == 1
        assert len(tencent.calls) == 1

        # Third call at +20s (>15s today TTL, <600s history TTL): only Tencent re-fetched
        now_mono[0] += 15.0
        r3 = client.post("/v1/minute", headers=headers, json={"symbols": ["600519.SH"]})
        assert r3.status_code == 200
        assert len(sina.calls) == 1
        assert len(tencent.calls) == 2


def test_minute_time_range_cropping_and_limit():
    bj_tz = timezone(timedelta(hours=8))
    today_bj = datetime.now(bj_tz).date()

    tencent = _MockTencent(
        {
            "000001.SZ": [
                {
                    "symbol": "000001.SZ",
                    "datetime": datetime(today_bj.year, today_bj.month, today_bj.day, 9, 31),
                    "open": 10.0,
                    "high": 10.1,
                    "low": 9.9,
                    "close": 10.0,
                    "volume": 100.0,
                    "amount": 100000.0,
                },
                {
                    "symbol": "000001.SZ",
                    "datetime": datetime(today_bj.year, today_bj.month, today_bj.day, 9, 35),
                    "open": 10.0,
                    "high": 10.2,
                    "low": 10.0,
                    "close": 10.2,
                    "volume": 150.0,
                    "amount": 153000.0,
                },
            ]
        }
    )
    app = create_app(
        Settings(
            license_gate_base_url="http://lg.local:3000",
            license_gate_user_id="u1",
            collector_enabled=False,
        ),
        auth_http_client=_valid_auth_client(),
        tencent_client=tencent,  # type: ignore[arg-type]
        sina_client=_MockSina({}),  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer valid-key"}

    with TestClient(app) as client:
        r = client.post(
            "/v1/minute",
            headers=headers,
            json={
                "symbols": ["000001.SZ"],
                "start_time": f"{today_bj:%Y-%m-%d}T09:33:00+08:00",
                "end_time": f"{today_bj:%Y-%m-%d}T09:36:00+08:00",
            },
        )
        assert r.status_code == 200
        payload = r.json()
        rows = payload["rows"]
        assert len(rows) == 1
        assert rows[0][1] == f"{today_bj:%Y-%m-%d}T09:35:00"

        # > 50 symbols rejected with 422
        r_too_many = client.post(
            "/v1/minute",
            headers=headers,
            json={"symbols": [f"{600000 + i}.SH" for i in range(51)]},
        )
        assert r_too_many.status_code == 422


def test_minute_concurrent_cache_miss_order_and_dedup():
    bj_tz = timezone(timedelta(hours=8))
    today_bj = datetime.now(bj_tz).date()
    yesterday_bj = today_bj - timedelta(days=1)

    lock = threading.Lock()
    active_workers = 0
    peak_workers = 0
    fetched_symbols: list[str] = []

    class _ConcurrentSina:
        def fetch_minute_history(self, symbol: str, asset_type: str = "stock") -> list[dict]:
            nonlocal active_workers, peak_workers
            with lock:
                active_workers += 1
                peak_workers = max(peak_workers, active_workers)
                fetched_symbols.append(symbol)
            try:
                time.sleep(0.05)
                code_num = int(symbol.split(".")[0])
                return [
                    {
                        "symbol": symbol,
                        "datetime": datetime(yesterday_bj.year, yesterday_bj.month, yesterday_bj.day, 14, 59),
                        "open": float(code_num),
                        "high": float(code_num + 1),
                        "low": float(code_num - 1),
                        "close": float(code_num),
                        "volume": 10.0,
                        "amount": float(code_num * 1000),
                    },
                    {
                        "symbol": symbol,
                        "datetime": datetime(yesterday_bj.year, yesterday_bj.month, yesterday_bj.day, 15, 0),
                        "open": float(code_num),
                        "high": float(code_num + 2),
                        "low": float(code_num - 1),
                        "close": float(code_num + 1),
                        "volume": 20.0,
                        "amount": float((code_num + 1) * 2000),
                    },
                ]
            finally:
                with lock:
                    active_workers -= 1

        def close(self) -> None:
            pass

    app = create_app(
        Settings(
            license_gate_base_url="http://lg.local:3000",
            license_gate_user_id="u1",
            collector_enabled=False,
            realtime_poll_enabled=False,
            scheduler_enabled=False,
        ),
        auth_http_client=_valid_auth_client(),
        tencent_client=_MockTencent({}),  # type: ignore[arg-type]
        sina_client=_ConcurrentSina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer valid-key"}

    with TestClient(app) as client:
        # Warm 600519.SH into cache first
        r_warm = client.post(
            "/v1/minute",
            headers=headers,
            json={
                "symbols": ["600519.SH"],
                "start_time": f"{yesterday_bj:%Y-%m-%d}T09:30:00",
                "end_time": f"{yesterday_bj:%Y-%m-%d}T15:00:00",
            },
        )
        assert r_warm.status_code == 200
        fetched_symbols.clear()
        peak_workers = 0

        # Request 7 symbols (with duplicates/aliases) where 600519.SH hits cache and 6 miss cache
        raw_symbols = [
            "600519",
            "600519.SH",
            "000001.SZ",
            "300750.SZ",
            "688981.SH",
            "601318.SH",
            "sh601318",
            "002594.SZ",
            "600036.SH",
        ]
        expected_order = [
            "600519.SH",
            "000001.SZ",
            "300750.SZ",
            "688981.SH",
            "601318.SH",
            "002594.SZ",
            "600036.SH",
        ]
        r_batch = client.post(
            "/v1/minute",
            headers=headers,
            json={
                "symbols": raw_symbols,
                "start_time": f"{yesterday_bj:%Y-%m-%d}T09:30:00",
                "end_time": f"{yesterday_bj:%Y-%m-%d}T15:00:00",
            },
        )
        assert r_batch.status_code == 200
        payload = r_batch.json()
        rows = payload["rows"]

        # Cache-hit 600519.SH must not be re-fetched; 6 missed symbols fetched with bounded 4 workers
        assert "600519.SH" not in fetched_symbols
        assert set(fetched_symbols) == set(expected_order[1:])
        assert 2 <= peak_workers <= 4

        # Output must preserve deduplicated input symbol order and per-symbol chronological order
        assert len(rows) == len(expected_order) * 2
        seen_symbol_sequence = [rows[i][0] for i in range(0, len(rows), 2)]
        assert seen_symbol_sequence == expected_order
        for i in range(0, len(rows), 2):
            assert rows[i][0] == rows[i + 1][0]
            assert rows[i][1].endswith("T14:59:00")
            assert rows[i + 1][1].endswith("T15:00:00")


def test_sina_client_minute_retry_backoff_and_amount_parsing(monkeypatch: pytest.MonkeyPatch):
    sleeps: list[float] = []
    monkeypatch.setattr("app.sources.client_sina.time.sleep", lambda s: sleeps.append(s))

    attempts = {"sh600519": 0, "sz000001": 0, "sz300750": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        sym = request.url.params.get("symbol", "")
        attempts[sym] = attempts.get(sym, 0) + 1
        n = attempts[sym]
        if sym == "sh600519":
            if n == 1:
                raise httpx.ReadTimeout("sina read timeout", request=request)
            if n == 2:
                return httpx.Response(503, text="Service Unavailable")
            body = (
                '/*<script>location.href="//sina.com";</script>*/\n'
                'var _data=(['
                '{"day":"2026-12-31 09:31:00","open":"1567.900","high":"1576.000",'
                '"low":"1565.020","close":"1574.500","volume":"102200","amount":"160633289.75"},'
                '{"day":"2026-12-31 09:32:00","open":"1574.500","high":"1575.000",'
                '"low":"1570.000","close":"1571.000","volume":"22100"}'
                ']);'
            )
            return httpx.Response(200, text=body)
        if sym == "sz000001":
            raise httpx.ConnectError("connection reset", request=request)
        if sym == "sz300750":
            return httpx.Response(403, text="Forbidden")
        return httpx.Response(404)

    sc = SinaClient(timeout=5.0, max_workers=4)
    sc._client.close()
    sc._client = httpx.Client(transport=httpx.MockTransport(handler))
    try:
        # 1) ReadTimeout + 503 -> succeeds on 3rd attempt with exponential backoff (0.4s, 0.8s)
        bars = sc.fetch_minute_history("600519.SH")
        assert attempts["sh600519"] == 3
        assert sleeps == [pytest.approx(0.4), pytest.approx(0.8)]
        assert len(bars) == 2
        assert bars[0]["symbol"] == "600519.SH"
        assert bars[0]["datetime"] == datetime(2026, 12, 31, 9, 31, 0)
        assert bars[0]["close"] == pytest.approx(1574.5)
        assert bars[0]["volume"] == pytest.approx(1022.0)  # lots (手)
        assert bars[0]["amount"] == pytest.approx(160633289.75)  # yuan (元)
        assert bars[1]["amount"] is None  # missing amount -> None

        # 2) Persistent ConnectError -> retries twice (3 attempts total), then raises ProviderRequestError
        sleeps.clear()
        with pytest.raises(ProviderRequestError):
            sc.fetch_minute_history("000001.SZ")
        assert attempts["sz000001"] == 3
        assert sleeps == [pytest.approx(0.4), pytest.approx(0.8)]

        # 3) Non-retryable 4xx -> fails immediately without retry
        sleeps.clear()
        with pytest.raises(ProviderRequestError) as exc_info:
            sc.fetch_minute_history("300750.SZ")
        assert exc_info.value.status_code == 403
        assert attempts["sz300750"] == 1
        assert sleeps == []
    finally:
        sc.close()


def test_minute_batch_partial_failure_skips_with_warning_vs_systematic_502(
    caplog: pytest.LogCaptureFixture,
):
    bj_tz = timezone(timedelta(hours=8))
    today_bj = datetime.now(bj_tz).date()
    yesterday_bj = today_bj - timedelta(days=1)

    failing_syms: set[str] = {"000001.SZ"}

    class _FlakySina:
        def fetch_minute_history(self, symbol: str, asset_type: str = "stock") -> list[dict]:
            if symbol in failing_syms:
                raise ProviderRequestError(f"Sina upstream timeout for {symbol}")
            return [
                {
                    "symbol": symbol,
                    "datetime": datetime(yesterday_bj.year, yesterday_bj.month, yesterday_bj.day, 15, 0),
                    "open": 100.0,
                    "high": 101.0,
                    "low": 99.0,
                    "close": 100.5,
                    "volume": 50.0,
                    "amount": 502500.0,
                }
            ]

        def close(self) -> None:
            pass

    app = create_app(
        Settings(
            license_gate_base_url="http://lg.local:3000",
            license_gate_user_id="u1",
            collector_enabled=False,
            realtime_poll_enabled=False,
            scheduler_enabled=False,
        ),
        auth_http_client=_valid_auth_client(),
        tencent_client=_MockTencent({}),  # type: ignore[arg-type]
        sina_client=_FlakySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer valid-key"}

    with TestClient(app) as client:
        # 1) Single-symbol failure inside a 3-symbol batch -> 200 OK with remaining 2 symbols + warning log
        with caplog.at_level(logging.WARNING):
            r_partial = client.post(
                "/v1/minute",
                headers=headers,
                json={
                    "symbols": ["600519.SH", "000001.SZ", "300750.SZ"],
                    "start_time": f"{yesterday_bj:%Y-%m-%d}T09:30:00",
                    "end_time": f"{yesterday_bj:%Y-%m-%d}T15:00:00",
                },
            )
        assert r_partial.status_code == 200
        rows = r_partial.json()["rows"]
        assert [row[0] for row in rows] == ["600519.SH", "300750.SZ"]
        assert any("000001.SZ" in rec.message for rec in caplog.records)

        # 2) Whole-batch systematic failure -> 502
        failing_syms.update({"300750.SZ", "688981.SH"})
        r_all_fail = client.post(
            "/v1/minute",
            headers=headers,
            json={
                "symbols": ["000001.SZ", "688981.SH"],
                "start_time": f"{yesterday_bj:%Y-%m-%d}T09:30:00",
                "end_time": f"{yesterday_bj:%Y-%m-%d}T15:00:00",
            },
        )
        assert r_all_fail.status_code == 502
        assert "上游行情服务暂时不可用" in r_all_fail.json()["detail"]
