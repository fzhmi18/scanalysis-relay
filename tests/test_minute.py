"""Unit tests for POST /v1/minute layered caching, Beijing naive ISO time, and units."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import httpx
import polars as pl
import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app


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
