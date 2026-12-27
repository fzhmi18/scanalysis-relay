"""Unit tests for POST /v1/depth5 per-symbol TTL caching and single-flight coalescing."""
from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

import httpx
import pytest
from fastapi.testclient import TestClient

from app.cache import Depth5Cache
from app.config import Settings
from app.main import create_app


class _RecordingTencent:
    def __init__(self, suspended: set[str] | None = None, delay: float = 0.0) -> None:
        self.calls: list[list[str]] = []
        self._lock = threading.Lock()
        self._suspended = suspended or set()
        self._delay = delay

    def fetch_depth_batch(self, symbols: list[str]) -> dict[str, dict]:
        if self._delay > 0:
            time.sleep(self._delay)
        with self._lock:
            self.calls.append(list(symbols))
        out: dict[str, dict] = {}
        for sym in symbols:
            if sym in self._suspended:
                continue
            out[sym] = {
                "asks": [[100.1, 10]],
                "bids": [[100.0, 20]],
                "ask_volumes": [10],
                "bid_volumes": [20],
                "timestamp": 1735276800000,
            }
        return out

    def fetch_intraday_minute(self, symbol: str, asset_type: str = "stock") -> list[dict]:
        return []

    def fetch_quotes_batch(self, symbols: list[str], asset_type: str = "stock") -> dict:
        return {}

    def close(self) -> None:
        pass


class _DummySina:
    def fetch_minute_history(self, symbol: str, asset_type: str = "stock") -> list[dict]:
        return []

    def close(self) -> None:
        pass


def _valid_auth_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(200, json={"valid": True, "result": "VALID"})
        )
    )


def test_depth5_overlapping_symbols_only_fetch_missing():
    tc = _RecordingTencent()
    settings = Settings(
        license_gate_base_url="http://lg.local:3000",
        license_gate_user_id="u1",
        depth5_cache_ttl_seconds=3.0,
        collector_enabled=False,
    )
    app = create_app(
        settings,
        auth_http_client=_valid_auth_client(),
        tencent_client=tc,  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer valid-key"}

    with TestClient(app) as client:
        # Client A requests 600519.SH and 000001.SZ
        r1 = client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH", "000001.SZ"]})
        assert r1.status_code == 200
        assert set(r1.json().keys()) == {"600519.SH", "000001.SZ"}
        assert tc.calls == [["600519.SH", "000001.SZ"]]

        # Client B requests 000001.SZ and 300750.SZ -> upstream MUST only receive 300750.SZ
        r2 = client.post("/v1/depth5", headers=headers, json={"symbols": ["000001.SZ", "300750.SZ"]})
        assert r2.status_code == 200
        assert set(r2.json().keys()) == {"000001.SZ", "300750.SZ"}
        assert tc.calls == [["600519.SH", "000001.SZ"], ["300750.SZ"]]


def test_depth5_suspended_symbol_omitted_and_cached():
    tc = _RecordingTencent(suspended={"000001.SZ"})
    settings = Settings(
        license_gate_base_url="http://lg.local:3000",
        license_gate_user_id="u1",
        depth5_cache_ttl_seconds=3.0,
        collector_enabled=False,
    )
    app = create_app(
        settings,
        auth_http_client=_valid_auth_client(),
        tencent_client=tc,  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer valid-key"}

    with TestClient(app) as client:
        r1 = client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH", "000001.SZ"]})
        assert r1.status_code == 200
        assert list(r1.json().keys()) == ["600519.SH"]

        # Second call within TTL should not re-query suspended 000001.SZ
        r2 = client.post("/v1/depth5", headers=headers, json={"symbols": ["000001.SZ"]})
        assert r2.status_code == 200
        assert r2.json() == {}
        assert len(tc.calls) == 1


def test_depth5_single_flight_concurrent_coalescing():
    tc = _RecordingTencent(delay=0.05)
    cache = Depth5Cache(ttl_seconds=3.0)

    def run_req(syms: list[str]) -> dict[str, dict]:
        return cache.get_or_fetch(syms, tc.fetch_depth_batch)

    with ThreadPoolExecutor(max_workers=4) as pool:
        f1 = pool.submit(run_req, ["600519.SH", "000001.SZ"])
        f2 = pool.submit(run_req, ["600519.SH", "000001.SZ"])
        r1 = f1.result()
        r2 = f2.result()

    assert set(r1.keys()) == {"600519.SH", "000001.SZ"}
    assert set(r2.keys()) == {"600519.SH", "000001.SZ"}
    # Only one upstream batch call should have been made
    assert len(tc.calls) == 1


def test_depth5_rejects_over_500_symbols():
    app = create_app(
        Settings(
            license_gate_base_url="http://lg.local:3000",
            license_gate_user_id="u1",
            collector_enabled=False,
        ),
        auth_http_client=_valid_auth_client(),
        tencent_client=_RecordingTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    symbols = [f"{600000 + i}.SH" for i in range(501)]
    with TestClient(app) as client:
        resp = client.post(
            "/v1/depth5",
            headers={"Authorization": "Bearer valid-key"},
            json={"symbols": symbols},
        )
        assert resp.status_code == 422
