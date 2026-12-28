"""Unit tests for Phase 2 GET /v1/realtime (ETag 304, units) and POST /v1/daily."""
from __future__ import annotations

from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.schemas import DAILY_COLUMNS, REALTIME_COLUMNS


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
