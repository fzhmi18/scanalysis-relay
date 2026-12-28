"""Unit tests for GET /health endpoint."""
from __future__ import annotations

import httpx
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app


class _DummyTencent:
    def fetch_depth_batch(self, symbols: list[str]) -> dict:
        return {}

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


def test_health_no_auth_and_no_secrets_leaked():
    app = create_app(
        Settings(
            license_gate_base_url="http://internal-secret-host:3000",
            license_gate_user_id="secret-admin-id",
            collector_enabled=False,
        ),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(200))),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    with TestClient(app) as client:
        resp = client.get("/health")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "ok"
        assert body["frame_version"] == 0
        assert set(body["cache"].keys()) == {"auth", "depth5", "minute_history_days", "minute_today"}
        assert "running" in body["collector"]
        assert body["collector"]["frame_version"] == 0
        assert "internal-secret-host" not in resp.text
        assert "secret-admin-id" not in resp.text
        assert isinstance(body["datasets_ready"], dict)
        assert set(body["datasets_ready"].keys()) == {
            "financial_metrics",
            "financial_income",
            "financial_balance_sheet",
            "financial_cash_flow",
            "financial_shares",
            "adj_factors_etf",
            "adj_factors_stock",
            "daily_stock",
            "daily_etf",
        }
        assert all(isinstance(v, bool) for v in body["datasets_ready"].values())


def test_health_does_not_leak_paths_or_config(tmp_path):
    secret_dir = tmp_path / "secret-cache-dir-xyz"
    app = create_app(
        Settings(
            license_gate_base_url="http://internal-secret-host:3000",
            license_gate_user_id="secret-admin-id",
            data_cache_dir=str(secret_dir),
            tdx_hosts="10.99.88.77:7709",
            collector_enabled=False,
            realtime_poll_enabled=False,
            scheduler_enabled=False,
        ),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(lambda _r: httpx.Response(200))),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    with TestClient(app) as client:
        resp = client.get("/health")
        assert resp.status_code == 200
        body = resp.json()
        assert all(v is False for v in body["datasets_ready"].values())
        assert "secret-cache-dir-xyz" not in resp.text
        assert "10.99.88.77" not in resp.text
        assert "internal-secret-host" not in resp.text
        assert "secret-admin-id" not in resp.text
