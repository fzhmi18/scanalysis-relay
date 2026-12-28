"""Unit tests for POST /v1/financials, 5 tables, announce_date rules, deduplication, and NaN/Inf sanitization."""
from __future__ import annotations

import math
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.schemas import FINANCIAL_COLUMNS_BY_TABLE
from app.services.financial_service import deduplicate_financial_rows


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


def test_financials_cold_start_returns_503(tmp_path: Path):
    app = _make_app(tmp_path)
    with TestClient(app) as client:
        resp = client.post(
            "/v1/financials",
            headers={"Authorization": "Bearer k1"},
            json={"table": "metrics", "symbols": ["600519.SH"], "latest_only": False},
        )
        assert resp.status_code == 503
        assert "Retry-After" in resp.headers


def test_deduplicate_financial_rows_preserves_null_announce_and_eliminates_conflicts():
    raw = [
        # Same (symbol, period_end) with one null announce_date and one real announce_date -> align & merge
        {"symbol": "600519.SH", "period_end": "2025-09-30", "announce_date": None, "roe": 24.5},
        {"symbol": "600519.SH", "period_end": "2025-09-30", "announce_date": "2025-10-28", "roe": 24.5, "bps": 180.2},
        # Missing announce_date everywhere for 2025-06-30 -> MUST remain None, never period_end
        {"symbol": "600519.SH", "period_end": "2025-06-30", "announce_date": None, "roe": float("nan")},
    ]
    deduped = deduplicate_financial_rows(raw, "metrics")
    assert len(deduped) == 2
    by_pe = {r["period_end"]: r for r in deduped}
    assert by_pe["2025-09-30"]["announce_date"] == "2025-10-28"
    assert by_pe["2025-09-30"]["bps"] == 180.2
    assert by_pe["2025-06-30"]["announce_date"] is None
    assert by_pe["2025-06-30"]["roe"] is None


def test_financials_all_5_tables_and_latest_only(tmp_path: Path):
    app = _make_app(tmp_path)
    fin_svc = app.state.financial_service

    fin_svc.publish_table(
        "metrics",
        [
            {"symbol": "600519.SH", "period_end": "2025-06-30", "announce_date": "2025-08-15", "roe": 15.2, "eps_basic": 35.1},
            {"symbol": "600519.SH", "period_end": "2025-09-30", "announce_date": "2025-10-28", "roe": 24.8, "eps_basic": 52.3},
        ],
        source="test",
    )
    fin_svc.publish_table(
        "income",
        [{"symbol": "600519.SH", "period_end": "2025-09-30", "announce_date": "2025-10-28", "revenue": 1.2e11, "net_income": 6.1e10}],
        source="test",
    )
    fin_svc.publish_table(
        "balance_sheet",
        [{"symbol": "600519.SH", "period_end": "2025-09-30", "announce_date": "2025-10-28", "total_assets": 2.8e11}],
        source="test",
    )
    fin_svc.publish_table(
        "cash_flow",
        [{"symbol": "600519.SH", "period_end": "2025-09-30", "announce_date": "2025-10-28", "net_operating_cash_flow": 5.5e10}],
        source="test",
    )
    fin_svc.publish_table(
        "shares",
        [{"symbol": "600519.SH", "period_end": "2025-09-30", "announce_date": "2025-10-28", "total_shares": 1256197800.0}],
        source="test",
    )

    with TestClient(app) as client:
        for tbl in FINANCIAL_COLUMNS_BY_TABLE:
            resp = client.post(
                "/v1/financials",
                headers={"Authorization": "Bearer k1"},
                json={"table": tbl, "symbols": ["600519.SH"], "latest_only": True},
            )
            assert resp.status_code == 200
            body = resp.json()
            assert body["columns"] == FINANCIAL_COLUMNS_BY_TABLE[tbl]
            assert len(body["rows"]) == 1
            assert "NaN" not in resp.text and "Infinity" not in resp.text

        resp_all = client.post(
            "/v1/financials",
            headers={"Authorization": "Bearer k1"},
            json={"table": "metrics", "symbols": ["600519.SH"], "latest_only": False},
        )
        assert resp_all.status_code == 200
        assert len(resp_all.json()["rows"]) == 2
