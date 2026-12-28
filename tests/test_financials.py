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


def test_tdx_gpcw_field_map_regression_indices():
    from app.sources.tdx_client import TDX_GPCW_FIELD_MAP

    assert TDX_GPCW_FIELD_MAP["metrics"]["ocfps"] == 218
    assert TDX_GPCW_FIELD_MAP["metrics"]["roe_diluted"] == 196
    assert TDX_GPCW_FIELD_MAP["metrics"]["net_margin"] == 198
    assert TDX_GPCW_FIELD_MAP["metrics"]["roa"] == 199
    assert TDX_GPCW_FIELD_MAP["metrics"]["operating_cash_to_revenue"] == 222
    assert TDX_GPCW_FIELD_MAP["metrics"]["inventory_turnover"] == 172

    assert TDX_GPCW_FIELD_MAP["income"]["rd_expense"] == 303

    assert TDX_GPCW_FIELD_MAP["balance_sheet"]["cash_and_equivalents"] == 7
    assert TDX_GPCW_FIELD_MAP["balance_sheet"]["accounts_receivable"] == 10
    assert TDX_GPCW_FIELD_MAP["balance_sheet"]["inventory"] == 16
    assert TDX_GPCW_FIELD_MAP["balance_sheet"]["total_current_assets"] == 20
    assert TDX_GPCW_FIELD_MAP["balance_sheet"]["fixed_assets"] == 26
    assert TDX_GPCW_FIELD_MAP["balance_sheet"]["intangible_assets"] == 32
    assert TDX_GPCW_FIELD_MAP["balance_sheet"]["goodwill"] == 34
    assert TDX_GPCW_FIELD_MAP["balance_sheet"]["accounts_payable"] == 43
    assert TDX_GPCW_FIELD_MAP["balance_sheet"]["total_current_liabilities"] == 53
    assert TDX_GPCW_FIELD_MAP["balance_sheet"]["long_term_borrowing"] == 54
    assert TDX_GPCW_FIELD_MAP["balance_sheet"]["retained_earnings"] == 67
    assert TDX_GPCW_FIELD_MAP["balance_sheet"]["minority_interest"] == 68
    assert TDX_GPCW_FIELD_MAP["balance_sheet"]["equity_attributable"] == 270

    assert TDX_GPCW_FIELD_MAP["cash_flow"]["capex"] == 113
    assert TDX_GPCW_FIELD_MAP["cash_flow"]["net_investing_cash_flow"] == 118
    assert TDX_GPCW_FIELD_MAP["cash_flow"]["net_financing_cash_flow"] == 127
    assert TDX_GPCW_FIELD_MAP["cash_flow"]["net_cash_change"] == 130


def test_deduplicate_rejects_invalid_and_future_announce_dates():
    raw = [
        # announce_date < period_end -> invalid, must become None
        {"symbol": "603035.SH", "period_end": "2025-09-30", "announce_date": "2025-09-15", "roe": 3.5},
        # announce_date in distant future -> invalid, must become None
        {"symbol": "000001.SZ", "period_end": "2025-09-30", "announce_date": "2099-12-31", "roe": 8.0},
        # valid announce_date
        {"symbol": "600519.SH", "period_end": "2025-09-30", "announce_date": "2025-10-30", "roe": 24.5},
    ]
    deduped = {r["symbol"]: r for r in deduplicate_financial_rows(raw, "metrics")}
    assert deduped["603035.SH"]["announce_date"] is None
    assert deduped["000001.SZ"]["announce_date"] is None
    assert deduped["600519.SH"]["announce_date"] == "2025-10-30"


def test_refresh_all_tables_sanitizes_zeros_and_enriches_announce_date(tmp_path: Path):
    from app.sources.tdx_client import TDX_GPCW_FIELD_MAP

    mfg = [0.0] * 310
    mfg[0] = 0.51
    mfg[3] = 14.80
    mfg[218] = 1.23
    mfg[280] = 3.50
    mfg[196] = 3.46
    mfg[199] = 1.51
    mfg[201] = 13.80
    mfg[198] = 3.38
    mfg[209] = 56.01
    mfg[222] = 8.58
    mfg[172] = 4.74
    mfg[73] = 5.25e9
    mfg[303] = 2.18e8
    mfg[7] = 9.52e8
    mfg[10] = 3.04e9
    mfg[16] = 9.91e8
    mfg[20] = 5.81e9
    mfg[38] = 6.74e9
    mfg[39] = 1.25e10
    mfg[53] = 5.95e9
    mfg[61] = 1.08e9
    mfg[62] = 7.03e9
    mfg[270] = 5.42e9
    mfg[71] = 5.52e9
    mfg[106] = 4.51e8
    mfg[118] = -8.84e7
    mfg[127] = -1.72e8
    mfg[130] = 1.85e8
    mfg[237] = 3.66e8
    mfg[238] = 3.66e8

    bank = [0.0] * 310
    bank[0] = 1.94
    bank[3] = 24.56
    bank[218] = 14.59
    bank[280] = 8.07
    bank[199] = 0.66
    bank[198] = 38.01
    bank[73] = 1.03e11
    bank[7] = 4.16e11
    bank[39] = 5.95e12
    bank[62] = 5.40e12
    bank[270] = 5.57e11
    bank[71] = 5.57e11
    bank[106] = 2.83e11
    bank[127] = -2.81e11
    bank[130] = 5.87e9
    bank[237] = 1.94e10
    bank[238] = 1.94e10

    class _StubTdx:
        def fetch_gpcw_recent_periods(self, max_periods: int = 12):
            return [("2026-09-30", {"603035.SH": mfg, "000001.SZ": bank})]

    class _StubEm:
        def fetch_announce_dates(self, report_dates: list[str]):
            return {
                ("603035.SH", "2026-09-30"): "2026-10-27",
                ("000001.SZ", "2026-09-30"): "2026-10-24",
            }

    app = _make_app(tmp_path)
    fin_svc = app.state.financial_service
    fin_svc._tdx = _StubTdx()
    fin_svc._em = _StubEm()

    res = fin_svc.refresh_all_tables(max_periods=1)
    assert set(res.keys()) == set(FINANCIAL_COLUMNS_BY_TABLE.keys())

    # Check announce_date and field values via query
    q_met = fin_svc.query(table="metrics", symbols=["603035.SH", "000001.SZ"])
    met_rows = {r[0]: dict(zip(q_met["columns"], r)) for r in q_met["rows"]}
    assert met_rows["603035.SH"]["announce_date"] == "2026-10-27"
    assert met_rows["603035.SH"]["roa"] == 1.51
    assert met_rows["603035.SH"]["net_margin"] == 3.38
    assert met_rows["603035.SH"]["operating_cash_to_revenue"] == 8.58
    assert met_rows["603035.SH"]["inventory_turnover"] == 4.74

    assert met_rows["000001.SZ"]["announce_date"] == "2026-10-24"
    assert met_rows["000001.SZ"]["gross_margin"] is None
    assert met_rows["000001.SZ"]["inventory_turnover"] is None

    q_bs = fin_svc.query(table="balance_sheet", symbols=["603035.SH", "000001.SZ"])
    bs_rows = {r[0]: dict(zip(q_bs["columns"], r)) for r in q_bs["rows"]}
    assert bs_rows["603035.SH"]["total_current_assets"] == 5.81e9
    assert bs_rows["603035.SH"]["equity_attributable"] == 5.42e9
    assert bs_rows["000001.SZ"]["total_current_assets"] is None
    assert bs_rows["000001.SZ"]["inventory"] is None
    assert bs_rows["000001.SZ"]["accounts_receivable"] is None

    q_cf = fin_svc.query(table="cash_flow", symbols=["603035.SH"])
    cf_row = dict(zip(q_cf["columns"], q_cf["rows"][0]))
    assert cf_row["net_financing_cash_flow"] == -1.72e8
    assert cf_row["net_cash_change"] == 1.85e8
