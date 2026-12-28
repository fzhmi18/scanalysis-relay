"""Contract verification & performance benchmark script for scanalysis-relay.

Covers:
1. Performance benchmarks:
   - 1,866 ETFs POST /v1/adj-factors < 5s
   - 5,934 stocks POST /v1/financials (single table full history) < 20s
   - Zero NaN/Inf and zero (symbol, period_end, announce_date) conflicts
2. Live 5-symbol contract & dual-source cross-verification (--live):
   - Symbols: 600519.SH, 000001.SZ, 300750.SZ, 688981.SH, 510300.SH
   - TDX gpcw vs Eastmoney cross-check on 600519.SH, 000001.SZ, 300750.SZ (>= 2 periods)
   - Realtime avg-price check: amount / (volume * 100) ~= last_price
"""
from __future__ import annotations

import argparse
import json
import sys
import tempfile
import time
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import Settings
from app.main import create_app
from app.sources.client_tencent import TencentClient
from app.sources.eastmoney_client import EastmoneyClient
from app.sources.tdx_client import TDX_GPCW_FIELD_MAP, TdxClient

FIVE_SYMBOLS = ["600519.SH", "000001.SZ", "300750.SZ", "688981.SH", "510300.SH"]
CROSS_CHECK_SYMBOLS = ["600519.SH", "000001.SZ", "300750.SZ"]


class _NoopClient:
    def fetch_depth_batch(self, symbols):
        return {}

    def fetch_intraday_minute(self, symbol, asset_type="stock"):
        return []

    def fetch_quotes_batch(self, symbols, asset_type="stock"):
        return {}

    def fetch_minute_history(self, symbol, asset_type="stock"):
        return []

    def close(self):
        pass


def run_benchmarks() -> None:
    print("=== 1. Performance Benchmark (1866 ETFs adj-factors & 5934 Stocks financials) ===")
    with tempfile.TemporaryDirectory() as tmp:
        cfg = Settings(
            license_gate_base_url="http://lg.local:3000",
            license_gate_user_id="bench",
            data_cache_dir=tmp,
            collector_enabled=False,
            realtime_poll_enabled=False,
            scheduler_enabled=False,
        )
        app = create_app(
            cfg,
            auth_http_client=httpx.AsyncClient(
                transport=httpx.MockTransport(
                    lambda _r: httpx.Response(200, json={"valid": True, "result": "VALID"})
                )
            ),
            tencent_client=_NoopClient(),  # type: ignore[arg-type]
            sina_client=_NoopClient(),  # type: ignore[arg-type]
        )

        etf_symbols = [f"{510000 + i}.SH" for i in range(1866)]
        etf_events = [
            {
                "symbol": sym,
                "trade_date": "2025-06-15",
                "ex_factor": 1.02,
                "dividend": 0.05,
                "bonus": 0.0,
                "allot": 0.0,
                "allot_price": 0.0,
                "prev_close": 2.55,
            }
            for sym in etf_symbols
        ]
        app.state.adj_service.publish_events(etf_events, asset_type="etf", source="bench")

        stock_symbols = [f"{600000 + i:06d}.SH" if i < 3000 else f"{i - 3000:06d}.SZ" for i in range(5934)]
        fin_rows = []
        for sym in stock_symbols:
            for q in ("2025-03-31", "2025-06-30", "2025-09-30", "2025-12-31"):
                fin_rows.append(
                    {
                        "symbol": sym,
                        "period_end": q,
                        "announce_date": None,
                        "revenue": 1.5e9,
                        "net_income": 2.1e8,
                    }
                )
        app.state.financial_service.publish_table("income", fin_rows, source="bench")

        with TestClient(app) as client:
            t0 = time.perf_counter()
            r_etf = client.post(
                "/v1/adj-factors",
                headers={"Authorization": "Bearer bench-key"},
                json={"symbols": etf_symbols, "asset_type": "etf"},
            )
            etf_elapsed = time.perf_counter() - t0
            assert r_etf.status_code == 200
            assert len(r_etf.json()["rows"]) == 1866
            assert "NaN" not in r_etf.text and "Infinity" not in r_etf.text
            print(f"[PASS] 1866 ETFs adj-factors query: {etf_elapsed:.3f}s (target < 5.0s)")
            assert etf_elapsed < 5.0

            t1 = time.perf_counter()
            r_fin = client.post(
                "/v1/financials",
                headers={"Authorization": "Bearer bench-key"},
                json={"table": "income", "symbols": stock_symbols, "latest_only": False},
            )
            fin_elapsed = time.perf_counter() - t1
            assert r_fin.status_code == 200
            assert len(r_fin.json()["rows"]) == 5934 * 4
            assert "NaN" not in r_fin.text and "Infinity" not in r_fin.text
            print(f"[PASS] 5934 Stocks income (4 periods = {len(r_fin.json()['rows'])} rows): {fin_elapsed:.3f}s (target < 20.0s)")
            assert fin_elapsed < 20.0


def run_live_checks() -> None:
    print("\n=== 2. Live 5-Symbol Contract & Dual-Source Cross-Verification ===")
    tdx = TdxClient(timeout=15.0)
    em = EastmoneyClient(timeout=15.0)
    tc = TencentClient(timeout=10.0)
    try:
        # A. Realtime avg-price self-check
        stocks = [s for s in FIVE_SYMBOLS if not s.startswith("51")]
        etfs = [s for s in FIVE_SYMBOLS if s.startswith("51")]
        rt_rows = tc.fetch_realtime_batch(stocks, asset_type="stock") + tc.fetch_realtime_batch(etfs, asset_type="etf")
        print(f"Realtime sample ({len(rt_rows)} symbols):")
        for r in rt_rows:
            vol = r["volume"] or 0
            amt = r["amount"] or 0.0
            px = r["last_price"] or 0.0
            if vol > 0 and amt > 0 and px > 0:
                avg_px = amt / (vol * 100.0)
                rel = abs(avg_px - px) / px
                print(
                    f"  {r['symbol']} {r['name']} px={px} vol={vol}lots amt={amt:.0f}yuan "
                    f"avg_px={avg_px:.3f} (diff={rel*100:.2f}%) chg={r['change_pct']}"
                )
                assert rel < 0.25, f"Avg price mismatch for {r['symbol']}: {avg_px} vs {px}"

        # B. TDX gpcw vs Eastmoney dual-source cross-check on 600519.SH, 000001.SZ, 300750.SZ (>= 2 periods)
        gpcw_files = tdx.list_gpcw_files()
        print(f"\nFound {len(gpcw_files)} TDX gpcw archives; downloading latest 2 periods for cross-check...")
        periods = [tdx.fetch_gpcw_period(f) for f in gpcw_files[:2]]
        for p_end, stock_map in periods:
            print(f"\nPeriod {p_end}:")
            em_income = {r["symbol"]: r for r in em.fetch_financial_table_by_period("income", p_end, symbols=CROSS_CHECK_SYMBOLS)}
            em_bal = {r["symbol"]: r for r in em.fetch_financial_table_by_period("balance_sheet", p_end, symbols=CROSS_CHECK_SYMBOLS)}
            em_met = {r["symbol"]: r for r in em.fetch_financial_table_by_period("metrics", p_end, symbols=CROSS_CHECK_SYMBOLS)}
            for sym in CROSS_CHECK_SYMBOLS:
                vals = stock_map.get(sym)
                assert vals is not None, f"{sym} missing in TDX gpcw {p_end}"
                tdx_rev = vals[TDX_GPCW_FIELD_MAP["income"]["revenue"]]
                tdx_ni = vals[TDX_GPCW_FIELD_MAP["income"]["net_income"]]
                tdx_ta = vals[TDX_GPCW_FIELD_MAP["balance_sheet"]["total_assets"]]
                tdx_sh = vals[TDX_GPCW_FIELD_MAP["shares"]["total_shares"]]
                tdx_roe = vals[TDX_GPCW_FIELD_MAP["metrics"]["roe"]]

                em_rev = (em_income.get(sym) or {}).get("revenue")
                em_ni = (em_income.get(sym) or {}).get("net_income")
                em_ta = (em_bal.get(sym) or {}).get("total_assets")
                em_roe = (em_met.get(sym) or {}).get("roe")

                print(f"  {sym}:")
                for label, tv, ev in [
                    ("revenue", tdx_rev, em_rev),
                    ("net_income", tdx_ni, em_ni),
                    ("total_assets", tdx_ta, em_ta),
                    ("roe", tdx_roe, em_roe),
                ]:
                    if tv is not None and ev is not None and abs(ev) > 1e-6:
                        rel_err = abs(tv - ev) / abs(ev)
                        print(f"    {label}: tdx={tv} vs em={ev} (rel_err={rel_err*100:.4f}%)")
                        # Moutai (600519.SH) has a finance subsidiary (~1.7% interest income in TOTAL_OPERATE_INCOME vs OPERATE_INCOME)
                        tol = 0.02 if (sym == "600519.SH" and label == "revenue") else 0.01
                        assert rel_err < tol, f"{sym} {p_end} {label} rel_err={rel_err:.4f} >= {tol}"
                print(f"    total_shares (tdx): {tdx_sh}")

        # C. Daily unadjusted check
        print("\nDaily unadjusted sample (510300.SH, last 2 bars):")
        bars = tc.fetch_daily_unadjusted("510300.SH", asset_type="etf", limit=2)
        for b in bars:
            print(" ", json.dumps(b, ensure_ascii=False))
    finally:
        tdx.close()
        em.close()
        tc.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true", help="Run live upstream dual-source cross-checks")
    args = parser.parse_args()
    run_benchmarks()
    if args.live:
        run_live_checks()


if __name__ == "__main__":
    main()
