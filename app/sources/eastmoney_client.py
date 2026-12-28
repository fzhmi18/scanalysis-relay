"""Eastmoney HTTP client for dividends/splits, financial reports, announce dates, and unadjusted daily bars."""
from __future__ import annotations

import json
import logging
import math
import re
import threading
from datetime import date, datetime
from typing import Any

import httpx

from .errors import ProviderRequestError
from .symbols import normalize_symbol

logger = logging.getLogger(__name__)

_DATACENTER_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"
_KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
_FUND_FHSP_URL = "https://api.fund.eastmoney.com/f10/fhsp"

_DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Referer": "https://data.eastmoney.com/",
}


def _clean_num(val: Any) -> float | None:
    if val is None or val == "" or val == "-":
        return None
    try:
        f = float(val)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def _clean_date(val: Any) -> str | None:
    if not val:
        return None
    s = str(val).strip()
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        cand = s[:10]
        try:
            date.fromisoformat(cand)
            return cand
        except ValueError:
            return None
    return None


def _to_secid(symbol: str, asset_type: str = "stock") -> tuple[str, str]:
    std = normalize_symbol(symbol, asset_type=asset_type)
    code, exch = std.split(".")
    market = "1" if exch == "SH" else "0"
    return f"{market}.{code}", std


def _to_secucode(symbol: str, asset_type: str = "stock") -> str:
    return normalize_symbol(symbol, asset_type=asset_type)


class EastmoneyClient:
    """Thread-safe Eastmoney HTTP client."""

    def __init__(self, timeout: float = 10.0) -> None:
        self._timeout = timeout
        self._lock = threading.Lock()
        self._client = httpx.Client(
            timeout=timeout,
            headers=_DEFAULT_HEADERS,
            limits=httpx.Limits(max_connections=16, max_keepalive_connections=8),
        )

    def close(self) -> None:
        with self._lock:
            self._client.close()

    def _query_datacenter(
        self,
        *,
        report_name: str,
        columns: str = "ALL",
        filter_expr: str = "",
        sort_columns: str = "",
        sort_types: str = "-1",
        page_size: int = 500,
        max_pages: int = 30,
    ) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for page in range(1, max_pages + 1):
            params: dict[str, Any] = {
                "reportName": report_name,
                "columns": columns,
                "pageNumber": page,
                "pageSize": page_size,
                "source": "WEB",
                "client": "WEB",
            }
            if filter_expr:
                params["filter"] = filter_expr
            if sort_columns:
                params["sortColumns"] = sort_columns
                params["sortTypes"] = sort_types
            try:
                resp = self._client.get(_DATACENTER_URL, params=params)
                resp.raise_for_status()
                payload = resp.json()
            except (httpx.HTTPError, ValueError) as exc:
                raise ProviderRequestError(f"Eastmoney {report_name} failed: {exc}") from exc

            if not isinstance(payload, dict) or not payload.get("success", True):
                if page == 1:
                    msg = payload.get("message") if isinstance(payload, dict) else "invalid response"
                    raise ProviderRequestError(f"Eastmoney {report_name} error: {msg}")
                break

            result = payload.get("result") or {}
            data = result.get("data") or []
            if not data:
                break
            rows.extend(data)
            total_pages = int(result.get("pages") or 1)
            if page >= total_pages:
                break
        return rows

    def fetch_stock_dividends(self, symbols: list[str] | None = None) -> list[dict[str, Any]]:
        """Fetch A-share dividend/bonus/allotment events from Eastmoney RPT_SHAREBONUS_DET."""
        filter_expr = '(EX_DIVIDEND_DATE>="2010-01-01")'
        if symbols and len(symbols) <= 50:
            codes = ",".join(f'"{normalize_symbol(s)}"' for s in symbols)
            filter_expr = f'(SECUCODE in ({codes}))'
        raw = self._query_datacenter(
            report_name="RPT_SHAREBONUS_DET",
            columns="SECUCODE,EX_DIVIDEND_DATE,PRETAX_BONUS_RMB,BONUS_IT_RATIO,ASSIGN_IT_RATIO,RIGHT_ISSUE_RATIO,RIGHT_ISSUE_PRICE",
            filter_expr=filter_expr,
            sort_columns="EX_DIVIDEND_DATE",
            sort_types="-1",
            page_size=500,
            max_pages=40 if not symbols else 5,
        )
        events: list[dict[str, Any]] = []
        for item in raw:
            secucode = str(item.get("SECUCODE") or "").strip().upper()
            ex_date = _clean_date(item.get("EX_DIVIDEND_DATE"))
            if not secucode or not ex_date:
                continue
            div_10 = _clean_num(item.get("PRETAX_BONUS_RMB")) or 0.0
            bonus_10 = _clean_num(item.get("BONUS_IT_RATIO")) or 0.0
            assign_10 = _clean_num(item.get("ASSIGN_IT_RATIO")) or 0.0
            allot_10 = _clean_num(item.get("RIGHT_ISSUE_RATIO")) or 0.0
            allot_px = _clean_num(item.get("RIGHT_ISSUE_PRICE")) or 0.0
            events.append(
                {
                    "symbol": secucode,
                    "trade_date": ex_date,
                    "dividend": max(0.0, div_10 / 10.0),
                    "bonus": max(0.0, (bonus_10 + assign_10) / 10.0),
                    "allot": max(0.0, allot_10 / 10.0),
                    "allot_price": max(0.0, allot_px),
                    "quantity_ratio": 1.0,
                }
            )
        return events

    def fetch_etf_dividends_and_splits(self, symbol: str) -> list[dict[str, Any]]:
        """Fetch ETF dividend and share split/merge events from Eastmoney fund F10 fhsp."""
        std = normalize_symbol(symbol, asset_type="etf")
        code = std.split(".")[0]
        try:
            resp = self._client.get(
                _FUND_FHSP_URL,
                params={"code": code, "pageIndex": 1, "pageSize": 100},
                headers={**_DEFAULT_HEADERS, "Referer": f"https://fundf10.eastmoney.com/fhsp_{code}.html"},
            )
            resp.raise_for_status()
            text = resp.text.strip()
        except httpx.HTTPError as exc:
            raise ProviderRequestError(f"Eastmoney ETF fhsp failed for {std}: {exc}") from exc

        # Parse JSON or var apidata={...}
        data_obj: dict[str, Any] = {}
        if text.startswith("{"):
            data_obj = json.loads(text)
        else:
            m = re.search(r"var\s+\w+\s*=\s*(\{.*\})", text, re.DOTALL)
            if m:
                try:
                    data_obj = json.loads(m.group(1))
                except json.JSONDecodeError:
                    data_obj = {}

        events: list[dict[str, Any]] = []
        # HTML/JSON fallback: parse FH/CF tables if present in content
        content = str(data_obj.get("content") or text)
        # Look for dividend rows: YYYY-MM-DD ... 每份派现金X元
        for row_m in re.finditer(
            r"<tr>.*?(\d{4}-\d{2}-\d{2}).*?(\d{4}-\d{2}-\d{2}).*?每份派现金\s*([0-9.]+)\s*元.*?</tr>",
            content,
            re.DOTALL,
        ):
            ex_date = _clean_date(row_m.group(2))
            div_val = _clean_num(row_m.group(3))
            if ex_date and div_val is not None and div_val > 0:
                events.append(
                    {
                        "symbol": std,
                        "trade_date": ex_date,
                        "dividend": div_val,
                        "bonus": 0.0,
                        "allot": 0.0,
                        "allot_price": 0.0,
                        "quantity_ratio": 1.0,
                    }
                )
        # Look for split/merge rows: 折算/拆分比例 1:X
        for row_m in re.finditer(
            r"<tr>.*?(\d{4}-\d{2}-\d{2}).*?1\s*[:：]\s*([0-9.]+).*?</tr>",
            content,
            re.DOTALL,
        ):
            ex_date = _clean_date(row_m.group(1))
            ratio = _clean_num(row_m.group(2))
            if ex_date and ratio is not None and ratio > 0 and abs(ratio - 1.0) > 1e-6:
                events.append(
                    {
                        "symbol": std,
                        "trade_date": ex_date,
                        "dividend": 0.0,
                        "bonus": ratio - 1.0,
                        "allot": 0.0,
                        "allot_price": 0.0,
                        "quantity_ratio": ratio,
                    }
                )
        return events

    def fetch_announce_dates(self, report_dates: list[str]) -> dict[tuple[str, str], str]:
        """Fetch real `NOTICE_DATE` map `(symbol, period_end) -> announce_date` from Eastmoney."""
        mapping: dict[tuple[str, str], str] = {}
        for rpt in report_dates:
            raw = self._query_datacenter(
                report_name="RPT_LICO_FN_CPD",
                columns="SECUCODE,REPORTDATE,NOTICE_DATE",
                filter_expr=f"(REPORTDATE='{rpt}')",
                page_size=500,
                max_pages=15,
            )
            for item in raw:
                sym = str(item.get("SECUCODE") or "").strip().upper()
                p_end = _clean_date(item.get("REPORTDATE"))
                ann = _clean_date(item.get("NOTICE_DATE"))
                if sym and p_end and ann:
                    mapping[(sym, p_end)] = ann
        return mapping

    def fetch_financial_table_by_period(
        self,
        table: str,
        report_date: str,
        *,
        symbols: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch one quarterly financial table from Eastmoney datacenter."""
        filter_expr = f"(REPORT_DATE='{report_date}')"
        if table == "metrics":
            filter_expr = f"(REPORTDATE='{report_date}')"
        if symbols and len(symbols) <= 50:
            codes = ",".join(f'"{normalize_symbol(s)}"' for s in symbols)
            filter_expr = f"{filter_expr}(SECUCODE in ({codes}))"

        if table == "metrics":
            raw = self._query_datacenter(
                report_name="RPT_LICO_FN_CPD",
                filter_expr=filter_expr,
                page_size=500,
                max_pages=15,
            )
            return [self._map_em_metrics(r) for r in raw if r.get("SECUCODE")]
        if table == "income":
            raw = self._query_datacenter(
                report_name="RPT_DMSK_FN_INCOME",
                filter_expr=filter_expr,
                page_size=500,
                max_pages=15,
            )
            return [self._map_em_income(r) for r in raw if r.get("SECUCODE")]
        if table == "balance_sheet":
            raw = self._query_datacenter(
                report_name="RPT_DMSK_FN_BALANCE",
                filter_expr=filter_expr,
                page_size=500,
                max_pages=15,
            )
            return [self._map_em_balance(r) for r in raw if r.get("SECUCODE")]
        if table == "cash_flow":
            raw = self._query_datacenter(
                report_name="RPT_DMSK_FN_CASHFLOW",
                filter_expr=filter_expr,
                page_size=500,
                max_pages=15,
            )
            return [self._map_em_cashflow(r) for r in raw if r.get("SECUCODE")]
        if table == "shares":
            raw = self._query_datacenter(
                report_name="RPT_DMSK_FN_BALANCE",
                columns="SECUCODE,REPORT_DATE,NOTICE_DATE,SHARE_CAPITAL",
                filter_expr=filter_expr,
                page_size=500,
                max_pages=15,
            )
            return [self._map_em_shares(r) for r in raw if r.get("SECUCODE")]
        raise ValueError(f"Unsupported financial table: {table}")

    def _map_em_metrics(self, r: dict[str, Any]) -> dict[str, Any]:
        return {
            "symbol": str(r.get("SECUCODE", "")).strip().upper(),
            "period_end": _clean_date(r.get("REPORTDATE")),
            "announce_date": _clean_date(r.get("NOTICE_DATE")),
            "eps_basic": _clean_num(r.get("BASIC_EPS")),
            "eps_diluted": _clean_num(r.get("DILUTED_EPS")) or _clean_num(r.get("BASIC_EPS")),
            "bps": _clean_num(r.get("BPS")),
            "ocfps": _clean_num(r.get("MGJYXJJE")),
            "roe": _clean_num(r.get("WEIGHTAVG_ROE")),
            "roe_diluted": _clean_num(r.get("DILUTED_ROE")) or _clean_num(r.get("WEIGHTAVG_ROE")),
            "roa": _clean_num(r.get("ROA")),
            "gross_margin": _clean_num(r.get("XSMLL")),
            "net_margin": _clean_num(r.get("XSJLL")),
            "debt_to_asset_ratio": _clean_num(r.get("ZCFZL")),
            "revenue_yoy": _clean_num(r.get("YSTZ")),
            "net_income_yoy": _clean_num(r.get("SJLTZ")),
            "operating_cash_to_revenue": _clean_num(r.get("JYXJLYYB")),
            "inventory_turnover": _clean_num(r.get("CHZZL")),
        }

    def _map_em_income(self, r: dict[str, Any]) -> dict[str, Any]:
        return {
            "symbol": str(r.get("SECUCODE", "")).strip().upper(),
            "period_end": _clean_date(r.get("REPORT_DATE")),
            "announce_date": _clean_date(r.get("NOTICE_DATE")),
            "revenue": _clean_num(r.get("OPERATE_INCOME")) or _clean_num(r.get("TOTAL_OPERATE_INCOME")),
            "operating_cost": _clean_num(r.get("OPERATE_COST")) or _clean_num(r.get("TOTAL_OPERATE_COST")),
            "operating_profit": _clean_num(r.get("OPERATE_PROFIT")),
            "selling_expense": _clean_num(r.get("SALE_EXPENSE")),
            "admin_expense": _clean_num(r.get("MANAGE_EXPENSE")),
            "rd_expense": _clean_num(r.get("RESEARCH_EXPENSE")),
            "financial_expense": _clean_num(r.get("FINANCE_EXPENSE")),
            "non_operating_income": _clean_num(r.get("NONBUSINESS_INCOME")),
            "non_operating_expense": _clean_num(r.get("NONBUSINESS_EXPENSE")),
            "total_profit": _clean_num(r.get("TOTAL_PROFIT")),
            "income_tax": _clean_num(r.get("INCOME_TAX")),
            "net_income": _clean_num(r.get("NETPROFIT")),
            "net_income_attributable": _clean_num(r.get("PARENT_NETPROFIT")),
            "net_income_deducted": _clean_num(r.get("DEDUCT_PARENT_NETPROFIT")),
            "basic_eps": _clean_num(r.get("BASIC_EPS")),
            "diluted_eps": _clean_num(r.get("DILUTED_EPS")),
        }

    def _map_em_balance(self, r: dict[str, Any]) -> dict[str, Any]:
        return {
            "symbol": str(r.get("SECUCODE", "")).strip().upper(),
            "period_end": _clean_date(r.get("REPORT_DATE")),
            "announce_date": _clean_date(r.get("NOTICE_DATE")),
            "total_assets": _clean_num(r.get("TOTAL_ASSETS")),
            "total_current_assets": _clean_num(r.get("TOTAL_CURRENT_ASSETS")),
            "total_non_current_assets": _clean_num(r.get("TOTAL_NONCURRENT_ASSETS")),
            "cash_and_equivalents": _clean_num(r.get("MONETARYFUNDS")),
            "accounts_receivable": _clean_num(r.get("ACCOUNTS_RECE")),
            "inventory": _clean_num(r.get("INVENTORY")),
            "fixed_assets": _clean_num(r.get("FIXED_ASSET")),
            "intangible_assets": _clean_num(r.get("INTANGIBLE_ASSET")),
            "goodwill": _clean_num(r.get("GOODWILL")),
            "total_liabilities": _clean_num(r.get("TOTAL_LIABILITIES")),
            "total_current_liabilities": _clean_num(r.get("TOTAL_CURRENT_LIAB")),
            "total_non_current_liabilities": _clean_num(r.get("TOTAL_NONCURRENT_LIAB")),
            "short_term_borrowing": _clean_num(r.get("SHORT_LOAN")),
            "long_term_borrowing": _clean_num(r.get("LONG_LOAN")),
            "accounts_payable": _clean_num(r.get("ACCOUNTS_PAYABLE")),
            "total_equity": _clean_num(r.get("TOTAL_EQUITY")),
            "equity_attributable": _clean_num(r.get("TOTAL_PARENT_EQUITY")),
            "retained_earnings": _clean_num(r.get("UNASSIGN_RPOFIT")),
            "minority_interest": _clean_num(r.get("MINORITY_EQUITY")),
        }

    def _map_em_cashflow(self, r: dict[str, Any]) -> dict[str, Any]:
        return {
            "symbol": str(r.get("SECUCODE", "")).strip().upper(),
            "period_end": _clean_date(r.get("REPORT_DATE")),
            "announce_date": _clean_date(r.get("NOTICE_DATE")),
            "net_operating_cash_flow": _clean_num(r.get("NETCASH_OPERATE")),
            "net_investing_cash_flow": _clean_num(r.get("NETCASH_INVEST")),
            "net_financing_cash_flow": _clean_num(r.get("NETCASH_FINANCE")),
            "capex": _clean_num(r.get("CONSTRUCT_LONG_ASSET")),
            "net_cash_change": _clean_num(r.get("CCE_ADD")),
        }

    def _map_em_shares(self, r: dict[str, Any]) -> dict[str, Any]:
        return {
            "symbol": str(r.get("SECUCODE", "")).strip().upper(),
            "period_end": _clean_date(r.get("REPORT_DATE")),
            "announce_date": _clean_date(r.get("NOTICE_DATE")),
            "total_shares": _clean_num(r.get("SHARE_CAPITAL")),
            "float_shares": None,
        }

    def fetch_daily_unadjusted(
        self,
        symbol: str,
        *,
        asset_type: str = "stock",
        beg: str = "20150101",
        end: str = "20500101",
    ) -> list[dict[str, Any]]:
        """Fetch unadjusted daily K-line bars (`fqt=0`) from Eastmoney.

        Eastmoney `klines` volume is in lots (手) and amount is in yuan (元).
        """
        secid, std = _to_secid(symbol, asset_type=asset_type)
        try:
            resp = self._client.get(
                _KLINE_URL,
                params={
                    "secid": secid,
                    "fields1": "f1,f2,f3,f4,f5,f6",
                    "fields2": "f51,f52,f53,f54,f55,f56,f57",
                    "klt": "101",
                    "fqt": "0",
                    "beg": beg,
                    "end": end,
                },
            )
            resp.raise_for_status()
            payload = resp.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise ProviderRequestError(f"Eastmoney daily kline failed for {std}: {exc}") from exc

        data = (payload or {}).get("data") or {}
        klines = data.get("klines") or []
        bars: list[dict[str, Any]] = []
        for line in klines:
            parts = str(line).split(",")
            if len(parts) < 7:
                continue
            dt_str = _clean_date(parts[0])
            o = _clean_num(parts[1])
            c = _clean_num(parts[2])
            h = _clean_num(parts[3])
            l = _clean_num(parts[4])
            vol_lots = _clean_num(parts[5])
            amt_yuan = _clean_num(parts[6])
            if not dt_str or o is None or c is None or h is None or l is None or c <= 0:
                continue
            bars.append(
                {
                    "symbol": std,
                    "date": dt_str,
                    "open": o,
                    "high": h,
                    "low": l,
                    "close": c,
                    "volume": int(vol_lots) if vol_lots is not None else 0,
                    "amount": amt_yuan,
                }
            )
        return bars
