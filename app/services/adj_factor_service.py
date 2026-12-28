"""Adjustment factor service with half-up ref_price, limit-check gate, and atomic Parquet cache."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import logging
import time
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from typing import Any

import polars as pl

from ..cache import normalize_unique_symbols
from ..schemas import ADJ_FACTOR_COLUMNS
from ..sources.circuit_breaker import SourceCircuitBreaker, run_with_failover
from ..sources.eastmoney_client import EastmoneyClient
from ..sources.errors import ProviderRequestError
from ..sources.tdx_client import TdxClient
from ..storage.atomic_parquet import AtomicParquetStore, PublishResult, df_to_json_rows

logger = logging.getLogger(__name__)


def round_half_up(value: float, decimals: int = 2) -> float:
    """Exchange-standard half-up rounding."""
    quant = Decimal("10") ** (-decimals)
    return float(Decimal(str(value)).quantize(quant, rounding=ROUND_HALF_UP))


def limit_pct_with_tolerance(symbol: str, asset_type: str) -> float:
    """Return max allowed |adj_return| = board_limit + 2% tolerance."""
    if asset_type == "etf":
        # Compatible with both 10% main-board ETFs and 20% STAR/ChiNext ETFs
        return 0.22
    code = symbol.split(".", 1)[0]
    if code.startswith(("300", "301", "688", "689")):
        return 0.22
    if code.startswith(("43", "83", "87", "92")):
        return 0.32
    return 0.12


def compute_ex_factor_event(
    *,
    symbol: str,
    trade_date: str,
    prev_close: float,
    dividend: float = 0.0,
    bonus: float = 0.0,
    allot: float = 0.0,
    allot_price: float = 0.0,
    quantity_ratio: float = 1.0,
    ex_close: float | None = None,
    asset_type: str = "stock",
) -> dict[str, Any] | None:
    """Compute a single ex-dividend/split event and run the limit-up/down self-check gate.

    Returns None if the event is invalid, no-op (ex_factor == 1.0), or fails the limit-check gate.
    """
    if prev_close <= 0.0:
        return None
    eff_bonus = bonus
    if quantity_ratio > 0 and abs(quantity_ratio - 1.0) > 1e-6 and eff_bonus == 0.0:
        eff_bonus = quantity_ratio - 1.0

    denom = 1.0 + eff_bonus + allot
    if denom <= 0.0:
        return None

    raw_ref = (prev_close - dividend + allot * allot_price) / denom
    if raw_ref <= 0.0:
        return None

    decimals = 3 if asset_type == "etf" else 2
    ref_price = round_half_up(raw_ref, decimals=decimals)
    if ref_price <= 0.0:
        return None

    ex_factor = prev_close / ref_price
    if abs(ex_factor - 1.0) < 1e-8 and dividend == 0.0 and eff_bonus == 0.0 and allot == 0.0:
        return None

    if ex_close is not None and ex_close > 0.0:
        adj_ret = abs(ex_close / ref_price - 1.0)
        max_allowed = limit_pct_with_tolerance(symbol, asset_type)
        if adj_ret > max_allowed:
            logger.warning(
                "AdjFactor limit-check rejected outlier event: symbol=%s date=%s "
                "prev_close=%.4f ref_price=%.4f ex_close=%.4f adj_ret=%.4f > %.4f",
                symbol,
                trade_date,
                prev_close,
                ref_price,
                ex_close,
                adj_ret,
                max_allowed,
            )
            return None

    return {
        "symbol": symbol,
        "trade_date": trade_date,
        "ex_factor": round(ex_factor, 8),
        "dividend": round(dividend, 6) if dividend is not None else None,
        "bonus": round(eff_bonus, 6) if eff_bonus is not None else None,
        "allot": round(allot, 6) if allot is not None else None,
        "allot_price": round(allot_price, 4) if allot_price is not None else None,
        "prev_close": round(prev_close, 4),
    }


def _dataset_name(asset_type: str) -> str:
    return "adj_factors_etf" if asset_type == "etf" else "adj_factors_stock"


class AdjFactorService:
    """Manages pre-collected stock and ETF adjustment factor caches and queries."""

    def __init__(
        self,
        store: AtomicParquetStore,
        tdx_client: TdxClient,
        eastmoney_client: EastmoneyClient,
        breaker: SourceCircuitBreaker,
        *,
        max_workers: int = 5,
        request_delay_seconds: float = 0.03,
    ) -> None:
        self._store = store
        self._tdx = tdx_client
        self._em = eastmoney_client
        self._breaker = breaker
        self._max_workers = max(1, min(6, max_workers))
        self._request_delay_seconds = max(0.0, request_delay_seconds)

    def is_ready(self, asset_type: str = "stock") -> bool:
        return self._store.is_ready(_dataset_name(asset_type))

    def query(
        self,
        *,
        symbols: list[str],
        start_date: date | None,
        end_date: date | None,
        asset_type: str = "stock",
    ) -> dict[str, Any]:
        """Query pre-collected adjustment factors. Raises CacheNotReadyError if cache is not initialized."""
        df = self._store.load_df(_dataset_name(asset_type))
        norm_symbols = normalize_unique_symbols(symbols, asset_type=asset_type)
        if not norm_symbols:
            return {"columns": list(ADJ_FACTOR_COLUMNS), "rows": []}

        # Strict symbol filter: never return unrequested symbols
        filtered = df.filter(pl.col("symbol").is_in(norm_symbols))
        if start_date is not None:
            filtered = filtered.filter(pl.col("trade_date") >= start_date.isoformat())
        if end_date is not None:
            filtered = filtered.filter(pl.col("trade_date") <= end_date.isoformat())
        if not filtered.is_empty():
            filtered = filtered.sort(["symbol", "trade_date"])
        return {
            "columns": list(ADJ_FACTOR_COLUMNS),
            "rows": df_to_json_rows(filtered, ADJ_FACTOR_COLUMNS),
        }

    def publish_events(
        self,
        events: list[dict[str, Any]],
        *,
        asset_type: str,
        source: str,
        allow_empty: bool = False,
    ) -> PublishResult:
        """Normalize, deduplicate, and atomically publish adj_factor events."""
        schema = {
            "symbol": pl.String,
            "trade_date": pl.String,
            "ex_factor": pl.Float64,
            "dividend": pl.Float64,
            "bonus": pl.Float64,
            "allot": pl.Float64,
            "allot_price": pl.Float64,
            "prev_close": pl.Float64,
        }
        if not events:
            df = pl.DataFrame(schema=schema)
        else:
            df = pl.DataFrame(events, schema=schema)
            df = df.unique(subset=["symbol", "trade_date"], keep="last").sort(["symbol", "trade_date"])
        return self._store.publish(
            _dataset_name(asset_type),
            df,
            source=source,
            allow_empty=allow_empty,
            min_symbol_ratio=0.75,
        )

    def refresh_stock(
        self,
        symbols: list[str],
        daily_lookup: dict[tuple[str, str], tuple[float, float | None]] | None = None,
    ) -> PublishResult:
        """Collect stock adj_factors via primary (TDX xdxr) + backup (Eastmoney) and publish."""
        norm_symbols = normalize_unique_symbols(symbols, asset_type="stock")
        t0 = time.monotonic()
        logger.info("Starting adj_factors_stock refresh for %d symbols", len(norm_symbols))

        def _fetch_tdx() -> list[dict[str, Any]]:
            raw_events = self._tdx.fetch_xdxr_batch(norm_symbols, asset_type="stock")
            return self._build_events_from_raw(
                [
                    {
                        "symbol": e.symbol,
                        "trade_date": e.trade_date,
                        "dividend": e.dividend,
                        "bonus": e.bonus,
                        "allot": e.allot,
                        "allot_price": e.allot_price,
                        "quantity_ratio": 1.0,
                    }
                    for e in raw_events
                ],
                asset_type="stock",
                daily_lookup=daily_lookup,
            )

        def _fetch_em() -> list[dict[str, Any]]:
            raw_events = self._em.fetch_stock_dividends(norm_symbols if len(norm_symbols) <= 50 else None)
            req_set = set(norm_symbols)
            filtered = [e for e in raw_events if e["symbol"] in req_set]
            return self._build_events_from_raw(filtered, asset_type="stock", daily_lookup=daily_lookup)

        src, events = run_with_failover(
            task="adj_factor_stock",
            primary_name="tdx_xdxr",
            primary_fn=_fetch_tdx,
            backup_name="eastmoney_dividend",
            backup_fn=_fetch_em,
            breaker=self._breaker,
            is_valid_fn=lambda rows: len(rows) > 0,
        )
        res = self.publish_events(events, asset_type="stock", source=src)
        logger.info(
            "Completed adj_factors_stock refresh in %.1fs: source=%s rows=%d symbols=%d",
            time.monotonic() - t0,
            res.source,
            res.row_count,
            res.symbol_count,
        )
        return res

    def refresh_etf(
        self,
        symbols: list[str],
        daily_lookup: dict[tuple[str, str], tuple[float, float | None]] | None = None,
    ) -> PublishResult:
        """Collect ETF adj_factors via primary (Eastmoney fund fhsp) + backup (TDX xdxr) and publish."""
        norm_symbols = normalize_unique_symbols(symbols, asset_type="etf")
        t0 = time.monotonic()
        logger.info("Starting adj_factors_etf refresh for %d symbols", len(norm_symbols))

        def _fetch_one_etf_em(sym: str) -> list[dict[str, Any]]:
            if self._request_delay_seconds > 0:
                time.sleep(self._request_delay_seconds)
            return self._em.fetch_etf_dividends_and_splits(sym)

        def _fetch_em() -> list[dict[str, Any]]:
            raw: list[dict[str, Any]] = []
            failed = 0
            completed = 0
            total = len(norm_symbols)
            if total == 0:
                return []
            with ThreadPoolExecutor(max_workers=self._max_workers) as pool:
                future_map = {pool.submit(_fetch_one_etf_em, sym): sym for sym in norm_symbols}
                for fut in as_completed(future_map):
                    sym = future_map[fut]
                    completed += 1
                    try:
                        raw.extend(fut.result())
                    except Exception as exc:  # noqa: BLE001
                        failed += 1
                        logger.warning("Eastmoney ETF fhsp skipped for %s: %s", sym, exc)
                    if completed % 200 == 0 or completed == total:
                        logger.info(
                            "ETF fhsp progress: %d/%d symbols (events=%d, failed=%d, elapsed=%.1fs)",
                            completed,
                            total,
                            len(raw),
                            failed,
                            time.monotonic() - t0,
                        )
            if failed > 0 and failed >= total and not raw:
                raise ProviderRequestError(f"All {total} Eastmoney ETF fhsp requests failed")
            return self._build_events_from_raw(raw, asset_type="etf", daily_lookup=daily_lookup)

        def _fetch_tdx() -> list[dict[str, Any]]:
            raw_events = self._tdx.fetch_xdxr_batch(norm_symbols, asset_type="etf")
            return self._build_events_from_raw(
                [
                    {
                        "symbol": e.symbol,
                        "trade_date": e.trade_date,
                        "dividend": e.dividend,
                        "bonus": e.bonus,
                        "allot": e.allot,
                        "allot_price": e.allot_price,
                        "quantity_ratio": 1.0,
                    }
                    for e in raw_events
                ],
                asset_type="etf",
                daily_lookup=daily_lookup,
            )

        src, events = run_with_failover(
            task="adj_factor_etf",
            primary_name="eastmoney_etf_fhsp",
            primary_fn=_fetch_em,
            backup_name="tdx_xdxr_etf",
            backup_fn=_fetch_tdx,
            breaker=self._breaker,
            is_valid_fn=lambda rows: len(rows) > 0,
        )
        res = self.publish_events(events, asset_type="etf", source=src)
        logger.info(
            "Completed adj_factors_etf refresh in %.1fs: source=%s rows=%d symbols=%d",
            time.monotonic() - t0,
            res.source,
            res.row_count,
            res.symbol_count,
        )
        return res

    def _build_events_from_raw(
        self,
        raw_events: list[dict[str, Any]],
        *,
        asset_type: str,
        daily_lookup: dict[tuple[str, str], tuple[float, float | None]] | None = None,
    ) -> list[dict[str, Any]]:
        """Enrich raw events with prev_close/ex_close from daily bars and apply quality gate.

        Only fetches unadjusted daily bars for symbols that actually have dividend/split events
        missing from `daily_lookup`, using bounded concurrency and gentle throttling.
        """
        if not raw_events:
            return []

        lookup = daily_lookup or {}
        # Determine only those symbols that actually have events needing daily bar lookup
        date_bounds_by_sym: dict[str, tuple[date, date]] = {}
        for ev in raw_events:
            sym = ev["symbol"]
            td = ev["trade_date"]
            if (sym, td) in lookup:
                continue
            try:
                ev_dt = date.fromisoformat(td)
            except ValueError:
                continue
            prev_bounds = date_bounds_by_sym.get(sym)
            if prev_bounds is None:
                date_bounds_by_sym[sym] = (ev_dt, ev_dt)
            else:
                date_bounds_by_sym[sym] = (min(prev_bounds[0], ev_dt), max(prev_bounds[1], ev_dt))

        per_symbol_bars: dict[str, list[dict[str, Any]]] = {}
        if date_bounds_by_sym:
            t_bars = time.monotonic()
            total_syms = len(date_bounds_by_sym)
            logger.info(
                "Fetching daily prev_close/ex_close bars (%s) for %d symbols with events",
                asset_type,
                total_syms,
            )

            def _fetch_bars(sym: str, bounds: tuple[date, date]) -> tuple[str, list[dict[str, Any]]]:
                if self._request_delay_seconds > 0:
                    time.sleep(self._request_delay_seconds)
                beg = (bounds[0] - timedelta(days=20)).strftime("%Y%m%d")
                end = (bounds[1] + timedelta(days=7)).strftime("%Y%m%d")
                bars = self._em.fetch_daily_unadjusted(sym, asset_type=asset_type, beg=beg, end=end)
                return sym, bars

            completed = 0
            failed = 0
            with ThreadPoolExecutor(max_workers=self._max_workers) as pool:
                future_map = {
                    pool.submit(_fetch_bars, sym, bounds): sym
                    for sym, bounds in date_bounds_by_sym.items()
                }
                for fut in as_completed(future_map):
                    sym = future_map[fut]
                    completed += 1
                    try:
                        _, bars = fut.result()
                        per_symbol_bars[sym] = bars
                    except Exception as exc:  # noqa: BLE001
                        failed += 1
                        per_symbol_bars[sym] = []
                        logger.warning("Daily bars fetch skipped for %s (%s): %s", sym, asset_type, exc)
                    if completed % 200 == 0 or completed == total_syms:
                        logger.info(
                            "AdjFactor daily-bar enrichment (%s): %d/%d symbols (failed=%d, elapsed=%.1fs)",
                            asset_type,
                            completed,
                            total_syms,
                            failed,
                            time.monotonic() - t_bars,
                        )

        out: list[dict[str, Any]] = []
        for ev in raw_events:
            sym = ev["symbol"]
            td = ev["trade_date"]
            prev_close: float | None = None
            ex_close: float | None = None
            if (sym, td) in lookup:
                prev_close, ex_close = lookup[(sym, td)]
            else:
                bars = per_symbol_bars.get(sym) or []
                for idx, b in enumerate(bars):
                    if b["date"] == td:
                        ex_close = b["close"]
                        if idx > 0:
                            prev_close = bars[idx - 1]["close"]
                        break
                    if b["date"] > td and idx > 0 and prev_close is None:
                        prev_close = bars[idx - 1]["close"]
                        break

            if prev_close is None or prev_close <= 0.0:
                continue
            computed = compute_ex_factor_event(
                symbol=sym,
                trade_date=td,
                prev_close=prev_close,
                dividend=float(ev.get("dividend") or 0.0),
                bonus=float(ev.get("bonus") or 0.0),
                allot=float(ev.get("allot") or 0.0),
                allot_price=float(ev.get("allot_price") or 0.0),
                quantity_ratio=float(ev.get("quantity_ratio") or 1.0),
                ex_close=ex_close,
                asset_type=asset_type,
            )
            if computed is not None:
                out.append(computed)
        return out
