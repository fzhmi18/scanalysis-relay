"""Adjustment factor service with half-up ref_price, limit-check gate, and atomic Parquet cache."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import logging
import threading
import time
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from typing import Any

import httpx
import polars as pl

from ..cache import normalize_unique_symbols
from ..config import VALID_ADJ_DAILY_BAR_SOURCES, parse_daily_bar_sources
from ..schemas import ADJ_FACTOR_COLUMNS
from ..sources.circuit_breaker import SourceCircuitBreaker, run_with_failover
from ..sources.client_sina import SinaClient
from ..sources.client_tencent import TencentClient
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


def _is_permanent_source_error(exc: Exception) -> bool:
    """Return True if `exc` indicates a permanent/protocol rejection (e.g. HTTP 501)."""
    if isinstance(exc, ProviderRequestError):
        if exc.permanent or exc.status_code == 501:
            return True
    if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
        if exc.response.status_code == 501:
            return True
    msg = str(exc).lower()
    if "501" in msg and ("not implemented" in msg or "http 501" in msg or "status 501" in msg or "'501" in msg):
        return True
    return False


def _event_action_matches(raw_ev: dict[str, Any], persisted: dict[str, Any]) -> bool:
    """Return True when corporate action fields of `raw_ev` match the persisted row."""
    dividend = float(raw_ev.get("dividend") or 0.0)
    bonus = float(raw_ev.get("bonus") or 0.0)
    quantity_ratio = float(raw_ev.get("quantity_ratio") or 1.0)
    if quantity_ratio > 0 and abs(quantity_ratio - 1.0) > 1e-6 and bonus == 0.0:
        bonus = quantity_ratio - 1.0
    allot = float(raw_ev.get("allot") or 0.0)
    allot_price = float(raw_ev.get("allot_price") or 0.0)

    p_div = float(persisted.get("dividend") or 0.0)
    p_bonus = float(persisted.get("bonus") or 0.0)
    p_allot = float(persisted.get("allot") or 0.0)
    p_allot_px = float(persisted.get("allot_price") or 0.0)

    return (
        abs(dividend - p_div) <= 1e-4
        and abs(bonus - p_bonus) <= 1e-4
        and abs(allot - p_allot) <= 1e-4
        and abs(allot_price - p_allot_px) <= 1e-2
    )


class _RunBarFetchContext:
    """Thread-safe per-run daily-bar source cooldown, permanent circuit-breaker, and metrics."""

    def __init__(
        self,
        sources: tuple[str, ...],
        *,
        failure_threshold: int = 5,
        cooldown_seconds: float = 60.0,
    ) -> None:
        self._lock = threading.Lock()
        self._failure_threshold = max(1, failure_threshold)
        self._cooldown_seconds = max(1.0, cooldown_seconds)
        self._state: dict[str, dict[str, Any]] = {
            src: {
                "tripped_permanent": False,
                "cooldown_until": 0.0,
                "consec_failures": 0,
                "hits": 0,
                "failures": 0,
                "skips": 0,
            }
            for src in sources
        }

    def can_try(self, source: str) -> bool:
        with self._lock:
            st = self._state.get(source)
            if st is None:
                return False
            if st["tripped_permanent"] or time.monotonic() < st["cooldown_until"]:
                st["skips"] += 1
                return False
            return True

    def is_permanently_tripped(self, source: str) -> bool:
        with self._lock:
            st = self._state.get(source)
            return bool(st and st["tripped_permanent"])

    def record_success(self, source: str) -> None:
        with self._lock:
            st = self._state.get(source)
            if st is not None:
                st["consec_failures"] = 0
                st["hits"] += 1

    def record_failure(self, source: str, exc: Exception) -> None:
        log_permanent = False
        log_cooldown = False
        with self._lock:
            st = self._state.get(source)
            if st is None:
                return
            st["failures"] += 1
            if _is_permanent_source_error(exc):
                if not st["tripped_permanent"]:
                    st["tripped_permanent"] = True
                    log_permanent = True
            else:
                st["consec_failures"] += 1
                if st["consec_failures"] >= self._failure_threshold:
                    now = time.monotonic()
                    if now >= st["cooldown_until"]:
                        st["cooldown_until"] = now + self._cooldown_seconds
                        st["consec_failures"] = 0
                        log_cooldown = True
        if log_permanent:
            logger.warning(
                "Daily bar source '%s' returned permanent error (%s); "
                "circuit-breaking for remainder of this run",
                source,
                exc,
            )
        elif log_cooldown:
            logger.warning(
                "Daily bar source '%s' hit %d consecutive failures; "
                "cooling down %.0fs across all workers",
                source,
                self._failure_threshold,
                self._cooldown_seconds,
            )

    def format_stats(self) -> str:
        with self._lock:
            hits = {k: v["hits"] for k, v in self._state.items() if v["hits"] > 0}
            skips = {k: v["skips"] for k, v in self._state.items() if v["skips"] > 0}
            tripped = [k for k, v in self._state.items() if v["tripped_permanent"]]
        parts = [f"hits={hits}", f"skipped={skips}"]
        if tripped:
            parts.append(f"tripped={tripped}")
        return " ".join(parts)


class AdjFactorService:
    """Manages pre-collected stock and ETF adjustment factor caches and queries."""

    def __init__(
        self,
        store: AtomicParquetStore,
        tdx_client: TdxClient,
        eastmoney_client: EastmoneyClient,
        breaker: SourceCircuitBreaker,
        *,
        tencent_client: TencentClient | None = None,
        sina_client: SinaClient | None = None,
        daily_bar_sources: str | tuple[str, ...] | list[str] | None = None,
        max_workers: int = 5,
        request_delay_seconds: float = 0.03,
        max_etf_failure_ratio: float = 0.30,
    ) -> None:
        self._store = store
        self._tdx = tdx_client
        self._em = eastmoney_client
        self._tencent = tencent_client
        self._sina = sina_client
        self._breaker = breaker
        if daily_bar_sources is None:
            self._daily_bar_sources: tuple[str, ...] = VALID_ADJ_DAILY_BAR_SOURCES
        elif isinstance(daily_bar_sources, str):
            self._daily_bar_sources = parse_daily_bar_sources(daily_bar_sources)
        else:
            self._daily_bar_sources = parse_daily_bar_sources(",".join(daily_bar_sources))
        self._max_workers = max(1, min(6, max_workers))
        self._request_delay_seconds = max(0.0, request_delay_seconds)
        self._max_etf_failure_ratio = max(0.0, min(1.0, max_etf_failure_ratio))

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
        force: bool = False,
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
            min_symbol_ratio=0.50,
            min_row_ratio=0.50,
            force=force,
        )

    def refresh_stock(
        self,
        symbols: list[str],
        daily_lookup: dict[tuple[str, str], tuple[float, float | None]] | None = None,
        *,
        force: bool = False,
    ) -> PublishResult:
        """Collect stock adj_factors via primary (TDX xdxr) + backup (Eastmoney) and publish."""
        norm_symbols = normalize_unique_symbols(symbols, asset_type="stock")
        t0 = time.monotonic()
        logger.info(
            "Starting adj_factors_stock refresh for %d symbols (force=%s, bar_sources=%s)",
            len(norm_symbols),
            force,
            ",".join(self._daily_bar_sources),
        )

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
                force=force,
            )

        def _fetch_em() -> list[dict[str, Any]]:
            raw_events = self._em.fetch_stock_dividends(norm_symbols if len(norm_symbols) <= 50 else None)
            req_set = set(norm_symbols)
            filtered = [e for e in raw_events if e["symbol"] in req_set]
            return self._build_events_from_raw(
                filtered,
                asset_type="stock",
                daily_lookup=daily_lookup,
                force=force,
            )

        src, events = run_with_failover(
            task="adj_factor_stock",
            primary_name="tdx_xdxr",
            primary_fn=_fetch_tdx,
            backup_name="eastmoney_dividend",
            backup_fn=_fetch_em,
            breaker=self._breaker,
            is_valid_fn=lambda rows: len(rows) > 0,
        )
        res = self.publish_events(events, asset_type="stock", source=src, force=force)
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
        *,
        force: bool = False,
    ) -> PublishResult:
        """Collect ETF adj_factors via primary (Eastmoney fund fhsp) + backup (TDX xdxr) and publish."""
        norm_symbols = normalize_unique_symbols(symbols, asset_type="etf")
        t0 = time.monotonic()
        logger.info(
            "Starting adj_factors_etf refresh for %d symbols (force=%s, bar_sources=%s)",
            len(norm_symbols),
            force,
            ",".join(self._daily_bar_sources),
        )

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
            failure_ratio = failed / total
            if failed > 0 and (failed >= total or failure_ratio > self._max_etf_failure_ratio):
                raise ProviderRequestError(
                    f"Eastmoney ETF fhsp failure rate too high: {failed}/{total} "
                    f"({failure_ratio:.1%} > {self._max_etf_failure_ratio:.0%})"
                )
            return self._build_events_from_raw(
                raw,
                asset_type="etf",
                daily_lookup=daily_lookup,
                force=force,
            )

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
                force=force,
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
        res = self.publish_events(events, asset_type="etf", source=src, force=force)
        logger.info(
            "Completed adj_factors_etf refresh in %.1fs: source=%s rows=%d symbols=%d",
            time.monotonic() - t0,
            res.source,
            res.row_count,
            res.symbol_count,
        )
        return res

    def _load_existing_events(self, asset_type: str) -> dict[tuple[str, str], dict[str, Any]]:
        """Load persisted `(symbol, trade_date) -> event` map from existing Parquet cache."""
        df = self._store.load_df_or_none(_dataset_name(asset_type))
        if df is None or df.is_empty():
            return {}
        required = {"symbol", "trade_date", "ex_factor", "prev_close"}
        if not required.issubset(set(df.columns)):
            return {}
        existing: dict[tuple[str, str], dict[str, Any]] = {}
        for row in df.iter_rows(named=True):
            sym = row.get("symbol")
            td = row.get("trade_date")
            prev_close = row.get("prev_close")
            ex_factor = row.get("ex_factor")
            if (
                sym
                and td
                and prev_close is not None
                and prev_close > 0.0
                and ex_factor is not None
                and ex_factor > 0.0
            ):
                existing[(str(sym), str(td))] = {
                    "symbol": str(sym),
                    "trade_date": str(td),
                    "ex_factor": float(ex_factor),
                    "dividend": float(row["dividend"]) if row.get("dividend") is not None else 0.0,
                    "bonus": float(row["bonus"]) if row.get("bonus") is not None else 0.0,
                    "allot": float(row["allot"]) if row.get("allot") is not None else 0.0,
                    "allot_price": float(row["allot_price"]) if row.get("allot_price") is not None else 0.0,
                    "prev_close": float(prev_close),
                }
        return existing

    def _load_daily_cache_lookup(
        self,
        asset_type: str,
        needed_pairs: set[tuple[str, str]],
    ) -> dict[tuple[str, str], tuple[float, float | None]]:
        """Extract `(prev_close, ex_close)` from local `daily_{asset_type}` Parquet cache if ready."""
        dataset = f"daily_{asset_type}"
        if not needed_pairs or not self._store.is_ready(dataset):
            return {}
        try:
            df = self._store.load_df(dataset)
        except Exception as exc:  # noqa: BLE001
            logger.warning("Failed to load local %s cache for adj_factor lookup: %s", dataset, exc)
            return {}
        if df.is_empty():
            return {}

        needed_syms = sorted({sym for sym, _ in needed_pairs})
        sub = (
            df.filter(pl.col("symbol").is_in(needed_syms))
            .sort(["symbol", "date"])
            .with_columns(pl.col("close").shift(1).over("symbol").alias("prev_close"))
        )
        out: dict[tuple[str, str], tuple[float, float | None]] = {}
        for sym, dt_str, close_px, prev_px in sub.select(
            ["symbol", "date", "close", "prev_close"]
        ).iter_rows():
            if (sym, dt_str) in needed_pairs and prev_px is not None and prev_px > 0:
                ex_c = float(close_px) if close_px is not None and close_px > 0 else None
                out[(sym, dt_str)] = (float(prev_px), ex_c)
        return out

    def _fetch_bars_from_source(
        self,
        source: str,
        sym: str,
        *,
        asset_type: str,
        beg: str,
        end: str,
        tdx_pages: int,
        tdx_page_size: int,
        sina_datalen: int,
    ) -> list[dict[str, Any]]:
        if source == "tdx":
            fn = getattr(self._tdx, "fetch_daily_unadjusted", None)
            if not callable(fn):
                return []
            try:
                return fn(
                    sym,
                    asset_type=asset_type,
                    beg=beg,
                    max_pages=tdx_pages,
                    page_size=tdx_page_size,
                )
            except TypeError:
                return fn(sym, asset_type=asset_type, beg=beg)

        if source == "sina":
            if self._sina is None:
                return []
            fn = getattr(self._sina, "fetch_daily_unadjusted", None)
            if not callable(fn):
                return []
            try:
                return fn(sym, asset_type=asset_type, datalen=sina_datalen)
            except TypeError:
                return fn(sym, asset_type=asset_type)

        if source == "eastmoney":
            fn = getattr(self._em, "fetch_daily_unadjusted", None)
            if not callable(fn):
                return []
            last_exc: Exception | None = None
            for attempt in range(2):
                if self._request_delay_seconds > 0:
                    time.sleep(self._request_delay_seconds * (1 + attempt))
                try:
                    bars = fn(sym, asset_type=asset_type, beg=beg, end=end)
                    if bars:
                        return bars
                    return []
                except Exception as exc:  # noqa: BLE001
                    last_exc = exc
                    if _is_permanent_source_error(exc):
                        raise
                    if attempt == 0:
                        time.sleep(0.3)
            if last_exc is not None:
                raise last_exc
            return []

        if source == "tencent":
            if self._tencent is None:
                return []
            fn = getattr(self._tencent, "fetch_daily_unadjusted", None)
            if not callable(fn):
                return []
            return fn(sym, asset_type=asset_type, beg=beg, end=end)

        return []

    def _fetch_bars_with_fallback(
        self,
        sym: str,
        bounds: tuple[date, date],
        asset_type: str,
        ctx: _RunBarFetchContext | None = None,
    ) -> list[dict[str, Any]]:
        """Fetch unadjusted daily bars using configured priority with shared cooldown & 501 breaker."""
        run_ctx = ctx or _RunBarFetchContext(self._daily_bar_sources)
        beg_dt = bounds[0] - timedelta(days=14)
        end_dt = bounds[1] + timedelta(days=3)
        beg = beg_dt.strftime("%Y%m%d")
        end = end_dt.strftime("%Y%m%d")

        days_ago = max(1, (date.today() - beg_dt).days)
        est_trading_days = max(20, int(days_ago * 0.72) + 30)
        tdx_pages = max(1, min(15, (est_trading_days + 799) // 800))
        tdx_page_size = min(800, max(30, est_trading_days)) if tdx_pages == 1 else 800
        sina_datalen = min(10000, max(60, est_trading_days + 20))

        last_exc: Exception | None = None
        for source in self._daily_bar_sources:
            if source == "sina" and self._sina is None:
                continue
            if source == "tencent" and self._tencent is None:
                continue
            if not run_ctx.can_try(source):
                continue
            try:
                bars = self._fetch_bars_from_source(
                    source,
                    sym,
                    asset_type=asset_type,
                    beg=beg,
                    end=end,
                    tdx_pages=tdx_pages,
                    tdx_page_size=tdx_page_size,
                    sina_datalen=sina_datalen,
                )
                if bars:
                    run_ctx.record_success(source)
                    return bars
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                run_ctx.record_failure(source, exc)

        if last_exc is not None:
            raise last_exc
        return []

    def _build_events_from_raw(
        self,
        raw_events: list[dict[str, Any]],
        *,
        asset_type: str,
        daily_lookup: dict[tuple[str, str], tuple[float, float | None]] | None = None,
        force: bool = False,
    ) -> list[dict[str, Any]]:
        """Enrich raw events with prev_close/ex_close from daily bars and apply quality gate.

        Resolution order:
        1. Persisted `adj_factors_{asset_type}` Parquet cache (reuses historical prev_close/ex_factor when `force=False`)
        2. Caller-supplied `daily_lookup`
        3. Local `daily_{asset_type}` Parquet cache (when ready)
        4. Bounded-concurrency remote fetch following `self._daily_bar_sources` (default: TDX -> Sina -> Eastmoney -> Tencent)
        """
        if not raw_events:
            return []

        lookup: dict[tuple[str, str], tuple[float, float | None]] = dict(daily_lookup or {})
        reused_events: dict[tuple[str, str], dict[str, Any]] = {}
        reused_prev_close_count = 0

        if not force:
            existing_events = self._load_existing_events(asset_type)
            if existing_events:
                for ev in raw_events:
                    key = (ev["symbol"], ev["trade_date"])
                    persisted = existing_events.get(key)
                    if persisted is None:
                        continue
                    if _event_action_matches(ev, persisted):
                        reused_events[key] = persisted
                    elif key not in lookup:
                        # Corporate action changed slightly, but historical prev_close is fixed
                        lookup[key] = (persisted["prev_close"], None)
                        reused_prev_close_count += 1

        missing_pairs = {
            (ev["symbol"], ev["trade_date"])
            for ev in raw_events
            if (ev["symbol"], ev["trade_date"]) not in reused_events
            and (ev["symbol"], ev["trade_date"]) not in lookup
        }
        cache_hit_count = 0
        if missing_pairs:
            cache_hits = self._load_daily_cache_lookup(asset_type, missing_pairs)
            if cache_hits:
                cache_hit_count = len(cache_hits)
                lookup.update(cache_hits)

        # Determine only those symbols that actually have events needing remote daily bar lookup
        date_bounds_by_sym: dict[str, tuple[date, date]] = {}
        for ev in raw_events:
            sym = ev["symbol"]
            td = ev["trade_date"]
            key = (sym, td)
            if key in reused_events or key in lookup:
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

        logger.info(
            "AdjFactor enrichment plan (%s, force=%s): raw=%d, reused_existing=%d, "
            "reused_prev_close=%d, daily_cache_hit=%d, remote_symbols=%d",
            asset_type,
            force,
            len(raw_events),
            len(reused_events),
            reused_prev_close_count,
            cache_hit_count,
            len(date_bounds_by_sym),
        )

        per_symbol_bars: dict[str, list[dict[str, Any]]] = {}
        if date_bounds_by_sym:
            t_bars = time.monotonic()
            total_syms = len(date_bounds_by_sym)
            worker_count = min(3, self._max_workers)
            run_ctx = _RunBarFetchContext(self._daily_bar_sources)
            logger.info(
                "Fetching daily prev_close/ex_close bars (%s) for %d symbols with missing events "
                "(workers=%d, sources=%s)",
                asset_type,
                total_syms,
                worker_count,
                ",".join(self._daily_bar_sources),
            )

            completed = 0
            failed = 0
            with ThreadPoolExecutor(max_workers=worker_count) as pool:
                future_map = {
                    pool.submit(self._fetch_bars_with_fallback, sym, bounds, asset_type, run_ctx): sym
                    for sym, bounds in date_bounds_by_sym.items()
                }
                for fut in as_completed(future_map):
                    sym = future_map[fut]
                    completed += 1
                    try:
                        per_symbol_bars[sym] = fut.result()
                    except Exception as exc:  # noqa: BLE001
                        failed += 1
                        per_symbol_bars[sym] = []
                        logger.warning("Daily bars fetch skipped for %s (%s): %s", sym, asset_type, exc)
                    if completed % 200 == 0 or completed == total_syms:
                        logger.info(
                            "AdjFactor daily-bar enrichment (%s): %d/%d symbols (%s, failed=%d, elapsed=%.1fs)",
                            asset_type,
                            completed,
                            total_syms,
                            run_ctx.format_stats(),
                            failed,
                            time.monotonic() - t_bars,
                        )

        out: list[dict[str, Any]] = []
        for ev in raw_events:
            sym = ev["symbol"]
            td = ev["trade_date"]
            key = (sym, td)
            if key in reused_events:
                out.append(reused_events[key])
                continue
            prev_close: float | None = None
            ex_close: float | None = None
            if key in lookup:
                prev_close, ex_close = lookup[key]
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
