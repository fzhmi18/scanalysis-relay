"""Thread-safe in-memory TTL caches with single-flight coalescing for market data."""
from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from typing import Any

from .sources.errors import ProviderRequestError
from .sources.symbols import normalize_symbol

logger = logging.getLogger(__name__)

_BJ_TZ = timezone(timedelta(hours=8))
_MISSING = object()
_MINUTE_FETCH_MAX_WORKERS = 4


def to_beijing_naive(value: datetime | date | None, *, is_end: bool = False) -> datetime | None:
    """Convert datetime/date to naive Beijing datetime."""
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(_BJ_TZ).replace(tzinfo=None)
        return value
    if is_end:
        return datetime(value.year, value.month, value.day, 23, 59, 59)
    return datetime(value.year, value.month, value.day, 0, 0, 0)


def format_beijing_iso(dt: datetime) -> str:
    """Format a datetime as naive Beijing ISO string YYYY-MM-DDTHH:MM:SS."""
    naive = to_beijing_naive(dt)
    assert naive is not None
    return naive.strftime("%Y-%m-%dT%H:%M:%S")


def normalize_unique_symbols(symbols: list[str], asset_type: str = "stock") -> list[str]:
    """Normalize and deduplicate symbols while preserving input order."""
    out: list[str] = []
    seen: set[str] = set()
    for raw in symbols:
        try:
            std = normalize_symbol(raw, asset_type=asset_type)
        except ValueError as exc:
            logger.warning("Skipping invalid symbol %r: %s", raw, exc)
            continue
        if std not in seen:
            seen.add(std)
            out.append(std)
    return out


class Depth5Cache:
    """Per-symbol TTL cache with single-flight batch coalescing for 5-level order books."""

    def __init__(self, ttl_seconds: float = 3.0) -> None:
        self._ttl = max(0.0, ttl_seconds)
        self._lock = threading.Lock()
        self._cache: dict[str, tuple[float, Any]] = {}
        self._in_flight: dict[str, Future[dict | None]] = {}

    def size(self) -> int:
        now = time.monotonic()
        with self._lock:
            expired = [k for k, (exp, _) in self._cache.items() if exp <= now]
            for k in expired:
                del self._cache[k]
            return len(self._cache)

    def clear(self) -> None:
        with self._lock:
            self._cache.clear()

    def get_or_fetch(
        self,
        symbols: list[str],
        fetcher: Callable[[list[str]], dict[str, dict]],
        asset_type: str = "stock",
    ) -> dict[str, dict]:
        """Fetch depth5 for `symbols`, querying upstream only for cache-missed symbols."""
        norm_symbols = normalize_unique_symbols(symbols, asset_type=asset_type)
        if not norm_symbols:
            return {}

        now = time.monotonic()
        hits: dict[str, Any] = {}
        wait_futures: dict[str, Future[dict | None]] = {}
        own_futures: dict[str, Future[dict | None]] = {}
        to_fetch: list[str] = []

        with self._lock:
            for sym in norm_symbols:
                if self._ttl > 0:
                    entry = self._cache.get(sym)
                    if entry is not None:
                        exp, val = entry
                        if now < exp:
                            hits[sym] = val
                            continue
                        del self._cache[sym]

                existing_fut = self._in_flight.get(sym)
                if existing_fut is not None:
                    wait_futures[sym] = existing_fut
                else:
                    fut: Future[dict | None] = Future()
                    self._in_flight[sym] = fut
                    own_futures[sym] = fut
                    to_fetch.append(sym)

        if to_fetch:
            try:
                fetched = fetcher(to_fetch)
            except Exception as exc:
                with self._lock:
                    for sym in to_fetch:
                        self._in_flight.pop(sym, None)
                        own_futures[sym].set_exception(exc)
                raise

            exp_at = time.monotonic() + self._ttl
            with self._lock:
                for sym in to_fetch:
                    book = fetched.get(sym)
                    if self._ttl > 0:
                        self._cache[sym] = (exp_at, book if book is not None else _MISSING)
                    self._in_flight.pop(sym, None)
                    own_futures[sym].set_result(book)
                    if book is not None:
                        hits[sym] = book

        for sym, fut in wait_futures.items():
            book = fut.result()
            if book is not None:
                hits[sym] = book

        result: dict[str, dict] = {}
        for sym in norm_symbols:
            val = hits.get(sym, _MISSING)
            if val is not _MISSING and val is not None:
                result[sym] = val
        return result


class MinuteCache:
    """Layered TTL cache for 1-minute bars (Sina 5d history + Tencent intraday)."""

    def __init__(
        self,
        history_ttl_seconds: float = 600.0,
        today_ttl_seconds: float = 15.0,
    ) -> None:
        self._scale_lock = threading.Lock()
        self._scales: dict[int, MinuteCache] = {}
        self._history_ttl = max(0.0, history_ttl_seconds)
        self._today_ttl = max(0.0, today_ttl_seconds)
        self._lock = threading.Lock()
        # (symbol, asset_type, trade_date) -> (expires_at, list[dict])
        self._hist_day_cache: dict[tuple[str, str, date], tuple[float, list[dict]]] = {}
        # (symbol, asset_type) -> (expires_at, list[date])
        self._hist_index_cache: dict[tuple[str, str], tuple[float, list[date]]] = {}
        self._hist_inflight: dict[tuple[str, str], Future[list[dict]]] = {}
        # (symbol, asset_type) -> (expires_at, list[dict])
        self._today_cache: dict[tuple[str, str], tuple[float, list[dict]]] = {}
        self._today_inflight: dict[tuple[str, str], Future[list[dict]]] = {}

    def get_scaled_history(self, symbol: str, asset_type: str, fetcher: Callable,
                           scale: int = 1) -> list[dict]:
        if scale not in (1, 5, 15, 30, 60):
            raise ValueError("Unsupported minute scale")
        if scale == 1:
            return self.get_history_bars(symbol, asset_type, fetcher)
        with self._scale_lock:
            cache = self._scales.get(scale)
            if cache is None:
                cache = MinuteCache(self._history_ttl, self._today_ttl)
                self._scales[scale] = cache
        return cache.get_history_bars(symbol, asset_type,
                                     lambda sym, asset: fetcher(sym, asset, scale=scale))

    def stats(self) -> dict[str, int]:
        now = time.monotonic()
        with self._lock:
            for k in [k for k, (exp, _) in self._hist_day_cache.items() if exp <= now]:
                del self._hist_day_cache[k]
            for k in [k for k, (exp, _) in self._today_cache.items() if exp <= now]:
                del self._today_cache[k]
            return {
                "minute_history_days": len(self._hist_day_cache),
                "minute_today": len(self._today_cache),
            }

    def clear(self) -> None:
        with self._scale_lock:
            self._scales.clear()
        with self._lock:
            self._hist_day_cache.clear()
            self._hist_index_cache.clear()
            self._today_cache.clear()

    def _peek_history_locked(
        self,
        symbol: str,
        asset_type: str,
        now: float,
    ) -> list[dict] | None:
        if self._history_ttl <= 0:
            return None
        key = (symbol, asset_type)
        idx_entry = self._hist_index_cache.get(key)
        if idx_entry is None:
            return None
        idx_exp, trade_dates = idx_entry
        if now >= idx_exp:
            return None
        bars: list[dict] = []
        for td in trade_dates:
            day_entry = self._hist_day_cache.get((symbol, asset_type, td))
            if day_entry is None or now >= day_entry[0]:
                return None
            bars.extend(day_entry[1])
        return bars

    def _peek_today_locked(
        self,
        symbol: str,
        asset_type: str,
        now: float,
    ) -> list[dict] | None:
        if self._today_ttl <= 0:
            return None
        key = (symbol, asset_type)
        entry = self._today_cache.get(key)
        if entry is None:
            return None
        exp, bars = entry
        if now < exp:
            return bars
        del self._today_cache[key]
        return None

    def get_history_bars(
        self,
        symbol: str,
        asset_type: str,
        sina_fetcher: Callable[[str, str], list[dict]],
    ) -> list[dict]:
        """Get cached or fresh Sina 5-day history bars for one normalized symbol."""
        key = (symbol, asset_type)
        now = time.monotonic()
        wait_fut: Future[list[dict]] | None = None
        own_fut: Future[list[dict]] | None = None

        with self._lock:
            cached = self._peek_history_locked(symbol, asset_type, now)
            if cached is not None:
                return cached

            existing = self._hist_inflight.get(key)
            if existing is not None:
                wait_fut = existing
            else:
                own_fut = Future()
                self._hist_inflight[key] = own_fut

        if wait_fut is not None:
            return wait_fut.result()

        assert own_fut is not None
        try:
            bars = sina_fetcher(symbol, asset_type)
        except Exception as exc:
            with self._lock:
                self._hist_inflight.pop(key, None)
                own_fut.set_exception(exc)
            raise

        grouped: dict[date, list[dict]] = {}
        for bar in bars:
            dt = to_beijing_naive(bar["datetime"])
            assert dt is not None
            grouped.setdefault(dt.date(), []).append(bar)

        exp_at = time.monotonic() + self._history_ttl
        sorted_dates = sorted(grouped.keys())
        with self._lock:
            if self._history_ttl > 0:
                for td, day_bars in grouped.items():
                    self._hist_day_cache[(symbol, asset_type, td)] = (exp_at, day_bars)
                self._hist_index_cache[key] = (exp_at, sorted_dates)
            self._hist_inflight.pop(key, None)
            own_fut.set_result(bars)
        return bars

    def get_today_bars(
        self,
        symbol: str,
        asset_type: str,
        tencent_fetcher: Callable[[str, str], list[dict]],
    ) -> list[dict]:
        """Get cached or fresh Tencent intraday 1m bars for one normalized symbol."""
        key = (symbol, asset_type)
        now = time.monotonic()
        wait_fut: Future[list[dict]] | None = None
        own_fut: Future[list[dict]] | None = None

        with self._lock:
            cached = self._peek_today_locked(symbol, asset_type, now)
            if cached is not None:
                return cached

            existing = self._today_inflight.get(key)
            if existing is not None:
                wait_fut = existing
            else:
                own_fut = Future()
                self._today_inflight[key] = own_fut

        if wait_fut is not None:
            return wait_fut.result()

        assert own_fut is not None
        try:
            bars = tencent_fetcher(symbol, asset_type)
        except Exception as exc:
            with self._lock:
                self._today_inflight.pop(key, None)
                own_fut.set_exception(exc)
            raise

        exp_at = time.monotonic() + self._today_ttl
        with self._lock:
            if self._today_ttl > 0:
                self._today_cache[key] = (exp_at, bars)
            self._today_inflight.pop(key, None)
            own_fut.set_result(bars)
        return bars

    def get_minute_bars(
        self,
        symbols: list[str],
        start_time: datetime | date | None,
        end_time: datetime | date | None,
        asset_type: str,
        sina_fetcher: Callable[[str, str], list[dict]],
        tencent_fetcher: Callable[[str, str], list[dict]],
    ) -> list[dict]:
        """Merge Sina history + Tencent intraday bars, crop to [start_time, end_time], and format."""
        norm_symbols = normalize_unique_symbols(symbols, asset_type=asset_type)
        if not norm_symbols:
            return []

        start_dt = to_beijing_naive(start_time, is_end=False)
        end_dt = to_beijing_naive(end_time, is_end=True)
        today_bj = datetime.now(_BJ_TZ).date()

        need_today = (
            (start_dt is None or start_dt.date() <= today_bj)
            and (end_dt is None or end_dt.date() >= today_bj)
        )
        need_history = start_dt is None or start_dt.date() < today_bj
        if not need_history and not need_today:
            return []

        now = time.monotonic()
        hist_by_sym: dict[str, list[dict]] = {}
        today_by_sym: dict[str, list[dict]] = {}
        missed_symbols: list[str] = []

        with self._lock:
            for sym in norm_symbols:
                sym_missed = False
                if need_history:
                    cached_hist = self._peek_history_locked(sym, asset_type, now)
                    if cached_hist is not None:
                        hist_by_sym[sym] = cached_hist
                    else:
                        sym_missed = True
                if need_today:
                    cached_today = self._peek_today_locked(sym, asset_type, now)
                    if cached_today is not None:
                        today_by_sym[sym] = cached_today
                    else:
                        sym_missed = True
                if sym_missed:
                    missed_symbols.append(sym)

        failed_symbols: dict[str, Exception] = {}
        if missed_symbols:
            def _fetch_symbol(sym: str) -> tuple[list[dict] | None, list[dict] | None]:
                h_bars: list[dict] | None = None
                t_bars: list[dict] | None = None
                if need_history and sym not in hist_by_sym:
                    h_bars = self.get_history_bars(sym, asset_type, sina_fetcher)
                if need_today and sym not in today_by_sym:
                    t_bars = self.get_today_bars(sym, asset_type, tencent_fetcher)
                return h_bars, t_bars

            with ThreadPoolExecutor(max_workers=_MINUTE_FETCH_MAX_WORKERS) as pool:
                fut_by_sym = {sym: pool.submit(_fetch_symbol, sym) for sym in missed_symbols}
                for sym in missed_symbols:
                    try:
                        h_bars, t_bars = fut_by_sym[sym].result()
                        if h_bars is not None:
                            hist_by_sym[sym] = h_bars
                        if t_bars is not None:
                            today_by_sym[sym] = t_bars
                    except Exception as exc:  # noqa: BLE001
                        failed_symbols[sym] = exc

        if failed_symbols:
            is_systematic = (len(failed_symbols) == len(norm_symbols)) or (
                len(missed_symbols) >= 2 and len(failed_symbols) == len(missed_symbols)
            )
            if is_systematic:
                first_exc = next(iter(failed_symbols.values()))
                if isinstance(first_exc, ProviderRequestError):
                    raise first_exc
                raise ProviderRequestError(f"Minute batch upstream failure: {first_exc}") from first_exc
            for sym, exc in failed_symbols.items():
                logger.warning(
                    "Skipping symbol %s in minute batch (%d/%d failed): %s",
                    sym,
                    len(failed_symbols),
                    len(norm_symbols),
                    exc,
                )

        out: list[dict] = []
        for sym in norm_symbols:
            if sym in failed_symbols:
                continue
            merged: dict[datetime, dict] = {}
            if need_history:
                for bar in hist_by_sym.get(sym, ()):
                    dt = to_beijing_naive(bar["datetime"])
                    assert dt is not None
                    if start_dt is not None and dt < start_dt:
                        continue
                    if end_dt is not None and dt > end_dt:
                        continue
                    merged[dt] = {**bar, "symbol": sym, "datetime": dt}

            if need_today:
                for bar in today_by_sym.get(sym, ()):
                    dt = to_beijing_naive(bar["datetime"])
                    assert dt is not None
                    if start_dt is not None and dt < start_dt:
                        continue
                    if end_dt is not None and dt > end_dt:
                        continue
                    merged[dt] = {**bar, "symbol": sym, "datetime": dt}

            for dt in sorted(merged.keys()):
                row = merged[dt]
                out.append(
                    {
                        "symbol": row["symbol"],
                        "datetime": format_beijing_iso(dt),
                        "open": float(row["open"]),
                        "high": float(row["high"]),
                        "low": float(row["low"]),
                        "close": float(row["close"]),
                        "volume": float(row["volume"]),
                        "amount": float(row["amount"]) if row["amount"] is not None else None,
                    }
                )
        return out
