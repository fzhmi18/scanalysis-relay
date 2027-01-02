"""Join archive, cached vendors and partial live collector without double counting."""
from __future__ import annotations

import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

from ..cache import MinuteCache, normalize_unique_symbols, to_beijing_naive
from ..routers.tickflow_contracts import from_ms, resample, utc_ms
from ..sources.errors import ProviderRequestError
from ..storage.minute_archive import minute_frame

logger = logging.getLogger(__name__)
BJ = timezone(timedelta(hours=8))


def collector_rows(rows):
    """Convert BAR_START snapshots to BAR_END, merging the closing snapshot."""
    merged = {}
    for row in rows:
        dt = row["datetime"]
        if isinstance(dt, str):
            dt = datetime.fromisoformat(dt)
        dt = to_beijing_naive(dt)
        if (dt.hour, dt.minute) not in ((11, 30), (15, 0)):
            dt += timedelta(minutes=1)
        key = (row["symbol"], dt)
        if key in merged:
            prev = merged[key]
            row = {**row, "open": prev["open"], "high": max(prev["high"], row["high"]),
                   "low": min(prev["low"], row["low"]), "volume": prev["volume"] + row["volume"],
                   "amount": prev["amount"] + row["amount"] if prev.get("amount") is not None and row.get("amount") is not None else None}
        merged[key] = {**row, "datetime": dt}
    return list(merged.values())


class MinuteService:
    def __init__(self, archive, cache, collector, tdx, sina, tencent, breaker, deep_cache=None):
        self.archive, self.cache, self.collector = archive, cache, collector
        self.tdx, self.sina, self.tencent, self.breaker = tdx, sina, tencent, breaker
        self.deep_cache = deep_cache or MinuteCache()
        self._permanent = False
        self._lock = threading.Lock()

    def history(self, symbol, asset_type="stock", *, scale=1, prefer_tdx=False, max_pages=10):
        task = "minute"
        if (prefer_tdx and not symbol.endswith(".BJ") and not self._permanent
                and not self.breaker.is_open(task, "tdx")):
            try:
                rows = self.tdx.fetch_minute_history(symbol, asset_type, scale=scale, max_pages=max_pages)
                if rows:
                    self.breaker.record_success(task, "tdx")
                    return rows
            except Exception as exc:  # noqa: BLE001 -- isolate providers
                if isinstance(exc, ProviderRequestError) and exc.permanent:
                    with self._lock:
                        self._permanent = True
                self.breaker.record_failure(task, "tdx", type(exc).__name__)
        if scale == 1:
            return self.sina.fetch_minute_history(symbol, asset_type)
        return self.sina.fetch_minute_history(symbol, asset_type, scale=scale)

    @staticmethod
    def covered(rows, start, end):
        # Conservative: missing holidays/suspensions also cause a vendor check.
        # Never claim a collector disaster-recovery fragment covers a whole day.
        if not rows or start is None or end is None:
            return False
        timestamps = {r["datetime"] for r in rows}
        trading_dates = {dt.date() for dt in timestamps}
        day = start.date()
        while day <= end.date():
            if day.weekday() < 5 or day in trading_dates:
                for anchor in (9 * 60 + 30, 13 * 60):
                    for minute in range(anchor + 1, anchor + 121):
                        dt = datetime.combine(day, datetime.min.time()) + timedelta(minutes=minute)
                        if start <= dt <= end and dt not in timestamps:
                            return False
            day += timedelta(days=1)
        return True

    def query(self, symbols, start=None, end=None, asset_type="stock", scale=1):
        start, end = to_beijing_naive(start), to_beijing_naive(end, is_end=True)
        if scale not in (1, 5, 15, 30, 60):
            raise ValueError("Unsupported minute scale")
        # Aggregate whole session buckets before cropping their BAR_END labels.
        scan_start = start.replace(hour=0, minute=0, second=0, microsecond=0) if start and scale > 1 else start
        scan_end = end.replace(hour=23, minute=59, second=59, microsecond=999999) if end and scale > 1 else end
        symbols = normalize_unique_symbols(symbols, asset_type)
        local = self.archive.query(symbols, scan_start, scan_end).to_dicts()
        by_symbol = {sym: [] for sym in symbols}
        for row in local:
            by_symbol[row["symbol"]].append(row)
        remote = [sym for sym in symbols if not self.covered(by_symbol[sym], scan_start, scan_end)]
        today = datetime.now(BJ).date()
        live = []
        if remote and (scan_end is None or scan_end.date() >= today):
            self.collector.update_universe(remote)
            live = collector_rows(self.collector.get_today(remote))
        vendor = []
        prefer = scan_start is not None and scan_start.date() < today - timedelta(days=5)
        if remote:
            cache = self.deep_cache if prefer else self.cache
            try:
                vendor = cache.get_minute_bars(remote, scan_start, scan_end, asset_type,
                    lambda s, a: self.history(s, a, prefer_tdx=prefer),
                    self.tencent.fetch_intraday_minute)
            except Exception:
                if not local and not live:
                    raise
                logger.warning("Serving archive/live minutes while vendor unavailable")
        merged = {}
        # Vendor and archive replace incomplete collector buckets.
        for row in [*live, *vendor, *local]:
            dt = row["datetime"]
            if isinstance(dt, str):
                dt = datetime.fromisoformat(dt)
            dt = to_beijing_naive(dt)
            merged[(row["symbol"], dt)] = {**row, "datetime": dt}
        native = {}
        if scale > 1 and prefer:
            for sym in remote:
                available = [r for (symbol, _), r in merged.items() if symbol == sym]
                if self.covered(available, scan_start, scan_end):
                    continue
                try:
                    native[sym] = self.deep_cache.get_scaled_history(sym, asset_type,
                        lambda s, a, scale=1: self.history(s, a, scale=scale, prefer_tdx=True), scale)
                except Exception:  # noqa: BLE001 -- independent native-period fallback
                    logger.warning("Native minute fallback unavailable for %s", sym)
        output = []
        for sym in symbols:
            rows = [{**r, "timestamp": utc_ms(dt)} for (symbol, dt), r in sorted(merged.items())
                    if symbol == sym and (scan_start is None or dt >= scan_start) and (scan_end is None or dt <= scan_end)]
            aggregated = {utc_ms(r["datetime"]): {**r, "timestamp": utc_ms(r["datetime"])}
                          for r in native.get(sym, [])}
            for row in resample(rows, f"{scale}m"):
                dt = from_ms(row["timestamp"]).replace(tzinfo=None)
                complete = all((sym, dt - timedelta(minutes=i)) in merged for i in range(scale))
                if complete or row["timestamp"] not in aggregated:
                    aggregated[row["timestamp"]] = row
            for _, row in sorted(aggregated.items()):
                dt = from_ms(row["timestamp"]).replace(tzinfo=None)
                if (start is None or dt >= start) and (end is None or dt <= end):
                    output.append({**{k: v for k, v in row.items() if k != "timestamp"},
                                   "symbol": sym, "datetime": dt.isoformat()})
        return output

    def archive_day(self, symbols, day, workers=5):
        """One page/symbol; independent failures fall back to Sina/Tencent/live."""
        try:
            fallback = collector_rows(self.collector.get_today(symbols))
        except Exception:
            logger.exception("Collector disaster recovery snapshot unavailable")
            fallback = []
        by_symbol = {}
        for row in fallback:
            by_symbol.setdefault(row["symbol"], []).append(row)

        def fetch(sym):
            kind = "etf" if sym[:2] in ("50", "51", "52", "56", "58", "15", "16", "18") else "stock"
            try:
                rows = self.history(sym, kind, prefer_tdx=True, max_pages=1)
                rows = [r for r in rows if to_beijing_naive(r["datetime"]).date() == day]
                if rows:
                    minute_frame(rows)  # Validate per symbol so bad payloads cannot poison the day.
                    return rows
            except Exception as exc:  # noqa: BLE001 -- isolate symbols
                logger.warning("Archive vendor failed for %s (%s)", sym, type(exc).__name__)
            try:
                rows = self.tencent.fetch_intraday_minute(sym, kind)
                rows = [r for r in rows if to_beijing_naive(r["datetime"]).date() == day]
                if rows:
                    minute_frame(rows)
                    return rows
            except Exception:
                logger.debug("Archive Tencent fallback failed for %s", sym, exc_info=True)
            return [r for r in by_symbol.get(sym, []) if r["datetime"].date() == day]

        rows, failed = [], []
        with ThreadPoolExecutor(max_workers=min(6, max(4, workers))) as pool:
            for sym, result in zip(symbols, pool.map(fetch, symbols)):
                if not result:
                    failed.append(sym)
                rows.extend(result)
        count = self.archive.write(rows)
        return {"rows": count, "failed_symbols": failed}
