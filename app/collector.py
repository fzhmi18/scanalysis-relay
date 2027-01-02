"""Background full-market snapshot collector feeding a singleton SnapshotToMinuteAggregator."""
from __future__ import annotations

import logging
import secrets
import threading
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from datetime import time as dt_time
from pathlib import Path
from typing import Any

import polars as pl

from .cache import format_beijing_iso, normalize_unique_symbols
from .config import Settings
from .schemas import MINUTE_COLUMNS
from .sources.aggregator import SnapshotToMinuteAggregator
from .sources.client_tencent import TencentClient

logger = logging.getLogger(__name__)

_BJ_TZ = timezone(timedelta(hours=8))


def is_continuous_trading(now_bj: datetime | None = None) -> bool:
    """Return True if Beijing time is within A-share collector polling window (09:24:00-11:31:00 / 12:59:00-15:01:00)."""
    dt = now_bj or datetime.now(_BJ_TZ)
    if dt.tzinfo is not None:
        dt = dt.astimezone(_BJ_TZ)
    if dt.weekday() >= 5:
        return False
    t = dt.time()
    return (dt_time(9, 24, 0) <= t <= dt_time(11, 31, 0)) or (
        dt_time(12, 59, 0) <= t <= dt_time(15, 1, 0)
    )


def _load_universe_file(path_str: str) -> list[str]:
    if not path_str:
        return []
    path = Path(path_str)
    if not path.is_file():
        logger.warning("RELAY_UNIVERSE_SYMBOLS file not found: %s", path_str)
        return []
    raw_tokens: list[str] = []
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        cleaned = line.split("#", 1)[0].strip()
        if not cleaned:
            continue
        for token in cleaned.split(","):
            tok = token.strip()
            if tok:
                raw_tokens.append(tok)
    return normalize_unique_symbols(raw_tokens, asset_type="stock")


def df_to_bar_rows(df: pl.DataFrame) -> list[dict]:
    """Convert canonical Polars minute DataFrame to standardized JSON bar rows."""
    if df.is_empty():
        return []
    rows: list[dict] = []
    for row in df.iter_rows(named=True):
        amt = row["amount"]
        rows.append(
            {
                "symbol": row["symbol"],
                "datetime": format_beijing_iso(row["datetime"]),
                "open": float(row["open"]),
                "high": float(row["high"]),
                "low": float(row["low"]),
                "close": float(row["close"]),
                "volume": float(row["volume"]),
                "amount": float(amt) if amt is not None else None,
            }
        )
    return rows


def df_to_columnar(df: pl.DataFrame) -> dict[str, Any]:
    """Convert canonical Polars minute DataFrame to compact columnar JSON."""
    if df.is_empty():
        return {"columns": list(MINUTE_COLUMNS), "rows": []}
    rows: list[list[Any]] = []
    for row in df.iter_rows(named=True):
        amt = row["amount"]
        rows.append(
            [
                row["symbol"],
                format_beijing_iso(row["datetime"]),
                float(row["open"]),
                float(row["high"]),
                float(row["low"]),
                float(row["close"]),
                float(row["volume"]),
                float(amt) if amt is not None else None,
            ]
        )
    return {"columns": list(MINUTE_COLUMNS), "rows": rows}


def rows_to_columnar(bar_rows: list[dict]) -> dict[str, Any]:
    """Convert dict bar rows to compact columnar JSON."""
    rows: list[list[Any]] = []
    for bar in bar_rows:
        amt = bar.get("amount")
        rows.append(
            [
                bar["symbol"],
                bar["datetime"],
                float(bar["open"]),
                float(bar["high"]),
                float(bar["low"]),
                float(bar["close"]),
                float(bar["volume"]),
                float(amt) if amt is not None else None,
            ]
        )
    return {"columns": list(MINUTE_COLUMNS), "rows": rows}


class FullMinuteCollector:
    """Manages a single daemon thread polling full-market snapshots into SnapshotToMinuteAggregator."""

    def __init__(
        self,
        settings: Settings,
        tencent_client: TencentClient,
        aggregator: SnapshotToMinuteAggregator | None = None,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        self._settings = settings
        self._tencent = tencent_client
        self._aggregator = aggregator or SnapshotToMinuteAggregator()
        self._now_fn = now_fn or (lambda: datetime.now(_BJ_TZ))

        self._universe_lock = threading.Lock()
        self._universe_symbols: list[str] = _load_universe_file(settings.relay_universe_symbols)
        self._universe_set: set[str] = set(self._universe_symbols)

        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._state_lock = threading.Lock()
        self._boot_id: str = secrets.token_hex(4)
        self._last_poll_at: str | None = None
        self._last_poll_count: int = 0
        self._frame_version: int = 0

    @property
    def boot_id(self) -> str:
        return self._boot_id

    def update_universe(self, symbols: list[str]) -> list[str]:
        """Normalize and merge symbols into the server's universe pool."""
        norm = normalize_unique_symbols(symbols, asset_type="stock")
        if not norm:
            return []
        with self._universe_lock:
            for sym in norm:
                if sym not in self._universe_set:
                    self._universe_set.add(sym)
                    self._universe_symbols.append(sym)
        return norm

    def universe_symbols(self) -> list[str]:
        with self._universe_lock:
            return list(self._universe_symbols)

    def poll_once(self) -> int:
        """Fetch one full-market snapshot batch and feed it to the aggregator."""
        symbols = self.universe_symbols()
        if not symbols:
            return 0
        snapshots = self._tencent.fetch_quotes_batch(symbols, asset_type="stock")
        self._aggregator.ingest(snapshots)
        with self._state_lock:
            self._last_poll_at = format_beijing_iso(self._now_fn())
            self._last_poll_count = len(snapshots)
            self._frame_version += 1
        return len(snapshots)

    @property
    def frame_version(self) -> int:
        with self._state_lock:
            return self._frame_version

    def _run_loop(self) -> None:
        logger.info(
            "FullMinuteCollector thread started (interval=%.1fs, initial_universe=%d)",
            self._settings.collector_interval_seconds,
            len(self._universe_symbols),
        )
        while not self._stop_event.is_set():
            try:
                if is_continuous_trading(self._now_fn()):
                    self.poll_once()
            except Exception as exc:  # noqa: BLE001
                logger.warning("FullMinuteCollector poll error: %s", type(exc).__name__)
            self._stop_event.wait(timeout=self._settings.collector_interval_seconds)
        logger.info("FullMinuteCollector thread stopped")

    def start(self) -> None:
        if not self._settings.collector_enabled:
            logger.info("FullMinuteCollector disabled by configuration")
            return
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="scanalysis-full-minute-collector",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=timeout)
        self._thread = None

    def get_latest(self, symbols: list[str] | None = None, count: int = 3) -> list[dict]:
        """Read latest `count` bars per symbol directly from in-memory aggregator."""
        df = self._aggregator.get_latest_df(symbols=symbols, count=count)
        return df_to_bar_rows(df)

    def get_latest_columnar(self, symbols: list[str] | None = None, count: int = 3) -> dict[str, Any]:
        """Read latest `count` bars per symbol as compact columnar JSON."""
        df = self._aggregator.get_latest_df(symbols=symbols, count=count)
        return df_to_columnar(df)

    def get_today(self, symbols: list[str] | None = None) -> list[dict]:
        """Read all today's accumulated bars directly from in-memory aggregator."""
        df = self._aggregator.get_all_today_df(symbols=symbols)
        return df_to_bar_rows(df)

    def status(self) -> dict[str, Any]:
        running = self._thread is not None and self._thread.is_alive()
        with self._universe_lock:
            u_size = len(self._universe_symbols)
        with self._state_lock:
            last_poll_at = self._last_poll_at
            last_poll_count = self._last_poll_count
            frame_version = self._frame_version
        return {
            "enabled": self._settings.collector_enabled,
            "running": running,
            "in_trading_session": is_continuous_trading(self._now_fn()),
            "universe_size": u_size,
            "last_poll_at": last_poll_at,
            "last_poll_count": last_poll_count,
            "frame_version": frame_version,
        }
