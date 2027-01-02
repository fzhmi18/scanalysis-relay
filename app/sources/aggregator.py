"""Thread-safe real-time snapshot-to-1m-bar aggregator for A-share full_minute."""
from __future__ import annotations

import threading
from dataclasses import dataclass, field
from datetime import date, datetime
from datetime import time as dt_time

import polars as pl

from .client_tencent import QuoteSnapshot

MINUTE_SCHEMA = {
    "symbol": pl.Utf8,
    "datetime": pl.Datetime("us"),
    "open": pl.Float64,
    "high": pl.Float64,
    "low": pl.Float64,
    "close": pl.Float64,
    "volume": pl.Float64,
    "amount": pl.Float64,
}


def empty_minute_df() -> pl.DataFrame:
    """Return an empty DataFrame with the canonical 8-column minute schema."""
    return pl.DataFrame(schema=MINUTE_SCHEMA)


def _is_call_auction(t: dt_time) -> bool:
    return dt_time(9, 15) <= t < dt_time(9, 30)


def _is_continuous_session(t: dt_time) -> bool:
    return (dt_time(9, 30) <= t <= dt_time(11, 30)) or (dt_time(13, 0) <= t <= dt_time(15, 0))


@dataclass(slots=True)
class _MinuteBar:
    dt: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: float | None


@dataclass(slots=True)
class _SymbolDayState:
    prev_cum_vol: float
    prev_cum_amt: float | None
    bars: dict[datetime, _MinuteBar] = field(default_factory=dict)


class SnapshotToMinuteAggregator:
    """Aggregates periodic batch QuoteSnapshots into 1-minute OHLCV bars.

    - Thread-safe via RLock.
    - Handles 09:25 call-auction baseline initialization.
    - Freezes during 11:30-13:00 lunch break and outside trading hours.
    - Filters suspended / zero-price snapshots.
    - Resets state automatically on a new trading date.
    - Computes non-negative volume (lots) and amount (yuan) deltas.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._trade_date: date | None = None
        self._states: dict[str, _SymbolDayState] = {}

    def clear(self) -> None:
        with self._lock:
            self._trade_date = None
            self._states.clear()

    def _maybe_rollover_date_locked(self, snap_date: date) -> None:
        if self._trade_date is None:
            self._trade_date = snap_date
            return
        if snap_date > self._trade_date:
            self._states.clear()
            self._trade_date = snap_date

    def ingest(self, snapshots: dict[str, QuoteSnapshot] | list[QuoteSnapshot]) -> None:
        """Ingest a batch of QuoteSnapshots and update per-minute buckets."""
        items = list(snapshots.values()) if isinstance(snapshots, dict) else list(snapshots)
        if not items:
            return

        with self._lock:
            for snap in items:
                if snap.suspended or snap.price <= 0.0:
                    continue

                snap_dt = snap.beijing_dt.replace(tzinfo=None, second=0, microsecond=0)
                snap_date = snap_dt.date()
                self._maybe_rollover_date_locked(snap_date)

                if self._trade_date is not None and snap_date < self._trade_date:
                    continue

                t = snap_dt.time()
                if _is_call_auction(t):
                    # Initialize or update pre-open baseline without emitting a bar.
                    state = self._states.get(snap.symbol)
                    if state is None:
                        self._states[snap.symbol] = _SymbolDayState(
                            prev_cum_vol=max(0.0, snap.cum_volume_lots),
                            prev_cum_amt=(
                                max(0.0, snap.cum_amount_yuan)
                                if snap.cum_amount_yuan is not None
                                else None
                            ),
                        )
                    else:
                        state.prev_cum_vol = max(state.prev_cum_vol, snap.cum_volume_lots)
                        if snap.cum_amount_yuan is not None:
                            if state.prev_cum_amt is None:
                                state.prev_cum_amt = max(0.0, snap.cum_amount_yuan)
                            else:
                                state.prev_cum_amt = max(state.prev_cum_amt, snap.cum_amount_yuan)
                    continue

                if not _is_continuous_session(t):
                    # Lunch break (11:31-12:59) or after-hours: freeze without creating bogus bars.
                    continue

                state = self._states.get(snap.symbol)
                if state is None:
                    # First time seeing this symbol today during continuous session:
                    # initialize baseline so cumulative volume does not spike into 1 minute.
                    state = _SymbolDayState(
                        prev_cum_vol=max(0.0, snap.cum_volume_lots),
                        prev_cum_amt=(
                            max(0.0, snap.cum_amount_yuan)
                            if snap.cum_amount_yuan is not None
                            else None
                        ),
                    )
                    self._states[snap.symbol] = state
                    vol_delta = 0.0
                    amt_delta: float | None = 0.0 if snap.cum_amount_yuan is not None else None
                else:
                    vol_delta = max(0.0, snap.cum_volume_lots - state.prev_cum_vol)
                    state.prev_cum_vol = max(state.prev_cum_vol, snap.cum_volume_lots)

                    if snap.cum_amount_yuan is not None:
                        if state.prev_cum_amt is not None:
                            amt_delta = max(0.0, snap.cum_amount_yuan - state.prev_cum_amt)
                        else:
                            amt_delta = 0.0
                        state.prev_cum_amt = max(
                            state.prev_cum_amt if state.prev_cum_amt is not None else 0.0,
                            snap.cum_amount_yuan,
                        )
                    else:
                        amt_delta = None

                bar = state.bars.get(snap_dt)
                if bar is None:
                    state.bars[snap_dt] = _MinuteBar(
                        dt=snap_dt,
                        open=snap.price,
                        high=snap.price,
                        low=snap.price,
                        close=snap.price,
                        volume=vol_delta,
                        amount=amt_delta,
                    )
                else:
                    bar.high = max(bar.high, snap.price)
                    bar.low = min(bar.low, snap.price)
                    bar.close = snap.price
                    bar.volume += vol_delta
                    if amt_delta is not None:
                        bar.amount = (bar.amount or 0.0) + amt_delta

    def get_latest_df(self, symbols: list[str] | None = None, count: int = 3) -> pl.DataFrame:
        """Return up to `count` latest 1m bars per symbol as a canonical Polars DataFrame."""
        if count <= 0:
            return empty_minute_df()

        rows: list[dict] = []
        with self._lock:
            target_syms = list(symbols) if symbols is not None else list(self._states.keys())
            for sym in target_syms:
                state = self._states.get(sym)
                if state is None or not state.bars:
                    continue
                sorted_dts = sorted(state.bars.keys())[-count:]
                for dt in sorted_dts:
                    b = state.bars[dt]
                    rows.append(
                        {
                            "symbol": sym,
                            "datetime": b.dt,
                            "open": b.open,
                            "high": b.high,
                            "low": b.low,
                            "close": b.close,
                            "volume": b.volume,
                            "amount": b.amount,
                        }
                    )

        if not rows:
            return empty_minute_df()
        return pl.DataFrame(rows, schema=MINUTE_SCHEMA).sort(["symbol", "datetime"])

    def get_all_today_df(self, symbols: list[str] | None = None) -> pl.DataFrame:
        """Return all accumulated bars for the current trading day."""
        rows: list[dict] = []
        with self._lock:
            target_syms = list(symbols) if symbols is not None else list(self._states.keys())
            for sym in target_syms:
                state = self._states.get(sym)
                if state is None or not state.bars:
                    continue
                for dt in sorted(state.bars.keys()):
                    b = state.bars[dt]
                    rows.append(
                        {
                            "symbol": sym,
                            "datetime": b.dt,
                            "open": b.open,
                            "high": b.high,
                            "low": b.low,
                            "close": b.close,
                            "volume": b.volume,
                            "amount": b.amount,
                        }
                    )
        if not rows:
            return empty_minute_df()
        return pl.DataFrame(rows, schema=MINUTE_SCHEMA).sort(["symbol", "datetime"])
