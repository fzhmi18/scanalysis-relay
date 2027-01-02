"""Single-poller real-time snapshot service for stock, index, and ETF with ETag support."""
from __future__ import annotations

import hashlib
import logging
import math
import secrets
import threading
from typing import Any

from ..cache import normalize_unique_symbols
from ..config import Settings
from ..schemas import REALTIME_COLUMNS
from ..sources.circuit_breaker import SourceCircuitBreaker, run_with_failover
from ..sources.client_sina import SinaClient
from ..sources.client_tencent import TencentClient
from ..storage.atomic_parquet import CacheNotReadyError
from .on_demand import OnDemandCache

logger = logging.getLogger(__name__)

DEFAULT_INDEX_UNIVERSE: tuple[str, ...] = (
    "000001.SH",
    "000016.SH",
    "000300.SH",
    "000852.SH",
    "000905.SH",
    "000688.SH",
    "399001.SZ",
    "399006.SZ",
    "899050.BJ",
)


def _clean_cell(val: Any) -> Any:
    if isinstance(val, float) and not math.isfinite(val):
        return None
    return val


class RealtimeService:
    """Shared single-poller in-memory real-time snapshot store."""

    def __init__(
        self,
        settings: Settings,
        tencent_client: TencentClient,
        sina_client: SinaClient,
        breaker: SourceCircuitBreaker,
    ) -> None:
        self._settings = settings
        self._tencent = tencent_client
        self._sina = sina_client
        self._breaker = breaker
        self._on_demand = OnDemandCache(ttl=3, capacity=32)
        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._boot_id = secrets.token_hex(4)

        self._universes: dict[str, list[str]] = {
            "stock": [],
            "etf": [],
            "index": list(DEFAULT_INDEX_UNIVERSE),
        }
        self._snapshots: dict[str, dict[str, dict[str, Any]]] = {
            "stock": {},
            "etf": {},
            "index": {},
        }
        self._versions: dict[str, int] = {"stock": 0, "etf": 0, "index": 0}

    def set_universe(self, asset_type: str, symbols: list[str]) -> None:
        norm = normalize_unique_symbols(symbols, asset_type=asset_type)
        with self._lock:
            self._universes[asset_type] = norm

    def ingest_rows(self, asset_type: str, rows: list[dict[str, Any]]) -> int:
        """Directly update the in-memory snapshot for `asset_type` (used by poller & tests)."""
        by_sym: dict[str, dict[str, Any]] = {}
        for row in rows:
            sym = row.get("symbol")
            if sym:
                by_sym[str(sym)] = {c: _clean_cell(row.get(c)) for c in REALTIME_COLUMNS}
        with self._lock:
            self._snapshots[asset_type] = by_sym
            self._versions[asset_type] = self._versions.get(asset_type, 0) + 1
        return len(by_sym)

    def poll_asset_type(self, asset_type: str) -> int:
        with self._lock:
            symbols = list(self._universes.get(asset_type, []))
        if not symbols:
            return 0
        _src, rows = run_with_failover(
            task=f"realtime_{asset_type}",
            primary_name="tencent_realtime",
            primary_fn=lambda: self._tencent.fetch_realtime_batch(symbols, asset_type=asset_type),
            backup_name="sina_realtime",
            backup_fn=lambda: self._sina.fetch_realtime_batch(symbols, asset_type=asset_type),
            breaker=self._breaker,
            is_valid_fn=lambda r: len(r) > 0,
        )
        return self.ingest_rows(asset_type, rows)

    def poll_once(self) -> None:
        for asset_type in ("stock", "etf", "index"):
            with self._lock:
                has_syms = bool(self._universes.get(asset_type))
            if has_syms:
                try:
                    self.poll_asset_type(asset_type)
                except Exception as exc:  # noqa: BLE001
                    logger.warning("Realtime poll error (%s): %s", asset_type, exc)

    def compute_etag(self, asset_type: str, symbols: list[str] | None) -> str:
        with self._lock:
            ver = self._versions.get(asset_type, 0)
        q_key = f"{asset_type}:{','.join(sorted(symbols)) if symbols is not None else '*'}"
        qhash = hashlib.sha256(q_key.encode("utf-8")).hexdigest()[:8]
        return f'"rt-{self._boot_id}-{ver}-{qhash}"'

    def query(
        self,
        *,
        asset_type: str = "stock",
        symbols: list[str] | None = None,
    ) -> dict[str, Any]:
        """Return columnar realtime snapshot. Raises CacheNotReadyError if not yet warmed."""
        with self._lock:
            ver = self._versions.get(asset_type, 0)
            snap = self._snapshots.get(asset_type, {})
            if ver == 0 and not snap:
                raise CacheNotReadyError(f"realtime_{asset_type}", retry_after=5)

            if symbols is not None:
                norm = normalize_unique_symbols(symbols, asset_type=asset_type)
                selected = [snap[s] for s in norm if s in snap]
            else:
                selected = [snap[k] for k in sorted(snap.keys())]

        rows = [[row.get(c) for c in REALTIME_COLUMNS] for row in selected]
        return {"columns": list(REALTIME_COLUMNS), "rows": rows}

    def query_on_demand(self, *, asset_type: str, symbols: list[str]) -> dict:
        norm = normalize_unique_symbols(symbols, asset_type=asset_type)
        with self._lock:
            selected = {s: dict(self._snapshots[asset_type][s]) for s in norm
                        if s in self._snapshots[asset_type]}
        missing = [s for s in norm if s not in selected]
        if missing:
            def fetch():
                _, rows = run_with_failover(
                    task=f"realtime_demand_{asset_type}", primary_name="tencent_realtime",
                    primary_fn=lambda: self._tencent.fetch_realtime_batch(missing, asset_type=asset_type),
                    backup_name="sina_realtime",
                    backup_fn=lambda: self._sina.fetch_realtime_batch(missing, asset_type=asset_type),
                    breaker=self._breaker, is_valid_fn=lambda r: bool(r))
                return rows
            rows = self._on_demand.get((asset_type, tuple(sorted(missing))), fetch)
            selected.update({r["symbol"]: r for r in rows if r["symbol"] in missing})
        return {"columns": list(REALTIME_COLUMNS),
                "rows": [[_clean_cell(selected[s].get(c)) for c in REALTIME_COLUMNS]
                         for s in norm if s in selected]}

    def _run_loop(self) -> None:
        interval = max(3.0, min(self._settings.realtime_poll_interval_seconds, 6.0))
        logger.info("RealtimeService poller started (interval=%.1fs)", interval)
        while not self._stop_event.is_set():
            self.poll_once()
            self._stop_event.wait(timeout=interval)
        logger.info("RealtimeService poller stopped")

    def start(self) -> None:
        if not self._settings.realtime_poll_enabled:
            return
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="scanalysis-realtime-poller",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=timeout)
        self._thread = None
