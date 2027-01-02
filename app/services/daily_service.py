"""Unadjusted daily K-line service with primary/backup failover and atomic Parquet cache."""
from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from typing import Any

import polars as pl

from ..cache import normalize_unique_symbols
from ..schemas import DAILY_COLUMNS
from ..sources.circuit_breaker import SourceCircuitBreaker
from ..sources.client_tencent import TencentClient
from ..sources.eastmoney_client import EastmoneyClient
from ..sources.errors import ProviderRequestError
from ..sources.tdx_client import TdxClient
from ..storage.atomic_parquet import (
    AtomicParquetStore,
    CacheNotReadyError,
    PublishResult,
    df_to_json_rows,
)
from .on_demand import OnDemandCache

logger = logging.getLogger(__name__)


def _dataset_name(asset_type: str) -> str:
    return f"daily_{asset_type}"


class DailyService:
    """Manages pre-collected unadjusted daily OHLCV bars for stock, ETF, and index."""

    def __init__(
        self,
        store: AtomicParquetStore,
        tencent_client: TencentClient,
        tdx_client: TdxClient,
        eastmoney_client: EastmoneyClient,
        breaker: SourceCircuitBreaker,
    ) -> None:
        self._store = store
        self._tencent = tencent_client
        self._tdx = tdx_client
        self._em = eastmoney_client
        self._breaker = breaker
        self._on_demand = OnDemandCache(ttl=300, capacity=128)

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
        """Query pre-collected unadjusted daily bars. Raises CacheNotReadyError if missing."""
        df = self._store.load_df(_dataset_name(asset_type))
        norm_symbols = normalize_unique_symbols(symbols, asset_type=asset_type)
        if not norm_symbols:
            return {"columns": list(DAILY_COLUMNS), "rows": []}

        filtered = df.filter(pl.col("symbol").is_in(norm_symbols))
        if start_date is not None:
            filtered = filtered.filter(pl.col("date") >= start_date.isoformat())
        if end_date is not None:
            filtered = filtered.filter(pl.col("date") <= end_date.isoformat())
        if not filtered.is_empty():
            filtered = filtered.sort(["symbol", "date"])
        return {
            "columns": list(DAILY_COLUMNS),
            "rows": df_to_json_rows(filtered, DAILY_COLUMNS),
        }

    def _fetch_symbol(self, symbol: str, asset_type: str, limit: int = 800) -> list[dict]:
        # Independent fallback per symbol avoids dropping successful symbols in a batch.
        task = f"daily_{asset_type}"
        for name, provider in (("tdx_daily", self._tdx), ("tencent_daily", self._tencent),
                               ("eastmoney_daily", self._em)):
            if self._breaker.is_open(task, name):
                continue
            try:
                kwargs = {"asset_type": asset_type}
                if provider is self._tencent:
                    kwargs["limit"] = limit
                rows = provider.fetch_daily_unadjusted(symbol, **kwargs)
                if rows:
                    self._breaker.record_success(task, name)
                    return rows
                self._breaker.record_failure(task, name, "Empty daily response")
            except Exception as exc:  # noqa: BLE001 -- independent provider fallback
                self._breaker.record_failure(task, name, type(exc).__name__)
                logger.warning("Daily source unavailable (%s)", name)
        raise ProviderRequestError("Daily sources unavailable")

    def query_on_demand(self, *, symbols: list[str], start_date: date | None = None,
                        end_date: date | None = None, asset_type: str = "stock") -> dict:
        """Return canonical raw bars for any asset type, supplementing missing symbols.

        An empty response (including suspension) tries the next source. If all
        sources fail for a symbol, raise sanitized ProviderRequestError rather
        than silently return an incomplete batch as a successful response.
        """
        norm = normalize_unique_symbols(symbols, asset_type=asset_type)
        try:
            local = self.query(symbols=norm, start_date=None, end_date=None, asset_type=asset_type)
            rows = [dict(zip(local["columns"], row)) for row in local["rows"]]
        except CacheNotReadyError:
            rows = []
        present = {r["symbol"] for r in rows}
        missing = [sym for sym in norm if sym not in present]
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = pool.map(lambda sym: self._on_demand.get(
                (asset_type, sym), lambda: self._fetch_symbol(sym, asset_type)), missing)
            for result in results:
                rows.extend(result)
        rows = [r for r in rows if (start_date is None or r["date"] >= start_date.isoformat())
                and (end_date is None or r["date"] <= end_date.isoformat())]
        rows.sort(key=lambda r: (r["symbol"], r["date"]))
        return {"columns": list(DAILY_COLUMNS), "rows": [[r.get(c) for c in DAILY_COLUMNS] for r in rows]}

    def publish_bars(
        self,
        bars: list[dict[str, Any]],
        *,
        asset_type: str,
        source: str,
    ) -> PublishResult:
        schema = {
            "symbol": pl.String,
            "date": pl.String,
            "open": pl.Float64,
            "high": pl.Float64,
            "low": pl.Float64,
            "close": pl.Float64,
            "volume": pl.Int64,
            "amount": pl.Float64,
        }
        df = pl.DataFrame(bars, schema=schema) if bars else pl.DataFrame(schema=schema)
        if not df.is_empty():
            df = df.unique(subset=["symbol", "date"], keep="last").sort(["symbol", "date"])
        return self._store.publish(
            _dataset_name(asset_type),
            df,
            source=source,
            min_symbol_ratio=0.80,
        )

    def refresh(self, symbols: list[str], *, asset_type: str = "stock", limit: int = 800) -> PublishResult:
        norm = normalize_unique_symbols(symbols, asset_type=asset_type)

        with ThreadPoolExecutor(max_workers=4) as pool:
            batches = pool.map(lambda sym: self._fetch_symbol(sym, asset_type, limit), norm)
            bars = [bar for batch in batches for bar in batch]
        return self.publish_bars(bars, asset_type=asset_type, source="daily_failover")
