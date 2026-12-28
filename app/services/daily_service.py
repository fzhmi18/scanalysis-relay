"""Unadjusted daily K-line service with primary/backup failover and atomic Parquet cache."""
from __future__ import annotations

import logging
from datetime import date
from typing import Any

import polars as pl

from ..cache import normalize_unique_symbols
from ..schemas import DAILY_COLUMNS
from ..sources.circuit_breaker import SourceCircuitBreaker, run_with_failover
from ..sources.client_tencent import TencentClient
from ..sources.eastmoney_client import EastmoneyClient
from ..sources.tdx_client import TdxClient
from ..storage.atomic_parquet import AtomicParquetStore, PublishResult, df_to_json_rows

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

        def _fetch_primary() -> list[dict[str, Any]]:
            rows: list[dict[str, Any]] = []
            for sym in norm:
                rows.extend(self._tencent.fetch_daily_unadjusted(sym, asset_type=asset_type, limit=limit))
            return rows

        def _fetch_backup() -> list[dict[str, Any]]:
            rows: list[dict[str, Any]] = []
            for sym in norm:
                rows.extend(self._em.fetch_daily_unadjusted(sym, asset_type=asset_type))
            return rows

        src, bars = run_with_failover(
            task=f"daily_{asset_type}",
            primary_name="tencent_daily",
            primary_fn=_fetch_primary,
            backup_name="eastmoney_daily",
            backup_fn=_fetch_backup,
            breaker=self._breaker,
            is_valid_fn=lambda r: len(r) > 0,
        )
        return self.publish_bars(bars, asset_type=asset_type, source=src)
