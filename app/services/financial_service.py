"""Financial 5-table service with TDX gpcw primary, Eastmoney backup, announce_date enrichment, and conflict-free deduplication."""
from __future__ import annotations

import logging
import math
from typing import Any

import polars as pl

from ..cache import normalize_unique_symbols
from ..schemas import FINANCIAL_COLUMNS_BY_TABLE
from ..sources.circuit_breaker import SourceCircuitBreaker, run_with_failover
from ..sources.eastmoney_client import EastmoneyClient
from ..sources.tdx_client import TDX_GPCW_FIELD_MAP, TdxClient
from ..storage.atomic_parquet import (
    AtomicParquetStore,
    PublishResult,
    QualityGateError,
    df_to_json_rows,
)

logger = logging.getLogger(__name__)


def _dataset_name(table: str) -> str:
    return f"financial_{table}"


def _clean_float(val: Any) -> float | None:
    if val is None:
        return None
    try:
        f = float(val)
        return f if math.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def _non_null_score(row: dict[str, Any], value_cols: list[str]) -> int:
    return sum(1 for c in value_cols if row.get(c) is not None)


def deduplicate_financial_rows(rows: list[dict[str, Any]], table: str) -> list[dict[str, Any]]:
    """Enforce strict conflict-free deduplication:

    1. Align by (symbol, period_end): if any row for (symbol, period_end) has a real `announce_date`,
       propagate it and drop null-announce_date duplicates for that same period_end.
       NEVER fabricate `announce_date` from `period_end` — if missing, keep `None`.
    2. Deduplicate strictly by (symbol, period_end, announce_date), keeping the row with the
       highest non-null field count (and latest entry on ties).
    """
    cols = FINANCIAL_COLUMNS_BY_TABLE[table]
    value_cols = [c for c in cols if c not in ("symbol", "period_end", "announce_date")]

    best_announce_by_period: dict[tuple[str, str], str] = {}
    for row in rows:
        sym = row.get("symbol")
        p_end = row.get("period_end")
        ann = row.get("announce_date")
        if sym and p_end and ann:
            prev = best_announce_by_period.get((sym, p_end))
            if prev is None or ann > prev:
                best_announce_by_period[(sym, p_end)] = ann

    dedup: dict[tuple[str, str, str | None], dict[str, Any]] = {}
    for raw in rows:
        sym = str(raw.get("symbol") or "").strip().upper()
        p_end = raw.get("period_end")
        if not sym or not p_end:
            continue
        ann = raw.get("announce_date") or best_announce_by_period.get((sym, p_end))
        key = (sym, str(p_end), str(ann) if ann else None)
        cleaned: dict[str, Any] = {
            "symbol": sym,
            "period_end": str(p_end),
            "announce_date": str(ann) if ann else None,
        }
        for c in value_cols:
            cleaned[c] = _clean_float(raw.get(c))

        existing = dedup.get(key)
        if existing is None or _non_null_score(cleaned, value_cols) >= _non_null_score(existing, value_cols):
            dedup[key] = cleaned

    return [dedup[k] for k in sorted(dedup.keys(), key=lambda x: (x[0], x[1], x[2] or ""))]


def _validate_no_conflicts(df: pl.DataFrame, _prev_df: pl.DataFrame | None) -> None:
    if df.is_empty():
        return
    dup_count = (
        df.group_by(["symbol", "period_end", "announce_date"])
        .len()
        .filter(pl.col("len") > 1)
        .height
    )
    if dup_count > 0:
        raise QualityGateError(f"发现 {dup_count} 组重复 (symbol, period_end, announce_date) 冲突行")


class FinancialService:
    """Manages pre-collected 5 financial tables with atomic Parquet cache and fast queries."""

    def __init__(
        self,
        store: AtomicParquetStore,
        tdx_client: TdxClient,
        eastmoney_client: EastmoneyClient,
        breaker: SourceCircuitBreaker,
    ) -> None:
        self._store = store
        self._tdx = tdx_client
        self._em = eastmoney_client
        self._breaker = breaker

    def is_ready(self, table: str) -> bool:
        return self._store.is_ready(_dataset_name(table))

    def query(
        self,
        *,
        table: str,
        symbols: list[str],
        latest_only: bool = False,
    ) -> dict[str, Any]:
        """Query pre-collected financial table. Raises CacheNotReadyError if cache is missing."""
        if table not in FINANCIAL_COLUMNS_BY_TABLE:
            raise ValueError(f"Unsupported financial table: {table}")
        cols = FINANCIAL_COLUMNS_BY_TABLE[table]
        df = self._store.load_df(_dataset_name(table))
        norm_symbols = normalize_unique_symbols(symbols, asset_type="stock")
        if not norm_symbols:
            return {"columns": list(cols), "rows": []}

        filtered = df.filter(pl.col("symbol").is_in(norm_symbols))
        if filtered.is_empty():
            return {"columns": list(cols), "rows": []}

        if latest_only:
            filtered = (
                filtered.sort(["symbol", "period_end", "announce_date"], nulls_last=False)
                .group_by("symbol", maintain_order=True)
                .last()
            )
        else:
            filtered = filtered.sort(["symbol", "period_end", "announce_date"], nulls_last=False)

        return {
            "columns": list(cols),
            "rows": df_to_json_rows(filtered, cols),
        }

    def publish_table(
        self,
        table: str,
        rows: list[dict[str, Any]],
        *,
        source: str,
    ) -> PublishResult:
        cols = FINANCIAL_COLUMNS_BY_TABLE[table]
        deduped = deduplicate_financial_rows(rows, table)
        schema: dict[str, pl.DataType] = {
            "symbol": pl.String,
            "period_end": pl.String,
            "announce_date": pl.String,
        }
        for c in cols:
            if c not in schema:
                schema[c] = pl.Float64
        df = pl.DataFrame(deduped, schema=schema) if deduped else pl.DataFrame(schema=schema)
        return self._store.publish(
            _dataset_name(table),
            df,
            source=source,
            min_symbol_ratio=0.80,
            validator=_validate_no_conflicts,
        )

    def refresh_all_tables(self, max_periods: int = 12) -> dict[str, PublishResult]:
        """Collect all 5 financial tables using TDX gpcw (primary) + Eastmoney (backup)."""

        def _fetch_from_tdx_gpcw() -> dict[str, list[dict[str, Any]]]:
            periods = self._tdx.fetch_gpcw_recent_periods(max_periods=max_periods)
            if not periods:
                raise ValueError("TDX gpcw returned 0 periods")
            report_dates = [p_end for p_end, _ in periods]
            try:
                announce_map = self._em.fetch_announce_dates(report_dates)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Eastmoney announce_date enrichment unavailable: %s", exc)
                announce_map = {}

            by_table: dict[str, list[dict[str, Any]]] = {t: [] for t in FINANCIAL_COLUMNS_BY_TABLE}
            for period_end, stock_map in periods:
                for sym, vals in stock_map.items():
                    ann_date = announce_map.get((sym, period_end))
                    for tbl, fmap in TDX_GPCW_FIELD_MAP.items():
                        row: dict[str, Any] = {
                            "symbol": sym,
                            "period_end": period_end,
                            "announce_date": ann_date,
                        }
                        for col_name, idx in fmap.items():
                            row[col_name] = vals[idx] if idx < len(vals) else None
                        by_table[tbl].append(row)
            return by_table

        def _fetch_from_eastmoney() -> dict[str, list[dict[str, Any]]]:
            # Recent quarterly report dates
            from datetime import date, timedelta

            today = date.today()
            candidates: list[str] = []
            for yr in range(today.year, today.year - 4, -1):
                for md in ("12-31", "09-30", "06-30", "03-31"):
                    d_str = f"{yr}-{md}"
                    if d_str <= (today + timedelta(days=1)).isoformat():
                        candidates.append(d_str)
            report_dates = candidates[:max_periods]
            by_table: dict[str, list[dict[str, Any]]] = {t: [] for t in FINANCIAL_COLUMNS_BY_TABLE}
            for tbl in FINANCIAL_COLUMNS_BY_TABLE:
                for rpt in report_dates:
                    by_table[tbl].extend(self._em.fetch_financial_table_by_period(tbl, rpt))
            return by_table

        src, data_by_table = run_with_failover(
            task="financial_all",
            primary_name="tdx_gpcw",
            primary_fn=_fetch_from_tdx_gpcw,
            backup_name="eastmoney_financial",
            backup_fn=_fetch_from_eastmoney,
            breaker=self._breaker,
            is_valid_fn=lambda d: bool(d and len(d.get("income", [])) > 0),
        )
        results: dict[str, PublishResult] = {}
        for tbl, rows in data_by_table.items():
            results[tbl] = self.publish_table(tbl, rows, source=src)
        return results
