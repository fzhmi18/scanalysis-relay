"""Atomic Parquet cache store with quality gates, rollback protection, and hot Polars reload."""
from __future__ import annotations

import json
import logging
import math
import os
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import polars as pl

logger = logging.getLogger(__name__)
_BJ_TZ = timezone(timedelta(hours=8))


class CacheNotReadyError(RuntimeError):
    """Raised when a requested dataset has not completed initial warm-up yet."""

    def __init__(self, dataset: str, retry_after: int = 30) -> None:
        self.dataset = dataset
        self.retry_after = retry_after
        super().__init__(f"数据集 {dataset} 正在初始化预热中，请稍后重试")


class QualityGateError(ValueError):
    """Raised when a candidate dataset fails pre-publish quality checks."""


@dataclass(frozen=True, slots=True)
class PublishResult:
    """Summary metadata of a successful atomic Parquet publication."""

    dataset: str
    row_count: int
    symbol_count: int
    source: str
    published_at: str
    path: str


def sanitize_polars_df(df: pl.DataFrame) -> pl.DataFrame:
    """Replace NaN/Inf in all float columns with null so JSON serialization never emits NaN/Inf."""
    if df.is_empty():
        return df
    exprs: list[pl.Expr] = []
    for col_name, dtype in df.schema.items():
        if dtype in (pl.Float32, pl.Float64):
            exprs.append(
                pl.when(pl.col(col_name).is_finite())
                .then(pl.col(col_name))
                .otherwise(None)
                .cast(dtype)
                .alias(col_name)
            )
        else:
            exprs.append(pl.col(col_name))
    return df.select(exprs)


def has_non_finite_floats(df: pl.DataFrame) -> bool:
    """Return True if any float column contains NaN or Inf (excluding null)."""
    if df.is_empty():
        return False
    for col_name, dtype in df.schema.items():
        if dtype in (pl.Float32, pl.Float64):
            bad_count = df.select(
                (pl.col(col_name).is_not_null() & (~pl.col(col_name).is_finite())).sum()
            ).item()
            if bad_count > 0:
                return True
    return False


def df_to_json_rows(df: pl.DataFrame, columns: list[str]) -> list[list[Any]]:
    """Convert a Polars DataFrame to compact JSON-safe rows in `columns` order."""
    if df.is_empty():
        return []
    ordered = df.select(columns)
    rows: list[list[Any]] = []
    for row in ordered.iter_rows(named=False):
        cleaned: list[Any] = []
        for val in row:
            if isinstance(val, float) and not math.isfinite(val):
                cleaned.append(None)
            else:
                cleaned.append(val)
        rows.append(cleaned)
    return rows


class AtomicParquetStore:
    """Thread-safe atomic Parquet store with hot in-memory DataFrame caching."""

    def __init__(self, base_dir: str | Path) -> None:
        self._base_dir = Path(base_dir)
        self._base_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        # dataset_name -> ((mtime_ns, size_bytes), DataFrame)
        self._hot_cache: dict[str, tuple[tuple[int, int], pl.DataFrame]] = {}

    @property
    def base_dir(self) -> Path:
        return self._base_dir

    def _data_path(self, name: str) -> Path:
        return self._base_dir / f"{name}.parquet"

    def _prev_path(self, name: str) -> Path:
        return self._base_dir / f"{name}.prev.parquet"

    def _manifest_path(self, name: str) -> Path:
        return self._base_dir / f"{name}.manifest.json"

    def is_ready(self, name: str) -> bool:
        """Return True if a valid published Parquet file exists for `name`."""
        path = self._data_path(name)
        return path.is_file() and path.stat().st_size > 0

    def get_manifest(self, name: str) -> dict[str, Any] | None:
        mpath = self._manifest_path(name)
        if not mpath.is_file():
            return None
        try:
            return json.loads(mpath.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None

    def load_df(self, name: str) -> pl.DataFrame:
        """Load dataset DataFrame from hot cache or disk; raise CacheNotReadyError if missing."""
        path = self._data_path(name)
        with self._lock:
            if not path.is_file() or path.stat().st_size == 0:
                raise CacheNotReadyError(name)
            st = path.stat()
            sig = (st.st_mtime_ns, st.st_size)
            cached = self._hot_cache.get(name)
            if cached is not None and cached[0] == sig:
                return cached[1]
            df = pl.read_parquet(path)
            self._hot_cache[name] = (sig, df)
            return df

    def load_df_or_none(self, name: str) -> pl.DataFrame | None:
        try:
            return self.load_df(name)
        except CacheNotReadyError:
            return None

    def publish(
        self,
        name: str,
        df: pl.DataFrame,
        *,
        source: str,
        symbol_col: str = "symbol",
        min_symbol_ratio: float = 0.80,
        min_row_ratio: float | None = None,
        force: bool = False,
        allow_empty: bool = False,
        validator: Callable[[pl.DataFrame, pl.DataFrame | None], None] | None = None,
    ) -> PublishResult:
        """Validate `df`, write to temp Parquet, verify, and atomically replace official cache."""
        clean_df = sanitize_polars_df(df)
        if not allow_empty and clean_df.is_empty():
            raise QualityGateError(f"[{name}] 拒绝发布空表 (source={source})")
        if has_non_finite_floats(clean_df):
            raise QualityGateError(f"[{name}] 拒绝发布包含 NaN/Inf 的数据 (source={source})")

        with self._lock:
            prev_df = self.load_df_or_none(name)
            new_symbols = (
                clean_df.select(pl.col(symbol_col).n_unique()).item()
                if symbol_col in clean_df.columns and not clean_df.is_empty()
                else 0
            )
            if prev_df is not None and not prev_df.is_empty():
                if symbol_col in prev_df.columns:
                    prev_symbols = prev_df.select(pl.col(symbol_col).n_unique()).item()
                    if prev_symbols > 0 and new_symbols < int(prev_symbols * min_symbol_ratio):
                        msg = (
                            f"[{name}] 标的数骤降 ({new_symbols} < {prev_symbols} * {min_symbol_ratio:.2f})，"
                            f"保留上一版有效缓存 (source={source})"
                        )
                        if force:
                            logger.warning("%s -- 已由 force=True 显式放行覆盖", msg)
                        else:
                            logger.error(msg)
                            raise QualityGateError(msg)
                if min_row_ratio is not None and prev_df.height > 0:
                    if clean_df.height < int(prev_df.height * min_row_ratio):
                        msg = (
                            f"[{name}] 有效行数骤降 ({clean_df.height} < {prev_df.height} * {min_row_ratio:.2f})，"
                            f"保留上一版有效缓存 (source={source})"
                        )
                        if force:
                            logger.warning("%s -- 已由 force=True 显式放行覆盖", msg)
                        else:
                            logger.error(msg)
                            raise QualityGateError(msg)

            if validator is not None:
                validator(clean_df, prev_df)

            target = self._data_path(name)
            prev_backup = self._prev_path(name)
            tmp_path = self._base_dir / f"{name}.parquet.tmp.{os.getpid()}.{threading.get_ident()}.{int(time.time() * 1000)}"
            try:
                clean_df.write_parquet(tmp_path, compression="zstd")
                # Read-back sanity check before replacing live cache
                verify_df = pl.read_parquet(tmp_path)
                if verify_df.height != clean_df.height:
                    raise QualityGateError(
                        f"[{name}] 临时 Parquet 回读行数不一致 ({verify_df.height} != {clean_df.height})"
                    )
                if target.is_file() and target.stat().st_size > 0:
                    try:
                        # Keep one previous valid snapshot for diagnostics/rollback
                        if prev_backup.exists():
                            prev_backup.unlink()
                        os.replace(target, prev_backup)
                    except OSError as exc:
                        logger.warning("Failed to rotate previous backup for %s: %s", name, exc)
                os.replace(tmp_path, target)
            except Exception:
                if tmp_path.exists():
                    try:
                        tmp_path.unlink()
                    except OSError:
                        pass
                raise

            st = target.stat()
            self._hot_cache[name] = ((st.st_mtime_ns, st.st_size), clean_df)
            published_at = datetime.now(_BJ_TZ).isoformat()
            manifest = {
                "dataset": name,
                "row_count": clean_df.height,
                "symbol_count": new_symbols,
                "source": source,
                "published_at": published_at,
                "size_bytes": st.st_size,
            }
            m_tmp = self._base_dir / f"{name}.manifest.json.tmp.{os.getpid()}"
            m_tmp.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
            os.replace(m_tmp, self._manifest_path(name))

            logger.info(
                "Published dataset %s: rows=%d symbols=%d source=%s",
                name,
                clean_df.height,
                new_symbols,
                source,
            )
            return PublishResult(
                dataset=name,
                row_count=clean_df.height,
                symbol_count=new_symbols,
                source=source,
                published_at=published_at,
                path=str(target),
            )
