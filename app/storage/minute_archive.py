"""Bounded daily writes and lazy, physically pruned raw minute history.

Times are Beijing wall-clock BAR_END, prices unadjusted, volume lots and
amount CNY. Compactions are snapshots; daily files remain authoritative.
"""
from __future__ import annotations

import os
import threading
import uuid
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path

import polars as pl

from ..cache import to_beijing_naive
from ..sources.aggregator import MINUTE_SCHEMA, empty_minute_df

_LOCK = threading.RLock()


def minute_frame(rows) -> pl.DataFrame:
    if isinstance(rows, pl.DataFrame):
        df = rows
        dtype = df.schema["datetime"]
        if dtype == pl.String:
            df = df.with_columns(pl.col("datetime").str.to_datetime(strict=True))
            dtype = df.schema["datetime"]
        if isinstance(dtype, pl.Datetime) and dtype.time_zone:
            df = df.with_columns(pl.col("datetime").dt.convert_time_zone("Asia/Shanghai").dt.replace_time_zone(None))
        df = df.select([pl.col(c).cast(t) for c, t in MINUTE_SCHEMA.items()])
    else:
        normalized = []
        for row in rows:
            dt = row["datetime"]
            if isinstance(dt, str):
                dt = datetime.fromisoformat(dt)
            normalized.append({**row, "datetime": to_beijing_naive(dt)})
        df = pl.DataFrame(normalized, schema=MINUTE_SCHEMA) if normalized else empty_minute_df()
    if df.is_empty():
        return df
    if df.filter(~pl.col("symbol").str.contains(r"^\d{6}\.(SH|SZ|BJ)$")).height:
        raise ValueError("Archive requires canonical CN symbols")
    numeric = ["open", "high", "low", "close", "volume"]
    if df.filter(pl.any_horizontal([pl.col(c).is_null() | ~pl.col(c).is_finite() for c in numeric])
                 | (pl.col("volume") < 0)
                 | (pl.col("amount").is_not_null() & (~pl.col("amount").is_finite() | (pl.col("amount") < 0)))
                 | pl.col("datetime").is_null() | pl.col("symbol").is_null()).height:
        raise ValueError("Invalid raw minute values or units")
    return df.unique(["symbol", "datetime"], keep="last").sort(["symbol", "datetime"])


class MinuteArchiveStore:
    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    @contextmanager
    def _writer(self):
        # Serialize read/merge/replace across threads AND independent import processes.
        with _LOCK, (self.root / ".writer.lock").open("a+b") as handle:
            handle.seek(0)
            if os.name == "nt":
                import msvcrt
                handle.write(b"0")
                handle.flush()
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX)
            try:
                yield
            finally:
                handle.seek(0)
                if os.name == "nt":
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(handle, fcntl.LOCK_UN)

    @staticmethod
    def _publish(df: pl.DataFrame, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(f".{uuid.uuid4().hex}.tmp")
        try:
            df.write_parquet(tmp, compression="zstd", statistics=True, row_group_size=32768)
            with tmp.open("r+b") as handle:
                os.fsync(handle.fileno())
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)

    def write(self, rows) -> int:
        df = minute_frame(rows)
        with self._writer():
            partitioned = df.with_columns(pl.col("datetime").dt.date().alias("_day"))
            for (day,), part in partitioned.partition_by("_day", as_dict=True).items():
                part = part.drop("_day")
                path = self.root / f"{day:%Y/%m}/{day.isoformat()}.parquet"
                if path.exists():
                    part = pl.concat([pl.read_parquet(path), part]).unique(["symbol", "datetime"], keep="last")
                self._publish(part.sort(["symbol", "datetime"]), path)
        return df.height

    def files(self, start: date | None = None, end: date | None = None) -> list[Path]:
        paths = []
        for directory in sorted(self.root.glob("[0-9][0-9][0-9][0-9]/[0-9][0-9]")):
            month = directory.parent.name + "-" + directory.name
            if (start and month < start.strftime("%Y-%m")) or (end and month > end.strftime("%Y-%m")):
                continue
            days = sorted(directory.glob("????-??-??.parquet"))
            selected = [p for p in days if (start is None or p.stem >= start.isoformat())
                        and (end is None or p.stem <= end.isoformat())]
            snapshot = directory / "month.parquet"
            # Never delete day files: readers holding an older list remain valid.
            if selected and selected == days and snapshot.exists() and snapshot.stat().st_mtime_ns >= max(p.stat().st_mtime_ns for p in days):
                paths.append(snapshot)
            else:
                paths.extend(selected)
        return paths

    def scan(self, symbols: list[str], start=None, end=None) -> pl.LazyFrame:
        start = to_beijing_naive(start)
        end = to_beijing_naive(end, is_end=True)
        paths = self.files(start.date() if start else None, end.date() if end else None)
        if not paths or not symbols:
            return empty_minute_df().lazy()
        query = pl.scan_parquet(paths).filter(pl.col("symbol").is_in(symbols))
        if start:
            query = query.filter(pl.col("datetime") >= start)
        if end:
            query = query.filter(pl.col("datetime") <= end)
        return query.sort(["symbol", "datetime"])

    def query(self, symbols: list[str], start=None, end=None) -> pl.DataFrame:
        return self.scan(symbols, start, end).collect(engine="streaming")

    def compact_month(self, year: int, month: int) -> Path | None:
        directory = self.root / f"{year:04}/{month:02}"
        with self._writer():
            paths = sorted(directory.glob("????-??-??.parquet"))
            if not paths:
                return None
            path = directory / "month.parquet"
            tmp = path.with_suffix(f".{uuid.uuid4().hex}.tmp")
            try:
                pl.scan_parquet(paths).sort(["symbol", "datetime"]).sink_parquet(
                    tmp, compression="zstd", statistics=True, row_group_size=32768)
                with tmp.open("r+b") as handle:
                    os.fsync(handle.fileno())
                os.replace(tmp, path)
            finally:
                tmp.unlink(missing_ok=True)
            return path
