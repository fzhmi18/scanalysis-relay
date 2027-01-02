"""Import raw 1m CSV/Parquet in bounded day partitions or CSV chunks.

Usage: python scripts/import_minute_archive.py --root data/cache/minute_1m history/*.parquet
Input columns: symbol,datetime,open,high,low,close,volume,amount (optional).
Volume must be lots, amount CNY; timestamps are Beijing wall time or ISO offsets.
No adjustment or volume-unit guessing is performed.
"""
from __future__ import annotations

import argparse
import csv
import glob
import sys
from datetime import datetime, timedelta
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.storage.minute_archive import MinuteArchiveStore

CSV_BATCH_ROWS = 100_000


def import_file(store: MinuteArchiveStore, path: str | Path) -> int:
    path = Path(path)
    if path.suffix.lower() == ".csv":
        # One pass over large CSVs. Repeated per-day CSV scans would multiply
        # one-year import I/O by the number of trading days.
        count, chunk = 0, []
        with path.open(newline="", encoding="utf-8-sig") as handle:
            reader = csv.DictReader(handle)
            required = {"symbol", "datetime", "open", "high", "low", "close", "volume"}
            if not required.issubset(reader.fieldnames or []):
                raise ValueError("CSV is missing required minute columns")
            for row in reader:
                row["amount"] = row.get("amount") or None
                chunk.append(row)
                if len(chunk) >= CSV_BATCH_ROWS:
                    count += store.write(pl.DataFrame(chunk))
                    chunk = []
            if chunk:
                count += store.write(pl.DataFrame(chunk))
        return count
    if path.suffix.lower() != ".parquet":
        raise ValueError("Only standard Parquet and CSV are supported")
    source = pl.scan_parquet(path)
    schema = source.collect_schema()
    if "amount" not in schema:
        source = source.with_columns(pl.lit(None, dtype=pl.Float64).alias("amount"))
    dtype = schema["datetime"]
    if dtype == pl.String:
        # All CSV datetime strings must use a consistent ISO representation.
        source = source.with_columns(pl.col("datetime").str.to_datetime(strict=True))
        dtype = source.collect_schema()["datetime"]
    if isinstance(dtype, pl.Datetime) and dtype.time_zone:
        source = source.with_columns(pl.col("datetime").dt.convert_time_zone("Asia/Shanghai").dt.replace_time_zone(None))
    source = source.with_columns(pl.col("datetime").cast(pl.Datetime("us")))
    days = source.select(pl.col("datetime").dt.date().unique().sort()).collect(engine="streaming").to_series().to_list()
    count = 0
    for day in days:
        day_start = datetime.combine(day, datetime.min.time())
        part = source.filter((pl.col("datetime") >= day_start)
                             & (pl.col("datetime") < day_start + timedelta(days=1))).collect(engine="streaming")
        count += store.write(part)
    return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inputs", nargs="+")
    parser.add_argument("--root", default="data/cache/minute_1m")
    parser.add_argument("--compact", action="store_true")
    args = parser.parse_args()
    paths = sorted({p for pattern in args.inputs for p in glob.glob(pattern)})
    if not paths:
        parser.error("No input files matched")
    store = MinuteArchiveStore(args.root)
    for path in paths:
        print(f"{path}: {import_file(store, path)} rows")
    if args.compact:
        for directory in sorted(store.root.glob("[0-9][0-9][0-9][0-9]/[0-9][0-9]")):
            store.compact_month(int(directory.parent.name), int(directory.name))


if __name__ == "__main__":
    main()
