"""Synthetic multi-year archive benchmark; reports native process peak RSS.

Run with --root <empty benchmark directory>. No network or production data.
Each day has all 240 trading minutes. Query runs in a fresh child process so
generation allocations do not contaminate the query memory measurement.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from app.storage.minute_archive import MinuteArchiveStore


def peak_rss_mb():
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        class Counters(ctypes.Structure):
            _fields_ = [("cb", wintypes.DWORD), ("PageFaultCount", wintypes.DWORD)] + [
                (name, ctypes.c_size_t) for name in ("PeakWorkingSetSize", "WorkingSetSize", "QuotaPeakPagedPoolUsage",
                    "QuotaPagedPoolUsage", "QuotaPeakNonPagedPoolUsage", "QuotaNonPagedPoolUsage", "PagefileUsage", "PeakPagefileUsage")]

        counters = Counters()
        counters.cb = ctypes.sizeof(counters)
        process = ctypes.windll.kernel32.GetCurrentProcess
        process.restype = wintypes.HANDLE
        get_info = ctypes.windll.psapi.GetProcessMemoryInfo
        get_info.argtypes = [wintypes.HANDLE, ctypes.POINTER(Counters), wintypes.DWORD]
        if not get_info(process(), ctypes.byref(counters), counters.cb):
            raise ctypes.WinError()
        return counters.PeakWorkingSetSize / 1024 ** 2
    import resource
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1024 ** 2 if sys.platform == "darwin" else 1024)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True)
    parser.add_argument("--months", type=int, default=24)
    parser.add_argument("--symbols", type=int, default=250)
    parser.add_argument("--query", action="store_true")
    args = parser.parse_args()
    store = MinuteArchiveStore(args.root)
    if args.query:
        baseline = peak_rss_mb()
        start, end = date(2026, 12, 1), date(2027, 1, 31)
        files = store.files(start, end)
        assert files and all("2026-12" in p.name or "2027-01" in p.name for p in files)
        plan = store.scan(["600000.SH"], start, end).explain()
        assert "SELECTION" in plan and "symbol" in plan and "datetime" in plan
        started = time.perf_counter()
        result = store.query(["600000.SH"], start, end)
        assert result.height == 8 * 240
        elapsed = time.perf_counter() - started
        year_start, year_end = date(2026, 2, 1), date(2027, 1, 31)
        year_files = store.files(year_start, year_end)
        started = time.perf_counter()
        year_result = store.query(["600000.SH"], year_start, year_end)
        year_elapsed = time.perf_counter() - started
        assert len(year_files) == 48 and year_result.height == 48 * 240
        assert peak_rss_mb() - baseline < 256
        print(json.dumps({"scanned_files": len(files), "all_files": len(store.files()), "result_rows": result.height,
            "query_seconds": round(elapsed, 3), "baseline_peak_rss_mb": round(baseline, 1),
            "query_peak_rss_mb": round(peak_rss_mb(), 1), "predicate_pushdown": True,
            "year_scanned_files": len(year_files), "year_result_rows": year_result.height,
            "year_query_seconds": round(year_elapsed, 3), "peak_growth_budget_mb": 256}))
        return
    if args.months < 13 or args.symbols < 1:
        parser.error("Cross-year benchmark requires at least 13 months and one symbol")
    if store.files():
        parser.error("Benchmark generation requires an empty archive root")
    rows = 0
    for offset in range(args.months):
        year, month = 2026 + offset // 12, offset % 12 + 1
        first = date(year, month, 1)
        trading_days = [first + timedelta(days=i) for i in range(10) if (first + timedelta(days=i)).weekday() < 5][:4]
        for day in trading_days:
            times = [datetime.combine(day, datetime.min.time()) + timedelta(minutes=minute)
                     for minute in [*range(571, 691), *range(781, 901)]]
            frame = pl.DataFrame({"symbol": [f"{600000 + i}.SH" for i in range(args.symbols)]}).join(
                pl.DataFrame({"datetime": times}), how="cross").with_columns(
                    [pl.lit(value).alias(name) for name, value in {"open": 10., "high": 12., "low": 9., "close": 11., "volume": 2., "amount": 2000.}.items()])
            rows += store.write(frame)
    print(json.dumps({"generated_rows": rows, "partitions": len(store.files()), "symbols": args.symbols}), flush=True)
    subprocess.run([sys.executable, __file__, "--root", args.root, "--query"], check=True)


if __name__ == "__main__":
    main()
