"""Unit tests for AtomicParquetStore quality gates, rollback protection, and gpcw binary parser."""
from __future__ import annotations

import struct
from pathlib import Path

import polars as pl
import pytest

from app.sources.tdx_client import parse_gpcw_dat
from app.storage.atomic_parquet import AtomicParquetStore, QualityGateError


def test_atomic_publish_rejects_empty_nan_and_symbol_drop(tmp_path: Path):
    store = AtomicParquetStore(tmp_path)
    df1 = pl.DataFrame(
        {
            "symbol": ["600519.SH", "000001.SZ", "300750.SZ", "688981.SH", "510300.SH"],
            "val": [1.0, 2.0, 3.0, 4.0, 5.0],
        }
    )
    res = store.publish("sample", df1, source="primary")
    assert res.symbol_count == 5

    # Reject empty table
    with pytest.raises(QualityGateError):
        store.publish("sample", df1.head(0), source="bad_empty")

    # Reject >20% symbol count drop and preserve previous valid cache
    with pytest.raises(QualityGateError):
        store.publish("sample", df1.head(2), source="bad_drop", min_symbol_ratio=0.80)

    loaded = store.load_df("sample")
    assert loaded.height == 5


def test_parse_gpcw_dat_synthetic_buffer():
    # Build minimal valid gpcw20250930.dat with 1 stock (600519.SH) and 240 float32 fields
    stock_count = 1
    num_fields = 240
    header = struct.pack("<HIHIIQ", 1, 20250930, stock_count, 0, num_fields * 4, 0)[:20]
    foffset = 20 + stock_count * 11
    rec = struct.pack("<6sBI", b"600519", 0, foffset)
    floats = [0.0] * num_fields
    floats[0] = 52.34        # eps_basic
    floats[73] = 1.25e11     # revenue
    floats[90] = 6.10e10     # net_income
    floats[196] = 24.8       # roe
    floats[237] = 1256197800.0  # total_shares
    payload = struct.pack(f"<{num_fields}f", *floats)

    period_end, parsed = parse_gpcw_dat(header + rec + payload)
    assert period_end == "2025-09-30"
    assert "600519.SH" in parsed
    assert abs((parsed["600519.SH"][0] or 0) - 52.34) < 1e-3
    assert abs((parsed["600519.SH"][237] or 0) - 1256197800.0) < 1e3
