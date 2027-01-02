"""Bidirectional symbol mapping between TSP standard codes and Tencent/Sina codes.

TSP standard format:
  - Shanghai: 600519.SH, 688981.SH, 510300.SH, 000001.SH (index)
  - Shenzhen: 000001.SZ, 300750.SZ, 159915.SZ, 399001.SZ (index)
  - Beijing:  830799.BJ, 430047.BJ, 920001.BJ, 899050.BJ (index)

Tencent / Sina format:
  - sh600519, sz000001, bj830799
"""
from __future__ import annotations

import re

_STD_RE = re.compile(r"^(\d{6})\.(SH|SZ|BJ)$", re.IGNORECASE)
_PREFIX_RE = re.compile(r"^(sh|sz|bj)(\d{6})$", re.IGNORECASE)
_BARE_RE = re.compile(r"^(\d{6})$")

VALID_EXCHANGES = ("SH", "SZ", "BJ")


def infer_exchange(code: str, asset_type: str = "stock") -> str:
    """Infer exchange suffix (SH/SZ/BJ) from a bare 6-digit A-share/ETF/index code."""
    if len(code) != 6 or not code.isdigit():
        raise ValueError(f"Invalid 6-digit code: {code!r}")

    if asset_type == "index":
        if code.startswith(("000", "880", "930", "950")):
            return "SH"
        if code.startswith("399"):
            return "SZ"
        if code.startswith("899"):
            return "BJ"
        raise ValueError(f"Cannot infer exchange for index code: {code!r}")

    if asset_type == "etf":
        if code.startswith(("50", "51", "52", "56", "58")):
            return "SH"
        if code.startswith(("15", "16", "18")):
            return "SZ"
        raise ValueError(f"Cannot infer exchange for ETF code: {code!r}")

    # Default: stock
    if code.startswith(("60", "68", "900")):
        return "SH"
    if code.startswith(("00", "30", "200")):
        return "SZ"
    if code.startswith(("43", "83", "87", "88", "92")):
        return "BJ"
    raise ValueError(f"Cannot infer exchange for stock code: {code!r}")


def normalize_symbol(symbol: str, asset_type: str = "stock") -> str:
    """Normalize a symbol into standard `XXXXXX.SH|SZ|BJ` format."""
    if not isinstance(symbol, str):
        raise ValueError(f"Symbol must be str, got {type(symbol).__name__}")  # noqa: TRY004 -- preserve public ValueError contract
    raw = symbol.strip()
    if not raw:
        raise ValueError("Empty symbol")

    m = _STD_RE.match(raw)
    if m:
        return f"{m.group(1)}.{m.group(2).upper()}"

    m = _PREFIX_RE.match(raw)
    if m:
        return f"{m.group(2)}.{m.group(1).upper()}"

    m = _BARE_RE.match(raw)
    if m:
        exch = infer_exchange(m.group(1), asset_type=asset_type)
        return f"{m.group(1)}.{exch}"

    raise ValueError(f"Unsupported symbol format: {symbol!r}")


def to_tencent_code(symbol: str, asset_type: str = "stock") -> str:
    """Convert standard or bare symbol to Tencent format (`sh600519`, `sz000001`, `bj830799`)."""
    std = normalize_symbol(symbol, asset_type=asset_type)
    code, exch = std.split(".")
    return f"{exch.lower()}{code}"


def to_sina_code(symbol: str, asset_type: str = "stock") -> str:
    """Convert standard or bare symbol to Sina format (`sh600519`, `sz000001`, `bj830799`)."""
    return to_tencent_code(symbol, asset_type=asset_type)


def from_vendor_code(vendor_code: str) -> str:
    """Convert `sh600519` / `sz000001` / `bj830799` back to `600519.SH` / `000001.SZ` / `830799.BJ`."""
    if not isinstance(vendor_code, str):
        raise ValueError(f"Vendor code must be str, got {type(vendor_code).__name__}")  # noqa: TRY004 -- preserve public ValueError contract
    raw = vendor_code.strip()
    m = _PREFIX_RE.match(raw)
    if not m:
        raise ValueError(f"Unsupported vendor code format: {vendor_code!r}")
    return f"{m.group(2)}.{m.group(1).upper()}"
