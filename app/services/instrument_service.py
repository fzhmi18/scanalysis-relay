"""Persisted instrument dimension, Eastmoney primary and SH/SZ TDX backup."""
from __future__ import annotations

import logging
from datetime import datetime

import polars as pl

from ..sources.symbols import normalize_symbol
from ..storage.atomic_parquet import CacheNotReadyError
from .realtime_service import DEFAULT_INDEX_UNIVERSE

logger = logging.getLogger(__name__)
SCHEMA = {c: pl.String for c in ("symbol", "name", "exchange", "instrument_type", "board", "listing_date", "industry")}


def derive(row: dict) -> dict:
    symbol = normalize_symbol(row["symbol"], row.get("instrument_type", "stock"))
    code, exchange = symbol.split(".")
    index = (exchange == "SH" and code.startswith("000")) or code.startswith(("399", "899"))
    etf = code.startswith(("50", "51", "52", "56", "58", "15", "16", "18"))
    kind = "index" if index else "etf" if etf else "stock"
    board = None if kind != "stock" else ("北交所" if exchange == "BJ" else
            "科创板" if code.startswith("68") else "创业板" if code.startswith("30") else "主板")
    listing = str(row.get("listing_date") or "")
    try:
        listing = datetime.strptime(listing, "%Y%m%d").date().isoformat() if len(listing) == 8 else datetime.fromisoformat(listing).date().isoformat()
    except ValueError:
        listing = None
    return {"symbol": symbol, "name": row.get("name"), "exchange": exchange, "instrument_type": kind,
                "board": board, "listing_date": listing, "industry": row.get("industry")}


class InstrumentService:
    def __init__(self, store, eastmoney, tdx):
        self.store, self.eastmoney, self.tdx = store, eastmoney, tdx

    def is_ready(self):
        return self.store.is_ready("instruments")

    def refresh(self):
        source = "eastmoney"
        try:
            rows = self.eastmoney.fetch_instruments()
            if not rows:
                raise ValueError("Empty instrument source")
        except Exception:  # noqa: BLE001 -- independent provider fallback
            logger.warning("Instrument primary failed; using SH/SZ-only TDX backup")
            rows = self.tdx.fetch_instruments()
            if not rows:
                raise ValueError("Empty instrument backup")
            source = "tdx"
            # Backup cannot discover BJ. Preserve the last known BJ dimension.
            if self.store.is_ready("instruments"):
                rows += self.store.load_df("instruments").filter(pl.col("exchange") == "BJ").to_dicts()
        known = {r["symbol"]: derive(r) for r in rows}
        for symbol in DEFAULT_INDEX_UNIVERSE:
            known.setdefault(symbol, derive({"symbol": symbol}))
        df = pl.DataFrame(list(known.values()), schema=SCHEMA).sort("symbol")
        return self.store.publish("instruments", df, source=source)

    def query(self, symbols=None, exchange=None, instrument_type=None):
        if exchange is not None and exchange not in ("SH", "SZ", "BJ"):
            raise ValueError("Invalid exchange")
        if instrument_type is not None and instrument_type not in ("stock", "etf", "index"):
            raise ValueError("Invalid instrument type")
        if not self.store.is_ready("instruments"):
            raise CacheNotReadyError("instruments")
        df = self.store.load_df("instruments")
        if symbols is not None:
            df = df.filter(pl.col("symbol").is_in([normalize_symbol(s) for s in symbols]))
        if exchange:
            df = df.filter(pl.col("exchange") == exchange)
        if instrument_type:
            df = df.filter(pl.col("instrument_type") == instrument_type)
        return df.to_dicts()
