"""Market universe discovery for A-shares and exchange-traded ETFs with primary/backup failover."""
from __future__ import annotations

import logging
import re

from .config import Settings
from .sources.eastmoney_client import EastmoneyClient
from .sources.symbols import normalize_symbol
from .sources.tdx_client import TdxClient
from .storage.atomic_parquet import AtomicParquetStore

logger = logging.getLogger(__name__)

_ETF_CODE_RE = re.compile(r"^(50|51|52|56|58|15|16|18)\d{4}\.(SH|SZ)$")


def _parse_configured_symbols(raw: str, *, asset_type: str) -> list[str]:
    out: list[str] = []
    seen: set[str] = set()
    for token in (raw or "").split(","):
        cleaned = token.strip()
        if not cleaned:
            continue
        try:
            std = normalize_symbol(cleaned, asset_type=asset_type)
        except ValueError:
            continue
        if asset_type == "etf" and not _ETF_CODE_RE.match(std):
            continue
        if asset_type == "stock" and _ETF_CODE_RE.match(std):
            continue
        if std not in seen:
            seen.add(std)
            out.append(std)
    return out


class UniverseResolver:
    """Discovers full-market stock and ETF universes with error isolation and primary/backup fallback."""

    def __init__(
        self,
        settings: Settings,
        store: AtomicParquetStore,
        eastmoney_client: EastmoneyClient,
        tdx_client: TdxClient,
    ) -> None:
        self._settings = settings
        self._store = store
        self._em = eastmoney_client
        self._tdx = tdx_client

    def _extract_stocks_from_financial_cache(self) -> list[str]:
        for dataset in ("financial_shares", "financial_income"):
            df = self._store.load_df_or_none(dataset)
            if df is None or df.is_empty() or "symbol" not in df.columns:
                continue
            raw_syms = df.select("symbol").unique().to_series().to_list()
            normalized: list[str] = []
            seen: set[str] = set()
            for raw in raw_syms:
                if not raw:
                    continue
                try:
                    std = normalize_symbol(str(raw), asset_type="stock")
                except ValueError:
                    continue
                if std not in seen:
                    seen.add(std)
                    normalized.append(std)
            if normalized:
                logger.info(
                    "Stock universe extracted from local %s cache: %d symbols",
                    dataset,
                    len(normalized),
                )
                return sorted(normalized)
        return []

    def discover_stock_universe(self) -> list[str]:
        """Discover full A-share stock universe.

        Priority:
        1. Local `financial_shares` / `financial_income` Parquet cache (zero network overhead).
        2. Eastmoney full A-share list (primary remote).
        3. TDX TCP security list (backup remote).
        Always merges `RELAY_UNIVERSE_SYMBOLS` (stock symbols) if configured.
        """
        symbols = self._extract_stocks_from_financial_cache()

        if not symbols:
            try:
                symbols = self._em.fetch_stock_list()
                if symbols:
                    logger.info("Stock universe fetched from Eastmoney: %d symbols", len(symbols))
            except Exception as exc:  # noqa: BLE001
                logger.warning("Eastmoney stock universe fetch failed: %s", exc)
                symbols = []

        if not symbols:
            try:
                symbols = self._tdx.fetch_stock_list()
                if symbols:
                    logger.info("Stock universe fetched from TDX backup: %d symbols", len(symbols))
            except Exception as exc:  # noqa: BLE001
                logger.warning("TDX stock universe fetch failed: %s", exc)
                symbols = []

        configured = _parse_configured_symbols(
            self._settings.relay_universe_symbols,
            asset_type="stock",
        )
        merged = sorted(set(symbols).union(configured))
        if not merged:
            logger.warning("Stock universe discovery returned 0 symbols")
        return merged

    def discover_etf_universe(self) -> list[str]:
        """Discover full exchange-traded ETF universe (.SH/.SZ).

        Priority:
        1. Eastmoney exchange-traded ETF list (primary).
        2. TDX TCP security list filtered to exchange ETF prefixes (backup).
        Also merges any valid ETF symbols configured in `RELAY_UNIVERSE_SYMBOLS`.
        """
        symbols: list[str] = []
        try:
            symbols = self._em.fetch_etf_list()
            if symbols:
                logger.info("ETF universe fetched from Eastmoney: %d symbols", len(symbols))
        except Exception as exc:  # noqa: BLE001
            logger.warning("Eastmoney ETF universe fetch failed: %s", exc)
            symbols = []

        if not symbols:
            try:
                symbols = self._tdx.fetch_etf_list()
                if symbols:
                    logger.info("ETF universe fetched from TDX backup: %d symbols", len(symbols))
            except Exception as exc:  # noqa: BLE001
                logger.warning("TDX ETF universe fetch failed: %s", exc)
                symbols = []

        configured_etfs = _parse_configured_symbols(
            self._settings.relay_universe_symbols,
            asset_type="etf",
        )
        valid_etfs = [
            sym
            for sym in set(symbols).union(configured_etfs)
            if sym.endswith((".SH", ".SZ"))
        ]
        result = sorted(valid_etfs)
        if not result:
            logger.warning("ETF universe discovery returned 0 symbols")
        return result
