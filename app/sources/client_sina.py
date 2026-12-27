"""Sina Finance HTTP client for recent 5 trading days 1-minute historical bars."""
from __future__ import annotations

import json
import logging
import re
import threading
from datetime import datetime

import httpx

from .errors import ProviderRequestError
from .symbols import from_vendor_code, to_sina_code

logger = logging.getLogger(__name__)

_SINA_KLINE_URL = (
    "https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20_data=/CN_MarketDataService.getKLineData"
)
_JSONP_RE = re.compile(r"=\s*\((.*)\)\s*;?\s*$", re.DOTALL)

_DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Referer": "https://finance.sina.com.cn/",
}


def _extract_json_payload(text: str) -> str:
    stripped = text.strip()
    if stripped.startswith("[") or stripped == "null":
        return stripped
    m = _JSONP_RE.search(stripped)
    if m:
        return m.group(1).strip()
    raise ValueError("Unrecognized Sina JSONP response format")


class SinaClient:
    """Thread-safe Sina Finance HTTP client for 1m history (up to ~5 trading days)."""

    def __init__(self, timeout: float = 10.0, max_workers: int = 4) -> None:
        self._timeout = timeout
        self._sem = threading.Semaphore(max(1, min(max_workers, 6)))
        self._lock = threading.Lock()
        self._client = httpx.Client(
            timeout=timeout,
            headers=_DEFAULT_HEADERS,
            limits=httpx.Limits(max_connections=12, max_keepalive_connections=6),
        )

    def close(self) -> None:
        with self._lock:
            self._client.close()

    def fetch_minute_history(
        self,
        symbol: str,
        asset_type: str = "stock",
        datalen: int = 1200,
    ) -> list[dict]:
        """Fetch recent 1m bars (up to ~5 trading days) for a single symbol.

        Sina returns volume in shares (股); converted to lots (手 = shares / 100).
        Sina does not provide turnover amount, so `amount` is set to `None`.
        """
        sina_code = to_sina_code(symbol, asset_type=asset_type)
        std_symbol = from_vendor_code(sina_code)

        try:
            with self._sem:
                resp = self._client.get(
                    _SINA_KLINE_URL,
                    params={
                        "symbol": sina_code,
                        "scale": "1",
                        "ma": "no",
                        "datalen": str(datalen),
                    },
                )
                resp.raise_for_status()
                raw_json = _extract_json_payload(resp.text)
                data = json.loads(raw_json)
        except httpx.HTTPError as exc:
            raise ProviderRequestError(f"Sina minute request failed for {std_symbol}: {exc}") from exc
        except (ValueError, json.JSONDecodeError) as exc:
            raise ProviderRequestError(f"Sina minute invalid response for {std_symbol}: {exc}") from exc

        if data is None:
            return []
        if not isinstance(data, list):
            raise ProviderRequestError(f"Sina minute unexpected payload type for {std_symbol}")

        bars: list[dict] = []
        for item in data:
            if not isinstance(item, dict):
                continue
            day_str = str(item.get("day") or "").strip()
            if not day_str:
                continue
            try:
                dt = datetime.strptime(day_str, "%Y-%m-%d %H:%M:%S")
                open_px = float(item["open"])
                high_px = float(item["high"])
                low_px = float(item["low"])
                close_px = float(item["close"])
                vol_shares = float(item["volume"])
            except (KeyError, TypeError, ValueError):
                continue
            if close_px <= 0.0:
                continue
            bars.append(
                {
                    "symbol": std_symbol,
                    "datetime": dt,
                    "open": open_px,
                    "high": high_px,
                    "low": low_px,
                    "close": close_px,
                    "volume": max(0.0, vol_shares / 100.0),
                    "amount": None,
                }
            )
        return bars
