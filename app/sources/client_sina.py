"""Sina Finance HTTP client for recent 5 trading days 1-minute historical bars."""
from __future__ import annotations

import json
import logging
import math
import re
import threading
import time
from datetime import datetime

import httpx

from .errors import ProviderRequestError
from .symbols import from_vendor_code, to_sina_code

logger = logging.getLogger(__name__)

_SINA_KLINE_URL = (
    "https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20_data=/CN_MarketDataService.getKLineData"
)
_SINA_DAILY_URL = (
    "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData"
)
_JSONP_RE = re.compile(r"=\s*\((.*)\)\s*;?\s*$", re.DOTALL)
_MINUTE_MAX_RETRIES = 2
_MINUTE_RETRY_BASE_DELAY = 0.4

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


def _is_retryable_sina_error(exc: Exception) -> bool:
    """Return True only for timeouts, connection/transport errors, or HTTP 5xx."""
    if isinstance(exc, httpx.TimeoutException):
        return True
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code if exc.response is not None else 0
        return 500 <= status < 600
    if isinstance(exc, httpx.TransportError):
        return True
    return False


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

    def fetch_daily_unadjusted(
        self,
        symbol: str,
        *,
        asset_type: str = "stock",
        datalen: int = 10000,
    ) -> list[dict]:
        """Fetch unadjusted daily bars (`scale=240`) from Sina Finance."""
        sina_code = to_sina_code(symbol, asset_type=asset_type)
        std_symbol = from_vendor_code(sina_code)
        last_exc: Exception | None = None
        data: object = None
        for attempt in range(3):
            try:
                with self._sem:
                    resp = self._client.get(
                        _SINA_DAILY_URL,
                        params={
                            "symbol": sina_code,
                            "scale": "240",
                            "ma": "no",
                            "datalen": str(datalen),
                        },
                    )
                    resp.raise_for_status()
                    raw_json = _extract_json_payload(resp.text)
                    data = json.loads(raw_json)
                break
            except httpx.HTTPStatusError as exc:
                last_exc = exc
                status_code = exc.response.status_code if exc.response is not None else None
                if status_code == 501:
                    raise ProviderRequestError(
                        f"Sina daily HTTP 501 for {std_symbol}: {exc}",
                        status_code=501,
                        permanent=True,
                    ) from exc
                if attempt < 2:
                    time.sleep(0.4 * (2**attempt))
            except (httpx.HTTPError, ValueError, json.JSONDecodeError) as exc:
                last_exc = exc
                if attempt < 2:
                    time.sleep(0.4 * (2**attempt))
        if data is None:
            if last_exc is not None:
                raise ProviderRequestError(f"Sina daily request failed for {std_symbol}: {last_exc}") from last_exc
            return []
        if not isinstance(data, list):
            return []

        bars: list[dict] = []
        for item in data:
            if not isinstance(item, dict):
                continue
            day_str = str(item.get("day") or "").strip()[:10]
            if len(day_str) != 10:
                continue
            try:
                o = float(item["open"])
                c = float(item["close"])
                h = float(item["high"])
                l = float(item["low"])
                vol_shares = float(item.get("volume") or 0.0)
            except (KeyError, TypeError, ValueError):
                continue
            if c <= 0:
                continue
            bars.append(
                {
                    "symbol": std_symbol,
                    "date": day_str,
                    "open": o,
                    "high": h,
                    "low": l,
                    "close": c,
                    "volume": int(vol_shares // 100),
                    "amount": None,
                }
            )
        bars.sort(key=lambda b: b["date"])
        return bars

    def fetch_minute_history(
        self,
        symbol: str,
        asset_type: str = "stock",
        datalen: int = 1200,
        scale: int = 1,
    ) -> list[dict]:
        """Fetch recent 1m bars (up to ~5 trading days) for a single symbol.

        Sina returns volume in shares (股); converted to lots (手 = shares / 100).
        Turnover `amount` is parsed in yuan (元) when provided by Sina, or `None` if absent.
        Retries up to 2 times with exponential backoff on timeout, transport error, or HTTP 5xx.
        """
        if scale not in (1, 5, 15, 30, 60):
            raise ValueError("Unsupported minute scale")
        sina_code = to_sina_code(symbol, asset_type=asset_type)
        std_symbol = from_vendor_code(sina_code)

        data: object = None
        for attempt in range(_MINUTE_MAX_RETRIES + 1):
            try:
                with self._sem:
                    resp = self._client.get(
                        _SINA_KLINE_URL,
                        params={
                            "symbol": sina_code,
                            "scale": str(scale),
                            "ma": "no",
                            "datalen": str(datalen),
                        },
                    )
                    resp.raise_for_status()
                    raw_json = _extract_json_payload(resp.text)
                    data = json.loads(raw_json)
                break
            except httpx.HTTPStatusError as exc:
                status_code = exc.response.status_code if exc.response is not None else None
                if attempt < _MINUTE_MAX_RETRIES and _is_retryable_sina_error(exc):
                    delay = _MINUTE_RETRY_BASE_DELAY * (2**attempt)
                    logger.warning(
                        "Sina minute HTTP %s for %s (retry %d/%d in %.1fs)",
                        status_code,
                        std_symbol,
                        attempt + 1,
                        _MINUTE_MAX_RETRIES,
                        delay,
                    )
                    time.sleep(delay)
                    continue
                raise ProviderRequestError(
                    f"Sina minute request failed for {std_symbol}: {exc}",
                    status_code=status_code,
                ) from exc
            except httpx.HTTPError as exc:
                if attempt < _MINUTE_MAX_RETRIES and _is_retryable_sina_error(exc):
                    delay = _MINUTE_RETRY_BASE_DELAY * (2**attempt)
                    logger.warning(
                        "Sina minute %s for %s (retry %d/%d in %.1fs): %s",
                        type(exc).__name__,
                        std_symbol,
                        attempt + 1,
                        _MINUTE_MAX_RETRIES,
                        delay,
                        exc,
                    )
                    time.sleep(delay)
                    continue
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
            raw_amt = item.get("amount")
            amt_yuan: float | None = None
            if raw_amt is not None and raw_amt != "":
                try:
                    parsed_amt = float(raw_amt)
                    if math.isfinite(parsed_amt) and parsed_amt >= 0.0:
                        amt_yuan = parsed_amt
                except (TypeError, ValueError):
                    amt_yuan = None
            bars.append(
                {
                    "symbol": std_symbol,
                    "datetime": dt,
                    "open": open_px,
                    "high": high_px,
                    "low": low_px,
                    "close": close_px,
                    "volume": max(0.0, vol_shares / 100.0),
                    "amount": amt_yuan,
                }
            )
        return bars

    def fetch_realtime_batch(
        self,
        symbols: list[str],
        *,
        asset_type: str = "stock",
    ) -> list[dict[str, object]]:
        """Fetch real-time quotes from Sina hq.sinajs.cn as backup.

        Sina returns volume in shares (股), so we divide by 100 (floor) to get lots (手).
        Sina returns amount directly in yuan (元).
        """
        if not symbols:
            return []
        vcodes = []
        seen: set[str] = set()
        for s in symbols:
            try:
                vc = to_sina_code(s, asset_type=asset_type)
            except ValueError:
                continue
            if vc not in seen:
                seen.add(vc)
                vcodes.append(vc)
        if not vcodes:
            return []

        rows: list[dict[str, object]] = []
        for i in range(0, len(vcodes), 80):
            chunk = vcodes[i : i + 80]
            url = f"https://hq.sinajs.cn/list={','.join(chunk)}"
            try:
                with self._sem:
                    resp = self._client.get(url)
                    resp.raise_for_status()
            except httpx.HTTPError as exc:
                raise ProviderRequestError(f"Sina realtime failed: {exc}") from exc

            for line in resp.text.splitlines():
                m = re.match(r'^var\s+hq_str_([a-z]{2}\d{6})="([^"]*)";', line.strip())
                if not m:
                    continue
                vc, payload = m.group(1), m.group(2)
                parts = payload.split(",")
                if len(parts) < 32:
                    continue
                std = from_vendor_code(vc)
                try:
                    name = parts[0].strip()
                    open_px = float(parts[1])
                    prev_close = float(parts[2])
                    last_price = float(parts[3])
                    high_px = float(parts[4])
                    low_px = float(parts[5])
                    vol_lots = int(float(parts[8]) // 100)
                    amt_yuan = float(parts[9])
                    dt_str = f"{parts[30]} {parts[31]}"
                    dt = datetime.strptime(dt_str, "%Y-%m-%d %H:%M:%S")
                    from datetime import timedelta, timezone
                    ts_ms = int(dt.replace(tzinfo=timezone(timedelta(hours=8))).timestamp() * 1000)
                except (ValueError, IndexError):
                    continue

                if prev_close > 0.0 and last_price > 0.0:
                    change_amt: float | None = round(last_price - prev_close, 4)
                    change_pct: float | None = round((last_price - prev_close) / prev_close, 6)
                    amplitude: float | None = (
                        round((high_px - low_px) / prev_close, 6) if high_px >= low_px and high_px > 0 else None
                    )
                else:
                    change_amt = None
                    change_pct = None
                    amplitude = None

                rows.append(
                    {
                        "symbol": std,
                        "name": name,
                        "last_price": last_price,
                        "prev_close": prev_close,
                        "open": open_px,
                        "high": high_px,
                        "low": low_px,
                        "volume": vol_lots,
                        "amount": amt_yuan,
                        "change_pct": change_pct,
                        "change_amount": change_amt,
                        "amplitude": amplitude,
                        "turnover_rate": None,
                        "timestamp": ts_ms,
                    }
                )
        return rows
