"""Tencent Finance HTTP client for batch snapshots (depth5 + intraday) and 1m intraday bars."""
from __future__ import annotations

import logging
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import httpx

from .errors import ProviderRequestError
from .symbols import from_vendor_code, to_tencent_code

logger = logging.getLogger(__name__)

_BJ_TZ = timezone(timedelta(hours=8))
_QUOTE_URL = "https://qt.gtimg.cn/q={codes}"
_MINUTE_URL = "https://web.ifzq.gtimg.cn/appstock/app/minute/query"
_LINE_RE = re.compile(r'v_([a-z]{2}\d{6})="([^"]*)";?')

_DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Referer": "https://gu.qq.com/",
}


@dataclass(slots=True)
class QuoteSnapshot:
    """Parsed Tencent real-time snapshot for one symbol."""

    symbol: str
    price: float
    prev_close: float
    open: float
    high: float
    low: float
    cum_volume_lots: float
    cum_amount_yuan: float | None
    bids: list[list[float | int]]
    asks: list[list[float | int]]
    bid_volumes: list[int]
    ask_volumes: list[int]
    timestamp_ms: int
    beijing_dt: datetime
    suspended: bool


def _safe_float(val: str, default: float = 0.0) -> float:
    try:
        return float(val) if val else default
    except (TypeError, ValueError):
        return default


def _safe_int(val: str, default: int = 0) -> int:
    try:
        return int(float(val)) if val else default
    except (TypeError, ValueError):
        return default


def _parse_beijing_ts(raw_ts: str) -> tuple[datetime, int]:
    """Parse Tencent `YYYYMMDDHHMMSS` into (naive Beijing datetime, epoch_ms)."""
    text = (raw_ts or "").strip()
    if len(text) >= 14 and text[:14].isdigit():
        dt = datetime.strptime(text[:14], "%Y%m%d%H%M%S")
        epoch_ms = int(dt.replace(tzinfo=_BJ_TZ).timestamp() * 1000)
        return dt, epoch_ms
    now_bj = datetime.now(_BJ_TZ).replace(tzinfo=None, microsecond=0)
    epoch_ms = int(now_bj.replace(tzinfo=_BJ_TZ).timestamp() * 1000)
    return now_bj, epoch_ms


def _parse_cum_amount(parts: list[str]) -> float | None:
    """Extract cumulative turnover in yuan from Tencent snapshot fields."""
    # Field 35 is often `price/volume_shares/amount_yuan`
    if len(parts) > 35 and "/" in parts[35]:
        sub = parts[35].split("/")
        if len(sub) >= 3:
            amt = _safe_float(sub[2], -1.0)
            if amt >= 0.0:
                return amt
    # Field 37 is turnover in 10,000 yuan (万元)
    if len(parts) > 37 and parts[37]:
        amt_wan = _safe_float(parts[37], -1.0)
        if amt_wan >= 0.0:
            return amt_wan * 10000.0
    return None


def parse_tencent_quote_line(vendor_code: str, payload: str) -> QuoteSnapshot | None:
    """Parse a single `v_sh600519="..."` payload into QuoteSnapshot."""
    parts = payload.split("~")
    if len(parts) < 31:
        return None

    symbol = from_vendor_code(vendor_code)
    price = _safe_float(parts[3])
    prev_close = _safe_float(parts[4])
    open_price = _safe_float(parts[5])
    cum_vol_lots = _safe_float(parts[36]) if len(parts) > 36 and parts[36] else _safe_float(parts[6])
    cum_amt_yuan = _parse_cum_amount(parts)

    high = _safe_float(parts[33]) if len(parts) > 33 and parts[33] else price
    low = _safe_float(parts[34]) if len(parts) > 34 and parts[34] else price

    bids: list[list[float | int]] = []
    bid_volumes: list[int] = []
    for i in range(5):
        p = _safe_float(parts[9 + i * 2])
        v = _safe_int(parts[10 + i * 2])
        bids.append([p, v])
        bid_volumes.append(v)

    asks: list[list[float | int]] = []
    ask_volumes: list[int] = []
    for i in range(5):
        p = _safe_float(parts[19 + i * 2])
        v = _safe_int(parts[20 + i * 2])
        asks.append([p, v])
        ask_volumes.append(v)

    beijing_dt, timestamp_ms = _parse_beijing_ts(parts[30])

    # Suspended / delisted / missing order book detection:
    # Real limit-up has bids[0] > 0 and asks[0] == [0, 0]; real limit-down has asks[0] > 0 and bids[0] == [0, 0].
    # Only when BOTH all bid prices <= 0 AND all ask prices <= 0 (or price <= 0 with no quotes) is it suspended/missing.
    has_any_bid_price = any(b[0] > 0 for b in bids)
    has_any_ask_price = any(a[0] > 0 for a in asks)
    suspended = (price <= 0.0 and open_price <= 0.0) or (not has_any_bid_price and not has_any_ask_price)

    return QuoteSnapshot(
        symbol=symbol,
        price=price,
        prev_close=prev_close,
        open=open_price,
        high=high,
        low=low,
        cum_volume_lots=cum_vol_lots,
        cum_amount_yuan=cum_amt_yuan,
        bids=bids,
        asks=asks,
        bid_volumes=bid_volumes,
        ask_volumes=ask_volumes,
        timestamp_ms=timestamp_ms,
        beijing_dt=beijing_dt,
        suspended=suspended,
    )


class TencentClient:
    """Thread-safe Tencent Finance HTTP client."""

    def __init__(self, timeout: float = 8.0, max_workers: int = 6, batch_size: int = 80) -> None:
        self._timeout = timeout
        self._max_workers = max(1, min(max_workers, 8))
        self._batch_size = max(1, min(batch_size, 100))
        self._sem = threading.Semaphore(self._max_workers)
        self._lock = threading.Lock()
        self._client = httpx.Client(
            timeout=timeout,
            headers=_DEFAULT_HEADERS,
            limits=httpx.Limits(max_connections=16, max_keepalive_connections=8),
        )

    def close(self) -> None:
        with self._lock:
            self._client.close()

    def _fetch_single_batch(self, vendor_codes: list[str]) -> dict[str, QuoteSnapshot]:
        if not vendor_codes:
            return {}
        url = _QUOTE_URL.format(codes=",".join(vendor_codes))
        with self._sem:
            resp = self._client.get(url)
            resp.raise_for_status()
            text = resp.content.decode("gbk", errors="replace")

        out: dict[str, QuoteSnapshot] = {}
        for line in text.splitlines():
            line = line.strip()
            if not line:
                continue
            m = _LINE_RE.match(line)
            if not m:
                continue
            vendor_code, payload = m.group(1), m.group(2)
            if not payload:
                continue
            snap = parse_tencent_quote_line(vendor_code, payload)
            if snap is not None:
                out[snap.symbol] = snap
        return out

    def fetch_quotes_batch(
        self,
        symbols: list[str],
        asset_type: str = "stock",
    ) -> dict[str, QuoteSnapshot]:
        """Fetch real-time snapshots in bounded concurrent batches.

        Single batch failures log a warning and are skipped so they do not fail other batches.
        """
        if not symbols:
            return {}

        code_pairs: list[tuple[str, str]] = []
        for sym in symbols:
            try:
                code_pairs.append((sym, to_tencent_code(sym, asset_type=asset_type)))
            except ValueError as exc:
                logger.warning("Skipping invalid symbol %r: %s", sym, exc)

        if not code_pairs:
            return {}

        batches = [
            [vc for _, vc in code_pairs[i : i + self._batch_size]]
            for i in range(0, len(code_pairs), self._batch_size)
        ]

        results: dict[str, QuoteSnapshot] = {}
        if len(batches) == 1:
            try:
                results.update(self._fetch_single_batch(batches[0]))
            except Exception as exc:  # noqa: BLE001
                logger.warning("Tencent snapshot batch 1/1 failed (%d symbols): %s", len(batches[0]), exc)
            return results

        with ThreadPoolExecutor(max_workers=self._max_workers) as pool:
            future_map = {
                pool.submit(self._fetch_single_batch, batch): (idx + 1, len(batch))
                for idx, batch in enumerate(batches)
            }
            for fut in as_completed(future_map):
                batch_idx, batch_len = future_map[fut]
                try:
                    results.update(fut.result())
                except Exception as exc:  # noqa: BLE001
                    logger.warning(
                        "Tencent snapshot batch %d/%d failed (%d symbols): %s",
                        batch_idx,
                        len(batches),
                        batch_len,
                        exc,
                    )
        return results

    def fetch_depth_batch(self, symbols: list[str]) -> dict[str, dict]:
        """Fetch 5-level order books keyed by standard symbol.

        Omits suspended, delisted, or missing order-book symbols instead of fabricating 0s.
        """
        snaps = {}
        for kind in ("stock", "etf"):
            group = [s for s in symbols if ("etf" if s[:2] in
                     ("50", "51", "52", "56", "58", "15", "16", "18") else "stock") == kind]
            if group:
                snaps.update(self.fetch_quotes_batch(group, asset_type=kind))
        depth: dict[str, dict] = {}
        for sym, snap in snaps.items():
            if snap.suspended:
                continue
            depth[sym] = {
                "asks": snap.asks,
                "bids": snap.bids,
                "ask_volumes": snap.ask_volumes,
                "bid_volumes": snap.bid_volumes,
                "timestamp": snap.timestamp_ms,
            }
        return depth

    def fetch_intraday_minute(self, symbol: str, asset_type: str = "stock") -> list[dict]:
        """Fetch today's 1-minute bars from Tencent minute query endpoint."""
        tc_code = to_tencent_code(symbol, asset_type=asset_type)
        std_symbol = from_vendor_code(tc_code)
        try:
            with self._sem:
                resp = self._client.get(_MINUTE_URL, params={"code": tc_code})
                resp.raise_for_status()
                body = resp.json()
        except httpx.HTTPError as exc:
            raise ProviderRequestError(f"Tencent minute request failed for {std_symbol}: {exc}") from exc
        except ValueError as exc:
            raise ProviderRequestError(f"Tencent minute invalid JSON for {std_symbol}: {exc}") from exc

        if not isinstance(body, dict) or body.get("code", -1) != 0:
            raise ProviderRequestError(f"Tencent minute API error for {std_symbol}: {body}")

        node = (body.get("data") or {}).get(tc_code) or {}
        minute_block = node.get("data") or {}
        trade_date_str = str(minute_block.get("date") or "").strip()
        raw_rows = minute_block.get("data") or []
        if not trade_date_str or len(trade_date_str) != 8 or not raw_rows:
            return []

        base_date = datetime.strptime(trade_date_str, "%Y%m%d")
        bars: list[dict] = []
        prev_cum_vol: float | None = None
        prev_cum_amt: float | None = None
        prev_price: float | None = None

        for entry in raw_rows:
            if not isinstance(entry, str):
                continue
            tokens = entry.split()
            if len(tokens) < 3:
                continue
            hhmm = tokens[0]
            if len(hhmm) != 4 or not hhmm.isdigit():
                continue
            hour = int(hhmm[:2])
            minute = int(hhmm[2:])
            price = _safe_float(tokens[1], -1.0)
            if price <= 0.0:
                continue
            cur_cum_vol = _safe_float(tokens[2], 0.0)
            cur_cum_amt = _safe_float(tokens[3], -1.0) if len(tokens) >= 4 else None

            if prev_cum_vol is None:
                vol = max(0.0, cur_cum_vol)
            else:
                vol = max(0.0, cur_cum_vol - prev_cum_vol)
            prev_cum_vol = cur_cum_vol

            if cur_cum_amt is not None and cur_cum_amt >= 0.0:
                if prev_cum_amt is None:
                    amt: float | None = max(0.0, cur_cum_amt)
                else:
                    amt = max(0.0, cur_cum_amt - prev_cum_amt)
                prev_cum_amt = cur_cum_amt
            else:
                amt = None

            dt = base_date.replace(hour=hour, minute=minute, second=0, microsecond=0)
            open_px = prev_price if prev_price is not None else price
            high_px = max(open_px, price)
            low_px = min(open_px, price)
            prev_price = price

            bars.append(
                {
                    "symbol": std_symbol,
                    "datetime": dt,
                    "open": float(open_px),
                    "high": float(high_px),
                    "low": float(low_px),
                    "close": float(price),
                    "volume": float(vol),
                    "amount": float(amt) if amt is not None else None,
                }
            )
        return bars

    def fetch_realtime_batch(
        self,
        symbols: list[str],
        *,
        asset_type: str = "stock",
    ) -> list[dict[str, object]]:
        """Fetch real-time snapshot rows normalized to canonical units:

        - `volume`: lots (手); Tencent already returns stock/ETF volume in lots.
        - `amount`: yuan (元).
        - `change_pct`, `amplitude`, `turnover_rate`: decimal ratios (0.0366 = 3.66%).
        """
        if not symbols:
            return []
        vcodes: list[str] = []
        seen: set[str] = set()
        for s in symbols:
            try:
                vc = to_tencent_code(s, asset_type=asset_type)
            except ValueError:
                continue
            if vc not in seen:
                seen.add(vc)
                vcodes.append(vc)
        if not vcodes:
            return []

        chunks = [vcodes[i : i + self._batch_size] for i in range(0, len(vcodes), self._batch_size)]
        out: list[dict[str, object]] = []
        with ThreadPoolExecutor(max_workers=min(self._max_workers, len(chunks))) as pool:
            futs = []
            for ch in chunks:
                url = _QUOTE_URL.format(codes=",".join(ch))
                futs.append(pool.submit(self._fetch_realtime_chunk, url))
            for fut in as_completed(futs):
                out.extend(fut.result())
        return out

    def _fetch_realtime_chunk(self, url: str) -> list[dict[str, object]]:
        with self._sem:
            resp = self._client.get(url)
            resp.raise_for_status()
            text = resp.text
        rows: list[dict[str, object]] = []
        for match in _LINE_RE.finditer(text):
            vc, payload = match.group(1), match.group(2)
            parts = payload.split("~")
            if len(parts) < 35:
                continue
            std = from_vendor_code(vc)
            name = parts[1].strip()
            last_price = _safe_float(parts[3], 0.0)
            prev_close = _safe_float(parts[4], 0.0)
            open_px = _safe_float(parts[5], 0.0)
            high_px = _safe_float(parts[33], last_price) if len(parts) > 33 and parts[33] else last_price
            low_px = _safe_float(parts[34], last_price) if len(parts) > 34 and parts[34] else last_price
            raw_vol = _safe_float(parts[36], 0.0) if len(parts) > 36 and parts[36] else _safe_float(parts[6], 0.0)
            amt_yuan = _parse_cum_amount(parts)
            # Tencent returns STAR Market (688/689) volume in shares instead of lots (手)
            code = std.split(".", 1)[0]
            if code.startswith(("688", "689")):
                vol_lots = int(raw_vol // 100)
            else:
                vol_lots = int(raw_vol)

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

            turnover_raw = _safe_float(parts[38], -1.0) if len(parts) > 38 and parts[38] else -1.0
            turnover_rate = round(turnover_raw / 100.0, 6) if turnover_raw >= 0.0 else None
            _, ts_ms = _parse_beijing_ts(parts[30])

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
                    "turnover_rate": turnover_rate,
                    "timestamp": ts_ms,
                }
            )
        return rows

    def fetch_daily_unadjusted(
        self,
        symbol: str,
        *,
        asset_type: str = "stock",
        limit: int = 800,
        beg: str | None = None,
        end: str | None = None,
    ) -> list[dict[str, object]]:
        """Fetch unadjusted daily bars from Tencent fqkline endpoint.

        Tencent returns daily volume in lots (手) and amount in 10,000 yuan (万元).
        When `beg`/`end` (`YYYYMMDD`) are provided, chunks into <=5-year windows so
        all historical bars are returned without hitting Tencent's per-call cap.
        """
        tc_code = to_tencent_code(symbol, asset_type=asset_type)
        std = from_vendor_code(tc_code)

        def _fmt_iso(s: str) -> str:
            return f"{s[:4]}-{s[4:6]}-{s[6:8]}" if len(s) == 8 and "-" not in s else s[:10]

        if beg and end:
            beg_y = int(_fmt_iso(beg)[:4])
            end_y = int(_fmt_iso(end)[:4])
            params_list: list[str] = []
            cur = beg_y
            while cur <= end_y:
                chunk_end = min(end_y, cur + 4)
                s_dt = _fmt_iso(beg) if cur == beg_y else f"{cur}-01-01"
                e_dt = _fmt_iso(end) if chunk_end == end_y else f"{chunk_end}-12-31"
                params_list.append(f"{tc_code},day,{s_dt},{e_dt},1500,")
                cur = chunk_end + 1
        else:
            params_list = [f"{tc_code},day,,,{limit},"]

        bars: list[dict[str, object]] = []
        seen_dates: set[str] = set()
        last_exc: Exception | None = None
        succeeded_chunks = 0
        for param_str in params_list:
            body = None
            for attempt in range(3):
                try:
                    with self._sem:
                        resp = self._client.get(
                            "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get",
                            params={"param": param_str},
                        )
                        resp.raise_for_status()
                        body = resp.json()
                    break
                except httpx.HTTPStatusError as exc:
                    last_exc = exc
                    status_code = exc.response.status_code if exc.response is not None else None
                    if status_code == 501:
                        # Permanent protocol/endpoint rejection (e.g. overseas IP 501):
                        # abort retries AND abort all remaining chunks for this symbol immediately.
                        raise ProviderRequestError(
                            f"Tencent daily HTTP 501 for {std} ({param_str}): {exc}",
                            status_code=501,
                            permanent=True,
                        ) from exc
                    if attempt < 2:
                        time.sleep(0.4 * (2**attempt))
                except (httpx.HTTPError, ValueError) as exc:
                    last_exc = exc
                    if attempt < 2:
                        time.sleep(0.4 * (2**attempt))
            if body is None:
                logger.warning("Tencent daily chunk skipped for %s (%s): %s", std, param_str, last_exc)
                continue
            succeeded_chunks += 1

            node = (body.get("data") or {}).get(tc_code) or {}
            raw_days = node.get("day") or []
            for item in raw_days:
                if not isinstance(item, list) or len(item) < 6:
                    continue
                dt_str = str(item[0]).strip()[:10]
                if not dt_str or dt_str in seen_dates:
                    continue
                try:
                    o = float(item[1])
                    c = float(item[2])
                    h = float(item[3])
                    l = float(item[4])
                    vol_lots = int(float(item[5]))
                except (TypeError, ValueError):
                    continue
                if c <= 0:
                    continue
                seen_dates.add(dt_str)
                amt_yuan: float | None = None
                if len(item) >= 9:
                    try:
                        amt_wan = float(item[8])
                        amt_yuan = round(amt_wan * 10000.0, 2)
                    except (TypeError, ValueError):
                        amt_yuan = None
                bars.append(
                    {
                        "symbol": std,
                        "date": dt_str,
                        "open": o,
                        "high": h,
                        "low": l,
                        "close": c,
                        "volume": vol_lots,
                        "amount": amt_yuan,
                    }
                )
        if succeeded_chunks == 0 and last_exc is not None:
            raise ProviderRequestError(f"Tencent daily failed for {std}: {last_exc}") from last_exc
        bars.sort(key=lambda b: str(b["date"]))
        return bars
