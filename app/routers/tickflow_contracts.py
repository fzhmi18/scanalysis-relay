"""Explicit TickFlow boundary conversions. Internal prices remain unadjusted.

CN volume is lots (手), amount is CNY, financial ratios are percentage points.
Naive provider times are Beijing time. Minute timestamps denote BAR_END.
"""
from __future__ import annotations

import math
from datetime import date, datetime, timedelta, timezone

BJ = timezone(timedelta(hours=8), name="Asia/Shanghai")
KLINE_FIELDS = ("timestamp", "open", "high", "low", "close", "volume", "amount")


def beijing(value: str | date | datetime) -> datetime:
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if not isinstance(value, datetime):
        value = datetime.combine(value, datetime.min.time())
    return value.replace(tzinfo=BJ) if value.tzinfo is None else value.astimezone(BJ)


def utc_ms(value: str | date | datetime) -> int:
    return int(beijing(value).timestamp() * 1000)


def from_ms(value: int | None) -> datetime | None:
    return datetime.fromtimestamp(value / 1000, tz=timezone.utc).astimezone(BJ) if value is not None else None


def objects(payload: dict) -> list[dict]:
    return [dict(zip(payload["columns"], row)) for row in payload["rows"]]


def resample(rows: list[dict], period: str) -> list[dict]:
    """Calendar week/month, or right-closed session-anchored minute buckets.

    Never create lunch/weekend/empty bars. A partial bucket keeps its scheduled
    end label; at 11:30/15:00 the close belongs to the preceding session bucket.
    """
    if period in ("1d", "1m"):
        return sorted(rows, key=lambda r: r["timestamp"])
    buckets: dict[object, list[dict]] = {}
    for row in sorted(rows, key=lambda r: r["timestamp"]):
        dt = from_ms(row["timestamp"])
        if period == "1w":
            key = dt.date() - timedelta(days=dt.weekday())
        elif period == "1M":
            key = (dt.year, dt.month)
        else:
            scale = int(period[:-1])
            minute = dt.hour * 60 + dt.minute
            if 570 <= minute <= 690:
                anchor = 570
            elif 780 <= minute <= 900:
                anchor = 780
            else:
                continue
            end = anchor + max(1, math.ceil((minute - anchor) / scale)) * scale
            key = utc_ms(dt.replace(hour=end // 60, minute=end % 60, second=0, microsecond=0))
        buckets.setdefault(key, []).append(row)
    result = []
    for key, bars in buckets.items():
        result.append({"timestamp": bars[-1]["timestamp"] if period in ("1w", "1M") else key,
                       "open": bars[0]["open"], "high": max(b["high"] for b in bars),
                       "low": min(b["low"] for b in bars), "close": bars[-1]["close"],
                       "volume": sum(b["volume"] for b in bars),
                       "amount": sum(b["amount"] for b in bars) if all(b.get("amount") is not None for b in bars) else None})
    return result


def adjusted(rows: list[dict], events: list[dict], adjust: str) -> list[dict]:
    """Multiplicative price-only adjustment using unrounded products.

    ex_factor = previous raw close / ex reference. QFQ divides prices before
    each event; HFQ multiplies prices on/after each event. No volume adjustment.
    Raw bars and persisted legacy factors are never mutated or rounded here.
    """
    if adjust == "none":
        return [dict(r) for r in rows]
    result = []
    for row in rows:
        day = from_ms(row["timestamp"]).date().isoformat()
        factors = []
        for event in events:
            if (adjust == "forward" and day < event["trade_date"]) or (
                    adjust == "backward" and day >= event["trade_date"]):
                factor = event["ex_factor"]
                # Corporate actions retain more information than the rounded
                # legacy factor. Recompute at this boundary when all inputs exist.
                fields = ("prev_close", "dividend", "bonus", "allot", "allot_price")
                if all(event.get(f) is not None for f in fields):
                    ref = ((event["prev_close"] - event["dividend"] + event["allot"] * event["allot_price"])
                           / (1 + event["bonus"] + event["allot"]))
                    factor = event["prev_close"] / ref
                if not math.isfinite(factor) or factor <= 0:
                    raise ValueError("Invalid adjustment factor")
                factors.append(factor)
        multiplier = math.prod(factors)
        if adjust == "forward":
            multiplier = 1 / multiplier
        result.append({**row, **{f: row[f] * multiplier for f in ("open", "high", "low", "close")}})
    return result


def compact(rows: list[dict], *, count: int | None, start_time: int | None, end_time: int | None) -> dict:
    rows = [r for r in rows if (start_time is None or r["timestamp"] >= start_time)
            and (end_time is None or r["timestamp"] <= end_time)]
    rows.sort(key=lambda r: r["timestamp"])
    if count is not None:
        rows = rows[-count:] if count else []
    return {field: [r.get(field) for r in rows] for field in KLINE_FIELDS}
