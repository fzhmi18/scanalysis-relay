"""Binary protocol fixtures; no upstream connections."""
import struct
from datetime import datetime
from unittest.mock import Mock

import pytest

from app.cache import MinuteCache
from app.services.minute_service import MinuteService
from app.sources.circuit_breaker import SourceCircuitBreaker
from app.sources.errors import ProviderRequestError
from app.sources.tdx_client import (
    MINUTE_CATEGORIES,
    TdxClient,
    TdxTcpSession,
    decode_minute_datetime,
)
from app.storage.minute_archive import MinuteArchiveStore


def varint(value):
    remaining = abs(value)
    first = (remaining & 63) | (64 if value < 0 else 0)
    remaining >>= 6
    result = bytearray([first | (128 if remaining else 0)])
    while remaining:
        chunk = remaining & 127
        remaining >>= 7
        result.append(chunk | (128 if remaining else 0))
    return bytes(result)


def packed_time(dt):
    return struct.pack("<HH", ((dt.year - 2004) << 11) | (dt.month * 100 + dt.day), dt.hour * 60 + dt.minute)


@pytest.mark.parametrize("dt", [datetime(2004, 1, 1, 9, 31), datetime(2026, 12, 31, 15), datetime(2027, 1, 4, 13, 1)])
def test_compressed_time(dt):
    assert decode_minute_datetime(packed_time(dt)) == dt


@pytest.mark.parametrize("scale,category", MINUTE_CATEGORIES.items())
def test_binary_categories_and_units(monkeypatch, scale, category):
    session = TdxTcpSession((("unused", 0),))
    packets = []
    dt = datetime(2026, 12, 31, 9, 30 + scale) if scale < 30 else datetime(2026, 12, 31, 10, 30)
    # custom TDX float: 0x43800000 decodes to 256 shares; 0x44800000 to 1024 CNY.
    payload = struct.pack("<H", 2)
    payload += packed_time(dt) + b"".join(varint(v) for v in [10000, 100, 200, -100]) + struct.pack("<II", 0x43800000, 0x44800000)
    payload += packed_time(dt.replace(minute=31)) + b"".join(varint(v) for v in [0, -50, 50, -100]) + struct.pack("<II", 0, 0)

    def request(pkt):
        packets.append(pkt)
        return payload

    monkeypatch.setattr(session, "_request", request)
    rows = session.get_minute_bars("600519.SH", category=category)
    assert struct.unpack_from("<H", packets[0], 20)[0] == category
    assert packets[0][10:12] == b"\x2d\x05"
    assert rows[0]["datetime"] == dt
    assert (rows[0]["open"], rows[0]["close"], rows[0]["high"], rows[0]["low"]) == (10, 10.1, 10.2, 9.9)
    assert rows[1]["close"] == 10.05  # previous-close differential base
    assert rows[0]["volume"] == 2.56
    assert rows[0]["amount"] == 1024


def test_backward_pages_sorted_and_deduplicated(monkeypatch):
    calls = []
    dates = [datetime(2026, 12, 31, 9, m) for m in range(31, 36)]

    def get(self, symbol, **kwargs):
        calls.append(kwargs)
        page = kwargs["start"] // 2
        times = ([dates[3], dates[4]], [dates[2], dates[3]], [dates[0], dates[1]])[page]
        return [{"symbol": symbol, "datetime": dt} for dt in times]

    monkeypatch.setattr(TdxTcpSession, "get_minute_bars", get)
    client = TdxClient()
    try:
        rows = client.fetch_minute_history("600519.SH", scale=5, page_size=2, start_time=dates[0])
        assert [r["datetime"] for r in rows] == dates
        assert [c["start"] for c in calls] == [0, 2, 4]
        assert all(c["category"] == 0 for c in calls)
    finally:
        client.close()


def test_bj_skips_tcp(monkeypatch):
    request = Mock(side_effect=AssertionError("BJ must never contact TDX"))
    monkeypatch.setattr(TdxTcpSession, "_request", request)
    client = TdxClient()
    try:
        assert client.fetch_minute_history("920001.BJ") == []
        assert TdxTcpSession((("unused", 0),)).get_minute_bars("920001.BJ") == []
        request.assert_not_called()
    finally:
        client.close()


def test_rejection_and_permanent_fallback(tmp_path, monkeypatch):
    session = TdxTcpSession((("unused", 0),))
    monkeypatch.setattr(session, "_request", lambda pkt: b"\x20\x03")
    with pytest.raises(ProviderRequestError) as error:
        session.get_minute_bars("600519.SH")
    assert error.value.permanent
    tdx, sina, tencent, collector = Mock(), Mock(), Mock(), Mock()
    tdx.fetch_minute_history.side_effect = error.value
    sina.fetch_minute_history.return_value = [{"source": "sina"}]
    service = MinuteService(MinuteArchiveStore(tmp_path), MinuteCache(), collector, tdx, sina, tencent, SourceCircuitBreaker())
    for sym in ["600519.SH", "300750.SZ", "920001.BJ"]:
        assert service.history(sym, prefer_tdx=True) == [{"source": "sina"}]
    assert tdx.fetch_minute_history.call_count == 1
    assert sina.fetch_minute_history.call_count == 3


def test_truncated_response_isolated(monkeypatch):
    session = TdxTcpSession((("unused", 0),))
    monkeypatch.setattr(session, "_request", lambda pkt: b"\x01\x00\x00")
    with pytest.raises(ProviderRequestError):
        session.get_minute_bars("600519.SH")
