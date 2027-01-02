"""Pure-Python Tongdaxin (TDX) TCP & HTTP client for xdxr, gpcw financials, daily bars, and quotes."""
from __future__ import annotations

import io
import logging
import math
import socket
import struct
import threading
import zipfile
import zlib
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

import httpx

from .errors import ProviderRequestError
from .symbols import normalize_symbol

logger = logging.getLogger(__name__)
MINUTE_CATEGORIES = {1: 7, 5: 0, 15: 1, 30: 2, 60: 3}


def decode_minute_datetime(raw: bytes) -> datetime:
    day, minutes = struct.unpack("<HH", raw)
    return datetime(2004 + (day >> 11), (day & 2047) // 100,
                    (day & 2047) % 100, minutes // 60, minutes % 60)

DEFAULT_TDX_HOSTS: tuple[tuple[str, int], ...] = (
    ("180.153.18.170", 7709),
    ("218.75.126.9", 7709),
    ("119.147.212.81", 7709),
    ("112.74.214.43", 7709),
    ("221.231.141.60", 7709),
    ("101.227.73.20", 7709),
    ("14.215.128.18", 7709),
    ("59.173.18.140", 7709),
)

_GPCW_BASE_URL = "http://down.tdx.com.cn:8001/tdxfin"

# TDX gpcwYYYYMMDD.dat float32 field index mapping (0-based, matching TDX FINANCE() / pytdx HistoryFinancialReader).
# Note: TDX stores monetary values in yuan (元) and share counts in shares (股),
# while percentage ratios (e.g. ROE/gross_margin/debt_ratio/YoY) are stored in percentage points (e.g. 12.3 = 12.3%).
# Verified against Eastmoney in scripts/verify_gateway_contract.py.
TDX_GPCW_FIELD_MAP: dict[str, dict[str, int]] = {
    "metrics": {
        "eps_basic": 0,                 # 基本每股收益 (元)
        "eps_diluted": 0,               # 稀释每股收益 (元)
        "bps": 3,                       # 每股净资产 (元)
        "ocfps": 218,                   # 每股经营现金流 (元)
        "roe": 280,                     # 净资产收益率-加权 (%)
        "roe_diluted": 196,             # 摊薄净资产收益率 (%)
        "roa": 199,                     # 总资产报酬率 (%)
        "gross_margin": 201,            # 销售毛利率 (%)
        "net_margin": 198,              # 销售净利率 (%)
        "debt_to_asset_ratio": 209,     # 资产负债率 (%)
        "revenue_yoy": 182,             # 营业收入同比增长 (%)
        "net_income_yoy": 183,          # 净利润同比增长 (%)
        "operating_cash_to_revenue": 222,  # 经营现金流/营业收入 (%)
        "inventory_turnover": 172,      # 存货周转率 (次)
    },
    "income": {
        "revenue": 73,                  # 营业收入 (元)
        "operating_cost": 74,           # 营业成本 (元)
        "selling_expense": 76,          # 销售费用 (元)
        "admin_expense": 77,            # 管理费用 (元)
        "rd_expense": 303,              # 研发费用 (元)
        "financial_expense": 79,        # 财务费用 (元)
        "operating_profit": 85,         # 营业利润 (元)
        "non_operating_income": 87,     # 营业外收入 (元)
        "non_operating_expense": 88,    # 营业外支出 (元)
        "total_profit": 91,             # 利润总额 (元)
        "income_tax": 92,               # 所得税费用 (元)
        "net_income": 94,               # 净利润 (元)
        "net_income_attributable": 95,  # 归母净利润 (元)
        "net_income_deducted": 205,     # 扣非净利润 (元)
        "basic_eps": 0,                 # 基本每股收益 (元)
        "diluted_eps": 0,               # 稀释每股收益 (元)
    },
    "balance_sheet": {
        "cash_and_equivalents": 7,      # 货币资金 (元)
        "accounts_receivable": 10,      # 应收账款 (元)
        "inventory": 16,                # 存货 (元)
        "total_current_assets": 20,     # 流动资产合计 (元)
        "fixed_assets": 26,             # 固定资产 (元)
        "intangible_assets": 32,        # 无形资产 (元)
        "goodwill": 34,                 # 商誉 (元)
        "total_non_current_assets": 38, # 非流动资产合计 (元)
        "total_assets": 39,             # 资产总计 (元)
        "short_term_borrowing": 40,     # 短期借款 (元)
        "accounts_payable": 43,         # 应付账款 (元)
        "total_current_liabilities": 53,  # 流动负债合计 (元)
        "long_term_borrowing": 54,      # 长期借款 (元)
        "total_non_current_liabilities": 61,  # 非流动负债合计 (元)
        "total_liabilities": 62,        # 负债合计 (元)
        "retained_earnings": 67,        # 未分配利润 (元)
        "equity_attributable": 270,     # 归母所有者权益 (元)
        "minority_interest": 68,        # 少数股东权益 (元)
        "total_equity": 71,             # 所有者权益合计 (元)
    },
    "cash_flow": {
        "net_operating_cash_flow": 106, # 经营活动现金流量净额 (元)
        "net_investing_cash_flow": 118, # 投资活动现金流量净额 (元)
        "net_financing_cash_flow": 127, # 筹资活动现金流量净额 (元)
        "capex": 113,                   # 购建固定资产等支付的现金 (元)
        "net_cash_change": 130,         # 现金及现金等价物净增加额 (元)
    },
    "shares": {
        "total_shares": 237,            # 总股本 (股)
        "float_shares": 238,            # 流通股本 (股)
    },
}


def parse_tdx_hosts(raw: str) -> tuple[tuple[str, int], ...]:
    if not raw.strip():
        return DEFAULT_TDX_HOSTS
    out: list[tuple[str, int]] = []
    for tok in raw.split(","):
        cleaned = tok.strip()
        if not cleaned:
            continue
        if ":" in cleaned:
            host, port_s = cleaned.rsplit(":", 1)
            try:
                out.append((host.strip(), int(port_s)))
            except ValueError:
                continue
        else:
            out.append((cleaned, 7709))
    return tuple(out) if out else DEFAULT_TDX_HOSTS


def _symbol_to_tdx(symbol: str, asset_type: str = "stock") -> tuple[int, str, str]:
    std = normalize_symbol(symbol, asset_type=asset_type)
    code, exch = std.split(".")
    market = 1 if exch == "SH" else (0 if exch == "SZ" else 2)
    return market, code, std


def _tdx_to_symbol(market: int, code: str) -> str:
    exch = "SH" if market == 1 else ("SZ" if market == 0 else "BJ")
    return f"{code}.{exch}"


def _decode_tdx_varint(data: bytes, pos: int) -> tuple[int, int]:
    """Decode TDX variable-length signed integer."""
    b = data[pos]
    pos += 1
    sign = (b & 0x40) != 0
    val = b & 0x3F
    shift = 6
    while b & 0x80:
        b = data[pos]
        pos += 1
        val |= (b & 0x7F) << shift
        shift += 7
    return (-val if sign else val), pos


def _decode_tdx_float32(raw: int) -> float:
    """Decode TDX custom 4-byte float used in daily/quote volume & amount."""
    if raw == 0:
        return 0.0
    exponent = raw >> 24
    high, middle, low = (raw >> 16) & 255, (raw >> 8) & 255, raw & 255
    leading = 2.0 ** (exponent * 2 - 127)
    mantissa = high * (2.0 ** (exponent * 2 - 134))
    if high > 128:
        mantissa = ((high & 127) * 2 + 128) * (2.0 ** (exponent * 2 - 134))
    tail = (middle * (2.0 ** (exponent * 2 - 142))
            + low * (2.0 ** (exponent * 2 - 150)))
    return leading + mantissa + tail * (2 if high & 128 else 1)



@dataclass(slots=True)
class TdxXdxrEvent:
    symbol: str
    trade_date: str
    category: int
    dividend: float
    bonus: float
    allot: float
    allot_price: float


class TdxTcpSession:
    """Single-connection TDX TCP protocol client with automatic host failover."""

    _SETUP1 = bytes.fromhex("0c0218930001030003000d0001")
    _SETUP2 = bytes.fromhex("0c0218940001030003000d0002")
    _SETUP3 = bytes.fromhex(
        "0c031899000120002000db0fd5d0c9ccd6a4a8af0000008fc22540130000d500c9ccd6a4a8af00000002"
    )

    def __init__(self, hosts: tuple[tuple[str, int], ...], timeout: float = 6.0) -> None:
        self._hosts = hosts
        self._timeout = timeout
        self._sock: socket.socket | None = None
        self._host_idx = 0

    def close(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    def _recv_exact(self, n: int) -> bytes:
        assert self._sock is not None
        chunks: list[bytes] = []
        remaining = n
        while remaining > 0:
            chunk = self._sock.recv(remaining)
            if not chunk:
                raise ConnectionError("TDX socket closed")
            chunks.append(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def _send_and_recv(self, pkt: bytes) -> bytes:
        assert self._sock is not None
        self._sock.sendall(pkt)
        header = self._recv_exact(16)
        _, _, _, _, _, zip_size, unzip_size = struct.unpack("<IIBH BHH", header)
        body = self._recv_exact(zip_size)
        if zip_size != unzip_size:
            body = zlib.decompress(body)
        return body

    def ensure_connected(self) -> None:
        if self._sock is not None:
            return
        last_exc: Exception | None = None
        for offset in range(len(self._hosts)):
            idx = (self._host_idx + offset) % len(self._hosts)
            host, port = self._hosts[idx]
            sock: socket.socket | None = None
            try:
                sock = socket.create_connection((host, port), timeout=self._timeout)
                sock.settimeout(self._timeout)
                self._sock = sock
                self._send_and_recv(self._SETUP1)
                self._send_and_recv(self._SETUP2)
                self._send_and_recv(self._SETUP3)
                self._host_idx = idx
                return
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                if sock is not None:
                    try:
                        sock.close()
                    except OSError:
                        pass
                self._sock = None
        raise ProviderRequestError(f"All TDX hosts failed: {last_exc}")

    def _request(self, pkt: bytes) -> bytes:
        for attempt in range(2):
            self.ensure_connected()
            try:
                return self._send_and_recv(pkt)
            except Exception as exc:
                self.close()
                self._host_idx = (self._host_idx + 1) % len(self._hosts)
                if attempt == 1:
                    raise ProviderRequestError(f"TDX request failed: {exc}") from exc
        raise ProviderRequestError("TDX request failed")

    def get_security_list(self, market: int, start: int = 0) -> list[tuple[str, str]]:
        """Fetch up to 1000 securities `(code, name)` for `market` (0=SZ, 1=SH) starting at `start`."""
        pkt = struct.pack(
            "<12sHH",
            bytes.fromhex("0c0118640101060006005004"),
            market,
            start,
        )
        body = self._request(pkt)
        if len(body) < 2:
            return []
        count = struct.unpack("<H", body[:2])[0]
        pos = 2
        out: list[tuple[str, str]] = []
        for _ in range(count):
            if pos + 29 > len(body):
                break
            rec = body[pos : pos + 29]
            pos += 29
            code = rec[0:6].decode("ascii", errors="ignore").strip("\x00 ")
            name = rec[8:16].decode("gbk", errors="ignore").strip("\x00 ")
            if len(code) == 6 and code.isdigit():
                out.append((code, name))
        return out

    def get_xdxr_info(self, symbol: str, asset_type: str = "stock") -> list[TdxXdxrEvent]:
        market, code, std_symbol = _symbol_to_tdx(symbol, asset_type=asset_type)
        if market not in (0, 1):
            return []
        pkt = struct.pack(
            "<12sHB6s",
            bytes.fromhex("0c1f187600010b000b000f00"),
            1,
            market,
            code.encode("ascii"),
        )
        body = self._request(pkt)
        if len(body) < 11:
            return []
        count = struct.unpack("<H", body[9:11])[0]
        pos = 11
        events: list[TdxXdxrEvent] = []
        for _ in range(count):
            if pos + 29 > len(body):
                break
            rec = body[pos : pos + 29]
            pos += 29
            _, _, _, raw_date, category = struct.unpack("<B6sBIB", rec[:13])
            if category != 1:
                continue
            fenhong, peigujia, songzhuangu, peigu = struct.unpack("<ffff", rec[13:29])
            y, m, d = raw_date // 10000, (raw_date // 100) % 100, raw_date % 100
            try:
                dt_str = date(y, m, d).isoformat()
            except ValueError:
                continue
            events.append(
                TdxXdxrEvent(
                    symbol=std_symbol,
                    trade_date=dt_str,
                    category=category,
                    dividend=max(0.0, float(fenhong) / 10.0),
                    bonus=max(0.0, float(songzhuangu) / 10.0),
                    allot=max(0.0, float(peigu) / 10.0),
                    allot_price=max(0.0, float(peigujia)),
                )
            )
        return events

    def get_minute_bars(self, symbol: str, *, asset_type: str = "stock",
                        category: int = 7, start: int = 0, count: int = 800) -> list[dict]:
        if category not in MINUTE_CATEGORIES.values():
            raise ValueError("Unsupported minute category")
        market, code, std = _symbol_to_tdx(symbol, asset_type)
        if market not in (0, 1):
            return []  # TDX security protocol has no BJ market.
        pkt = struct.pack("<12sH6sHHHHIIH", bytes.fromhex("0c0f086000011c001c002d05"),
                          market, code.encode("ascii"), category, 1, start, min(800, max(1, count)), 0, 0, 0)
        body = self._request(pkt)
        if body == b"\x20\x03":
            raise ProviderRequestError("TDX minute protocol rejected (0x0320)", permanent=True)
        if len(body) < 2:
            raise ProviderRequestError("Truncated TDX minute header")
        n = struct.unpack_from("<H", body)[0]
        if n > min(800, max(1, count)):
            raise ProviderRequestError("Invalid TDX minute count", permanent=True)
        pos, previous = 2, 0
        rows = []
        try:
            for _ in range(n):
                dt = decode_minute_datetime(body[pos:pos + 4])
                pos += 4
                diffs = []
                for _ in range(4):
                    value, pos = _decode_tdx_varint(body, pos)
                    diffs.append(value)
                vol, amount = struct.unpack_from("<II", body, pos)
                pos += 8
                opening = previous + diffs[0]
                previous = opening + diffs[1]
                # 0x052d prices use 1/1000 for both stocks and ETFs.
                prices = [opening / 1000, previous / 1000,
                          (opening + diffs[2]) / 1000, (opening + diffs[3]) / 1000]
                # Wire security-bar volume is shares; canonical relay volume is lots.
                volume = _decode_tdx_float32(vol) / 100.0
                yuan = _decode_tdx_float32(amount)
                if not all(math.isfinite(v) and v >= 0 for v in [*prices, volume, yuan]):
                    raise ValueError("Invalid TDX minute units")
                rows.append({"symbol": std, "datetime": dt, "open": prices[0], "close": prices[1],
                                 "high": prices[2], "low": prices[3], "volume": volume, "amount": yuan})
        except (IndexError, struct.error, ValueError) as exc:
            raise ProviderRequestError("Malformed TDX minute response") from exc
        return rows

    def get_daily_bars(
        self,
        symbol: str,
        *,
        asset_type: str = "stock",
        start: int = 0,
        count: int = 800,
    ) -> list[dict[str, Any]]:
        market, code, std_symbol = _symbol_to_tdx(symbol, asset_type=asset_type)
        if market not in (0, 1):
            return []
        # category 9 = daily bar; header declares 28 bytes (0x001c) including cmd 0x052d
        pkt = struct.pack(
            "<12sH6sHHHHIIH",
            bytes.fromhex("0c0f086000011c001c002d05"),
            market,
            code.encode("ascii"),
            9,
            1,
            max(0, start),
            min(800, max(1, count)),
            0,
            0,
            0,
        )
        body = self._request(pkt)
        if len(body) == 2 and body == b"\x20\x03":
            raise ProviderRequestError(
                "TDX daily bar protocol rejected (2-byte 0x0320 response)",
                permanent=True,
            )
        if len(body) <= 2:
            return []
        bar_count = struct.unpack("<H", body[:2])[0]
        pos = 2
        pre_close_int = 0
        scale = 1000.0 if asset_type == "etf" else 100.0
        bars: list[dict[str, Any]] = []
        for _ in range(bar_count):
            if pos + 4 > len(body):
                break
            raw_date = struct.unpack("<I", body[pos : pos + 4])[0]
            pos += 4
            y, m, d = raw_date // 10000, (raw_date // 100) % 100, raw_date % 100
            open_diff, pos = _decode_tdx_varint(body, pos)
            close_diff, pos = _decode_tdx_varint(body, pos)
            high_diff, pos = _decode_tdx_varint(body, pos)
            low_diff, pos = _decode_tdx_varint(body, pos)
            vol_raw, amt_raw = struct.unpack("<II", body[pos : pos + 8])
            pos += 8
            open_int = pre_close_int + open_diff
            close_int = open_int + close_diff
            high_int = open_int + high_diff
            low_int = open_int + low_diff
            pre_close_int = close_int
            try:
                dt_str = date(y, m, d).isoformat()
            except ValueError:
                continue
            bars.append(
                {
                    "symbol": std_symbol,
                    "date": dt_str,
                    "open": round(open_int / scale, 4),
                    "high": round(high_int / scale, 4),
                    "low": round(low_int / scale, 4),
                    "close": round(close_int / scale, 4),
                    "volume": int(_decode_tdx_float32(vol_raw)),
                    "amount": float(_decode_tdx_float32(amt_raw)),
                }
            )
        return bars


def parse_gpcw_dat(data: bytes) -> tuple[str, dict[str, list[float | None]]]:
    """Parse TDX `gpcwYYYYMMDD.dat` binary buffer into `(period_end_iso, {symbol: [floats...]})`."""
    if len(data) <= 20:
        raise ValueError("gpcw .dat buffer too short")
    # Header (20 bytes):
    #   [0:2]  uint16 version/flag
    #   [2:6]  uint32 report_date (YYYYMMDD)
    #   [6:8]  uint16 stock_count
    #   [8:12] uint32 unknown/reserved
    #   [12:16] uint32 record_byte_size (e.g. 2632 = 658 float32s)
    _, report_date_int, stock_count = struct.unpack("<HIH", data[:8])
    y, m, d = report_date_int // 10000, (report_date_int // 100) % 100, report_date_int % 100
    period_end = date(y, m, d).isoformat()

    rec_len = 11  # <6s B I> (6-char code + 1-byte sep + 4-byte uint32 foffset)
    header_end = 20 + stock_count * rec_len
    if stock_count <= 0 or header_end > len(data):
        raise ValueError(f"Invalid gpcw header: stock_count={stock_count}, len={len(data)}")

    records: list[tuple[str, int]] = []
    for i in range(stock_count):
        rec = data[20 + i * rec_len : 20 + (i + 1) * rec_len]
        code_raw = rec[0:6].decode("ascii", errors="ignore").strip("\x00 ")
        if len(code_raw) != 6 or not code_raw.isdigit():
            continue
        if code_raw.startswith(("60", "68", "900")):
            std = f"{code_raw}.SH"
        elif code_raw.startswith(("00", "30", "200")):
            std = f"{code_raw}.SZ"
        elif code_raw.startswith(("43", "83", "87", "88", "92")):
            std = f"{code_raw}.BJ"
        else:
            continue
        foffset = struct.unpack("<I", rec[7:11])[0]
        records.append((std, foffset))

    records.sort(key=lambda x: x[1])
    out: dict[str, list[float | None]] = {}
    for idx, (std, foffset) in enumerate(records):
        next_off = records[idx + 1][1] if idx + 1 < len(records) else len(data)
        if next_off <= foffset or next_off > len(data):
            continue
        n_floats = (next_off - foffset) // 4
        if n_floats <= 0:
            continue
        raw_vals = struct.unpack(f"<{n_floats}f", data[foffset : foffset + n_floats * 4])
        cleaned: list[float | None] = []
        for v in raw_vals:
            if not math.isfinite(v) or abs(v) > 1e20:
                cleaned.append(None)
            else:
                cleaned.append(float(v))
        out[std] = cleaned
    return period_end, out


class TdxClient:
    """High-level thread-safe TDX client for xdxr, gpcw financials, and daily bars."""

    def __init__(self, hosts_raw: str = "", timeout: float = 10.0) -> None:
        self._hosts = parse_tdx_hosts(hosts_raw)
        self._timeout = timeout
        self._lock = threading.Lock()
        self._http = httpx.Client(timeout=max(timeout, 20.0))

    def close(self) -> None:
        self._http.close()

    def fetch_instruments(self) -> list[dict]:
        """Names from decoded security lists; SH/SZ only, never synthesize BJ."""
        session = TdxTcpSession(self._hosts, min(self._timeout, 6.0))
        rows = []
        try:
            for market, exchange in ((0, "SZ"), (1, "SH")):
                for start in range(0, 30000, 1000):
                    batch = session.get_security_list(market, start)
                    for code, name in batch:
                        stock = code.startswith(("60", "68")) if market == 1 else code.startswith(("00", "30"))
                        etf = code.startswith(("51", "52", "56", "58")) if market == 1 else code.startswith("15")
                        index = code.startswith("000") if market == 1 else code.startswith("399")
                        if stock or etf or index:
                            rows.append({"symbol": f"{code}.{exchange}", "name": name,
                                             "instrument_type": "etf" if etf else "index" if index else "stock"})
                    if len(batch) < 1000:
                        break
        finally:
            session.close()
        return rows

    def fetch_minute_history(self, symbol: str, asset_type: str = "stock", *,
                             scale: int = 1, start_time: datetime | None = None,
                             max_pages: int = 10, page_size: int = 800) -> list[dict]:
        if scale not in MINUTE_CATEGORIES:
            raise ValueError("Unsupported minute scale")
        if normalize_symbol(symbol, asset_type).endswith(".BJ"):
            return []
        session = TdxTcpSession(self._hosts, min(self._timeout, 6.0))
        size = min(800, max(1, page_size))
        merged = {}
        try:
            for page in range(min(max_pages, 65535 // size)):
                batch = session.get_minute_bars(symbol, asset_type=asset_type,
                    category=MINUTE_CATEGORIES[scale], start=page * size, count=size)
                if not batch:
                    break
                previous_count = len(merged)
                for row in batch:
                    merged.setdefault(row["datetime"], row)
                if (len(batch) < size or len(merged) == previous_count
                        or (start_time and min(r["datetime"] for r in batch) <= start_time)):
                    break
        finally:
            session.close()
        return [merged[k] for k in sorted(merged)]

    def fetch_stock_list(self) -> list[str]:
        """Fetch full SH/SZ A-share stock list via TDX TCP security list."""
        session = TdxTcpSession(self._hosts, timeout=min(self._timeout, 6.0))
        seen: set[str] = set()
        try:
            for market, exch, prefixes in (
                (1, "SH", ("60", "688", "689")),
                (0, "SZ", ("00", "30")),
            ):
                start = 0
                while start < 30000:
                    batch = session.get_security_list(market, start)
                    if not batch:
                        break
                    for code, _name in batch:
                        if code.startswith(prefixes):
                            seen.add(f"{code}.{exch}")
                    if len(batch) < 1000:
                        break
                    start += len(batch)
        finally:
            session.close()
        return sorted(seen)

    def fetch_etf_list(self) -> list[str]:
        """Fetch exchange-traded ETF list (.SH/.SZ) via TDX TCP security list."""
        session = TdxTcpSession(self._hosts, timeout=min(self._timeout, 6.0))
        seen: set[str] = set()
        try:
            for market, exch, prefixes in (
                (1, "SH", ("51", "52", "56", "58")),
                (0, "SZ", ("15",)),
            ):
                start = 0
                while start < 30000:
                    batch = session.get_security_list(market, start)
                    if not batch:
                        break
                    for code, _name in batch:
                        if code.startswith(prefixes):
                            seen.add(f"{code}.{exch}")
                    if len(batch) < 1000:
                        break
                    start += len(batch)
        finally:
            session.close()
        return sorted(seen)

    def fetch_xdxr_batch(self, symbols: list[str], asset_type: str = "stock") -> list[TdxXdxrEvent]:
        session = TdxTcpSession(self._hosts, timeout=min(self._timeout, 6.0))
        events: list[TdxXdxrEvent] = []
        consecutive_errors = 0
        total = len(symbols)
        try:
            for idx, sym in enumerate(symbols, start=1):
                try:
                    events.extend(session.get_xdxr_info(sym, asset_type=asset_type))
                    consecutive_errors = 0
                except ProviderRequestError as exc:
                    consecutive_errors += 1
                    logger.warning("TDX xdxr failed for %s (%d consecutive): %s", sym, consecutive_errors, exc)
                    if consecutive_errors >= 5:
                        raise
                except Exception as exc:  # noqa: BLE001
                    logger.debug("TDX xdxr skipped for %s: %s", sym, exc)
                if idx % 500 == 0 or idx == total:
                    logger.info(
                        "TDX xdxr progress (%s): %d/%d symbols, %d raw events",
                        asset_type,
                        idx,
                        total,
                        len(events),
                    )
        finally:
            session.close()
        return events

    def fetch_daily_unadjusted(
        self,
        symbol: str,
        *,
        asset_type: str = "stock",
        beg: str | None = None,
        max_pages: int = 5,
        page_size: int = 800,
    ) -> list[dict[str, Any]]:
        """Fetch unadjusted daily bars for one symbol via TDX TCP with backward pagination."""
        beg_iso = f"{beg[:4]}-{beg[4:6]}-{beg[6:8]}" if beg and len(beg) == 8 else None
        per_page = min(800, max(1, page_size))
        session = TdxTcpSession(self._hosts, timeout=min(self._timeout, 6.0))
        chunks: list[list[dict[str, Any]]] = []
        try:
            for page in range(max_pages):
                batch = session.get_daily_bars(
                    symbol,
                    asset_type=asset_type,
                    start=page * per_page,
                    count=per_page,
                )
                if not batch:
                    break
                chunks.append(batch)
                if beg_iso and batch[0]["date"] <= beg_iso:
                    break
                if len(batch) < per_page:
                    break
        finally:
            session.close()
        if not chunks:
            return []
        # Chunks are fetched newest-page-first; reverse so overall order is chronological
        bars: list[dict[str, Any]] = []
        seen_dates: set[str] = set()
        for chunk in reversed(chunks):
            for bar in chunk:
                dt = bar["date"]
                if dt not in seen_dates:
                    seen_dates.add(dt)
                    bars.append(bar)
        bars.sort(key=lambda b: b["date"])
        return bars

    def fetch_daily_batch(
        self,
        symbols: list[str],
        *,
        asset_type: str = "stock",
        count: int = 800,
    ) -> list[dict[str, Any]]:
        session = TdxTcpSession(self._hosts, timeout=min(self._timeout, 6.0))
        rows: list[dict[str, Any]] = []
        try:
            for sym in symbols:
                rows.extend(session.get_daily_bars(sym, asset_type=asset_type, count=count))
        finally:
            session.close()
        return rows

    def list_gpcw_files(self) -> list[str]:
        """Fetch `gpcw.txt` index and return sorted zip filenames (newest first)."""
        try:
            resp = self._http.get(f"{_GPCW_BASE_URL}/gpcw.txt")
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise ProviderRequestError(f"TDX gpcw.txt fetch failed: {exc}") from exc
        files: list[str] = []
        for line in resp.text.splitlines():
            parts = line.strip().split(",")
            if parts and parts[0].endswith(".zip"):
                # Skip empty placeholder archives (e.g. 164-byte future quarter stubs)
                if len(parts) >= 3:
                    try:
                        if int(parts[2]) < 10000:
                            continue
                    except ValueError:
                        pass
                files.append(parts[0].strip())
        files.sort(reverse=True)
        return files

    def fetch_gpcw_period(self, zip_filename: str) -> tuple[str, dict[str, list[float | None]]]:
        """Download and parse one `gpcwYYYYMMDD.zip` archive."""
        url = f"{_GPCW_BASE_URL}/{zip_filename}"
        try:
            resp = self._http.get(url)
            resp.raise_for_status()
        except httpx.HTTPError as exc:
            raise ProviderRequestError(f"TDX {zip_filename} download failed: {exc}") from exc
        try:
            with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
                dat_names = [n for n in zf.namelist() if n.lower().endswith(".dat")]
                if not dat_names:
                    raise ValueError(f"No .dat file inside {zip_filename}")
                raw_dat = zf.read(dat_names[0])
        except zipfile.BadZipFile as exc:
            raise ProviderRequestError(f"Corrupt TDX zip {zip_filename}: {exc}") from exc
        return parse_gpcw_dat(raw_dat)

    def fetch_gpcw_recent_periods(self, max_periods: int = 12) -> list[tuple[str, dict[str, list[float | None]]]]:
        """Download and parse the latest `max_periods` quarterly gpcw archives."""
        files = self.list_gpcw_files()[:max_periods]
        results: list[tuple[str, dict[str, list[float | None]]]] = []
        for fname in files:
            try:
                results.append(self.fetch_gpcw_period(fname))
            except Exception as exc:  # noqa: BLE001
                logger.warning("Failed to parse %s: %s", fname, exc)
        return results
