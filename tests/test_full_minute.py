"""Unit tests for /v1/full-minute/batch, /v1/full-minute/latest, and background collector."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from app.collector import is_continuous_trading
from app.config import Settings
from app.main import create_app
from app.sources.aggregator import SnapshotToMinuteAggregator
from app.sources.client_tencent import QuoteSnapshot
from app.sources.errors import ProviderRequestError


class _MockFullMinuteTencent:
    def __init__(self) -> None:
        self.quote_batch_calls: list[list[str]] = []
        self.intraday_calls: list[str] = []

    def fetch_quotes_batch(self, symbols: list[str], asset_type: str = "stock") -> dict[str, QuoteSnapshot]:
        self.quote_batch_calls.append(list(symbols))
        now_dt = datetime(2026, 12, 25, 10, 5, 12)
        out: dict[str, QuoteSnapshot] = {}
        for idx, sym in enumerate(symbols):
            out[sym] = QuoteSnapshot(
                symbol=sym,
                price=10.0 + idx,
                prev_close=10.0,
                open=10.0,
                high=10.5 + idx,
                low=9.9,
                cum_volume_lots=1000.0 + idx * 10,
                cum_amount_yuan=1000000.0,
                bids=[[10.0, 10]],
                asks=[[10.1, 10]],
                bid_volumes=[10],
                ask_volumes=[10],
                timestamp_ms=1798164312000,
                beijing_dt=now_dt,
                suspended=False,
            )
        return out

    def fetch_intraday_minute(self, symbol: str, asset_type: str = "stock") -> list[dict]:
        self.intraday_calls.append(symbol)
        return [
            {
                "symbol": symbol,
                "datetime": datetime(2026, 12, 25, 9, 31),
                "open": 10.0,
                "high": 10.1,
                "low": 9.9,
                "close": 10.05,
                "volume": 50.0,
                "amount": 50250.0,
            }
        ]

    def fetch_depth_batch(self, symbols: list[str]) -> dict:
        return {}

    def close(self) -> None:
        pass


class _DummySina:
    def fetch_minute_history(self, symbol: str, asset_type: str = "stock") -> list[dict]:
        return []

    def close(self) -> None:
        pass


def _valid_auth_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(200, json={"valid": True, "result": "VALID"})
        )
    )


def test_full_minute_concurrent_latest_reads_without_upstream_calls():
    tc = _MockFullMinuteTencent()
    app = create_app(
        Settings(
            license_gate_base_url="http://lg.local:3000",
            license_gate_user_id="u1",
            collector_enabled=False,
        ),
        auth_http_client=_valid_auth_client(),
        tencent_client=tc,  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer valid-key"}

    with TestClient(app) as client:
        # Register universe via /batch
        r_batch = client.post(
            "/v1/full-minute/batch",
            headers=headers,
            json={"symbols": ["600519.SH", "000001.SZ"]},
        )
        assert r_batch.status_code == 200
        assert len(tc.intraday_calls) == 2

        # Trigger single collector poll
        ingested = app.state.collector.poll_once()
        assert ingested == 2
        assert len(tc.quote_batch_calls) == 1

        # Multiple concurrent clients read /latest -> 0 additional upstream calls
        def read_latest():
            return client.get("/v1/full-minute/latest?count=3", headers=headers)

        with ThreadPoolExecutor(max_workers=6) as pool:
            responses = list(pool.map(lambda _: read_latest(), range(12)))

        expected_boot = app.state.collector.boot_id
        for resp in responses:
            assert resp.status_code == 200
            etag = resp.headers.get("etag") or ""
            assert etag.startswith(f'"v{expected_boot}-1-')
            assert etag.endswith('"')
            data = resp.json()
            assert data["columns"] == [
                "symbol",
                "datetime",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "amount",
            ]
            rows = data["rows"]
            assert len(rows) == 2
            assert {row[0] for row in rows} == {"600519.SH", "000001.SZ"}
            assert rows[0][1] == "2026-12-25T10:05:00"

        # Upstream quote_batch_calls MUST still be 1 (constant 1x load)
        assert len(tc.quote_batch_calls) == 1


def test_full_minute_etag_304_and_gzip_and_symbol_validation():
    tc = _MockFullMinuteTencent()
    app = create_app(
        Settings(
            license_gate_base_url="http://lg.local:3000",
            license_gate_user_id="u1",
            collector_enabled=False,
        ),
        auth_http_client=_valid_auth_client(),
        tencent_client=tc,  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer valid-key"}

    with TestClient(app) as client:
        # Malicious/invalid symbols must be filtered by symbols.py and never pollute universe
        r_batch = client.post(
            "/v1/full-minute/batch",
            headers=headers,
            json={"symbols": ["600519.SH", "INVALID!!", "DROP TABLE", "999999"]},
        )
        assert r_batch.status_code == 200
        assert app.state.collector.universe_symbols() == ["600519.SH"]

        # Poll once -> frame_version becomes 1
        boot_id = app.state.collector.boot_id
        app.state.collector.poll_once()
        r1 = client.get("/v1/full-minute/latest?count=3", headers=headers)
        assert r1.status_code == 200
        etag1 = r1.headers.get("etag")
        assert etag1 is not None and etag1.startswith(f'"v{boot_id}-1-')

        # Matching If-None-Match -> 304 Not Modified with empty body
        r_304 = client.get(
            "/v1/full-minute/latest?count=3",
            headers={**headers, "If-None-Match": etag1},
        )
        assert r_304.status_code == 304
        assert r_304.content == b""
        assert r_304.headers.get("etag") == etag1

        # New poll increments frame_version -> old ETag returns 200 with v...-2-...
        app.state.collector.poll_once()
        r2 = client.get(
            "/v1/full-minute/latest?count=3",
            headers={**headers, "If-None-Match": etag1},
        )
        assert r2.status_code == 200
        etag2 = r2.headers.get("etag")
        assert etag2 is not None and etag2.startswith(f'"v{boot_id}-2-')
        assert etag2 != etag1

        # Large batch response triggers GZipMiddleware (>= 1024 bytes)
        many_symbols = [f"{600000 + i}.SH" for i in range(60)]
        client.post("/v1/full-minute/batch", headers=headers, json={"symbols": many_symbols})
        app.state.collector.poll_once()
        r_gz = client.get(
            "/v1/full-minute/latest?count=3",
            headers={**headers, "Accept-Encoding": "gzip"},
        )
        assert r_gz.status_code == 200
        assert r_gz.headers.get("content-encoding") == "gzip"
        assert len(r_gz.json()["rows"]) == 61


def test_full_minute_large_batch_skips_per_symbol_backfill():
    tc = _MockFullMinuteTencent()
    app = create_app(
        Settings(
            license_gate_base_url="http://lg.local:3000",
            license_gate_user_id="u1",
            collector_enabled=False,
        ),
        auth_http_client=_valid_auth_client(),
        tencent_client=tc,  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer valid-key"}
    large_symbols = [f"{600000 + i}.SH" for i in range(205)]

    with TestClient(app) as client:
        resp = client.post("/v1/full-minute/batch", headers=headers, json={"symbols": large_symbols})
        assert resp.status_code == 200
        assert tc.intraday_calls == []
        assert len(app.state.collector.universe_symbols()) == 205


def test_universe_file_loaded_and_trading_session_window(tmp_path: Path):
    universe_file = tmp_path / "universe.txt"
    universe_file.write_text("# comment\n600519.SH\n000001.SZ, 300750.SZ\n", encoding="utf-8")

    tc = _MockFullMinuteTencent()
    app = create_app(
        Settings(
            license_gate_base_url="http://lg.local:3000",
            license_gate_user_id="u1",
            relay_universe_symbols=str(universe_file),
            collector_enabled=False,
        ),
        auth_http_client=_valid_auth_client(),
        tencent_client=tc,  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    assert app.state.collector.universe_symbols() == ["600519.SH", "000001.SZ", "300750.SZ"]

    bj = timezone(timedelta(hours=8))
    # Widened morning window: 09:24:00 - 11:31:00
    assert is_continuous_trading(datetime(2026, 12, 25, 9, 23, 59, tzinfo=bj)) is False
    assert is_continuous_trading(datetime(2026, 12, 25, 9, 24, 0, tzinfo=bj)) is True
    assert is_continuous_trading(datetime(2026, 12, 25, 10, 0, tzinfo=bj)) is True
    assert is_continuous_trading(datetime(2026, 12, 25, 11, 31, 0, tzinfo=bj)) is True
    assert is_continuous_trading(datetime(2026, 12, 25, 11, 31, 1, tzinfo=bj)) is False
    # Friday 12:00 (lunch break) -> False
    assert is_continuous_trading(datetime(2026, 12, 25, 12, 0, tzinfo=bj)) is False
    # Widened afternoon window: 12:59:00 - 15:01:00
    assert is_continuous_trading(datetime(2026, 12, 25, 12, 58, 59, tzinfo=bj)) is False
    assert is_continuous_trading(datetime(2026, 12, 25, 12, 59, 0, tzinfo=bj)) is True
    assert is_continuous_trading(datetime(2026, 12, 25, 14, 30, tzinfo=bj)) is True
    assert is_continuous_trading(datetime(2026, 12, 25, 15, 1, 0, tzinfo=bj)) is True
    assert is_continuous_trading(datetime(2026, 12, 25, 15, 1, 1, tzinfo=bj)) is False
    # Sunday 10:00 -> False
    assert is_continuous_trading(datetime(2026, 12, 27, 10, 0, tzinfo=bj)) is False


def test_full_minute_etag_no_collision_across_restarts_and_query_params():
    tc = _MockFullMinuteTencent()
    headers = {"Authorization": "Bearer valid-key"}

    app1 = create_app(
        Settings(
            license_gate_base_url="http://lg.local:3000",
            license_gate_user_id="u1",
            collector_enabled=False,
        ),
        auth_http_client=_valid_auth_client(),
        tencent_client=tc,  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    app2 = create_app(
        Settings(
            license_gate_base_url="http://lg.local:3000",
            license_gate_user_id="u1",
            collector_enabled=False,
        ),
        auth_http_client=_valid_auth_client(),
        tencent_client=tc,  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    assert app1.state.collector.boot_id != app2.state.collector.boot_id

    with TestClient(app1) as c1:
        c1.post("/v1/full-minute/batch", headers=headers, json={"symbols": ["600519.SH", "000001.SZ"]})
        app1.state.collector.poll_once()

        r_base = c1.get("/v1/full-minute/latest?count=3&symbols=600519.SH,000001.SZ", headers=headers)
        assert r_base.status_code == 200
        etag_base = r_base.headers["etag"]

        # Same symbols in different order -> normalized to same ETag -> 304
        r_reordered = c1.get(
            "/v1/full-minute/latest?count=3&symbols=000001.SZ,600519.SH",
            headers={**headers, "If-None-Match": etag_base},
        )
        assert r_reordered.status_code == 304

        # Different count with old ETag -> MUST NOT return 304
        r_diff_count = c1.get(
            "/v1/full-minute/latest?count=5&symbols=600519.SH,000001.SZ",
            headers={**headers, "If-None-Match": etag_base},
        )
        assert r_diff_count.status_code == 200
        assert r_diff_count.headers["etag"] != etag_base

        # Different symbols with old ETag -> MUST NOT return 304
        r_diff_syms = c1.get(
            "/v1/full-minute/latest?count=3&symbols=600519.SH",
            headers={**headers, "If-None-Match": etag_base},
        )
        assert r_diff_syms.status_code == 200
        assert r_diff_syms.headers["etag"] != etag_base

        # Unfiltered (no symbols) with old ETag -> MUST NOT return 304
        r_all = c1.get(
            "/v1/full-minute/latest?count=3",
            headers={**headers, "If-None-Match": etag_base},
        )
        assert r_all.status_code == 200
        assert r_all.headers["etag"] != etag_base

    # Simulated server restart (app2 has same frame_version=1 but different boot_id) -> MUST NOT return 304
    with TestClient(app2) as c2:
        c2.post("/v1/full-minute/batch", headers=headers, json={"symbols": ["600519.SH", "000001.SZ"]})
        app2.state.collector.poll_once()
        r_restart = c2.get(
            "/v1/full-minute/latest?count=3&symbols=600519.SH,000001.SZ",
            headers={**headers, "If-None-Match": etag_base},
        )
        assert r_restart.status_code == 200
        assert r_restart.headers["etag"] != etag_base


def test_call_auction_0925_baseline_and_1500_closing_auction_bucket():
    agg = SnapshotToMinuteAggregator()

    def _snap(dt: datetime, price: float, cum_vol: float, cum_amt: float) -> QuoteSnapshot:
        return QuoteSnapshot(
            symbol="000001.SZ",
            price=price,
            prev_close=10.0,
            open=10.0,
            high=price,
            low=10.0,
            cum_volume_lots=cum_vol,
            cum_amount_yuan=cum_amt,
            bids=[[price, 10]],
            asks=[[price + 0.01, 10]],
            bid_volumes=[10],
            ask_volumes=[10],
            timestamp_ms=int(dt.timestamp() * 1000),
            beijing_dt=dt,
            suspended=False,
        )

    # 09:24 and 09:25 call auction snapshots initialize baseline without emitting dirty bars
    agg.ingest([_snap(datetime(2026, 12, 25, 9, 24, 10), 10.0, 0.0, 0.0)])
    agg.ingest([_snap(datetime(2026, 12, 25, 9, 25, 3), 10.1, 500.0, 505000.0)])
    assert agg.get_all_today_df().is_empty()

    # 09:30 first continuous trading snapshot has real non-zero volume delta (1200 - 500 = 700)
    agg.ingest([_snap(datetime(2026, 12, 25, 9, 30, 5), 10.2, 1200.0, 1219000.0)])
    # 11:31 and 12:59 outside continuous session should not emit dirty bars
    agg.ingest([_snap(datetime(2026, 12, 25, 11, 31, 2), 10.3, 2000.0, 2040000.0)])
    agg.ingest([_snap(datetime(2026, 12, 25, 12, 59, 5), 10.3, 2000.0, 2040000.0)])
    # 15:00:05 closing call auction snapshot should enter the 15:00 bucket
    agg.ingest([_snap(datetime(2026, 12, 25, 15, 0, 5), 10.5, 2500.0, 2565000.0)])
    # 15:01:02 should not emit dirty 15:01 bar
    agg.ingest([_snap(datetime(2026, 12, 25, 15, 1, 2), 10.5, 2500.0, 2565000.0)])

    df = agg.get_all_today_df(["000001.SZ"])
    rows = df.to_dicts()
    assert [r["datetime"] for r in rows] == [
        datetime(2026, 12, 25, 9, 30),
        datetime(2026, 12, 25, 15, 0),
    ]
    assert rows[0]["volume"] == 700.0
    assert rows[1]["volume"] == 1300.0
    assert rows[1]["close"] == 10.5


def test_provider_request_error_returns_sanitized_502():
    class _FailingTencent(_MockFullMinuteTencent):
        def fetch_depth_batch(self, symbols: list[str]) -> dict:
            raise ProviderRequestError("upstream secret-token-123 failed at http://internal:9999")

    secret_key = "LG-USER-SECRET-KEY-502"
    app = create_app(
        Settings(
            license_gate_base_url="http://lg.local:3000",
            license_gate_user_id="u1",
            collector_enabled=False,
        ),
        auth_http_client=_valid_auth_client(),
        tencent_client=_FailingTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    with TestClient(app) as client:
        resp = client.post(
            "/v1/depth5",
            headers={"Authorization": f"Bearer {secret_key}"},
            json={"symbols": ["600519.SH"]},
        )
        assert resp.status_code == 502
        assert resp.json() == {"detail": "上游行情服务暂时不可用，请稍后重试"}
        assert secret_key not in resp.text
        assert "secret-token-123" not in resp.text
