"""Offline partition pruning, atomic publication, joins and import regression."""
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta, timezone
from unittest.mock import Mock

import httpx
import polars as pl
import pytest
from fastapi.testclient import TestClient

from app.cache import MinuteCache
from app.config import Settings
from app.main import create_app
from app.routers.tickflow_contracts import resample, utc_ms
from app.services.minute_service import MinuteService
from app.sources.circuit_breaker import SourceCircuitBreaker
from app.storage.minute_archive import MinuteArchiveStore, minute_frame
from scripts.import_minute_archive import import_file


def bars(day=date(2026, 12, 31), symbol="600519.SH", count=240):
    rows = []
    for i in range(count):
        minute = 571 + i if i < 120 else 781 + i - 120
        dt = datetime.combine(day, datetime.min.time()) + timedelta(minutes=minute)
        rows.append({"symbol": symbol, "datetime": dt, "open": 10. + i, "high": 12. + i,
                         "low": 9. + i, "close": 11. + i, "volume": 2., "amount": 2000.})
    return rows


def service_for(store):
    collector, tdx, sina, tencent = Mock(), Mock(), Mock(), Mock()
    collector.get_today.return_value = []
    tdx.fetch_minute_history.return_value = []
    sina.fetch_minute_history.return_value = []
    tencent.fetch_intraday_minute.return_value = []
    return MinuteService(store, MinuteCache(), collector, tdx, sina, tencent, SourceCircuitBreaker())


def test_atomic_daily_merge_and_reader(tmp_path, monkeypatch):
    store = MinuteArchiveStore(tmp_path)
    original = bars(count=2)
    store.write(original)
    path = tmp_path / "2026/12/2026-12-31.parquet"
    assert path.is_file()
    replacement = {**original[0], "close": 99.}
    import app.storage.minute_archive as module
    replace = module.os.replace
    observed = []

    def inspect(src, dst):
        observed.append(pl.read_parquet(dst)["close"].to_list())
        assert pl.read_parquet(src).height == 2
        replace(src, dst)

    monkeypatch.setattr(module.os, "replace", inspect)
    store.write([replacement])
    assert observed == [[11., 12.]]
    assert store.query([original[0]["symbol"]])["close"].to_list() == [99., 12.]
    assert not list(tmp_path.rglob("*.tmp"))


def test_failed_replace_keeps_previous_file(tmp_path, monkeypatch):
    store = MinuteArchiveStore(tmp_path)
    store.write(bars(count=1))
    monkeypatch.setattr("app.storage.minute_archive.os.replace", Mock(side_effect=OSError("failed")))
    with pytest.raises(OSError):
        store.write([{**bars(count=1)[0], "close": 99.}])
    assert store.query(["600519.SH"])["close"].item() == 11.
    assert not list(tmp_path.rglob("*.tmp"))


def test_concurrent_writers_and_reads(tmp_path):
    store = MinuteArchiveStore(tmp_path)
    store.write(bars(count=1))

    def work(i):
        if i % 2:
            other = MinuteArchiveStore(tmp_path)
            other.write(bars(symbol=f"{600000 + i}.SH", count=1))
        else:
            assert store.query(["600519.SH"]).height == 1

    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(work, range(16)))
    assert pl.read_parquet(store.files()[0]).height == 9


def test_lazy_physical_pruning_and_predicate(tmp_path, monkeypatch):
    store = MinuteArchiveStore(tmp_path)
    for day in [date(2026, 1, 5), date(2026, 12, 31), date(2027, 1, 4)]:
        store.write(bars(day, count=2) + bars(day, symbol="300750.SZ", count=2))
    scans = []
    scan = pl.scan_parquet

    def record(paths, **kwargs):
        scans.append(list(paths))
        return scan(paths, **kwargs)

    monkeypatch.setattr(pl, "scan_parquet", record)
    query = store.scan(["600519.SH"], date(2026, 12, 31), date(2026, 12, 31))
    plan = query.explain()
    assert "SELECTION" in plan and "symbol" in plan and "datetime" in plan
    assert [p.name for p in scans[0]] == ["2026-12-31.parquet"]
    assert query.collect()["symbol"].to_list() == ["600519.SH"] * 2


def test_compaction_snapshot_invalidation(tmp_path):
    store = MinuteArchiveStore(tmp_path)
    store.write(bars(date(2026, 12, 30), count=2) + bars(count=2))
    assert store.compact_month(2026, 11) is None
    path = store.compact_month(2026, 12)
    assert pl.read_parquet(path).height == 4
    assert store.files() == [path]
    # Narrow requests use day files; a corrected day invalidates month snapshot.
    assert store.files(date(2026, 12, 31), date(2026, 12, 31))[0].name == "2026-12-31.parquet"
    store.write([{**bars(count=1)[0], "close": 99.}])
    assert all(p.name != "month.parquet" for p in store.files())
    assert 99. in store.query(["600519.SH"])["close"].to_list()


@pytest.mark.parametrize("scale", [1, 5, 15, 30, 60])
def test_local_aggregation_exact_and_no_upstream(tmp_path, scale):
    store = MinuteArchiveStore(tmp_path)
    store.write(bars())
    service = service_for(store)
    result = service.query(["600519.SH"], date(2026, 12, 31), date(2026, 12, 31), scale=scale)
    assert len(result) == 240 // scale
    first = result[0]
    assert (first["open"], first["high"], first["low"], first["close"]) == (10., 11. + scale, 9., 10. + scale)
    assert first["volume"] == 2. * scale
    assert first["amount"] == 2000. * scale
    assert result[-1]["datetime"] == "2026-12-31T15:00:00"
    service.tdx.fetch_minute_history.assert_not_called()
    service.sina.fetch_minute_history.assert_not_called()
    service.tencent.fetch_intraday_minute.assert_not_called()


def test_aggregation_crops_after_complete_bucket(tmp_path):
    store = MinuteArchiveStore(tmp_path)
    store.write(bars())
    service = service_for(store)
    result = service.query(["600519.SH"], datetime(2026, 12, 31, 9, 33), datetime(2026, 12, 31, 9, 35), scale=5)
    assert len(result) == 1
    assert result[0]["volume"] == 10
    assert result[0]["open"] == 10


def test_archive_vendor_live_join_dedup(tmp_path):
    today = datetime.now(timezone(timedelta(hours=8))).date()
    store = MinuteArchiveStore(tmp_path)
    store.write([{**bars(today, count=1)[0], "close": 90.}])
    service = service_for(store)
    service.tencent.fetch_intraday_minute.return_value = bars(today, count=2)
    live = bars(today, count=3)[-1]
    service.collector.get_today.return_value = [{**live, "datetime": live["datetime"] - timedelta(minutes=1)}]
    result = service.query(["600519.SH"], today, today)
    assert len(result) == 3
    assert [r["close"] for r in result] == [90., 12., 13.]
    assert len({r["datetime"] for r in result}) == 3


def test_null_amount_and_timezone_units(tmp_path):
    row = bars(count=1)[0]
    row["datetime"] = datetime(2026, 12, 31, 1, 31, tzinfo=UTC)
    row["amount"] = None
    store = MinuteArchiveStore(tmp_path)
    store.write([row])
    result = service_for(store).query(["600519.SH"], datetime(2026, 12, 31, 9, 31), datetime(2026, 12, 31, 9, 31))
    assert result[0]["datetime"] == "2026-12-31T09:31:00"
    assert result[0]["amount"] is None
    with pytest.raises(ValueError):
        minute_frame([{**row, "volume": -1}])


def test_archive_collection_failure_isolation(tmp_path):
    service = service_for(MinuteArchiveStore(tmp_path))
    day = date(2026, 12, 31)
    service.tdx.fetch_minute_history.side_effect = lambda sym, *args, **kwargs: bars(day, sym, count=1) if sym == "600519.SH" else []
    service.sina.fetch_minute_history.side_effect = RuntimeError("node failed")
    service.tencent.fetch_intraday_minute.side_effect = lambda sym, *args: bars(day, sym, count=1) if sym.endswith(".BJ") else []
    service.collector.get_today.return_value = [{**bars(day, "300750.SZ", count=1)[0], "datetime": datetime(2026, 12, 31, 9, 30)}]
    result = service.archive_day(["600519.SH", "920001.BJ", "300750.SZ", "000001.SZ"], day)
    assert result == {"rows": 3, "failed_symbols": ["000001.SZ"]}
    assert "920001.BJ" not in [call.args[0] for call in service.tdx.fetch_minute_history.call_args_list]


def test_import_csv_parquet_cli(tmp_path):
    source = tmp_path / "input.parquet"
    frame = minute_frame(bars(count=2) + bars(date(2027, 1, 4), count=2))
    frame.write_parquet(source)
    store = MinuteArchiveStore(tmp_path / "archive")
    assert import_file(store, source) == 4
    csv = tmp_path / "input.csv"
    frame.drop("amount").write_csv(csv)
    result = subprocess.run([sys.executable, "scripts/import_minute_archive.py", "--root", str(tmp_path / "csv_archive"),
                             "--compact", str(csv)], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
    loaded = MinuteArchiveStore(tmp_path / "csv_archive").query(["600519.SH"])
    assert loaded.height == 4
    assert loaded["amount"].null_count() == 4


def test_native_deeper_period_fills_archive_gap(tmp_path):
    store = MinuteArchiveStore(tmp_path)
    store.write(bars())
    service = service_for(store)
    old = {**bars(date(2026, 1, 5), count=5)[0], "datetime": datetime(2026, 1, 5, 9, 35), "volume": 10.}
    service.tdx.fetch_minute_history.side_effect = lambda sym, asset, **kw: [old] if kw["scale"] == 5 else []
    result = service.query(["600519.SH"], date(2026, 1, 5), date(2026, 12, 31), scale=5)
    assert len(result) == 49
    assert result[0]["datetime"] == "2026-01-05T09:35:00"
    assert result[1]["volume"] == 10.


@pytest.mark.parametrize("scale", [1, 5, 15, 30, 60])
def test_archived_api_routes_consistent(tmp_path, scale):
    market = Mock()
    market.fetch_etf_list.return_value = ["510300.SH"]
    market.fetch_stock_list.return_value = ["600519.SH"]
    auth = httpx.AsyncClient(transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"valid": True, "result": "VALID"})))
    app = create_app(Settings(data_cache_dir=str(tmp_path), scheduler_enabled=False,
        collector_enabled=False, realtime_poll_enabled=False, license_gate_base_url="http://auth", license_gate_user_id="u"),
        auth_http_client=auth, eastmoney_client=market, tdx_client=market, sina_client=market, tencent_client=market)
    app.state.minute_archive.write(bars())
    with TestClient(app) as client:
        headers = {"x-api-key": "key"}
        legacy = client.post("/v1/minute", headers=headers,
            json={"symbols": ["600519.SH"], "start_time": "2026-12-31T00:00:00", "end_time": "2026-12-31T23:59:59"})
        assert legacy.status_code == 200
        payload = legacy.json()
        source = [dict(zip(payload["columns"], r)) for r in payload["rows"]]
        expected = resample([{**r, "timestamp": utc_ms(r["datetime"])} for r in source], f"{scale}m")
        result = client.get("/v1/klines", headers=headers, params={"symbol": "600519.SH", "period": f"{scale}m", "adjust": "none",
            "start_time": utc_ms("2026-12-31"), "end_time": utc_ms("2026-12-31T23:59:59"), "count": 10000})
        assert result.status_code == 200
        data = result.json()["data"]
        for field in ["timestamp", "open", "high", "low", "close", "volume", "amount"]:
            assert data[field] == [r[field] for r in expected]
        market.fetch_minute_history.assert_not_called()
        market.fetch_intraday_minute.assert_not_called()


def test_archive_scheduler_independent_of_financial_warmup(tmp_path, monkeypatch):
    import threading

    from app.scheduler import AfterHoursScheduler

    gate, archived = threading.Event(), threading.Event()
    instruments, minutes, universe = Mock(), Mock(), Mock()
    instruments.refresh.side_effect = RuntimeError("dimension source unavailable")
    universe.discover_stock_universe.return_value = ["600519.SH", "920001.BJ"]
    universe.discover_etf_universe.return_value = ["510300.SH"]

    def collect(symbols, day, workers):
        assert symbols == ["600519.SH", "920001.BJ", "510300.SH"]
        assert workers == 5 and day == date(2026, 12, 31)
        archived.set()
        return {"rows": 240, "failed_symbols": []}

    minutes.archive_day.side_effect = collect
    scheduler = AfterHoursScheduler(Settings(), Mock(), Mock(), Mock(), universe_resolver=universe,
        now_fn=lambda: datetime(2026, 12, 31, 15, 30), poll_interval_seconds=.05,
        instrument_service=instruments, minute_service=minutes)
    monkeypatch.setattr(scheduler, "has_missing_core_cache", lambda: True)
    monkeypatch.setattr(scheduler, "run_collection_cycle", lambda **kw: gate.wait(timeout=2))
    try:
        scheduler.start()
        assert archived.wait(timeout=1)
    finally:
        gate.set()
        scheduler.stop()
    assert minutes.archive_day.call_count == 1


def test_archive_scheduler_time_and_once_per_date(monkeypatch):
    from app.scheduler import AfterHoursScheduler

    now = [datetime(2026, 12, 31, 15, 29)]
    scheduler = AfterHoursScheduler(Settings(), Mock(), Mock(), Mock(), now_fn=lambda: now[0], minute_service=Mock())
    monkeypatch.setattr(scheduler, "run_minute_archive", Mock())
    monkeypatch.setattr(scheduler._stop_event, "wait", lambda timeout: scheduler._stop_event.set())
    for moment, expected in [(datetime(2026, 12, 31, 15, 29), 0), (datetime(2026, 12, 31, 15, 30), 1),
                             (datetime(2026, 12, 31, 16), 1), (datetime(2027, 1, 2, 16), 1)]:
        now[0] = moment
        scheduler._stop_event.clear()
        scheduler._run_archive_loop()
        assert scheduler.run_minute_archive.call_count == expected
