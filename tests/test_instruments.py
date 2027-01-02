"""Offline dimension collection, fallback and route tests."""
from unittest.mock import Mock

import httpx
import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app
from app.services.instrument_service import InstrumentService, derive
from app.sources.eastmoney_client import EastmoneyClient
from app.sources.tdx_client import TdxClient, TdxTcpSession
from app.storage.atomic_parquet import AtomicParquetStore


@pytest.mark.parametrize("symbol,kind,board", [
    ("600519.SH", "stock", "主板"), ("000001.SZ", "stock", "主板"),
    ("300750.SZ", "stock", "创业板"), ("688981.SH", "stock", "科创板"),
    ("920001.BJ", "stock", "北交所"), ("510300.SH", "etf", None),
    ("159915.SZ", "etf", None), ("000001.SH", "index", None),
    ("399001.SZ", "index", None), ("899050.BJ", "index", None)])
def test_derive(symbol, kind, board):
    result = derive({"symbol": symbol, "listing_date": 20200102})
    assert (result["instrument_type"], result["board"], result["exchange"]) == (kind, board, symbol[-2:])
    assert result["listing_date"] == "2020-01-02"


def test_eastmoney_preserves_metadata():
    calls = []

    def respond(req):
        calls.append(req)
        return httpx.Response(200, json={"data": {"total": 1, "diff": [
            {"f12": "600519", "f13": 1, "f14": "贵州茅台", "f26": 20010827, "f100": "白酒"}]}})

    client = EastmoneyClient()
    client._client.close()
    client._client = httpx.Client(transport=httpx.MockTransport(respond))
    try:
        rows = client._query_clist(fs="test", asset_type="stock", metadata=True)
        assert rows[0]["name"] == "贵州茅台"
        assert rows[0]["listing_date"] == 20010827
        assert "f14" in calls[0].url.params["fields"]
        assert client.fetch_stock_list() == ["600519.SH"]
    finally:
        client.close()


def test_tdx_backup_names_and_boundary(monkeypatch):
    monkeypatch.setattr(TdxTcpSession, "get_security_list", lambda self, market, start:
                        [("600519", "贵州茅台"), ("510300", "沪深ETF"), ("000001", "上证指数")]
                        if market == 1 else [("300750", "宁德时代")])
    client = TdxClient()
    try:
        rows = client.fetch_instruments()
        assert any(r["name"] == "贵州茅台" for r in rows)
        assert not any(r["symbol"].endswith(".BJ") for r in rows)
    finally:
        client.close()


def test_dimension_fallback_preserves_bj(tmp_path):
    em, tdx = Mock(), Mock()
    em.fetch_instruments.return_value = [{"symbol": "920001.BJ", "name": "北交"}, {"symbol": "600519.SH", "name": "茅台"}]
    service = InstrumentService(AtomicParquetStore(tmp_path), em, tdx)
    service.refresh()
    em.fetch_instruments.side_effect = RuntimeError("offline")
    tdx.fetch_instruments.return_value = [{"symbol": "600519.SH", "name": "备份名称"}]
    service.refresh()
    assert service.query(exchange="BJ", instrument_type="stock")[0]["name"] == "北交"
    assert service.query(symbols=["600519"])[0]["name"] == "备份名称"
    with pytest.raises(ValueError):
        service.query(exchange="US")


def test_instrument_routes(tmp_path):
    market = Mock()
    market.fetch_instruments.return_value = [{"symbol": "600519.SH", "name": "茅台"},
        {"symbol": "300750.SZ", "name": "宁德"}, {"symbol": "920001.BJ", "name": "北交"},
        {"symbol": "510300.SH", "name": "ETF"}]
    market.fetch_stock_list.return_value = ["600519.SH", "300750.SZ", "920001.BJ"]
    market.fetch_etf_list.return_value = ["510300.SH"]
    auth = httpx.AsyncClient(transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"valid": True, "result": "VALID"})))
    app = create_app(Settings(data_cache_dir=str(tmp_path), scheduler_enabled=False,
        collector_enabled=False, realtime_poll_enabled=False, license_gate_base_url="http://auth", license_gate_user_id="u"),
        auth_http_client=auth, eastmoney_client=market, tdx_client=market, sina_client=market, tencent_client=market)
    app.state.instrument_service.refresh()
    with TestClient(app) as client:
        headers = {"x-api-key": "key"}
        assert client.get("/v1/instruments").status_code == 401
        result = client.get("/v1/instruments?symbols=600519.SH", headers=headers)
        assert result.json()["data"][0]["name"] == "茅台"
        result = client.post("/v1/instruments", headers=headers, json={"exchange": "SH", "type": "etf"})
        assert [r["symbol"] for r in result.json()["data"]] == ["510300.SH"]
        result = client.get("/v1/exchanges/BJ/instruments?type=stock", headers=headers)
        assert [r["symbol"] for r in result.json()["data"]] == ["920001.BJ"]
        assert client.get("/v1/exchanges/XX/instruments", headers=headers).status_code == 400
        assert client.post("/v1/instruments", headers=headers, json={"type": "bond"}).status_code == 400
        counts = client.get("/v1/exchanges", headers=headers).json()["data"]
        all_rows = client.get("/v1/instruments", headers=headers).json()["data"]
        assert sum(r["instrument_count"] for r in counts) == len(all_rows)
