"""Unit tests for LicenseGate authentication, caching, status mapping, and key redaction."""
from __future__ import annotations

import logging
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app


class _DummyTencent:
    def fetch_depth_batch(self, symbols: list[str]) -> dict[str, dict]:
        return {
            s: {
                "asks": [[10.1, 5]],
                "bids": [[10.0, 8]],
                "ask_volumes": [5],
                "bid_volumes": [8],
                "timestamp": 1735276800000,
            }
            for s in symbols
        }

    def fetch_intraday_minute(self, symbol: str, asset_type: str = "stock") -> list[dict]:
        return []

    def fetch_quotes_batch(self, symbols: list[str], asset_type: str = "stock") -> dict:
        return {}

    def close(self) -> None:
        pass


class _DummySina:
    def fetch_minute_history(self, symbol: str, asset_type: str = "stock") -> list[dict]:
        return []

    def close(self) -> None:
        pass


def _make_settings(**overrides: Any) -> Settings:
    defaults = dict(
        license_gate_base_url="http://license-gate.local:3000",
        license_gate_user_id="user_123",
        license_gate_scope="scanalysis",
        auth_cache_ttl_seconds=30.0,
        collector_enabled=False,
    )
    defaults.update(overrides)
    return Settings(**defaults)


def test_missing_or_malformed_auth_header_returns_401():
    app = create_app(
        _make_settings(),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(lambda req: httpx.Response(200))),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    with TestClient(app) as client:
        assert client.get("/v1/auth/verify").status_code == 401
        assert client.post("/v1/depth5", json={"symbols": ["600519.SH"]}).status_code == 401
        assert (
            client.post(
                "/v1/depth5",
                headers={"Authorization": "Basic abc"},
                json={"symbols": ["600519.SH"]},
            ).status_code
            == 401
        )
        assert (
            client.post(
                "/v1/depth5",
                headers={"Authorization": "Bearer   "},
                json={"symbols": ["600519.SH"]},
            ).status_code
            == 401
        )


@pytest.mark.parametrize(
    ("lg_result", "lg_valid", "expected_status"),
    [
        ("VALID", True, 200),
        ("NOT_FOUND", False, 401),
        ("NOT_ACTIVE", False, 403),
        ("EXPIRED", False, 403),
        ("LICENSE_SCOPE_FAILED", False, 403),
        ("IP_LIMIT_EXCEEDED", False, 403),
        ("RATE_LIMIT_EXCEEDED", False, 429),
    ],
)
def test_license_gate_all_7_status_mappings(
    lg_result: str,
    lg_valid: bool,
    expected_status: int,
    caplog: pytest.LogCaptureFixture,
):
    secret_key = "LG-SECRET-KEY-998877"
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        return httpx.Response(200, json={"valid": lg_valid, "result": lg_result})

    app = create_app(
        _make_settings(),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    with caplog.at_level(logging.DEBUG):
        with TestClient(app) as client:
            resp = client.get(
                "/v1/auth/verify",
                headers={"Authorization": f"Bearer {secret_key}"},
            )
            assert resp.status_code == expected_status
            assert secret_key not in resp.text

    assert len(seen_urls) == 1
    assert f"/license/user_123/{secret_key}/verify" in seen_urls[0]
    assert "scope=scanalysis" in seen_urls[0]
    for record in caplog.records:
        assert secret_key not in record.getMessage()


def test_verify_bypasses_cache_while_market_endpoints_cache_30s(monkeypatch: pytest.MonkeyPatch):
    now = [1000.0]
    monkeypatch.setattr("app.auth.time.monotonic", lambda: now[0])

    state = {"valid": True, "result": "VALID"}
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json=dict(state))

    app = create_app(
        _make_settings(auth_cache_ttl_seconds=30.0),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer key-abc-123"}

    with TestClient(app) as client:
        # 1. Market endpoint populates auth cache
        r1 = client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH"]})
        assert r1.status_code == 200
        assert calls == 1

        # 2. Second market call within 30s hits auth cache
        now[0] += 10.0
        r2 = client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH"]})
        assert r2.status_code == 200
        assert calls == 1

        # 3. Disable key in LicenseGate; /v1/auth/verify MUST bypass cache and see 403 immediately
        state["valid"] = False
        state["result"] = "NOT_ACTIVE"
        r_verify = client.get("/v1/auth/verify", headers=headers)
        assert r_verify.status_code == 403
        assert calls == 2

        # 4. Market endpoint still uses its 30s cache until TTL expires
        now[0] += 10.0  # t=1020 (< 1030)
        r3 = client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH"]})
        assert r3.status_code == 200
        assert calls == 2

        # 5. After 30s TTL expires, market endpoint re-queries LicenseGate and gets 403
        now[0] += 15.0  # t=1035 (>= 1030)
        r4 = client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH"]})
        assert r4.status_code == 403
        assert calls == 3


def test_network_error_is_not_cached_and_fails_closed_503(caplog: pytest.LogCaptureFixture):
    secret_key = "LG-NETWORK-ERR-KEY"
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ConnectError("connection refused", request=request)
        return httpx.Response(200, json={"valid": True, "result": "VALID"})

    app = create_app(
        _make_settings(),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": f"Bearer {secret_key}"}
    with caplog.at_level(logging.DEBUG):
        with TestClient(app) as client:
            r1 = client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH"]})
            assert r1.status_code == 503
            assert secret_key not in r1.text

            # Second call should NOT hit cache and should succeed once LicenseGate recovers
            r2 = client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH"]})
            assert r2.status_code == 200
            assert calls == 2

    for record in caplog.records:
        assert secret_key not in record.getMessage()


def test_empty_scope_omits_scope_query_param():
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        return httpx.Response(200, json={"valid": True, "result": "VALID"})

    app = create_app(
        _make_settings(license_gate_scope=""),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    with TestClient(app) as client:
        resp = client.get("/v1/auth/verify", headers={"Authorization": "Bearer k1"})
        assert resp.status_code == 200
    assert "scope=" not in seen_urls[0]


def test_cf_connecting_ip_passthrough_and_trusted_proxy_parsing():
    seen_headers: list[dict[str, str]] = []
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_headers.append({k.lower(): v for k, v in request.headers.items()})
        seen_urls.append(str(request.url))
        return httpx.Response(200, json={"valid": True, "result": "VALID"})

    # TestClient peer is "testclient" (not in trusted_proxy_ips), so allow 127.0.0.1 / test via scope or trusted CIDR.
    # Here we test extract_client_ip directly and via TestClient with TRUSTED_PROXY_IPS configured.
    from starlette.requests import Request
    from app.auth import extract_client_ip
    from app.config import parse_trusted_proxy_networks

    nets = parse_trusted_proxy_networks("10.0.0.0/8,172.16.0.0/12")

    # Trusted proxy: walks XFF right-to-left skipping trusted hops
    req_trusted = Request(
        {
            "type": "http",
            "client": ("10.0.0.5", 12345),
            "headers": [(b"x-forwarded-for", b"198.51.100.7, 203.0.113.9, 10.0.0.2")],
        }
    )
    assert extract_client_ip(req_trusted, nets) == "203.0.113.9"

    # Untrusted peer: ignores spoofed X-Forwarded-For and CF-Connecting-IP
    req_untrusted = Request(
        {
            "type": "http",
            "client": ("198.51.100.88", 12345),
            "headers": [
                (b"x-forwarded-for", b"1.2.3.4"),
                (b"cf-connecting-ip", b"5.6.7.8"),
            ],
        }
    )
    assert extract_client_ip(req_untrusted, nets) == "198.51.100.88"

    # End-to-end: CF-Connecting-IP & metadata sent to LicenseGate
    app = create_app(
        _make_settings(),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    with TestClient(app, client=("10.0.0.5", 50000)) as client:
        resp = client.post(
            "/v1/depth5",
            headers={
                "Authorization": "Bearer k-ip-test",
                "X-Forwarded-For": "203.0.113.42, 10.0.0.1",
            },
            json={"symbols": ["600519.SH"]},
        )
        assert resp.status_code == 200
    assert seen_headers[0].get("cf-connecting-ip") == "203.0.113.42"
    assert "metadata=%2Fv1%2Fdepth5" in seen_urls[0]


def test_auth_cache_isolated_by_key_and_client_ip():
    calls: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        ip = request.headers.get("cf-connecting-ip")
        calls.append(ip)
        if ip == "203.0.113.20":
            return httpx.Response(200, json={"valid": False, "result": "IP_LIMIT_EXCEEDED"})
        return httpx.Response(200, json={"valid": True, "result": "VALID"})

    app = create_app(
        _make_settings(auth_cache_ttl_seconds=30.0),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    with TestClient(app, client=("10.0.0.5", 50000)) as client:
        # IP 1 succeeds and caches (key, ip1)
        r1 = client.post(
            "/v1/depth5",
            headers={"Authorization": "Bearer shared-key", "X-Forwarded-For": "203.0.113.10"},
            json={"symbols": ["600519.SH"]},
        )
        assert r1.status_code == 200

        # IP 1 second call hits cache
        r1_again = client.post(
            "/v1/depth5",
            headers={"Authorization": "Bearer shared-key", "X-Forwarded-For": "203.0.113.10"},
            json={"symbols": ["600519.SH"]},
        )
        assert r1_again.status_code == 200
        assert len(calls) == 1

        # Same key from IP 2 MUST NOT hit IP 1's cache; LicenseGate sees IP 2 and returns 403
        r2 = client.post(
            "/v1/depth5",
            headers={"Authorization": "Bearer shared-key", "X-Forwarded-For": "203.0.113.20"},
            json={"symbols": ["600519.SH"]},
        )
        assert r2.status_code == 403
        assert calls == ["203.0.113.10", "203.0.113.20"]


def test_per_key_rpm_rate_limit():
    secret_key = "LG-RPM-KEY-123"
    app = create_app(
        _make_settings(per_key_rpm=2),
        auth_http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(200, json={"valid": True, "result": "VALID"})
            )
        ),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": f"Bearer {secret_key}"}
    with TestClient(app) as client:
        assert client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH"]}).status_code == 200
        assert client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH"]}).status_code == 200
        r3 = client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH"]})
        assert r3.status_code == 429
        assert secret_key not in r3.text


def test_auth_cache_and_rate_limiter_enforce_max_entries(monkeypatch: pytest.MonkeyPatch):
    from app.auth import AuthDecision, LicenseGateAuthenticator, PerKeyRateLimiter

    now = [1000.0]
    monkeypatch.setattr("app.auth.time.monotonic", lambda: now[0])

    # Default max_entries is 10000 and default per_key_rpm is 300
    default_settings = Settings()
    assert default_settings.per_key_rpm == 300

    limiter = PerKeyRateLimiter(rpm=10, max_entries=50)
    assert limiter._max_entries == 50
    for i in range(200):
        limiter.check_and_record(f"fake_key_{i}")
    assert len(limiter._windows) <= 50

    # Expired windows are purged before evicting active ones
    now[0] += 61.0
    for i in range(200, 210):
        limiter.check_and_record(f"fake_key_{i}")
    assert len(limiter._windows) == 10

    auth = LicenseGateAuthenticator(
        _make_settings(auth_cache_ttl_seconds=30.0),
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"valid": True, "result": "VALID"}))
        ),
        max_entries=50,
    )
    decision = AuthDecision(valid=True, result="VALID", status_code=200, message="ok")
    for i in range(200):
        auth._set_cached((f"hash_{i}", "1.2.3.4"), decision)
    assert len(auth._cache) <= 50

    # Expired cache entries are purged first when capacity is reached
    now[0] += 31.0
    auth._set_cached(("fresh_hash", "1.2.3.4"), decision)
    assert len(auth._cache) == 1


@pytest.mark.parametrize(
    ("upstream_payload", "expected_expires_at"),
    [
        (
            {"valid": True, "result": "VALID", "expirationDate": "2026-12-31T23:59:59.000Z"},
            "2026-12-31T23:59:59.000Z",
        ),
        (
            {"valid": True, "result": "VALID", "expirationDate": None},
            None,
        ),
        (
            {"valid": True, "result": "VALID"},
            None,
        ),
        (
            {"valid": True, "result": "VALID", "expirationDate": "   "},
            None,
        ),
        (
            {"valid": True, "result": "VALID", "expirationDate": 1735689599},
            None,
        ),
    ],
)
def test_verify_exposes_expires_at_explicitly(
    upstream_payload: dict[str, Any],
    expected_expires_at: str | None,
    caplog: pytest.LogCaptureFixture,
):
    secret_key = "LG-EXPIRY-KEY-4242"

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=upstream_payload)

    app = create_app(
        _make_settings(),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    with caplog.at_level(logging.DEBUG):
        with TestClient(app) as client:
            resp = client.get(
                "/v1/auth/verify",
                headers={"Authorization": f"Bearer {secret_key}"},
            )
            assert resp.status_code == 200
            body = resp.json()
            assert "expires_at" in body
            assert isinstance(body.get("capabilities"), list)
            assert "adj_factor" in body["capabilities"]
            assert "financial" in body["capabilities"]
            assert {k: v for k, v in body.items() if k != "capabilities"} == {
                "valid": True,
                "result": "VALID",
                "message": "API Key 校验通过",
                "expires_at": expected_expires_at,
            }
            if expected_expires_at is None:
                assert '"expires_at":null' in resp.text.replace(" ", "")
            assert secret_key not in resp.text

    for record in caplog.records:
        assert secret_key not in record.getMessage()


def test_verify_non_200_error_shape_unchanged_even_with_expiration_date():
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "valid": False,
                "result": "EXPIRED",
                "expirationDate": "2025-01-01T00:00:00.000Z",
            },
        )

    app = create_app(
        _make_settings(),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    with TestClient(app) as client:
        resp = client.get(
            "/v1/auth/verify",
            headers={"Authorization": "Bearer expired-key-001"},
        )
        assert resp.status_code == 403
        assert resp.json() == {"detail": "API Key 已过期"}

@pytest.mark.parametrize("raw_key", ["dual-header-key", "  dual-header-key  "])
def test_x_api_key_authenticates_and_uses_same_cache_as_bearer(raw_key, caplog):
    calls = []
    def handler(request):
        calls.append(request)
        return httpx.Response(200, json={"valid": True, "result": "VALID"})
    app = create_app(
        _make_settings(realtime_poll_enabled=False, scheduler_enabled=False),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        tencent_client=_DummyTencent(), sina_client=_DummySina(),
    )
    with caplog.at_level(logging.DEBUG), TestClient(app) as client:
        for headers in ({"x-api-key": raw_key}, {"Authorization": "Bearer dual-header-key"}):
            response = client.post("/v1/depth5", json={"symbols": ["600519.SH"]}, headers=headers)
            assert response.status_code == 200
        assert len(calls) == 1
        assert app.state.authenticator.cache_size() == 1
        assert len(app.state.rate_limiter._windows) == 1
    assert "dual-header-key" not in caplog.text


@pytest.mark.parametrize("headers", [
    {"x-api-key": "  "},
    {"Authorization": "", "x-api-key": "fallback-must-not-work"},
    {"Authorization": "Basic bad", "x-api-key": "fallback-must-not-work"},
    {"Authorization": "Bearer  ", "x-api-key": "fallback-must-not-work"},
])
def test_dual_header_invalid_requests_keep_legacy_error_envelope(headers):
    app = create_app(
        _make_settings(realtime_poll_enabled=False, scheduler_enabled=False),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(
            lambda req: pytest.fail("Malformed credentials must not reach LicenseGate"))),
        tencent_client=_DummyTencent(), sina_client=_DummySina(),
    )
    with TestClient(app) as client:
        response = client.post("/v1/depth5", json={"symbols": ["600519.SH"]}, headers=headers)
        assert response.status_code == 401
        assert set(response.json()) == {"detail"}
