"""Unit and integration tests for read-only plugin release endpoints."""
from __future__ import annotations

import hashlib
import json
import logging
import os
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from app.config import Settings, load_settings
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
        per_key_rpm=300,
        plugin_releases_dir="",
        plugin_update_rpm=30,
    )
    defaults.update(overrides)
    return Settings(**defaults)


def _valid_auth_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(200, json={"valid": True, "result": "VALID"})
        )
    )


def _write_release(
    root: Path,
    name: str,
    version: str,
    zip_bytes: bytes | None = None,
    manifest_overrides: dict[str, Any] | None = None,
) -> tuple[Path, bytes]:
    plugin_dir = root / name
    packages_dir = plugin_dir / "packages"
    packages_dir.mkdir(parents=True, exist_ok=True)
    payload_bytes = zip_bytes if zip_bytes is not None else (b"PK\x03\x04" + b"plugin-data-" * 200)
    zip_path = packages_dir / f"{version}.zip"
    zip_path.write_bytes(payload_bytes)

    manifest: dict[str, Any] = {
        "schema": 1,
        "name": name,
        "version": version,
        "download_url": f"/v1/plugins/{name}/packages/{version}.zip",
        "sha256": hashlib.sha256(payload_bytes).hexdigest(),
        "size": len(payload_bytes),
        "requires_app": ">=0.1.0",
        "requires_python": ">=3.11",
        "platforms": ["any"],
        "changelog": f"Release {version}",
        "published_at": "2026-12-27T10:00:00Z",
        "signature": "sig-placeholder",
        "min_upgrade_from": "2.0.0",
    }
    if manifest_overrides:
        manifest.update(manifest_overrides)
    latest_path = plugin_dir / "latest.json"
    latest_path.write_text(json.dumps(manifest), encoding="utf-8")
    return latest_path, payload_bytes


def test_load_settings_reads_plugin_env_vars(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("PLUGIN_RELEASES_DIR", "  /data/releases  ")
    monkeypatch.setenv("PLUGIN_UPDATE_RPM", "12")
    cfg = load_settings()
    assert cfg.plugin_releases_dir == "/data/releases"
    assert cfg.plugin_update_rpm == 12

    monkeypatch.setenv("PLUGIN_UPDATE_RPM", "-5")
    cfg_clamped = load_settings()
    assert cfg_clamped.plugin_update_rpm == 0


def test_unconfigured_or_missing_releases_dir_returns_404(tmp_path: Path):
    for releases_dir in ("", str(tmp_path / "does_not_exist")):
        app = create_app(
            _make_settings(plugin_releases_dir=releases_dir),
            auth_http_client=_valid_auth_client(),
            tencent_client=_DummyTencent(),  # type: ignore[arg-type]
            sina_client=_DummySina(),  # type: ignore[arg-type]
        )
        headers = {"Authorization": "Bearer valid-key"}
        with TestClient(app) as client:
            r1 = client.get("/v1/plugins/scanalysis/latest", headers=headers)
            r2 = client.get("/v1/plugins/scanalysis/packages/2.1.0.zip", headers=headers)
            assert r1.status_code == 404
            assert r2.status_code == 404


def test_plugin_endpoints_enforce_license_gate_auth(tmp_path: Path):
    _write_release(tmp_path, "scanalysis", "2.1.0")

    def handler(request: httpx.Request) -> httpx.Response:
        if "/bad-key/" in str(request.url):
            return httpx.Response(200, json={"valid": False, "result": "NOT_FOUND"})
        if "/disabled-key/" in str(request.url):
            return httpx.Response(200, json={"valid": False, "result": "NOT_ACTIVE"})
        return httpx.Response(200, json={"valid": True, "result": "VALID"})

    app = create_app(
        _make_settings(plugin_releases_dir=str(tmp_path)),
        auth_http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    with TestClient(app) as client:
        # Missing token -> 401
        assert client.get("/v1/plugins/scanalysis/latest").status_code == 401
        assert client.get("/v1/plugins/scanalysis/packages/2.1.0.zip").status_code == 401

        # Invalid key -> 401
        assert (
            client.get(
                "/v1/plugins/scanalysis/latest",
                headers={"Authorization": "Bearer bad-key"},
            ).status_code
            == 401
        )
        assert (
            client.get(
                "/v1/plugins/scanalysis/packages/2.1.0.zip",
                headers={"Authorization": "Bearer bad-key"},
            ).status_code
            == 401
        )

        # Disabled key -> 403
        assert (
            client.get(
                "/v1/plugins/scanalysis/latest",
                headers={"Authorization": "Bearer disabled-key"},
            ).status_code
            == 403
        )


def test_latest_manifest_200_and_304_etag(tmp_path: Path):
    _, zip_bytes = _write_release(tmp_path, "scanalysis", "2.1.0")
    app = create_app(
        _make_settings(plugin_releases_dir=str(tmp_path)),
        auth_http_client=_valid_auth_client(),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer valid-key"}
    with TestClient(app) as client:
        resp = client.get("/v1/plugins/scanalysis/latest", headers=headers)
        assert resp.status_code == 200
        etag = resp.headers.get("etag")
        assert etag is not None and etag.startswith('"') and etag.endswith('"')
        assert resp.headers.get("cache-control") == "no-cache"

        body = resp.json()
        assert body["schema"] == 1
        assert body["name"] == "scanalysis"
        assert body["version"] == "2.1.0"
        assert body["download_url"] == "/v1/plugins/scanalysis/packages/2.1.0.zip"
        assert body["sha256"] == hashlib.sha256(zip_bytes).hexdigest()
        assert body["size"] == len(zip_bytes)
        assert body["requires_app"] == ">=0.1.0"
        assert body["requires_python"] == ">=3.11"
        assert body["platforms"] == ["any"]
        assert body["changelog"] == "Release 2.1.0"
        assert body["published_at"] == "2026-12-27T10:00:00Z"
        assert body["signature"] == "sig-placeholder"
        assert body["min_upgrade_from"] == "2.0.0"

        resp_304 = client.get(
            "/v1/plugins/scanalysis/latest",
            headers={**headers, "If-None-Match": etag},
        )
        assert resp_304.status_code == 304
        assert resp_304.headers.get("etag") == etag
        assert resp_304.headers.get("cache-control") == "no-cache"


def test_atomic_replace_latest_json_takes_effect_without_restart(tmp_path: Path):
    _write_release(tmp_path, "scanalysis", "2.1.0")
    app = create_app(
        _make_settings(plugin_releases_dir=str(tmp_path)),
        auth_http_client=_valid_auth_client(),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer valid-key"}
    with TestClient(app) as client:
        r1 = client.get("/v1/plugins/scanalysis/latest", headers=headers)
        assert r1.status_code == 200
        assert r1.json()["version"] == "2.1.0"
        etag_1 = r1.headers["etag"]

        # Stage 2.2.0 zip and atomically replace latest.json
        new_zip = b"PK\x03\x04" + b"v2.2.0-content-" * 150
        zip_220 = tmp_path / "scanalysis" / "packages" / "2.2.0.zip"
        zip_220.write_bytes(new_zip)
        tmp_manifest = tmp_path / "scanalysis" / ".latest.json.tmp"
        tmp_manifest.write_text(
            json.dumps(
                {
                    "schema": 1,
                    "name": "scanalysis",
                    "version": "2.2.0",
                    "download_url": "/v1/plugins/scanalysis/packages/2.2.0.zip",
                    "sha256": hashlib.sha256(new_zip).hexdigest(),
                    "size": len(new_zip),
                }
            ),
            encoding="utf-8",
        )
        os.replace(tmp_manifest, tmp_path / "scanalysis" / "latest.json")

        r2 = client.get("/v1/plugins/scanalysis/latest", headers=headers)
        assert r2.status_code == 200
        assert r2.json()["version"] == "2.2.0"
        etag_2 = r2.headers["etag"]
        assert etag_2 != etag_1


def test_package_download_skips_gzip_and_supports_etag(tmp_path: Path):
    # Ensure payload > 1024 bytes so GZipMiddleware would compress it if not bypassed
    raw_zip = b"PK\x03\x04" + os.urandom(2048)
    _write_release(tmp_path, "scanalysis", "2.1.0", zip_bytes=raw_zip)

    app = create_app(
        _make_settings(plugin_releases_dir=str(tmp_path)),
        auth_http_client=_valid_auth_client(),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {
        "Authorization": "Bearer valid-key",
        "Accept-Encoding": "gzip, deflate",
    }
    with TestClient(app) as client:
        resp = client.get("/v1/plugins/scanalysis/packages/2.1.0.zip", headers=headers)
        assert resp.status_code == 200
        assert resp.headers.get("content-type") == "application/zip"
        assert "content-encoding" not in {k.lower() for k in resp.headers.keys()}
        assert resp.headers.get("content-length") == str(len(raw_zip))
        assert resp.content == raw_zip
        assert resp.headers.get("cache-control") == "private, max-age=31536000, immutable"
        etag = resp.headers["etag"]

        resp_304 = client.get(
            "/v1/plugins/scanalysis/packages/2.1.0.zip",
            headers={**headers, "If-None-Match": etag},
        )
        assert resp_304.status_code == 304
        assert resp_304.headers.get("etag") == etag


def test_update_rate_limiter_isolated_from_market_endpoints(tmp_path: Path):
    _write_release(tmp_path, "scanalysis", "2.1.0")
    app = create_app(
        _make_settings(
            plugin_releases_dir=str(tmp_path),
            plugin_update_rpm=2,
            per_key_rpm=3,
        ),
        auth_http_client=_valid_auth_client(),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer shared-user-key"}
    with TestClient(app) as client:
        # Exhaust plugin_update_rpm (2 requests)
        assert client.get("/v1/plugins/scanalysis/latest", headers=headers).status_code == 200
        assert client.get("/v1/plugins/scanalysis/packages/2.1.0.zip", headers=headers).status_code == 200
        assert client.get("/v1/plugins/scanalysis/latest", headers=headers).status_code == 429

        # Market & auth verify endpoints must still have their full per_key_rpm=3 quota
        assert client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH"]}).status_code == 200
        assert client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH"]}).status_code == 200
        assert client.get("/v1/auth/verify", headers=headers).status_code == 200
        assert client.post("/v1/depth5", headers=headers, json={"symbols": ["600519.SH"]}).status_code == 429


def test_invalid_inputs_traversal_corrupt_manifest_and_missing_zip(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
):
    _write_release(tmp_path, "scanalysis", "2.1.0")
    secret_key = "LG-PLUGIN-SECRET-KEY"
    app = create_app(
        _make_settings(plugin_releases_dir=str(tmp_path)),
        auth_http_client=_valid_auth_client(),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": f"Bearer {secret_key}"}
    host_marker = str(tmp_path)

    with caplog.at_level(logging.DEBUG):
        with TestClient(app) as client:
            # Invalid name -> 400
            for bad_name in ("BadName", "1abc", "a-b", "a..b"):
                r = client.get(f"/v1/plugins/{bad_name}/latest", headers=headers)
                assert r.status_code == 400
                assert host_marker not in r.text

            # Invalid version -> 400
            for bad_ver in ("v2.1.0", "2.1", "2.1.0_bad"):
                r = client.get(f"/v1/plugins/scanalysis/packages/{bad_ver}.zip", headers=headers)
                assert r.status_code == 400
                assert host_marker not in r.text

            # Path traversal attempts -> 400 or 404 (never 200, never leaks host path)
            for traversal in ("../etc", "..%2f..%2fetc"):
                r = client.get(f"/v1/plugins/{traversal}/latest", headers=headers)
                assert r.status_code in (400, 404)
                assert host_marker not in r.text

            # Corrupt latest.json -> 503
            (tmp_path / "scanalysis" / "latest.json").write_text("{not-json", encoding="utf-8")
            r_corrupt = client.get("/v1/plugins/scanalysis/latest", headers=headers)
            assert r_corrupt.status_code == 503
            assert host_marker not in r_corrupt.text

            # Valid JSON but referenced ZIP missing -> 503
            _write_release(tmp_path, "scanalysis", "2.1.0")
            (tmp_path / "scanalysis" / "packages" / "2.1.0.zip").unlink()
            r_missing_zip = client.get("/v1/plugins/scanalysis/latest", headers=headers)
            assert r_missing_zip.status_code == 503
            assert host_marker not in r_missing_zip.text

    for record in caplog.records:
        msg = record.getMessage()
        assert secret_key not in msg
        assert host_marker not in msg


def test_symlink_is_rejected(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    _write_release(tmp_path, "scanalysis", "2.1.0")
    target_zip = tmp_path / "outside.zip"
    target_zip.write_bytes(b"PK\x03\x04outside")

    symlink_zip = tmp_path / "scanalysis" / "packages" / "9.9.9.zip"
    try:
        os.symlink(target_zip, symlink_zip)
    except OSError:
        # On Windows without Developer Mode / SeCreateSymbolicLinkPrivilege,
        # create a regular file and simulate is_symlink() returning True for it.
        symlink_zip.write_bytes(b"PK\x03\x04simulated-symlink")
        orig_is_symlink = Path.is_symlink

        def fake_is_symlink(self: Path) -> bool:
            if self.name == "9.9.9.zip":
                return True
            return orig_is_symlink(self)

        monkeypatch.setattr(Path, "is_symlink", fake_is_symlink)

    app = create_app(
        _make_settings(plugin_releases_dir=str(tmp_path)),
        auth_http_client=_valid_auth_client(),
        tencent_client=_DummyTencent(),  # type: ignore[arg-type]
        sina_client=_DummySina(),  # type: ignore[arg-type]
    )
    headers = {"Authorization": "Bearer valid-key"}
    with TestClient(app) as client:
        r = client.get("/v1/plugins/scanalysis/packages/9.9.9.zip", headers=headers)
        assert r.status_code in (400, 404)
        assert str(tmp_path) not in r.text
