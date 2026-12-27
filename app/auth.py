"""LicenseGate authentication client with SHA-256 keyed TTL caching."""
from __future__ import annotations

import hashlib
import logging
import threading
import time
from dataclasses import dataclass
from urllib.parse import quote

import httpx
from fastapi import HTTPException, Request

from .config import Settings

logger = logging.getLogger(__name__)
# Prevent httpx/httpcore from logging LicenseGate URLs containing raw license keys at INFO/DEBUG.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

_RESULT_MAP: dict[str, tuple[int, str]] = {
    "VALID": (200, "API Key 校验通过"),
    "NOT_FOUND": (401, "API Key 无效"),
    "NOT_ACTIVE": (403, "API Key 已被禁用"),
    "EXPIRED": (403, "API Key 已过期"),
    "LICENSE_SCOPE_FAILED": (403, "API Key 权限范围不匹配"),
    "IP_LIMIT_EXCEEDED": (403, "超出允许的设备或 IP 数量"),
    "RATE_LIMIT_EXCEEDED": (429, "请求频率超限"),
}


@dataclass(frozen=True, slots=True)
class AuthDecision:
    """Normalized LicenseGate verification outcome."""

    valid: bool
    result: str
    status_code: int
    message: str


def _hash_key(license_key: str) -> str:
    return hashlib.sha256(license_key.encode("utf-8")).hexdigest()


def extract_bearer_token(request: Request) -> str:
    """Extract Bearer token from Authorization header without ever logging it."""
    auth_header = request.headers.get("authorization")
    if not auth_header:
        raise HTTPException(status_code=401, detail="缺少 Authorization 请求头")
    parts = auth_header.split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise HTTPException(status_code=401, detail="无效的 Bearer 认证格式")
    return parts[1].strip()


class LicenseGateAuthenticator:
    """Verifies client API keys against LicenseGate with SHA-256 TTL cache."""

    def __init__(
        self,
        settings: Settings,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._settings = settings
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(
            timeout=settings.auth_timeout_seconds,
            limits=httpx.Limits(max_connections=32, max_keepalive_connections=16),
        )
        self._lock = threading.Lock()
        self._cache: dict[str, tuple[float, AuthDecision]] = {}

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def cache_size(self) -> int:
        now = time.monotonic()
        with self._lock:
            expired = [k for k, (exp, _) in self._cache.items() if exp <= now]
            for k in expired:
                del self._cache[k]
            return len(self._cache)

    def clear_cache(self) -> None:
        with self._lock:
            self._cache.clear()

    def _get_cached(self, key_hash: str) -> AuthDecision | None:
        now = time.monotonic()
        with self._lock:
            entry = self._cache.get(key_hash)
            if entry is None:
                return None
            exp, decision = entry
            if now >= exp:
                del self._cache[key_hash]
                return None
            return decision

    def _set_cached(self, key_hash: str, decision: AuthDecision) -> None:
        ttl = self._settings.auth_cache_ttl_seconds
        if ttl <= 0:
            return
        with self._lock:
            self._cache[key_hash] = (time.monotonic() + ttl, decision)

    async def verify(self, license_key: str, *, bypass_cache: bool = False) -> AuthDecision:
        """Verify license_key with LicenseGate.

        - `bypass_cache=True` forces a live check and does not read/write the auth cache.
        - Network/upstream errors are never cached and fail-closed with HTTP 503.
        - Never logs or echoes the raw `license_key`.
        """
        key_hash = _hash_key(license_key)
        key_tag = key_hash[:12]

        if not bypass_cache and self._settings.auth_cache_ttl_seconds > 0:
            cached = self._get_cached(key_hash)
            if cached is not None:
                if not cached.valid:
                    raise HTTPException(status_code=cached.status_code, detail=cached.message)
                return cached

        base_url = self._settings.license_gate_base_url
        user_id = self._settings.license_gate_user_id
        if not base_url or not user_id:
            logger.error("LicenseGate configuration missing (key_hash=%s)", key_tag)
            raise HTTPException(status_code=503, detail="鉴权服务未配置")

        url = f"{base_url}/license/{quote(user_id, safe='')}/{quote(license_key, safe='')}/verify"
        params: dict[str, str] = {}
        if self._settings.license_gate_scope:
            params["scope"] = self._settings.license_gate_scope

        try:
            resp = await self._client.get(url, params=params)
        except httpx.HTTPError as exc:
            logger.warning(
                "LicenseGate request failed (key_hash=%s, error=%s)",
                key_tag,
                type(exc).__name__,
            )
            raise HTTPException(status_code=503, detail="鉴权服务暂不可用，请稍后重试") from None

        if resp.status_code != 200:
            logger.warning(
                "LicenseGate unexpected HTTP status (key_hash=%s, status=%d)",
                key_tag,
                resp.status_code,
            )
            raise HTTPException(status_code=503, detail="鉴权服务返回异常状态，请稍后重试")

        try:
            payload = resp.json()
        except ValueError:
            logger.warning("LicenseGate returned invalid JSON (key_hash=%s)", key_tag)
            raise HTTPException(status_code=503, detail="鉴权服务响应格式异常") from None

        if not isinstance(payload, dict) or "result" not in payload or "valid" not in payload:
            logger.warning("LicenseGate returned unexpected payload shape (key_hash=%s)", key_tag)
            raise HTTPException(status_code=503, detail="鉴权服务响应字段缺失")

        raw_result = str(payload.get("result") or "").strip()
        is_valid = bool(payload.get("valid")) and raw_result == "VALID"

        if is_valid:
            decision = AuthDecision(
                valid=True,
                result="VALID",
                status_code=200,
                message="API Key 校验通过",
            )
        else:
            status_code, message = _RESULT_MAP.get(raw_result, (403, "API Key 校验未通过"))
            if raw_result == "VALID":
                status_code, message = (403, "API Key 校验未通过")
            decision = AuthDecision(
                valid=False,
                result=raw_result or "UNKNOWN",
                status_code=status_code,
                message=message,
            )

        if not bypass_cache:
            self._set_cached(key_hash, decision)

        if not decision.valid:
            logger.info(
                "LicenseGate denied request (key_hash=%s, result=%s, status=%d)",
                key_tag,
                decision.result,
                decision.status_code,
            )
            raise HTTPException(status_code=decision.status_code, detail=decision.message)

        return decision
