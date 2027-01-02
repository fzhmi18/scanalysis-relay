"""LicenseGate authentication client with real-IP extraction, rate limiting, and (key, ip) TTL cache."""
from __future__ import annotations

import hashlib
import ipaddress
import logging
import threading
import time
from collections import OrderedDict, deque
from dataclasses import dataclass
from urllib.parse import quote

import httpx
from fastapi import HTTPException, Request

from .config import IPNetwork, Settings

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
    expires_at: str | None = None


def _extract_expires_at(payload: dict[str, object]) -> str | None:
    """Extract normalized ISO-8601 expirationDate string from LicenseGate payload."""
    raw = payload.get("expirationDate")
    if isinstance(raw, str):
        cleaned = raw.strip()
        return cleaned or None
    return None


def hash_key(license_key: str) -> str:
    """Return SHA-256 hex digest of a license key."""
    return hashlib.sha256(license_key.encode("utf-8")).hexdigest()


def _parse_ip(raw: str | None) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    if not raw:
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    if cleaned.startswith("[") and "]" in cleaned:
        cleaned = cleaned[1 : cleaned.index("]")]
    elif cleaned.count(":") == 1 and "." in cleaned:
        # Handle IPv4:port
        cleaned = cleaned.split(":", 1)[0]
    try:
        return ipaddress.ip_address(cleaned)
    except ValueError:
        return None


def _is_trusted_proxy(
    ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address,
    trusted_networks: tuple[IPNetwork, ...],
) -> bool:
    return any(ip_obj in net for net in trusted_networks)


def extract_client_ip(request: Request, trusted_networks: tuple[IPNetwork, ...]) -> str:
    """Extract the client's real public IP safely.

    Only trusts forwarding headers (`X-Forwarded-For`, `CF-Connecting-IP`, `X-Real-IP`)
    when the immediate TCP peer is within `trusted_networks`. Walks `X-Forwarded-For`
    from right to left, stripping trusted proxies until the first untrusted IP.
    """
    peer_host = request.client.host if request.client else ""
    peer_ip = _parse_ip(peer_host)
    if peer_ip is None:
        return peer_host.strip() or "unknown"

    if not _is_trusted_proxy(peer_ip, trusted_networks):
        return str(peer_ip)

    xff = request.headers.get("x-forwarded-for")
    if xff:
        hops = [part.strip() for part in xff.split(",") if part.strip()]
        for hop in reversed(hops):
            hop_ip = _parse_ip(hop)
            if hop_ip is None:
                continue
            if not _is_trusted_proxy(hop_ip, trusted_networks):
                return str(hop_ip)

    for header_name in ("cf-connecting-ip", "x-real-ip"):
        candidate = _parse_ip(request.headers.get(header_name))
        if candidate is not None and not _is_trusted_proxy(candidate, trusted_networks):
            return str(candidate)

    return str(peer_ip)


def extract_bearer_token(request: Request) -> str:
    """Extract Bearer token from Authorization header without ever logging it."""
    auth_header = request.headers.get("authorization")
    if not auth_header:
        raise HTTPException(status_code=401, detail="缺少 Authorization 请求头")
    parts = auth_header.split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "bearer" or not parts[1].strip():
        raise HTTPException(status_code=401, detail="无效的 Bearer 认证格式")
    return parts[1].strip()


def extract_api_key(request: Request) -> str:
    """Prefer strict Bearer authentication; fall back only when the header is absent."""
    if "authorization" in request.headers:
        return extract_bearer_token(request)
    token = request.headers.get("x-api-key", "").strip()
    if not token:
        raise HTTPException(status_code=401, detail="缺少 Authorization 请求头")
    return token


class PerKeyRateLimiter:
    """Thread-safe 60-second sliding-window rate limiter keyed by SHA-256 key hash."""

    def __init__(self, rpm: int = 300, max_entries: int = 10000) -> None:
        self._rpm = max(0, rpm)
        self._max_entries = max(1, max_entries)
        self._lock = threading.Lock()
        self._windows: OrderedDict[str, deque[float]] = OrderedDict()

    def check_and_record(self, key_hash: str) -> None:
        if self._rpm <= 0:
            return
        now = time.monotonic()
        cutoff = now - 60.0
        with self._lock:
            dq = self._windows.get(key_hash)
            if dq is None:
                if len(self._windows) >= self._max_entries:
                    expired_keys = [
                        k for k, win in self._windows.items()
                        if not win or win[-1] <= cutoff
                    ]
                    for k in expired_keys:
                        del self._windows[k]
                    while len(self._windows) >= self._max_entries:
                        self._windows.popitem(last=False)
                dq = deque()
                self._windows[key_hash] = dq
            else:
                self._windows.move_to_end(key_hash)
            while dq and dq[0] <= cutoff:
                dq.popleft()
            if len(dq) >= self._rpm:
                logger.info("Per-key rate limit exceeded (key_hash=%s, rpm=%d)", key_hash[:12], self._rpm)
                raise HTTPException(status_code=429, detail="请求频率超限，请稍后重试")
            dq.append(now)


class LicenseGateAuthenticator:
    """Verifies client API keys against LicenseGate with (key_hash, client_ip) TTL cache."""

    def __init__(
        self,
        settings: Settings,
        http_client: httpx.AsyncClient | None = None,
        max_entries: int = 10000,
    ) -> None:
        self._settings = settings
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(
            timeout=settings.auth_timeout_seconds,
            limits=httpx.Limits(max_connections=32, max_keepalive_connections=16),
        )
        self._max_entries = max(1, max_entries)
        self._lock = threading.Lock()
        self._cache: OrderedDict[tuple[str, str], tuple[float, AuthDecision]] = OrderedDict()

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

    def _get_cached(self, cache_key: tuple[str, str]) -> AuthDecision | None:
        now = time.monotonic()
        with self._lock:
            entry = self._cache.get(cache_key)
            if entry is None:
                return None
            exp, decision = entry
            if now >= exp:
                del self._cache[cache_key]
                return None
            self._cache.move_to_end(cache_key)
            return decision

    def _set_cached(self, cache_key: tuple[str, str], decision: AuthDecision) -> None:
        ttl = self._settings.auth_cache_ttl_seconds
        if ttl <= 0:
            return
        now = time.monotonic()
        with self._lock:
            if cache_key in self._cache:
                self._cache[cache_key] = (now + ttl, decision)
                self._cache.move_to_end(cache_key)
                return
            if len(self._cache) >= self._max_entries:
                expired_keys = [k for k, (exp, _) in self._cache.items() if exp <= now]
                for k in expired_keys:
                    del self._cache[k]
                while len(self._cache) >= self._max_entries:
                    self._cache.popitem(last=False)
            self._cache[cache_key] = (now + ttl, decision)

    async def verify(
        self,
        license_key: str,
        *,
        client_ip: str = "unknown",
        endpoint: str = "",
        bypass_cache: bool = False,
    ) -> AuthDecision:
        """Verify license_key with LicenseGate.

        - `bypass_cache=True` forces a live check and does not read/write the auth cache.
        - Caches explicit business outcomes by `(sha256(key), client_ip)` for `AUTH_CACHE_TTL_SECONDS`.
        - Forwards `client_ip` in `CF-Connecting-IP` and `endpoint` in `metadata`.
        - Network/upstream errors are never cached and fail-closed with HTTP 503.
        - Never logs or echoes the raw `license_key`.
        """
        key_hash = hash_key(license_key)
        key_tag = key_hash[:12]
        cache_key = (key_hash, client_ip)

        if not bypass_cache and self._settings.auth_cache_ttl_seconds > 0:
            cached = self._get_cached(cache_key)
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
        if endpoint:
            params["metadata"] = endpoint

        headers: dict[str, str] = {}
        if client_ip and client_ip != "unknown":
            headers["CF-Connecting-IP"] = client_ip

        try:
            resp = await self._client.get(url, params=params, headers=headers)
        except httpx.HTTPError as exc:
            logger.warning(
                "LicenseGate request failed (key_hash=%s, ip=%s, error=%s)",
                key_tag,
                client_ip,
                type(exc).__name__,
            )
            raise HTTPException(status_code=503, detail="鉴权服务暂不可用，请稍后重试") from None

        if resp.status_code != 200:
            logger.warning(
                "LicenseGate unexpected HTTP status (key_hash=%s, ip=%s, status=%d)",
                key_tag,
                client_ip,
                resp.status_code,
            )
            raise HTTPException(status_code=503, detail="鉴权服务返回异常状态，请稍后重试")

        try:
            payload = resp.json()
        except ValueError:
            logger.warning("LicenseGate returned invalid JSON (key_hash=%s, ip=%s)", key_tag, client_ip)
            raise HTTPException(status_code=503, detail="鉴权服务响应格式异常") from None

        if not isinstance(payload, dict) or "result" not in payload or "valid" not in payload:
            logger.warning(
                "LicenseGate returned unexpected payload shape (key_hash=%s, ip=%s)",
                key_tag,
                client_ip,
            )
            raise HTTPException(status_code=503, detail="鉴权服务响应字段缺失")

        raw_result = str(payload.get("result") or "").strip()
        is_valid = bool(payload.get("valid")) and raw_result == "VALID"

        if is_valid:
            decision = AuthDecision(
                valid=True,
                result="VALID",
                status_code=200,
                message="API Key 校验通过",
                expires_at=_extract_expires_at(payload),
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
            self._set_cached(cache_key, decision)

        if not decision.valid:
            logger.info(
                "LicenseGate denied request (key_hash=%s, ip=%s, result=%s, status=%d)",
                key_tag,
                client_ip,
                decision.result if decision.result in _RESULT_MAP else "UNKNOWN",
                decision.status_code,
            )
            raise HTTPException(status_code=decision.status_code, detail=decision.message)

        return decision
