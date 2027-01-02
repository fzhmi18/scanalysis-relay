"""Configuration loaded from environment variables for scanalysis-relay."""
from __future__ import annotations

import ipaddress
import os
from dataclasses import dataclass

DEFAULT_TRUSTED_PROXY_IPS = (
    "127.0.0.1/32,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16,::1/128,fc00::/7"
)

IPNetwork = ipaddress.IPv4Network | ipaddress.IPv6Network
DEFAULT_ADJ_DAILY_BAR_SOURCES = "tdx,sina,eastmoney,tencent"
VALID_ADJ_DAILY_BAR_SOURCES: tuple[str, ...] = ("tdx", "sina", "eastmoney", "tencent")


def parse_daily_bar_sources(raw: str | None) -> tuple[str, ...]:
    """Parse comma-separated daily bar source priority list, preserving order and deduplicating."""
    if not raw or not raw.strip():
        return VALID_ADJ_DAILY_BAR_SOURCES
    out: list[str] = []
    seen: set[str] = set()
    for token in raw.split(","):
        cleaned = token.strip().lower()
        if cleaned in VALID_ADJ_DAILY_BAR_SOURCES and cleaned not in seen:
            seen.add(cleaned)
            out.append(cleaned)
    return tuple(out) if out else VALID_ADJ_DAILY_BAR_SOURCES


def _parse_bool(value: str | None, default: bool = True) -> bool:
    if value is None:
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


def _parse_float(value: str | None, default: float, minimum: float = 0.0) -> float:
    if value is None or not value.strip():
        return default
    try:
        parsed = float(value)
        return max(minimum, parsed)
    except ValueError:
        return default


def _parse_int(value: str | None, default: int, minimum: int = 0) -> int:
    if value is None or not value.strip():
        return default
    try:
        parsed = int(value)
        return max(minimum, parsed)
    except ValueError:
        return default


def parse_trusted_proxy_networks(raw: str) -> tuple[IPNetwork, ...]:
    """Parse comma-separated IP/CIDR entries into network objects, skipping invalid tokens."""
    networks: list[IPNetwork] = []
    for token in (raw or "").split(","):
        cleaned = token.strip()
        if not cleaned:
            continue
        try:
            networks.append(ipaddress.ip_network(cleaned, strict=False))
        except ValueError:
            continue
    return tuple(networks)


@dataclass(frozen=True, slots=True)
class Settings:
    """Runtime configuration for scanalysis-relay."""

    license_gate_base_url: str = ""
    license_gate_user_id: str = ""
    license_gate_scope: str = "scanalysis"
    auth_cache_ttl_seconds: float = 30.0
    auth_timeout_seconds: float = 5.0
    trusted_proxy_ips: str = DEFAULT_TRUSTED_PROXY_IPS
    per_key_rpm: int = 300
    relay_universe_symbols: str = ""
    depth5_cache_ttl_seconds: float = 3.0
    minute_history_cache_ttl_seconds: float = 600.0
    minute_today_cache_ttl_seconds: float = 15.0
    collector_interval_seconds: float = 8.0
    collector_enabled: bool = True
    plugin_releases_dir: str = ""
    plugin_update_rpm: int = 30
    data_cache_dir: str = "./data/cache"
    scheduler_enabled: bool = True
    scheduler_collect_daily: bool = False
    minute_archive_enabled: bool = True
    minute_archive_hour: int = 15
    minute_archive_minute: int = 30
    minute_archive_workers: int = 5
    realtime_poll_enabled: bool = True
    realtime_poll_interval_seconds: float = 4.0
    upstream_timeout_seconds: float = 10.0
    circuit_breaker_threshold: int = 3
    circuit_breaker_cooldown_seconds: float = 120.0
    tdx_hosts: str = ""
    adj_daily_bar_sources: str = DEFAULT_ADJ_DAILY_BAR_SOURCES


def load_settings() -> Settings:
    """Load Settings from process environment variables."""
    trusted_raw = os.getenv("TRUSTED_PROXY_IPS")
    trusted_proxy_ips = (
        trusted_raw.strip() if trusted_raw is not None else DEFAULT_TRUSTED_PROXY_IPS
    )
    return Settings(
        license_gate_base_url=os.getenv("LICENSE_GATE_BASE_URL", "").strip().rstrip("/"),
        license_gate_user_id=os.getenv("LICENSE_GATE_USER_ID", "").strip(),
        license_gate_scope=os.getenv("LICENSE_GATE_SCOPE", "scanalysis").strip(),
        auth_cache_ttl_seconds=_parse_float(os.getenv("AUTH_CACHE_TTL_SECONDS"), 30.0, minimum=0.0),
        auth_timeout_seconds=_parse_float(os.getenv("AUTH_TIMEOUT_SECONDS"), 5.0, minimum=0.5),
        trusted_proxy_ips=trusted_proxy_ips,
        per_key_rpm=_parse_int(os.getenv("PER_KEY_RPM"), 300, minimum=0),
        relay_universe_symbols=os.getenv("RELAY_UNIVERSE_SYMBOLS", "").strip(),
        depth5_cache_ttl_seconds=_parse_float(os.getenv("DEPTH5_CACHE_TTL_SECONDS"), 3.0, minimum=0.0),
        minute_history_cache_ttl_seconds=_parse_float(
            os.getenv("MINUTE_HISTORY_CACHE_TTL_SECONDS"), 600.0, minimum=0.0
        ),
        minute_today_cache_ttl_seconds=_parse_float(
            os.getenv("MINUTE_TODAY_CACHE_TTL_SECONDS"), 15.0, minimum=0.0
        ),
        collector_interval_seconds=_parse_float(
            os.getenv("COLLECTOR_INTERVAL_SECONDS"), 8.0, minimum=1.0
        ),
        collector_enabled=_parse_bool(os.getenv("COLLECTOR_ENABLED"), True),
        plugin_releases_dir=os.getenv("PLUGIN_RELEASES_DIR", "").strip(),
        plugin_update_rpm=_parse_int(os.getenv("PLUGIN_UPDATE_RPM"), 30, minimum=0),
        data_cache_dir=os.getenv("DATA_CACHE_DIR", "./data/cache").strip() or "./data/cache",
        scheduler_enabled=_parse_bool(os.getenv("SCHEDULER_ENABLED"), True),
        scheduler_collect_daily=_parse_bool(os.getenv("SCHEDULER_COLLECT_DAILY"), False),
        minute_archive_enabled=_parse_bool(os.getenv("MINUTE_ARCHIVE_ENABLED"), True),
        minute_archive_hour=min(23, _parse_int(os.getenv("MINUTE_ARCHIVE_HOUR"), 15)),
        minute_archive_minute=min(59, _parse_int(os.getenv("MINUTE_ARCHIVE_MINUTE"), 30)),
        minute_archive_workers=min(6, max(4, _parse_int(os.getenv("MINUTE_ARCHIVE_WORKERS"), 5))),
        realtime_poll_enabled=_parse_bool(os.getenv("REALTIME_POLL_ENABLED"), True),
        realtime_poll_interval_seconds=_parse_float(
            os.getenv("REALTIME_POLL_INTERVAL_SECONDS"), 4.0, minimum=1.0
        ),
        upstream_timeout_seconds=_parse_float(
            os.getenv("UPSTREAM_TIMEOUT_SECONDS"), 10.0, minimum=1.0
        ),
        circuit_breaker_threshold=_parse_int(
            os.getenv("CIRCUIT_BREAKER_THRESHOLD"), 3, minimum=1
        ),
        circuit_breaker_cooldown_seconds=_parse_float(
            os.getenv("CIRCUIT_BREAKER_COOLDOWN_SECONDS"), 120.0, minimum=5.0
        ),
        tdx_hosts=os.getenv("TDX_HOSTS", "").strip(),
        adj_daily_bar_sources=(
            os.getenv("ADJ_DAILY_BAR_SOURCES", DEFAULT_ADJ_DAILY_BAR_SOURCES).strip()
            or DEFAULT_ADJ_DAILY_BAR_SOURCES
        ),
    )
