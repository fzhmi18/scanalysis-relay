"""Configuration loaded from environment variables for scanalysis-relay."""
from __future__ import annotations

import os
from dataclasses import dataclass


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


@dataclass(frozen=True, slots=True)
class Settings:
    """Runtime configuration for scanalysis-relay."""

    license_gate_base_url: str = ""
    license_gate_user_id: str = ""
    license_gate_scope: str = "scanalysis"
    auth_cache_ttl_seconds: float = 30.0
    auth_timeout_seconds: float = 5.0
    relay_universe_symbols: str = ""
    depth5_cache_ttl_seconds: float = 3.0
    minute_history_cache_ttl_seconds: float = 600.0
    minute_today_cache_ttl_seconds: float = 15.0
    collector_interval_seconds: float = 8.0
    collector_enabled: bool = True


def load_settings() -> Settings:
    """Load Settings from process environment variables."""
    return Settings(
        license_gate_base_url=os.getenv("LICENSE_GATE_BASE_URL", "").strip().rstrip("/"),
        license_gate_user_id=os.getenv("LICENSE_GATE_USER_ID", "").strip(),
        license_gate_scope=os.getenv("LICENSE_GATE_SCOPE", "scanalysis").strip(),
        auth_cache_ttl_seconds=_parse_float(os.getenv("AUTH_CACHE_TTL_SECONDS"), 30.0, minimum=0.0),
        auth_timeout_seconds=_parse_float(os.getenv("AUTH_TIMEOUT_SECONDS"), 5.0, minimum=0.5),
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
    )
