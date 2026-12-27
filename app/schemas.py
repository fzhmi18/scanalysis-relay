"""Pydantic request and response schemas for scanalysis-relay."""
from __future__ import annotations

from datetime import date, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

MINUTE_COLUMNS: list[str] = [
    "symbol",
    "datetime",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount",
]


class Depth5Request(BaseModel):
    """Request payload for POST /v1/depth5."""

    symbols: list[str] = Field(..., max_length=500, description="Up to 500 stock symbols")


class Depth5Book(BaseModel):
    """5-level order book for a single symbol."""

    asks: list[list[float | int]]
    bids: list[list[float | int]]
    ask_volumes: list[int]
    bid_volumes: list[int]
    timestamp: int


class MinuteRequest(BaseModel):
    """Request payload for POST /v1/minute."""

    symbols: list[str] = Field(..., max_length=50, description="Up to 50 symbols")
    start_time: datetime | date | None = None
    end_time: datetime | date | None = None
    asset_type: Literal["stock", "etf", "index"] = "stock"
    freq: Literal["1m"] = "1m"


class ColumnarMinuteResponse(BaseModel):
    """Compact columnar 1-minute bar response."""

    columns: list[str] = Field(default_factory=lambda: list(MINUTE_COLUMNS))
    rows: list[list[Any]] = Field(default_factory=list)


class FullMinuteBatchRequest(BaseModel):
    """Request payload for POST /v1/full-minute/batch."""

    symbols: list[str] = Field(default_factory=list, max_length=6000)


class AuthVerifyResponse(BaseModel):
    """Sanitized response for GET /v1/auth/verify."""

    valid: bool
    result: str
    message: str
    expires_at: str | None = None


class HealthResponse(BaseModel):
    """Response payload for GET /health."""

    status: str
    frame_version: int
    collector: dict[str, Any]
    cache: dict[str, int]


class PluginReleaseManifest(BaseModel):
    """Response payload for GET /v1/plugins/{name}/latest."""

    model_config = ConfigDict(populate_by_name=True)

    schema_version: Literal[1] = Field(default=1, alias="schema")
    name: str
    version: str
    download_url: str
    sha256: str
    size: int
    requires_app: str | None = None
    requires_python: str | None = None
    platforms: list[str] | None = None
    changelog: str | None = None
    published_at: str | None = None
    signature: str | None = None
    min_upgrade_from: str | None = None
