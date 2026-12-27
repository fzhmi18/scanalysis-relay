"""Pydantic request and response schemas for scanalysis-relay."""
from __future__ import annotations

from datetime import date, datetime
from typing import Any, Literal

from pydantic import BaseModel, Field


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


class MinuteBarOut(BaseModel):
    """Standardized 1-minute bar row."""

    symbol: str
    datetime: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: float | None = None


class FullMinuteBatchRequest(BaseModel):
    """Request payload for POST /v1/full-minute/batch."""

    symbols: list[str] = Field(default_factory=list)


class AuthVerifyResponse(BaseModel):
    """Sanitized response for GET /v1/auth/verify."""

    valid: bool
    result: str
    message: str


class HealthResponse(BaseModel):
    """Response payload for GET /health."""

    status: str
    collector: dict[str, Any]
    cache: dict[str, int]
