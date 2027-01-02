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

CAPABILITIES: list[str] = [
    "minute",
    "depth5",
    "full_minute",
    "adj_factor",
    "financial",
    "realtime",
    "daily",
]

ADJ_FACTOR_COLUMNS: list[str] = [
    "symbol",
    "trade_date",
    "ex_factor",
    "dividend",
    "bonus",
    "allot",
    "allot_price",
    "prev_close",
]

FINANCIAL_COLUMNS_BY_TABLE: dict[str, list[str]] = {
    "metrics": [
        "symbol",
        "period_end",
        "announce_date",
        "eps_basic",
        "eps_diluted",
        "bps",
        "ocfps",
        "roe",
        "roe_diluted",
        "roa",
        "gross_margin",
        "net_margin",
        "debt_to_asset_ratio",
        "revenue_yoy",
        "net_income_yoy",
        "operating_cash_to_revenue",
        "inventory_turnover",
    ],
    "income": [
        "symbol",
        "period_end",
        "announce_date",
        "revenue",
        "operating_cost",
        "operating_profit",
        "selling_expense",
        "admin_expense",
        "rd_expense",
        "financial_expense",
        "non_operating_income",
        "non_operating_expense",
        "total_profit",
        "income_tax",
        "net_income",
        "net_income_attributable",
        "net_income_deducted",
        "basic_eps",
        "diluted_eps",
    ],
    "balance_sheet": [
        "symbol",
        "period_end",
        "announce_date",
        "total_assets",
        "total_current_assets",
        "total_non_current_assets",
        "cash_and_equivalents",
        "accounts_receivable",
        "inventory",
        "fixed_assets",
        "intangible_assets",
        "goodwill",
        "total_liabilities",
        "total_current_liabilities",
        "total_non_current_liabilities",
        "short_term_borrowing",
        "long_term_borrowing",
        "accounts_payable",
        "total_equity",
        "equity_attributable",
        "retained_earnings",
        "minority_interest",
    ],
    "cash_flow": [
        "symbol",
        "period_end",
        "announce_date",
        "net_operating_cash_flow",
        "net_investing_cash_flow",
        "net_financing_cash_flow",
        "capex",
        "net_cash_change",
    ],
    "shares": [
        "symbol",
        "period_end",
        "announce_date",
        "total_shares",
        "float_shares",
    ],
}

REALTIME_COLUMNS: list[str] = [
    "symbol",
    "name",
    "last_price",
    "prev_close",
    "open",
    "high",
    "low",
    "volume",
    "amount",
    "change_pct",
    "change_amount",
    "amplitude",
    "turnover_rate",
    "timestamp",
]

DAILY_COLUMNS: list[str] = [
    "symbol",
    "date",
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
    capabilities: list[str] = Field(default_factory=lambda: list(CAPABILITIES))


class ColumnarResponse(BaseModel):
    """Generic compact columnar JSON response."""

    columns: list[str]
    rows: list[list[Any]] = Field(default_factory=list)


class AdjFactorRequest(BaseModel):
    """Request payload for POST /v1/adj-factors."""

    symbols: list[str] = Field(..., max_length=2500, description="Stock or ETF symbols")
    start_date: date | None = None
    end_date: date | None = None
    asset_type: Literal["stock", "etf"] = "stock"


class FinancialRequest(BaseModel):
    """Request payload for POST /v1/financials."""

    table: Literal["metrics", "income", "balance_sheet", "cash_flow", "shares"]
    symbols: list[str] = Field(..., max_length=6500, description="Stock symbols")
    latest_only: bool = False


class DailyRequest(BaseModel):
    """Request payload for POST /v1/daily."""

    symbols: list[str] = Field(..., max_length=2500, description="Stock, ETF, or index symbols")
    start_date: date | None = None
    end_date: date | None = None
    asset_type: Literal["stock", "etf", "index"] = "stock"
    on_demand: bool = False


class HealthResponse(BaseModel):
    """Response payload for GET /health."""

    status: str
    frame_version: int
    collector: dict[str, Any]
    cache: dict[str, int]
    datasets_ready: dict[str, bool] = Field(default_factory=dict)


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
