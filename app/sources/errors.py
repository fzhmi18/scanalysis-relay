"""Shared exception types for upstream market data clients."""
from __future__ import annotations


class ProviderRequestError(RuntimeError):
    """Raised when an upstream market data request fails or returns invalid data."""
