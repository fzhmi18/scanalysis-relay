"""Shared exception types for upstream market data clients."""
from __future__ import annotations


class ProviderRequestError(RuntimeError):
    """Raised when an upstream market data request fails or returns invalid data."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        permanent: bool = False,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.permanent = permanent
