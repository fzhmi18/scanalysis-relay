"""Multi-source circuit breaker and primary/backup failover helper."""
from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import TypeVar

from .errors import ProviderRequestError

logger = logging.getLogger(__name__)
T = TypeVar("T")


@dataclass
class _SourceState:
    failures: int = 0
    open_until: float = 0.0
    last_error: str = ""


class SourceCircuitBreaker:
    """Tracks consecutive upstream failures per (task, source) and opens circuit on threshold."""

    def __init__(self, threshold: int = 3, cooldown_seconds: float = 120.0) -> None:
        self._threshold = max(1, threshold)
        self._cooldown = max(5.0, cooldown_seconds)
        self._lock = threading.Lock()
        self._states: dict[tuple[str, str], _SourceState] = {}

    def is_open(self, task: str, source: str) -> bool:
        now = time.monotonic()
        with self._lock:
            st = self._states.get((task, source))
            if st is None:
                return False
            if st.open_until > now:
                return True
            return False

    def record_success(self, task: str, source: str) -> None:
        with self._lock:
            st = self._states.get((task, source))
            if st is not None and (st.failures > 0 or st.open_until > 0):
                logger.info("Circuit recovered for task=%s source=%s", task, source)
            self._states[(task, source)] = _SourceState()

    def record_failure(self, task: str, source: str, reason: str) -> bool:
        """Record a failure; return True if circuit just opened."""
        now = time.monotonic()
        with self._lock:
            st = self._states.setdefault((task, source), _SourceState())
            st.failures += 1
            st.last_error = reason
            if st.failures >= self._threshold:
                st.open_until = now + self._cooldown
                logger.error(
                    "Circuit OPENED for task=%s source=%s after %d failures (cooldown=%.0fs): %s",
                    task,
                    source,
                    st.failures,
                    self._cooldown,
                    reason,
                )
                return True
            return False

    def snapshot(self) -> dict[str, dict[str, object]]:
        now = time.monotonic()
        out: dict[str, dict[str, object]] = {}
        with self._lock:
            for (task, source), st in self._states.items():
                out[f"{task}:{source}"] = {
                    "failures": st.failures,
                    "open": st.open_until > now,
                    "last_error": st.last_error,
                }
        return out


def run_with_failover(
    *,
    task: str,
    primary_name: str,
    primary_fn: Callable[[], T],
    backup_name: str,
    backup_fn: Callable[[], T],
    breaker: SourceCircuitBreaker,
    is_valid_fn: Callable[[T], bool] | None = None,
) -> tuple[str, T]:
    """Execute primary source with automatic failover to backup source and circuit breaking."""
    if not breaker.is_open(task, primary_name):
        try:
            result = primary_fn()
            if is_valid_fn is None or is_valid_fn(result):
                breaker.record_success(task, primary_name)
                return primary_name, result
            reason = "empty or invalid payload"
            breaker.record_failure(task, primary_name, reason)
            logger.warning(
                "Primary source failed validation for task=%s (%s: %s); switching to backup=%s",
                task,
                primary_name,
                reason,
                backup_name,
            )
        except Exception as exc:  # noqa: BLE001
            reason = f"{type(exc).__name__}: {exc}"
            breaker.record_failure(task, primary_name, reason)
            logger.warning(
                "Primary source error for task=%s (%s: %s); switching to backup=%s",
                task,
                primary_name,
                reason,
                backup_name,
            )
    else:
        logger.warning(
            "Primary circuit open for task=%s source=%s; routing directly to backup=%s",
            task,
            primary_name,
            backup_name,
        )

    try:
        backup_res = backup_fn()
        if is_valid_fn is not None and not is_valid_fn(backup_res):
            raise ValueError("backup returned empty or invalid payload")
        breaker.record_success(task, backup_name)
        return backup_name, backup_res
    except Exception as exc:  # noqa: BLE001
        breaker.record_failure(task, backup_name, f"{type(exc).__name__}: {exc}")
        raise ProviderRequestError(
            f"All sources failed for task={task} (primary={primary_name}, backup={backup_name}): {exc}"
        ) from exc
