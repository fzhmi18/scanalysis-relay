"""Bounded TTL single-flight reads; upstream work never holds a snapshot lock."""
from __future__ import annotations

import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from concurrent.futures import Future
from typing import Any

from ..sources.errors import ProviderRequestError


class OnDemandCache:
    def __init__(self, ttl: float, workers: int = 4, capacity: int = 4096) -> None:
        self._ttl = ttl
        self._capacity = capacity
        self._lock = threading.Lock()
        self._slots = threading.BoundedSemaphore(workers)
        self._cache: OrderedDict[object, tuple[float, Any]] = OrderedDict()
        self._pending: dict[object, Future] = {}

    def get(self, key: object, fetch: Callable[[], Any]) -> Any:
        with self._lock:
            hit = self._cache.get(key)
            if hit is not None and hit[0] > time.monotonic():
                self._cache.move_to_end(key)
                return hit[1]
            future = self._pending.get(key)
            owner = future is None
            if owner:
                future = Future()
                self._pending[key] = future
        if not owner:
            return future.result(timeout=60)
        try:
            if not self._slots.acquire(timeout=10):
                raise ProviderRequestError("On-demand capacity exhausted")
            try:
                result = fetch()
            finally:
                self._slots.release()
            with self._lock:
                self._cache[key] = (time.monotonic() + self._ttl, result)
                self._cache.move_to_end(key)
                while len(self._cache) > self._capacity:
                    self._cache.popitem(last=False)
            future.set_result(result)
            return result
        except Exception as exc:
            future.set_exception(exc)
            raise
        finally:
            with self._lock:
                self._pending.pop(key, None)
