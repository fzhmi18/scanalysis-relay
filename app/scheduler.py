"""After-hours background scheduler for pre-collecting adj_factors, financials, and daily bars."""
from __future__ import annotations

import logging
import threading
from datetime import datetime, time as dt_time, timedelta, timezone
from typing import Callable

from .config import Settings
from .services.adj_factor_service import AdjFactorService
from .services.daily_service import DailyService
from .services.financial_service import FinancialService

logger = logging.getLogger(__name__)
_BJ_TZ = timezone(timedelta(hours=8))


class AfterHoursScheduler:
    """Runs daily after-hours (16:05+ Beijing time) pre-collection tasks in a daemon thread."""

    def __init__(
        self,
        settings: Settings,
        adj_service: AdjFactorService,
        financial_service: FinancialService,
        daily_service: DailyService,
        now_fn: Callable[[], datetime] | None = None,
    ) -> None:
        self._settings = settings
        self._adj = adj_service
        self._fin = financial_service
        self._daily = daily_service
        self._now_fn = now_fn or (lambda: datetime.now(_BJ_TZ))
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_run_date: str | None = None

    def run_collection_cycle(self, stock_universe: list[str], etf_universe: list[str]) -> None:
        """Execute one full pre-collection cycle, isolating errors per dataset."""
        try:
            self._fin.refresh_all_tables()
        except Exception as exc:  # noqa: BLE001
            logger.error("Scheduled financial refresh failed: %s", exc)

        if stock_universe:
            try:
                self._adj.refresh_stock(stock_universe)
            except Exception as exc:  # noqa: BLE001
                logger.error("Scheduled stock adj_factor refresh failed: %s", exc)
            try:
                self._daily.refresh(stock_universe, asset_type="stock")
            except Exception as exc:  # noqa: BLE001
                logger.error("Scheduled stock daily refresh failed: %s", exc)

        if etf_universe:
            try:
                self._adj.refresh_etf(etf_universe)
            except Exception as exc:  # noqa: BLE001
                logger.error("Scheduled ETF adj_factor refresh failed: %s", exc)
            try:
                self._daily.refresh(etf_universe, asset_type="etf")
            except Exception as exc:  # noqa: BLE001
                logger.error("Scheduled ETF daily refresh failed: %s", exc)

    def _should_run_now(self, now_bj: datetime) -> bool:
        if now_bj.weekday() >= 5:
            return False
        day_str = now_bj.date().isoformat()
        if self._last_run_date == day_str:
            return False
        return now_bj.time() >= dt_time(16, 5, 0)

    def _run_loop(self) -> None:
        logger.info("AfterHoursScheduler started")
        while not self._stop_event.is_set():
            now_bj = self._now_fn()
            if self._should_run_now(now_bj):
                self._last_run_date = now_bj.date().isoformat()
                logger.info("Triggering after-hours pre-collection cycle for %s", self._last_run_date)
                self.run_collection_cycle([], [])
            self._stop_event.wait(timeout=60.0)
        logger.info("AfterHoursScheduler stopped")

    def start(self) -> None:
        if not self._settings.scheduler_enabled:
            return
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop,
            name="scanalysis-after-hours-scheduler",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=timeout)
        self._thread = None
