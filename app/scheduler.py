"""After-hours & cold-start background scheduler for pre-collecting financials, adj_factors, and daily bars."""
from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from datetime import time as dt_time

from .config import Settings
from .schemas import FINANCIAL_COLUMNS_BY_TABLE
from .services.adj_factor_service import AdjFactorService
from .services.daily_service import DailyService
from .services.financial_service import FinancialService
from .universe import UniverseResolver

logger = logging.getLogger(__name__)
_BJ_TZ = timezone(timedelta(hours=8))

FINANCIAL_TABLES: tuple[str, ...] = tuple(FINANCIAL_COLUMNS_BY_TABLE.keys())


class AfterHoursScheduler:
    """Runs cold-start warmup and daily after-hours (16:05+ Beijing time) pre-collection in a daemon thread."""

    def __init__(
        self,
        settings: Settings,
        adj_service: AdjFactorService,
        financial_service: FinancialService,
        daily_service: DailyService,
        universe_resolver: UniverseResolver | None = None,
        now_fn: Callable[[], datetime] | None = None,
        retry_interval_seconds: float = 900.0,
        poll_interval_seconds: float = 60.0,
        instrument_service=None,
        minute_service=None,
    ) -> None:
        self._settings = settings
        self.instrument_service = instrument_service
        self.minute_service = minute_service
        self._last_archive_date = None
        self._archive_thread: threading.Thread | None = None
        self._adj = adj_service
        self._fin = financial_service
        self._daily = daily_service
        self._universe = universe_resolver
        self._now_fn = now_fn or (lambda: datetime.now(_BJ_TZ))
        self._retry_interval_seconds = max(1.0, retry_interval_seconds)
        self._poll_interval_seconds = max(0.05, poll_interval_seconds)
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_run_date: str | None = None
        self._last_warmup_attempt_ts: float | None = None

    def _is_financial_ready(self) -> bool:
        return all(self._fin.is_ready(tbl) for tbl in FINANCIAL_TABLES)

    def has_missing_core_cache(self) -> bool:
        """Return True if any core pre-collected dataset is not yet ready."""
        if self.instrument_service is not None and not self.instrument_service.is_ready():
            return True
        if not self._is_financial_ready():
            return True
        if not self._adj.is_ready("etf"):
            return True
        if not self._adj.is_ready("stock"):
            return True
        return bool(self._settings.scheduler_collect_daily and (not self._daily.is_ready("stock") or not self._daily.is_ready("etf")))

    def _resolve_stock_universe(self, stock_universe: list[str] | None) -> list[str]:
        if stock_universe is not None:
            return list(stock_universe)
        if self._universe is None:
            return []
        try:
            return self._universe.discover_stock_universe()
        except Exception as exc:  # noqa: BLE001
            logger.error("Stock universe discovery failed: %s", exc)
            return []

    def _resolve_etf_universe(self, etf_universe: list[str] | None) -> list[str]:
        if etf_universe is not None:
            return list(etf_universe)
        if self._universe is None:
            return []
        try:
            return self._universe.discover_etf_universe()
        except Exception as exc:  # noqa: BLE001
            logger.error("ETF universe discovery failed: %s", exc)
            return []

    def run_collection_cycle(
        self,
        stock_universe: list[str] | None = None,
        etf_universe: list[str] | None = None,
        *,
        skip_ready: bool = False,
        collect_daily: bool | None = None,
    ) -> dict[str, str]:
        """Execute one pre-collection cycle in priority order, isolating errors per dataset.

        Priority:
        1. financial (5 tables)
        2. adj_factors_etf
        3. adj_factors_stock
        4. daily (optional, controlled by `collect_daily` or `settings.scheduler_collect_daily`)
        """
        statuses: dict[str, str] = {}
        if self.instrument_service is not None and not (skip_ready and self.instrument_service.is_ready()):
            try:
                self.instrument_service.refresh()
                statuses["instruments"] = "ok"
            except Exception:
                logger.exception("Instrument refresh failed")
                statuses["instruments"] = "failed"
        do_daily = (
            self._settings.scheduler_collect_daily
            if collect_daily is None
            else collect_daily
        )

        # 1. Financial 5 tables
        if skip_ready and self._is_financial_ready():
            statuses["financial"] = "skipped_ready"
        else:
            t0 = time.monotonic()
            logger.info("Starting financial 5-table collection")
            try:
                self._fin.refresh_all_tables()
                statuses["financial"] = "ok"
                logger.info("Financial 5-table collection succeeded in %.1fs", time.monotonic() - t0)
            except Exception as exc:  # noqa: BLE001
                statuses["financial"] = "failed"
                logger.error("Scheduled financial refresh failed: %s", exc)

        if self._stop_event.is_set():
            return statuses

        resolved_etfs: list[str] | None = None
        resolved_stocks: list[str] | None = None

        # 2. ETF adj_factors
        if skip_ready and self._adj.is_ready("etf"):
            statuses["adj_factors_etf"] = "skipped_ready"
        else:
            resolved_etfs = self._resolve_etf_universe(etf_universe)
            if not resolved_etfs:
                statuses["adj_factors_etf"] = "skipped_empty_universe"
                logger.warning("Skipping adj_factors_etf refresh: ETF universe is empty")
            else:
                try:
                    self._adj.refresh_etf(resolved_etfs)
                    statuses["adj_factors_etf"] = "ok"
                except Exception as exc:  # noqa: BLE001
                    statuses["adj_factors_etf"] = "failed"
                    logger.error("Scheduled ETF adj_factor refresh failed: %s", exc)

        if self._stop_event.is_set():
            return statuses

        # 3. Stock adj_factors (runs after financials so stock list can be read from local financial cache)
        if skip_ready and self._adj.is_ready("stock"):
            statuses["adj_factors_stock"] = "skipped_ready"
        else:
            resolved_stocks = self._resolve_stock_universe(stock_universe)
            if not resolved_stocks:
                statuses["adj_factors_stock"] = "skipped_empty_universe"
                logger.warning("Skipping adj_factors_stock refresh: stock universe is empty")
            else:
                try:
                    self._adj.refresh_stock(resolved_stocks)
                    statuses["adj_factors_stock"] = "ok"
                except Exception as exc:  # noqa: BLE001
                    statuses["adj_factors_stock"] = "failed"
                    logger.error("Scheduled stock adj_factor refresh failed: %s", exc)

        if self._stop_event.is_set() or not do_daily:
            return statuses

        # 4. Optional daily bars (disabled by default via SCHEDULER_COLLECT_DAILY=false)
        if skip_ready and self._daily.is_ready("etf"):
            statuses["daily_etf"] = "skipped_ready"
        else:
            if resolved_etfs is None:
                resolved_etfs = self._resolve_etf_universe(etf_universe)
            if resolved_etfs:
                try:
                    self._daily.refresh(resolved_etfs, asset_type="etf")
                    statuses["daily_etf"] = "ok"
                except Exception as exc:  # noqa: BLE001
                    statuses["daily_etf"] = "failed"
                    logger.error("Scheduled ETF daily refresh failed: %s", exc)
            else:
                statuses["daily_etf"] = "skipped_empty_universe"

        if self._stop_event.is_set():
            return statuses

        if skip_ready and self._daily.is_ready("stock"):
            statuses["daily_stock"] = "skipped_ready"
        else:
            if resolved_stocks is None:
                resolved_stocks = self._resolve_stock_universe(stock_universe)
            if resolved_stocks:
                try:
                    self._daily.refresh(resolved_stocks, asset_type="stock")
                    statuses["daily_stock"] = "ok"
                except Exception as exc:  # noqa: BLE001
                    statuses["daily_stock"] = "failed"
                    logger.error("Scheduled stock daily refresh failed: %s", exc)
            else:
                statuses["daily_stock"] = "skipped_empty_universe"

        return statuses

    def _should_run_now(self, now_bj: datetime) -> bool:
        if now_bj.weekday() >= 5:
            return False
        day_str = now_bj.date().isoformat()
        if self._last_run_date == day_str:
            return False
        return now_bj.time() >= dt_time(16, 5, 0)

    def _should_run_cold_start_warmup(self) -> bool:
        if not self.has_missing_core_cache():
            return False
        if self._last_warmup_attempt_ts is None:
            return True
        return (time.monotonic() - self._last_warmup_attempt_ts) >= self._retry_interval_seconds

    def _run_loop(self) -> None:
        logger.info("AfterHoursScheduler started")
        while not self._stop_event.is_set():
            if self._should_run_cold_start_warmup():
                self._last_warmup_attempt_ts = time.monotonic()
                logger.info("Cold-start missing cache detected; triggering background warmup cycle")
                self.run_collection_cycle(skip_ready=True)

            if self._stop_event.is_set():
                break

            now_bj = self._now_fn()
            if self._should_run_now(now_bj):
                self._last_run_date = now_bj.date().isoformat()
                logger.info("Triggering after-hours pre-collection cycle for %s", self._last_run_date)
                self.run_collection_cycle(skip_ready=False)

            self._stop_event.wait(timeout=self._poll_interval_seconds)
        logger.info("AfterHoursScheduler stopped")

    def _run_archive_loop(self):
        # Financial cold-start warmup can take hours; it must never delay 15:30.
        while not self._stop_event.is_set():
            now_bj = self._now_fn()
            if (self.minute_service is not None and now_bj.weekday() < 5
                    and self._last_archive_date != now_bj.date()
                    and now_bj.time() >= dt_time(self._settings.minute_archive_hour, self._settings.minute_archive_minute)):
                try:
                    self.run_minute_archive(now_bj.date())
                    self._last_archive_date = now_bj.date()
                except Exception:
                    logger.exception("Minute archive task failed; retrying next poll")
            self._stop_event.wait(timeout=self._poll_interval_seconds)

    def run_minute_archive(self, day):
        # Refresh dimension before resolving the whole market, independently of
        # the slower financial warmup at 16:05.
        try:
            if self.instrument_service is not None:
                self.instrument_service.refresh()
        except Exception:
            logger.exception("Archive instrument refresh failed")
        symbols = []
        if self.instrument_service is not None:
            try:
                symbols = [r["symbol"] for r in self.instrument_service.query()
                           if r["instrument_type"] in ("stock", "etf")]
            except Exception:
                logger.exception("Archive dimension unavailable; using universe resolver")
        if not symbols:
            symbols = self._resolve_stock_universe(None) + self._resolve_etf_universe(None)
        symbols = list(dict.fromkeys(symbols))
        if not symbols:
            raise ValueError("Empty archive universe")
        result = self.minute_service.archive_day(symbols, day, self._settings.minute_archive_workers)
        logger.info("Minute archive result: %s", result)
        if not result["rows"]:
            raise ValueError("No minute data archived; retry required")
        return result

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
        if self._settings.minute_archive_enabled and self.minute_service is not None:
            self._archive_thread = threading.Thread(target=self._run_archive_loop,
                name="scanalysis-minute-archive", daemon=True)
            self._archive_thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        if self._thread is not None and self._thread.is_alive():
            self._thread.join(timeout=timeout)
        self._thread = None
        if self._archive_thread is not None and self._archive_thread.is_alive():
            self._archive_thread.join(timeout=timeout)
        self._archive_thread = None
