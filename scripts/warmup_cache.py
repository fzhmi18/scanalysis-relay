#!/usr/bin/env python3
"""Manual cache warm-up CLI for scanalysis-relay.

Usage inside container:
    docker compose -f docker-compose.local.yml exec scanalysis-relay python scripts/warmup_cache.py
    docker compose -f docker-compose.local.yml exec scanalysis-relay python scripts/warmup_cache.py --datasets financial,adj_etf --force
"""
from __future__ import annotations

import argparse
import logging
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from app.config import Settings, load_settings
from app.schemas import FINANCIAL_COLUMNS_BY_TABLE
from app.services.adj_factor_service import AdjFactorService
from app.services.daily_service import DailyService
from app.services.financial_service import FinancialService
from app.sources.circuit_breaker import SourceCircuitBreaker
from app.sources.client_sina import SinaClient
from app.sources.client_tencent import TencentClient
from app.sources.eastmoney_client import EastmoneyClient
from app.sources.tdx_client import TdxClient
from app.storage.atomic_parquet import AtomicParquetStore
from app.universe import UniverseResolver

VALID_DATASETS: tuple[str, ...] = ("financial", "adj_etf", "adj_stock", "daily")
DEFAULT_DATASETS: str = "financial,adj_etf,adj_stock"
FINANCIAL_TABLES: tuple[str, ...] = tuple(FINANCIAL_COLUMNS_BY_TABLE.keys())


def parse_datasets(raw: str) -> list[str]:
    """Parse comma-separated `--datasets` string into an ordered, deduplicated list."""
    tokens = [tok.strip().lower() for tok in (raw or "").split(",") if tok.strip()]
    if not tokens:
        raise ValueError("At least one dataset must be specified")
    if "all" in tokens:
        return list(VALID_DATASETS)
    unknown = [tok for tok in tokens if tok not in VALID_DATASETS]
    if unknown:
        raise ValueError(
            f"Unsupported dataset(s): {', '.join(unknown)}. "
            f"Valid options: {', '.join(VALID_DATASETS)}, all"
        )
    ordered: list[str] = []
    for ds in VALID_DATASETS:
        if ds in tokens:
            ordered.append(ds)
    return ordered


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Warm up scanalysis-relay Parquet caches (financial, adj_etf, adj_stock, daily).",
    )
    parser.add_argument(
        "--datasets",
        default=DEFAULT_DATASETS,
        help=f"Comma-separated datasets ({','.join(VALID_DATASETS)} or all). Default: {DEFAULT_DATASETS}",
    )
    parser.add_argument(
        "--max-periods",
        type=int,
        default=12,
        help="Number of recent quarterly financial periods to fetch (default: 12).",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force re-collection and atomic overwrite even if cache already exists.",
    )
    args = parser.parse_args(argv)
    if args.max_periods < 1:
        parser.error("--max-periods must be >= 1")
    try:
        args.dataset_list = parse_datasets(args.datasets)
    except ValueError as exc:
        parser.error(str(exc))
    return args


def _print_result(
    dataset: str,
    status: str,
    *,
    source: str = "-",
    symbols: int = 0,
    rows: int = 0,
    elapsed: float = 0.0,
    detail: str = "",
) -> None:
    msg = (
        f"[warmup] dataset={dataset:<24} status={status:<12} "
        f"source={source:<20} symbols={symbols:<6} rows={rows:<8} elapsed={elapsed:.1f}s"
    )
    if detail:
        msg = f"{msg} ({detail})"
    print(msg, flush=True)


def run_warmup(
    *,
    datasets: list[str],
    max_periods: int = 12,
    force: bool = False,
    settings: Settings | None = None,
    financial_service: FinancialService | None = None,
    adj_service: AdjFactorService | None = None,
    daily_service: DailyService | None = None,
    universe_resolver: UniverseResolver | None = None,
) -> dict[str, dict[str, Any]]:
    """Execute cache warm-up for requested datasets and return per-dataset summary."""
    cfg = settings or load_settings()
    owns_clients = (
        financial_service is None
        or adj_service is None
        or daily_service is None
        or universe_resolver is None
    )

    tc: TencentClient | None = None
    sc: SinaClient | None = None
    tdxc: TdxClient | None = None
    emc: EastmoneyClient | None = None

    if owns_clients:
        store = AtomicParquetStore(cfg.data_cache_dir)
        breaker = SourceCircuitBreaker(
            threshold=cfg.circuit_breaker_threshold,
            cooldown_seconds=cfg.circuit_breaker_cooldown_seconds,
        )
        tc = TencentClient(timeout=cfg.upstream_timeout_seconds, max_workers=6, batch_size=80)
        sc = SinaClient(timeout=cfg.upstream_timeout_seconds, max_workers=4)
        tdxc = TdxClient(hosts_raw=cfg.tdx_hosts, timeout=cfg.upstream_timeout_seconds)
        emc = EastmoneyClient(timeout=cfg.upstream_timeout_seconds)
        fin_svc = financial_service or FinancialService(store, tdxc, emc, breaker)
        adj_svc = adj_service or AdjFactorService(
            store,
            tdxc,
            emc,
            breaker,
            tencent_client=tc,
            sina_client=sc,
            daily_bar_sources=cfg.adj_daily_bar_sources,
        )
        day_svc = daily_service or DailyService(store, tc, tdxc, emc, breaker)
        resolver = universe_resolver or UniverseResolver(cfg, store, emc, tdxc)
    else:
        assert financial_service is not None
        assert adj_service is not None
        assert daily_service is not None
        assert universe_resolver is not None
        fin_svc = financial_service
        adj_svc = adj_service
        day_svc = daily_service
        resolver = universe_resolver

    summary: dict[str, dict[str, Any]] = {}
    cached_etf_universe: list[str] | None = None
    cached_stock_universe: list[str] | None = None

    try:
        for ds in datasets:
            if ds == "financial":
                t0 = time.monotonic()
                all_ready = all(fin_svc.is_ready(tbl) for tbl in FINANCIAL_TABLES)
                if all_ready and not force:
                    elapsed = time.monotonic() - t0
                    summary["financial"] = {"status": "skipped_ready", "elapsed": elapsed}
                    _print_result("financial", "skipped", elapsed=elapsed, detail="cache already ready")
                    continue
                try:
                    results = fin_svc.refresh_all_tables(max_periods=max_periods)
                    elapsed = time.monotonic() - t0
                    sources = sorted({r.source for r in results.values()})
                    total_rows = sum(r.row_count for r in results.values())
                    max_syms = max((r.symbol_count for r in results.values()), default=0)
                    src_str = ",".join(sources) if sources else "-"
                    summary["financial"] = {
                        "status": "ok",
                        "source": src_str,
                        "symbols": max_syms,
                        "rows": total_rows,
                        "elapsed": elapsed,
                        "tables": {
                            tbl: {
                                "source": res.source,
                                "symbols": res.symbol_count,
                                "rows": res.row_count,
                            }
                            for tbl, res in results.items()
                        },
                    }
                    for tbl, res in results.items():
                        _print_result(
                            f"financial_{tbl}",
                            "ok",
                            source=res.source,
                            symbols=res.symbol_count,
                            rows=res.row_count,
                            elapsed=elapsed,
                        )
                except Exception as exc:  # noqa: BLE001
                    elapsed = time.monotonic() - t0
                    summary["financial"] = {"status": "failed", "error": str(exc), "elapsed": elapsed}
                    _print_result("financial", "failed", elapsed=elapsed, detail=str(exc))

            elif ds == "adj_etf":
                t0 = time.monotonic()
                if adj_svc.is_ready("etf") and not force:
                    elapsed = time.monotonic() - t0
                    summary["adj_etf"] = {"status": "skipped_ready", "elapsed": elapsed}
                    _print_result("adj_factors_etf", "skipped", elapsed=elapsed, detail="cache already ready")
                    continue
                try:
                    if cached_etf_universe is None:
                        cached_etf_universe = resolver.discover_etf_universe()
                    if not cached_etf_universe:
                        raise RuntimeError("Discovered ETF universe is empty")
                    res = adj_svc.refresh_etf(cached_etf_universe, force=force) if force else adj_svc.refresh_etf(cached_etf_universe)
                    elapsed = time.monotonic() - t0
                    summary["adj_etf"] = {
                        "status": "ok",
                        "source": res.source,
                        "symbols": res.symbol_count,
                        "rows": res.row_count,
                        "elapsed": elapsed,
                    }
                    _print_result(
                        "adj_factors_etf",
                        "ok",
                        source=res.source,
                        symbols=res.symbol_count,
                        rows=res.row_count,
                        elapsed=elapsed,
                    )
                except Exception as exc:  # noqa: BLE001
                    elapsed = time.monotonic() - t0
                    summary["adj_etf"] = {"status": "failed", "error": str(exc), "elapsed": elapsed}
                    _print_result("adj_factors_etf", "failed", elapsed=elapsed, detail=str(exc))

            elif ds == "adj_stock":
                t0 = time.monotonic()
                if adj_svc.is_ready("stock") and not force:
                    elapsed = time.monotonic() - t0
                    summary["adj_stock"] = {"status": "skipped_ready", "elapsed": elapsed}
                    _print_result("adj_factors_stock", "skipped", elapsed=elapsed, detail="cache already ready")
                    continue
                try:
                    if cached_stock_universe is None:
                        cached_stock_universe = resolver.discover_stock_universe()
                    if not cached_stock_universe:
                        raise RuntimeError("Discovered stock universe is empty")
                    res = adj_svc.refresh_stock(cached_stock_universe, force=force) if force else adj_svc.refresh_stock(cached_stock_universe)
                    elapsed = time.monotonic() - t0
                    summary["adj_stock"] = {
                        "status": "ok",
                        "source": res.source,
                        "symbols": res.symbol_count,
                        "rows": res.row_count,
                        "elapsed": elapsed,
                    }
                    _print_result(
                        "adj_factors_stock",
                        "ok",
                        source=res.source,
                        symbols=res.symbol_count,
                        rows=res.row_count,
                        elapsed=elapsed,
                    )
                except Exception as exc:  # noqa: BLE001
                    elapsed = time.monotonic() - t0
                    summary["adj_stock"] = {"status": "failed", "error": str(exc), "elapsed": elapsed}
                    _print_result("adj_factors_stock", "failed", elapsed=elapsed, detail=str(exc))

            elif ds == "daily":
                for asset_type in ("etf", "stock"):
                    key = f"daily_{asset_type}"
                    t0 = time.monotonic()
                    if day_svc.is_ready(asset_type) and not force:
                        elapsed = time.monotonic() - t0
                        summary[key] = {"status": "skipped_ready", "elapsed": elapsed}
                        _print_result(key, "skipped", elapsed=elapsed, detail="cache already ready")
                        continue
                    try:
                        if asset_type == "etf":
                            if cached_etf_universe is None:
                                cached_etf_universe = resolver.discover_etf_universe()
                            universe = cached_etf_universe
                        else:
                            if cached_stock_universe is None:
                                cached_stock_universe = resolver.discover_stock_universe()
                            universe = cached_stock_universe
                        if not universe:
                            raise RuntimeError(f"Discovered {asset_type} universe is empty")
                        res = day_svc.refresh(universe, asset_type=asset_type)
                        elapsed = time.monotonic() - t0
                        summary[key] = {
                            "status": "ok",
                            "source": res.source,
                            "symbols": res.symbol_count,
                            "rows": res.row_count,
                            "elapsed": elapsed,
                        }
                        _print_result(
                            key,
                            "ok",
                            source=res.source,
                            symbols=res.symbol_count,
                            rows=res.row_count,
                            elapsed=elapsed,
                        )
                    except Exception as exc:  # noqa: BLE001
                        elapsed = time.monotonic() - t0
                        summary[key] = {"status": "failed", "error": str(exc), "elapsed": elapsed}
                        _print_result(key, "failed", elapsed=elapsed, detail=str(exc))
    finally:
        if tc is not None:
            tc.close()
        if sc is not None:
            sc.close()
        if tdxc is not None:
            tdxc.close()
        if emc is not None:
            emc.close()

    return summary


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    args = parse_args(argv)
    summary = run_warmup(
        datasets=args.dataset_list,
        max_periods=args.max_periods,
        force=args.force,
    )
    failed = [k for k, v in summary.items() if v.get("status") == "failed"]
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
