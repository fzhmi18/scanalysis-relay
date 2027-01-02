# TickFlow Phase 1 compatibility

The existing Scanalysis endpoints keep their column/row payloads, validation,
cache-not-ready behavior, and `{"detail": ...}` errors. TickFlow endpoints use
`app/routers/tickflow.py`, its own APIRoute error boundary, and `{"data": ...}`
success envelopes. No global exception handler was added or changed.

## Authentication

All authenticated routes accept Bearer or `x-api-key`. If Authorization is
present, it must pass the existing Bearer parser, even when x-api-key is valid.
The stripped token goes through the same SHA-256 rate bucket and LicenseGate
(key hash, client IP) 30-second cache. Plugin update requests retain their
independent limiter. `/v1/auth/verify` retains its live-check/cache-bypass behavior.
Errors never reflect request validation values, headers, upstream bodies or
exception strings on the compatibility routes.

## Boundary contracts

- Exchanges: SH/SZ/BJ, CN region, actual discovered instrument counts.
- Universes: CN_Equity_A, CN_ETF, CN_Index. List responses contain summaries;
  details include symbols. Discovery uses UniverseResolver and the existing
  default index universe. Enabled pollers receive discovered symbols in a
  background bootstrap. A disabled collector is not populated by bootstrap.
- Depth: bid/ask price and volume arrays, CN region, symbol, UTC milliseconds.
  Stock and ETF symbol prefixes are recognized; volumes remain lots (手).
- Quotes: object arrays; CN region; CNY prices/amounts; lots for volume;
  UTC milliseconds. `ext` uses the cn_equity tag; unavailable extension values
  and session are null. Existing quote ratios remain fractions (0.01 = 1%).
- Financials: symbol-keyed record arrays; period_end and announce_date remain
  ISO dates. Date filters apply before latest selection. Percentages use
  percentage points: **12.3 = 12.3%**, including roe, roa, gross_margin,
  net_margin, debt_to_asset_ratio, revenue_yoy and net_income_yoy. Small values
  and negatives pass through unchanged. No magnitude-based inference occurs.
  Both hyphen and underscore balance-sheet/cash-flow paths work.
- Ex factors: symbol-keyed timestamp/ex_factor arrays. Midnight Beijing on the
  trade date becomes UTC milliseconds. Requests are partitioned by stock/ETF.
- Klines: compact timestamp/open/high/low/close/volume/amount arrays. Daily raw
  bars are kept separate from adjusted objects. QFQ divides pre-event prices
  by subsequent factors; HFQ multiplies post-event prices by prior factors.
  Volume and amount remain unadjusted. Corporate-action inputs, when complete,
  reconstruct the unrounded ratio at the boundary; products are not rounded.
  Otherwise the supplied cached factor is used, without inventing missing inputs.
- Weekly/monthly bars group actual trading days by calendar Monday/week or
  calendar month. Labels use the last observed trading day. Prices use first
  open/max high/min low/last close, volumes and amounts sum. If any amount is
  unavailable the aggregate amount stays null.
- Minute history uses separate cache namespaces for scales 1/5/15/30/60, with
  legacy 1m calls retaining their signatures and cache behavior. Sina shares
  are explicitly divided by 100 at its source boundary. All minute series are
  BAR_END at the compatibility boundary. Collector BAR_START labels shift one
  minute, capped at 11:30/15:00. Larger buckets are right-closed, anchored at
  09:30 and 13:00; they never span lunch or create empty sessions.
- Intraday single/batch responses return all available latest-trading-day bars
  unless count is supplied; universe responses default to count=2 per symbol.
  On first query after restart, MinuteCache backfills the requested symbol's
  occurred minutes; collector bars fill missing buckets. Vendor backfill wins
  overlaps to avoid replacing full history with partial post-restart deltas. Warm
  universe tail reads skip backfill when the collector already contains the
  requested number of buckets. Cold universe reads use four workers. Discovered
  universe expansion is independent of the explicit 6,000-symbol batch limit.

## Resource controls and limits

On-demand daily/realtime calls use bounded provider concurrency, single-flight
coalescing and bounded TTL caches (daily 300s / 128 symbols, realtime 3s / 32 request sets). Fetching never holds
the realtime snapshot lock. Daily sources fail over TDX -> Tencent -> Eastmoney,
with source circuit breakers, and refreshes run at most four symbols concurrently.
On-demand daily bars stay in a separate memory cache: fetching a subset cannot
replace or shrink a market-wide Parquet dataset. Original daily/realtime read
methods remain cache-only.

Data availability remains upstream-limited: Sina's recent history window and
TDX pagination do not guarantee 10,000 historical bars. count is a maximum, not
a completeness promise. Null amount is preserved even though the published
OpenAPI schema marks amount elements numeric. No zero amounts are fabricated.
Adjustment accuracy cannot exceed the precision of the cached corporate-action
inputs/factors. Financial and factor datasets still require existing scheduler
or manual warmup; a cold dataset returns an isolated 503. Market bootstrap runs
in a daemon thread and stops publishing state during shutdown; an in-flight
universe provider call may finish after shutdown starts.

## References

- [TickFlow v1 OpenAPI](https://api.tickflow.org/openapi.json): envelopes, paths,
  parameter and field names.
- [Official financial examples](https://github.com/tickflow-org/tickflow-skills/blob/main/tickflow/SKILL.md):
  financial percentages (ROE > 15, margin > 10, debt ratio < 60).
- [API introduction](https://docs.tickflow.org/zh-Hans/api-reference/introduction):
  x-api-key authentication.

Offline regression coverage lives in tests/test_tickflow_compat.py and the
additional authentication cases in tests/test_auth.py. Original test assertions
are unchanged. In environments without Ruff, run the installed Flake8/Pyflakes
correctness rules and compileall; existing unrelated unused imports are kept.

## Changed files

- app/auth.py: shared key extraction and redacted unknown LicenseGate outcomes.
- app/main.py: dual-header wiring, service handles, router mount and bootstrap.
- app/cache.py: asset-aware depth normalization and scale-separated minute history.
- app/services/on_demand.py: bounded TTL/single-flight provider calls.
- app/services/daily_service.py: concurrent TDX/Tencent/Eastmoney fallback and independent demand reads.
- app/services/realtime_service.py: independent demand snapshot queries.
- app/sources/client_sina.py: minute scale parameter, unchanged default scale.
- app/sources/client_tencent.py: stock/ETF depth dispatch.
- app/routers/__init__.py: router package.
- app/routers/tickflow.py: TickFlow routes, isolated errors, adapters.
- app/routers/tickflow_contracts.py: explicit time/unit/adjustment/resampling boundaries.
- tests/test_auth.py: appended dual-header regression cases.
- tests/test_tickflow_compat.py: offline end-to-end and numerical contracts.
- docs/tickflow-phase1.md: contracts, limits, references and validation record.

## Validation record

- Baseline `pytest -q`: 82 passed (114.52 seconds).
- Final `pytest -q`: **165 passed** (136.92 seconds): original 82 + 6 auth + 77 compatibility cases.
- `python -m flake8 app tests --select E9,F63,F7,F82`: passed.
- `python -m flake8 app/auth.py app/cache.py app/main.py app/routers app/services/daily_service.py app/services/realtime_service.py app/services/on_demand.py app/sources/client_sina.py app/sources/client_tencent.py tests/test_auth.py tests/test_tickflow_compat.py --select E9,F`: passed.
- `python -m compileall -q app tests`: passed.
- `git -c safe.directory=D:/AI/AI工具包/download/TSP/scanalysis-relay diff --check`: passed. The per-command safe.directory setting handles the workspace ownership mismatch without changing global Git configuration.
- New-file trailing whitespace and final-newline checks: passed.
- Ruff is not installed and the package source was unreachable. Installed Flake8/Pyflakes were used instead. A full E9/F scan also identified seven pre-existing F401 unused imports outside modified files; these were left untouched.

No live market providers were required by the new compatibility tests. All client
objects in those fixtures are fakes, and HTTP auth/source parsing uses MockTransport.
