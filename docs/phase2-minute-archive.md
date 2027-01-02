# Phase 2: instruments and minute history

## API and data conventions

Legacy endpoints and Phase 1 routes retain their response envelopes, authentication,
units and adjustment behavior. `/v1/exchanges` retains `count` and adds
`instrument_count`. New authenticated routes return `{"data": [objects...]}`:

- `GET /v1/instruments?symbols=600519.SH,300750.SZ&exchange=SH&type=stock`
- `POST /v1/instruments` with optional `symbols`, `exchange`, `type` fields
- `GET /v1/exchanges/{SH|SZ|BJ}/instruments?type=etf`

The dimension is published as `DATA_CACHE_DIR/instruments.parquet`. Names,
listing dates (when supplied), and industry come from Eastmoney. Listing dates
and names may be null; dates are never invented. The TDX backup keeps decoded
names and covers SH/SZ only. A backup refresh preserves previously known BJ rows;
it cannot discover new BJ listings. The existing default index universe is
included, with null metadata where no vendor record exists. Boards are 主板,
创业板, 科创板, 北交所 for stocks and null for ETF/index.

The independent archive uses `DATA_CACHE_DIR/minute_1m/YYYY/MM/YYYY-MM-DD.parquet`:
unadjusted prices, Beijing naive microsecond BAR_END timestamps, lots for volume,
CNY for amount (nullable). The collector's BAR_START labels are converted once,
including session-close bucket merging. Archive values override vendor cache
overlaps; cached vendor bars override partial live snapshots. Local covered
intervals require no upstream access. Multi-minute local bars use right-closed
session buckets and are aggregated before filtering their end timestamps.
Incomplete days are conservatively supplemented. Missing holidays/suspensions
may trigger a vendor check; an absent minute is never invented.

TDX minute categories are 7/0/1/2/3 for 1/5/15/30/60 minutes. Old requests prefer
TDX with up to ten 800-bar pages (approximately 20–30 trading days at 1m and
3–6 months at 5m, depending on node retention). BJ explicitly bypasses TDX.
Protocol rejection opens a permanent minute-source circuit for the service
lifetime; other failures use the existing cooldown breaker. Sina remains the
fallback; Tencent supplements intraday data. Recent and extended-history caches
are separate, so a recent-only cache hit cannot hide an older TDX request.

The packet/date encoding follows the primary
[pytdx security-bar parser](https://github.com/rainx/pytdx/blob/master/pytdx/parser/get_security_bars.py)
and [date/volume helpers](https://github.com/rainx/pytdx/blob/master/pytdx/helper.py).
Binary mock fixtures validate packet category, differential prices, compressed
timestamps, shares-to-lots conversion, CNY amounts, pagination and rejection.

## Scheduling and storage operations

`SCHEDULER_ENABLED=true` enables the scheduler. Minute archiving has its own
thread so financial warmup cannot block it. It refreshes instruments, discovers
stocks/ETFs, fetches one TDX page per symbol with bounded concurrency, supplements
BJ/failures via Sina/Tencent, and uses collector snapshots as disaster recovery.
Individual failures are logged and returned as `failed_symbols`. All-empty
cycles retry on the next poll. Partial successes are published; missing symbols
can be recovered by rerunning `scheduler.run_minute_archive(day)` or cold import.
Collector disaster recovery is approximate if collection started mid-session.

| Environment variable | Default |
| --- | --- |
| `MINUTE_ARCHIVE_ENABLED` | `true` |
| `MINUTE_ARCHIVE_HOUR` | `15` (Beijing) |
| `MINUTE_ARCHIVE_MINUTE` | `30` |
| `MINUTE_ARCHIVE_WORKERS` | `5`, clamped to 4–6 |

Daily updates read/merge only that day, sort by `(symbol, datetime)`, write zstd
with statistics to a unique temporary file, fsync, then `os.replace`. Writers
are serialized with an OS file lock across importer/server processes. Readers
use lazy `scan_parquet`, first selecting physical dates/months and then pushing
symbol/time filters into Parquet. Query memory scales with selected data and
the requested response; the API still materializes its JSON result.

`MinuteArchiveStore.compact_month(year, month)` streams a sorted monthly snapshot.
Day files remain available for narrow queries and in-flight readers. A day update
invalidates the older monthly snapshot by modification time; subsequent queries
fall back to day files until recompaction. Snapshots consume extra disk space.
Compaction is an optional maintenance action, not an automatic destructive merge.
Use local filesystems supporting atomic replacement and advisory OS locking.

## One-year cold import

TDX does not supply a full year of 1m history. Supply licensed raw cold data:

```powershell
python scripts/import_minute_archive.py --root data/cache/minute_1m 'D:/cold/*.parquet'
python scripts/import_minute_archive.py --root data/cache/minute_1m --compact 'D:/cold/*.csv'
```

Required columns: `symbol,datetime,open,high,low,close,volume`; optional `amount`.
Use canonical `XXXXXX.SH/SZ/BJ` symbols, raw prices, lots and CNY. CSV timestamps
must use a consistent ISO representation. Offset timestamps convert to Beijing;
naive timestamps already mean Beijing. The importer does not guess adjustment
or units. Parquet imports scan dates and collect one input-day at a time; CSV
imports read once in bounded 100,000-row chunks. Duplicate
keys use the last input value; reruns merge idempotently. No cold dataset is
bundled, downloaded, or claimed to have been installed by this implementation.

## Offline validation and performance

Implementation files: `app/services/instrument_service.py` (dimension),
`app/services/minute_service.py` (joins/failover/archive collection),
`app/storage/minute_archive.py` (partition store), `app/sources/tdx_client.py`
(minute protocol/names), `app/sources/eastmoney_client.py` (metadata), and
the existing main/router/scheduler/config integration points. Import and
benchmark entry points live in `scripts/`. The three requested test modules
add 49 cases; `tests/conftest.py` blocks real transports for the entire suite.
Existing Ruff findings were also cleaned up without changing API error types.

Final implementation-host checks: `python -m pytest -q`: **214 passed in
139.50s**; `.tmp-dev-tools/bin/ruff.exe check`: **All checks passed**;
`git diff --check`: **exit 0**. Git uses a per-command `safe.directory` override
because the workspace ownership differs from the executing account; no global
Git configuration was changed.

```powershell
pytest -q
ruff check
git diff --check
python scripts/benchmark_minute_archive.py --root .tmp-benchmark/minute_1m
python scripts/benchmark_minute_archive.py --root .tmp-benchmark/minute_1m --query
```

The synthetic benchmark generates 24 months, 96 day partitions, 250 symbols,
240 minutes/day: 5,760,000 rows. A fresh query process checks the optimized lazy
plan and queries a single symbol across December/January. On the implementation
host it selected 8 of 96 files and returned 1,920 rows in 0.010s. A full one-year
request selected 48 files and returned 11,520 rows in 0.024s. Native process
peak RSS increased from 49.2 to 79.4 MiB across both queries. These are synthetic local measurements,
not a benchmark of 370 million rows, live upstream availability, or bulk JSON
responses for many symbols. The script prints measurements for reproduction.
