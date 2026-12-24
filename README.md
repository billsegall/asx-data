# asx-data
ASX data pipeline and stock data REST API.

The web frontend lives in a separate repo: [asx-web](https://github.com/billsegall/asx-web).

## ASX short data

Daily short positions fetched from [ASIC](https://asic.gov.au/regulatory-resources/markets/short-selling/short-position-reports-table/) via `fetch_shorts.py`. Data goes back to 2010. Raw CSV files stored in `shorts/YYYY.csv`. The loader (`stockdb.py --shorts`) picks up each new year's file by itself and adds only days newer than the latest in the database, so an older gap is not filled by reloading. It stops if a 2022+ file has a date it can't read. If ASIC blocks the download, save the newest `RR<date>-001-SSDailyYTD.csv` from a browser as `shorts/YYYY.csv` (LF line endings) and run the loader from `stockdb/`.

## ASX price data

Historical OHLCV data was originally sourced from eoddata.com (purchased, proprietary; zip files in `asx-eod-data/zips/`). Ongoing daily prices are fetched via IB Gateway at end of day.

## ASX symbol data

Symbol data is fetched from the [ASX official listed companies CSV](https://www.asx.com.au/asx/research/ASXListedCompanies.csv),
which is updated nightly. Run `make fetch_symbols` (or `make fetch_all`) to refresh it.

Shares outstanding come from ASX itself: `scripts/fetch_asx_shares.py` (cron,
Sunday 09:00) sets `symbols.shares` to each company's shares on issue from the
Markit Digital `key-statistics` endpoint (`numOfShares`). Usage:

    python3 scripts/fetch_asx_shares.py [--db PATH] [--delay SECONDS] [--dry-run]
    python3 scripts/fetch_asx_shares.py --symbols FDR BHP

The ListCorp snapshot in `stockdb/symbols/ASXListedCompanies-YYYYMMDD.csv`
(`shares = mcap / last_trade_price`) only seeds symbols that have no count yet;
the daily symbol refresh keeps existing counts. It is a hand-downloaded file and
goes stale (a 2026-11 check found it matched ASX for about a quarter of symbols),
so after a full `make` rebuild run `fetch_asx_shares.py`. Market cap is computed
live at query time as `shares × latest close price`.

## Stock splits and consolidations

Split/consolidation events are fetched from Yahoo Finance via `stockdb/fetch_splits.py`.
When a new event is detected, the full adjusted OHLCV history for that symbol is
re-downloaded so pre-split prices are correctly adjusted in `endofday`.

## Multi-exchange preparation

`stockdb/exchanges.py` is a small registry module (`EXCHANGES` dict, `yf_ticker()`,
`ib_contract_args()`, `is_market_closed()`) that all yfinance-ticker construction and
IB `Contract`/`Stock` calls go through, instead of hardcoding `.AX`/`^AORD`/`'ASX','AUD'`
literals inline. Currently only `'ASX'` is registered — this is preparatory groundwork
for a possible future second exchange, not a feature in itself.

Every per-symbol table also carries an additive `exchange TEXT NOT NULL DEFAULT 'ASX'`
column (see `Database.md` → "Multi-exchange preparation" for the full list). Run
`stockdb/migrate_add_exchange_column.py [--db path] [--dry-run]` to apply it to an
older `stockdb.db` copy — idempotent, checks `PRAGMA table_info` before altering.

Deliberately deferred: composite `(symbol, exchange)` primary keys, the `WHERE symbol=?`
→ `WHERE symbol=? AND exchange=?` query sweep, and any exchange-selector UI.

## The database

**Backup:** cron takes a WAL-safe snapshot at 05:48 every Sunday (`.backup`, then
`PRAGMA integrity_check`) and replaces `stockdb/stockdb.db.backup.weekly` only if the check
passes; a failure keeps the previous snapshot and goes to cron mail. The server's 06:15 archive
copies that snapshot, never the live file, which can change mid-copy. Weekly to save archive
space: the file is unchanged on other days, so those archives add nothing for it. To restore:
stop `asx-backend`, move `stockdb.db` and its `-wal`/`-shm` aside, copy the snapshot in as
`stockdb.db`, start the service.

See `Database.md` for the full schema. Summary of tables:

### symbols
symbol | name | industry | shares | current
------ | ---- | -------- | ------ | -------
BHP    | BHP GROUP LIMITED | Materials | 5,102,905,054 | 1

`current = 0` for delisted or renamed symbols. Only `current = 1` symbols get
daily EOD (`fetch_eod_daily.py`). What switches it, and why:

- **Off:** no EOD for 90 days, 10 consecutive fetch misses (both in
  `fetch_eod_daily.retire_symbols`), or renamed away (`symbol_status.apply_rename_status`).
  The nightly run's stderr (cron email) lists only codes switched off by the
  miss rule *in that run*; the 90-day rule and delisting go to the log only.
  Backend startup only switches codes off (no EOD for a year), never on.
- **Rename rule** (`stockdb/symbol_status.py`, used by backend startup and the
  Friday `fetch_symbol_changes.py`): only each code's *most recent* rename
  counts, because the ASX reissues codes (ZIP was renamed to DOU in 2020, then
  Z1P to ZIP in 2022). A renamed-away code that has EOD more than 14 days
  after the rename has been reissued to a new listing and is left on. Codes
  renamed *to* are switched on for 30 days after the rename.
- **Back on:** each night `fetch_eod_daily.py` probes switched-off codes that
  aren't delisted and are either on the ASX official list
  (`symbols/asx-official.csv`) or traded within the last year
  (`symbol_status.reenable_candidates`); any with a trade (volume > 0) in the
  last 14 days is switched on and its missing history backfilled. That covers
  relistings (WMC, suspended 2022–2026), resumed suspensions, new listings that
  were on the list before they first traded, and ETFs/funds/hybrids switched
  off by a Yahoo outage — the official list only covers companies, so those
  are never on it. Run it alone with `fetch_eod_daily.py --reenable-only`
  (stops at the last day whose ASX session is over, like the nightly fetch).
- **Delisted:** `symbols.delisted_on` is set to a code's last trade date when
  it's off the official list *and* hasn't traded for 90 days
  (`symbol_status.update_delisted`, run nightly). Both conditions, because ETFs
  are never on the list. Renamed-away codes and codes with no EOD are left
  alone. Cleared if the code is back on the list or trades again (reissued
  codes). Delisted codes aren't probed; `/api/enrich` and `/api/symbol/<code>`
  return `current` and `delisted_on`, which asx-web uses to label them and
  pause their alerts. History is never deleted.
- **Expired options:** `/api/enrich` also returns `expiry` (YYYY-MM-DD, from
  `asx_options`) for ASX-listed options, so asx-web can treat a lapsed option
  as gone the day after expiry instead of waiting for the 90-day rule.

### shorts
symbol | date | short
------ | ---- | -------
BHP    | 1771509600 | 0.95

### endofday
symbol | date | open | high | low | close | volume
------ | ---- | ---- | ---- | --- | ----- | ------
BHP    | 1769522400 | 50.50 | 50.86 | 49.88 | 50.60 | 10,136,377

### endofmonth
symbol | date | close
------ | ---- | -----
BHP    | 1769522400 | 50.60

Last trading day of each calendar month — used for efficient multi-period return calculations.

### corporate_events
symbol | date | event_type | ratio | description
------ | ---- | ---------- | ----- | -----------
BTR    | 1704067200 | consolidation | 0.1 | 1:10 Consolidation

## Commodity prices

Global commodity prices relevant to ASX mining and energy sectors. 25 commodities tracked via 4 data sources, updated via scheduled cron jobs.

### commodity_meta
id | name | unit | te_symbol | yf_symbol | metals_dev_key
-- | ---- | ---- | --------- | --------- | ---------------
GOLD | Gold | USD/troy oz | — | GC=F | —
COPPER | Copper | USD/lb | copper | HG=F | —
ALUMINIUM | Aluminium | USD/tonne | LMAHDS03:COM | ALI=F | —

`metals_dev_key` stores the metals.dev API key name for commodities sourced from that API (used by `fetch_metals_dev.py`).

### commodity_prices
id | date | price
-- | ---- | -----
GOLD | 1775779200 | 4782.10
LEAD | 1775964665 | 1919.30

Unix timestamps for date; prices in commodity-specific units (see `commodity_meta.unit`).

### `POST /api/quotes`, `GET /api/quote/<symbol>`
Live share prices (`{"symbols": [...]}`, up to 60; each cached 5 minutes):
`{SYM: {price, prev_close, change, change_pct, date}}`. Shares come from Yahoo daily
bars (`_yf_quote`, unadjusted): `price` is the last bar's close (live during the
session), `prev_close` the bar before it, and `date` the price's session. Not
yfinance's `fast_info.previous_close`, which until Yahoo's ~20-minute-delayed ASX
data shows today's first trade is the close *before* the last session, so a "today"
move was really yesterday's. Callers wanting today's move should check `date`.
Options try Markit first (`source: "markit"`, no `date`), then Yahoo, then the ASX
chart API.

### `GET /api/commodities/stats`

Per-commodity statistics for asx-web's commodity alerts and daily digest, computed
by `stockdb/commodity_stats.py` (pure, tested) from the last 420 days:

- `cadence` — `daily` or `weekly` (median gap of the last 10 points > 3 days)
- `date`, `price` — latest point; `data_start` — first stored date
- `changes` — keyed `"1"`, `"7"`, `"30"`, `"91"`, `"182"`, `"365"` (calendar days):
  `{date, price, pct}` of the last point at or before latest − period, or null when
  there's none within 10 days of that date (a gap) or, for `"1"`, the series is weekly
- `high_52w`, `low_52w` — range of the year before the latest point, *excluding*
  it, so "new 52-week high" means above every earlier price; null without a full
  year and 26 points
- `ma50`, `ma200` — mean over the last 70 / 280 calendar days; null unless the
  history covers the window with at least 8 points

### `GET /api/commodities/live`

Intraday quotes for the commodities with a `yf_symbol` (Yahoo continuous futures,
about 15 minutes delayed): `{id: {price, prev_close}}`, cached 10 minutes. A quote that is ≤ 0, not finite,
or more than 1.8× away from the last stored close is dropped. Thin futures with
no previous close (TIO=F iron ore, JKM=F LNG) are dropped too: their last price
is unreliable (TIO=F once showed 161.91 against daily closes of ~90.7, inside
the 1.8× bound), so their alerts run on stored closes. asx-web
applies these to commodity alerts for price levels, 52-week highs/lows, moving
averages and changes of a week or more; 1-day changes stay on stored closes
because `prev_close` for continuous futures is unreliable around holidays and rolls.

Null statistics are deliberate: the scraped weekly series only start in April
2026, and computing a 12-month change or 200-day average from a few months would
make "all commodities" alerts fire on noise.

### Data sources

| Source | Frequency | Commodities | Script |
|--------|-----------|-------------|--------|
| **yfinance** | Daily (weekdays 21:00 UTC) | Gold, Silver, Platinum, Palladium, Copper, Aluminium (ALI=F), Iron Ore (TIO=F), WTI-Oil, Brent-Oil, Natural Gas, LNG Japan-Korea (JKM=F), Wheat, Corn, Soybeans (14 total) | `fetch_commodities.py --source yf` |
| **Trading Economics** | Weekly (Wed 22:00 UTC) | Thermal Coal, Coking Coal, Copper, Zinc, Nickel, Lead, Natural-Gas, Lithium, Uranium, Neodymium, Wheat, Corn, Soybeans (13 total; copper, gas and grains also come from yfinance, which takes precedence on shared dates) | `fetch_trading_economics.py --all` |
| **metals.dev API** | Weekly (Sun 22:00 UTC) | Lead, Zinc, Nickel (3 total, free tier: 100 req/month) | `fetch_metals_dev.py` |
| **Jupiter Mines** | Weekly (Sat 22:00 UTC) | Manganese (1 total, CNY/mtu, VAT-excluded) | `fetch_manganese.py` |

**Total: 25 commodities** with no source duplication (each commodity sourced from best available API).

### Fetch scripts

#### `fetch_commodities.py --db <db> --source yf`
Fetches yfinance OHLCV data. Default source for precious metals and oils.
- Symbols: GC=F (gold), SI=F (silver), PL=F (platinum), PA=F (palladium), CL=F (WTI oil), BZ=F (Brent oil)
- Incremental mode: skips already-fetched dates
- No API key required

#### `fetch_trading_economics.py --db <db> --all`
Scrapes commodity prices from tradingeconomics.com. Supports 13 commodities with HTML parsing (BeautifulSoup).
- **Bulk commodities**: coal (thermal), coking-coal
- **Metals**: copper, zinc, nickel, lead
- **Energy**: natural-gas
- Aluminium, iron ore and LNG moved to yfinance (ALI=F, TIO=F, JKM=F) in 2026-11 for daily history back to 2010-2014; their scraped rows were replaced by the yfinance backfill. ALI=F is COMEX, ~1.5% above LME
- **Critical minerals**: lithium (CNY/tonne from Shanghai Metals Market), uranium, neodymium (rare earths, CNY/tonne; history starts 2026-11-27)
- **Agriculture**: wheat, corn, soybeans
- Note: oil and brent-oil not supported (pages require JavaScript rendering; use yfinance instead)
- Price comes from the page's quote header ("Actual XXX Daily Change"), present on every commodity page; falls back to "trading/traded flat at XXX", "fell to XXX", "XXX USD/unit"
- Incremental mode: skips duplicate (commodity_id, date) pairs
- Sanity check: a scraped price that is ≤ 0 or more than 1.8× / less than 1/1.8× the last stored price is rejected and logged as an error (the regexes sometimes grab the wrong number — a percentage, a stock level, another unit)
- No API key required

#### `fetch_metals_dev.py --db <db>`
Fetches industrial metal prices from metals.dev API.
- Commodities: LEAD, ALUMINIUM, ZINC, NICKEL
- Free tier: 100 requests/month (weekly fetch = ~4 requests/month, 96% quota headroom)
- Incremental mode: skips duplicate (commodity_id, date) pairs
- Requires: `METALS_DEV_API_KEY`, from the environment or `asx-data/.env` (gitignored, mode 600). Keep it out of the crontab and off the command line: `--api-key` still works but shows the key in the process list. Fetch errors redact it.
- API endpoint: `https://api.metals.dev/v1/latest?api_key=<KEY>`

#### `fetch_manganese.py --db <db>`
Scrapes manganese prices from Jupiter Mines (Shanghai Metals Market data).
- Commodity: MANGANESE (CNY/mtu, VAT-excluded)
- Converts VAT-included price by dividing by 1.13
- HTML parsing extracts: price, date from "as reported by Shanghai Metals Market on DD Month YYYY"
- Weekly fetch only (historical data sparse on source page)
- No API key required

### Cron schedule

```bash
# Daily commodity prices (yfinance) — weekdays 21:00 UTC (7am AEST next day)
0 21 * * 1-5 python3 $DATA/scripts/fetch_commodities.py --db $STOCKDB/stockdb.db --source yf

# Trading Economics commodities — weekly Wednesday 22:00 UTC (Thursday 8am AEST)
0 22 * * 3 python3 $DATA/scripts/fetch_trading_economics.py --db $STOCKDB/stockdb.db --all

# Manganese from Jupiter Mines — weekly Saturday 22:00 UTC (Sunday 8am AEST)
0 22 * * 6 python3 $DATA/scripts/fetch_manganese.py --db $STOCKDB/stockdb.db

# Industrial metals from metals.dev API — weekly Sunday 22:00 UTC (Monday 8am AEST)
0 22 * * 0 python3 $DATA/scripts/fetch_metals_dev.py --db $STOCKDB/stockdb.db
```

**Why staggered?** Prevents timing conflicts and quota issues. metals.dev single request fetches all 4 metals efficiently.

### Frontend display

Commodity prices displayed on `/commodities` page (asx-web) with:
- Latest price and 24h change percentage
- 52-week high/low with dates (e.g., "Jan 29 — May 14")
- 30-day sparkline chart
- Dashboard pinning (localStorage-based user preferences)
- Group filtering (Metals, Bulk, Energy, Agriculture)

Detail chart at `/commodity/<id>` shows full historical price series with range selector.

### Data quality notes

- **yfinance fallback**: Used as primary source for precious metals (gold, silver) and oils (WTI, Brent) due to continuous high-quality data
- **Duplication avoided**: COPPER also in Trading Economics; yfinance used as primary source to maintain historical consistency
- **Bad data cleaned**: Removed incorrect yfinance contract prices for ALUMINIUM (511→3497), NICKEL (290→17275), ZINC (327→3331)
- **VAT adjustments**: Manganese prices from Jupiter Mines include 13% VAT; script divides by 1.13 to get VAT-excluded value
- **Date granularity**: Most sources provide daily prices; some (like manganese) provide weekly/sparse data only

## ASX Warrant Data

ASX-listed warrants (structured products traded like options) are tracked in the `asx_options` table in `stockdb.db`. New options are found in company filings; prices and terms come from IB Gateway, with Markit as fallback for prices.

### asx_options
option_symbol | expiry | exercise | share_symbol | share_name | note | fetched_at
------------- | ------ | -------- | ------------ | ---------- | ---- | ----------
ACWOC | 2027-09-30 | 0.05 | ACW | ACER CARNEGIE LIMITED | | 2026-04-26

ASX warrant codes encode the underlying: `XXXO` → underlying `XXX`; `XXXO[A-Z]` → underlying `XXX`. IB's `localSymbol` field equals the ASX code exactly, enabling unambiguous matching.

The `note` field is for human annotations only (e.g. `post 1:50 consol`). IB's option type field ('C'/'P') is intentionally not stored here — ASX warrants are almost all Calls.

### Fetch scripts

#### `fetch_options_filings.py [--db <db>] [--announcements <dir>] [--dry-run]`
Adds newly listed options. This is the only script in use that adds rows to `asx_options` (`fetch_options.py`'s source site no longer works).

- **Which options exist**: every Appendix 2A/3G ends with the company's full list of quoted securities (section 4.1: `FAUO : OPTION EXPIRING 31-DEC-2028`). The newest list per company is taken as what it has listed now. Read from `asx-announcements`: `announcements.db` and its `.cache/text` copies, last 400 days, a few seconds.
- **Exercise price**: those lines don't give it. IB is asked by exact code; when IB doesn't list the option yet, the filings' own new-class line (`EX $0.1054`) or "Exercise price / Expiry date" fields are used, if they agree. A filed price is restated for any consolidation since. With neither, the code is reported as `NOT ADDED` (by cron mail for the first week) and retried daily.
- **`DEFERRED` lines** are ordinary listings still on deferred settlement, except when the same company has a settled code with the same expiry; that line is temporary and is skipped.
- **Company code changes** change the option codes too (LIB → EDO: LIBO → EDOO). The row, `endofday` and `endofmonth` move to the new code, and the pair is added to `symbol_changes`, which is how asx-web updates holdings and notes. Without a filing under the new code, IB must confirm it.
- **Reused codes**: the ASX reissues option codes. If a company's earlier list lacks the code (or a filing proposes it as a new class) and the stored prices stop 90+ days before then, they belong to an earlier option and move to `endofday_former`.
- **Cron**: weekdays 16:55, before `fetch_options_eod.py`. Safe to re-run.

#### `fetch_options_ib.py --db <db>`
Weekly refresh of unexpired options from IB Gateway: looks each one up by its own code (`localSymbol`), updates expiry/strike/name in `asx_options`. About a minute. Looking up by company (`symbol=`) takes a minute or more per company, so don't go back to it.
- **Cron**: Saturday 20:00 AEST
- **Requires**: IB Gateway running on `127.0.0.1:4001`

**Consolidation/split adjustment (Phase 3)**: After the IB fetch, the script automatically corrects exercise prices for any warrant whose underlying had a corporate event (consolidation or split) recorded in `corporate_events` after the warrant was last fetched. Formula: `new_exercise = old_exercise / ratio` (where `ratio < 1` for consolidations, `ratio > 1` for splits). Warrants successfully updated by IB in the same run are skipped — IB already provides the adjusted strike. `fetched_at` is updated on adjustment so the correction is not re-applied next run.

#### `fetch_options_eod.py --db <db>`
Captures warrant closing prices at end of each trading day. IB Gateway primary source; Markit API fallback for any IB misses. Stores prices in `endofday` table (same as equities).
- **Cron**: Weekdays 17:10 AEST
- **Requires**: IB Gateway and/or `MARKIT_TOKEN` env var

### API

`GET /options[?symbol=XXX][?option_symbol=XXXOA]` — returns all warrants (or filtered by underlying / by warrant code) with latest EOD price and date from `endofday` join. The `option_symbol=` reverse lookup is used by asx-web to resolve warrant announcements to the underlying (e.g. VR1O → VR1).

```json
[{"option_symbol": "ACWOC", "expiry": "2027-09-30", "exercise": 0.05,
  "share_symbol": "ACW", "share_name": "ACER CARNEGIE LIMITED",
  "eod_price": 0.004, "eod_date": "2026-04-26", ...}]
```

Live price endpoint in asx-web: `POST /api/option-quotes` — IB Gateway primary, Markit fallback, smart market-hours caching.

## Symbol Changes

ASX ticker renames (e.g. company rebrands, mergers). Displayed on the stock chart page as a historical annotation.

### `symbol_changes`

| Column | Type | Notes |
|--------|------|-------|
| `old_symbol` | `TEXT NOT NULL` | Previous ASX ticker |
| `new_symbol` | `TEXT NOT NULL` | New ASX ticker |
| `effective_date` | `TEXT NOT NULL` | YYYY-MM-DD |
| PRIMARY KEY | `(old_symbol, new_symbol, effective_date)` | |

Populated by `asx-data/scripts/fetch_symbol_changes.py` (daily cron).

`GET /symbol-changes?symbol=XXX` — returns changes for one symbol (old or new).

`GET /api/corporate-events/<symbol>` — consolidation/split events for a symbol from
`corporate_events`, e.g. `[{"date": 1745330400, "ratio": 0.04, "event_type": "consolidation", "description": "1:25 Consolidation"}]`.
`ratio` is new_shares/old_shares. Used by `asx-web/scripts/apply_corporate_actions.py`
to auto-adjust portfolio holdings for held symbols.

---

## Crypto Prices

Top-100 cryptocurrencies by market cap, with daily OHLCV history. Data from CoinGecko (metadata + rankings) and yfinance (price history). Displayed at `/crypto`.

### `crypto_meta`

| Column | Type | Notes |
|--------|------|-------|
| `id` | `TEXT PRIMARY KEY` | Ticker symbol (e.g. `BTC`, `ETH`) |
| `name` | `TEXT NOT NULL` | Full name (e.g. `Bitcoin`) |
| `cg_id` | `TEXT` | CoinGecko slug (e.g. `bitcoin`) |
| `yf_symbol` | `TEXT` | yfinance symbol (e.g. `BTC-USD`) |
| `rank` | `INTEGER` | Market cap rank |
| `price` | `REAL` | Latest price (USD) |
| `change_pct_24h` | `REAL` | 24h change as a percentage |
| `market_cap` | `REAL` | Market capitalisation (USD) |
| `volume_24h` | `REAL` | 24h trading volume (USD) |
| `updated_at` | `TEXT` | ISO datetime of last fetch |

### `crypto_prices`

| Column | Type | Notes |
|--------|------|-------|
| `id` | `TEXT NOT NULL` | Matches `crypto_meta.id` |
| `date` | `INTEGER NOT NULL` | Unix timestamp (midnight UTC) |
| `open` / `high` / `low` / `close` | `REAL` | OHLCV (USD) |
| `volume` | `REAL` | |
| PRIMARY KEY | `(id, date)` | |

Populated by `scripts/fetch_crypto.py` (daily 21:30 UTC). First run: `--backfill` loads 2 years.

`GET /api/crypto` — all coins with 30-day sparklines. `GET /api/crypto/<id>` — full history for one coin.

`GET /api/crypto/stats` — per-coin statistics for asx-web's crypto alerts, the
same shape as `/api/commodities/stats` (`stockdb/commodity_stats.py` over the
daily closes) plus `rank`, with `unit` `"USD"`. Coins whose latest close is more
than 3 days old (dropped out of the top 100, so `fetch_crypto.py` stopped
updating them) are left out.

`GET /api/crypto/live` — `{id: {price, prev_close: null}}` from one CoinGecko
`simple/price` request for every coin in `crypto_meta`, cached 10 minutes. A
price more than 1.8× away from the last stored close is dropped.

---

## Currency Pairs (FX)

Daily FX rates for 14 pairs: 8 AUD-centric pairs and 6 major crosses. Data from Yahoo Finance via yfinance. Displayed at `/currencies`.

### `currency_meta`

| Column | Type | Notes |
|--------|------|-------|
| `id` | `TEXT PRIMARY KEY` | Pair ID (e.g. `AUDUSD`, `EURUSD`) |
| `base` | `TEXT NOT NULL` | Base currency (e.g. `AUD`) |
| `quote` | `TEXT NOT NULL` | Quote currency (e.g. `USD`) |
| `yf_symbol` | `TEXT NOT NULL` | yfinance ticker (e.g. `AUDUSD=X`) |
| `group_name` | `TEXT` | `'AUD Pairs'` or `'Majors'` |
| `price` | `REAL` | Latest rate (quote per 1 base unit) |
| `change_pct_24h` | `REAL` | 24h change as a percentage |
| `updated_at` | `TEXT` | ISO datetime of last fetch |

### `currency_prices`

| Column | Type | Notes |
|--------|------|-------|
| `id` | `TEXT NOT NULL` | Matches `currency_meta.id` |
| `date` | `INTEGER NOT NULL` | Unix timestamp (midnight UTC) |
| `close` | `REAL NOT NULL` | Daily close rate |
| PRIMARY KEY | `(id, date)` | |

Populated by `scripts/fetch_currencies.py` (daily 21:35 UTC). First run: `--backfill` loads 2 years; `--since YYYY-MM-DD` fetches from a given date (existing rows kept). AUD/USD, AUD/EUR and AUD/GBP are backfilled from 2009 (`--pair AUDUSD --since 2009-01-01`, etc.): asx-web's tax report converts crypto trades to AUD at each trade date's close from `GET /api/currencies/<pair>`.

Pairs tracked:

| Group | Pairs |
|-------|-------|
| AUD Pairs | AUD/USD, AUD/EUR, AUD/GBP, AUD/JPY, AUD/NZD, AUD/CNY, AUD/CAD, AUD/SGD |
| Majors | EUR/USD, GBP/USD, USD/JPY, USD/CAD, USD/CHF, NZD/USD |

`GET /api/currencies` — all pairs with 30-day sparklines. `GET /api/currencies/<id>` — full history + 52w high/low.

---

## Backtests use only what was known on the day

- **Short positions**: ASIC publishes a day's figures four trading days later. `SHORT_PUBLICATION_LAG = 4` (in `backend/api.py` for `/api/analysis/signal-backtests`, and in `analysis/core/feature_matrix.py` for the IC sweep, signals and GPU backtests) makes a signal on day S use figures for S-4 at the latest, traded at the next open. Until 2026-12-23 they used day S's own figures.
- **Fundamentals** (`f_` factors): the weekly snapshot current on the day. Snapshots start 2026-03-17, so those backtests do too. Until 2026-12-23 today's figures were applied to every past date.
- **Not handled**: only currently listed companies are tested (survivorship), which flatters results.
- `FeatureMatrix`'s parquet cache key includes the row count and total of the prices and shorts, so filled or corrected history isn't hidden by an old cache. Only the newest set per split is kept (about 170 MB each).
- **Short trend, short squeeze and volume anomaly scores** (`python3 -m analysis.cli.run_predictions`): dropped from the nightly `sync.sh` on 2026-12-24, because their top 50 did no better than similar stocks (March 2025 to December 2026, all differences small enough to be luck). The last `predictions_*.json` files, from 2026-12-23, are kept in `analysis/results/` for asx-web's `/signals/scores` page; running the command by hand replaces them.
- The IC sweep (`python3 -m analysis.cli.run_discovery`, on the GPU machine) and `run_portfolio_backtest` are run by hand; last run 2026-12-23.

## Kronos Predictions

**Retired 2026-12-22.** `sync.sh` no longer runs it, so `kronos_predictions` and `backtest_kronos.json` stop at 2026-12-21. The code and weights are kept; `run_predictions --kronos` still runs it by hand. Why: rank IC 0.006 (t 0.4) over 93 dates for stocks trading ≥ $250k/day. Inference used a 400-day window on a model fine-tuned on 128-day ones, so forecast size tracked each stock's 400-day price spread and some fell below −100%. A 128-day window fixed that but showed no skill either.

Snapshot history of Kronos model prediction runs. One row per (run, symbol). Enables comparison across runs on the dashboard Kronos Top Picks panel.

### `kronos_predictions`

| Column | Type | Notes |
|--------|------|-------|
| `id` | `INTEGER PRIMARY KEY AUTOINCREMENT` | |
| `generated_at` | `TEXT NOT NULL` | ISO datetime of the prediction run |
| `symbol` | `TEXT NOT NULL` | ASX ticker |
| `score` | `REAL NOT NULL` | Predicted 5-day forward return score |
| `date` | `INTEGER NOT NULL` | Unix timestamp of the prediction date |
| `name` | `TEXT` | Company name |
| `industry` | `TEXT` | Industry group |

Was populated by the Kronos analysis pipeline on realiti (GPU machine), synced to harri via `analysis/sync.sh`. Predictions stored via `POST /api/analysis/kronos-predictions`.

`GET /api/analysis/kronos-predictions` — latest run. `GET /api/analysis/kronos-predictions/history` — all historical runs for comparison.

### Kronos backtest

`analysis/cli/run_kronos_backtest.py` (by hand; nightly until 2026-12-22) writes `analysis/results/backtest_kronos.json`: per-date forecasts and actual returns, IC summary, and net-of-fee top-N portfolios. `--pred-len N` forecasts and holds N trading days (default 5) and writes `backtest_kronos_<N>d.json`; dates step by N so holds never overlap. Rules:

- Dates are the AEST trading day (`endofday.date` is midnight AEST, 14:00 UTC the day before).
- Entry is the eval day's close; a symbol that didn't trade that day is left out. Forecasts skip symbols with no trade in the last 7 days.
- Exit is the last close on or before the N-th trading day after entry, so a halt mid-hold is valued at its last trade.
- The universe is symbols with `current = 1` today, so the backtest has survivorship bias.

`GET /api/analysis/kronos-backtest` — the full file. `GET /api/analysis/kronos-backtest/summary` — IC summary, IC range, date span and headline portfolio figures without per-date data; the web Kronos and `/docs/kronos` pages use it for their figures.

`GET /api/stock/batch-ohlc?start=YYYY-MM-DD[&symbols=A,B]` — every session date since `start` (any symbol traded) plus `{symbol: {date: [open, close]}}`; asx-web's Kronos paper trading uses it to count held sessions and record actual opens and closes.

`analysis/threshold_backtest.py` slices the 5-day backtest by score threshold and market cap; its output is copied by hand into `/docs/kronos`.

## Strategy backtests (`analysis/strategies/`)

Rule-based trading strategy backtests, starting with a friend's "adaptive
mean-reversion & momentum ride" strategy (three models: ATR stretch,
Bollinger Band, RSI-2). CPU only — it doesn't import torch, so it runs on
the server as well as the GPU machine. Rules are in
`analysis/strategies/RULEBOOK.md`; the 2024+ hold-out stays untouched until
they're frozen.

### Price panel — `analysis/strategies/data.py`

`load_panel(db, start='2000-01-01')` returns one row per (symbol, trading day),
sorted by symbol then date, cached in `analysis/cache/strategy_panel_<key>.pkl`
(gitignored) until `endofday` or `dividends` change. Build it and print sanity
stats with:

```bash
python -m analysis.cli.build_strategy_panel --db stockdb/stockdb.db \
    [--start 2000-01-01] [--min-adv 1000000] [--min-price 0.5] [--no-cache]
```

~9.8M rows, ~2,900 codes since 2000; ~50 s to build, ~6.5 GB RAM, a few seconds from cache.

- **Universe**: 3-character codes (shares, ETFs, trusts); index codes
  (`symbols.industry = 'Index'`) and longer codes (options, warrants,
  hybrids) are left out. `last_bar` marks the final row of a code that
  stopped trading (data ends 30+ days before the panel's end, or
  `symbols.current = 0`; ~100 stopped codes aren't in `symbols`), so an open
  position exits at its close. Renames are mostly migrated to the new code
  (`symbol_history_migrations`), so they don't look like delistings.
- **Survivorship bias before ~2019**: no code's `endofday` data ends before
  2018, so companies that delisted from 2000 to ~2017 are missing entirely;
  only survivors are there for those years. Delistings appear from 2018-19
  (100-300 codes a year), so survivorship-free backtests should start in
  2019; earlier years are optimistic, worst of all for buying pullbacks. About
  a quarter of delisted codes had no trades in their final 20 rows (suspended
  first), so exiting at the last close flatters them.
- **Dates**: `endofday.date` is midnight Brisbane (14:00 UTC the day before)
  and `dividends.ex_date` midnight Sydney (13:00 UTC in daylight saving);
  `to_trading_date` converts both to the trading day via Sydney local time.
- **Cleaning**: rows with a zero or negative price (~20k, old adjustment
  artefacts such as -12.0 in every field) are dropped; high/low are widened
  to include open and close where they don't (~29k rows). `traded` is
  `volume > 0`: about a third of rows are no-trade days carrying the last
  price, which can't fill an order. `traded20` counts traded days in the last
  20: no-trade days have a true range of ~0, understating ATR, and one big
  day can lift `adv20`, so the liquidity filter also wants 15+ of 20.
- **Dividend adjustment**: `open/high/low/close` are back-adjusted for AUD
  dividends (each ex-date multiplies earlier rows by 1 − dividend / previous
  close), so an ex-dividend drop doesn't look like a pullback; `close_raw` is
  the traded price, used for $ turnover and price filters. Dividends ≥ 50% of
  the previous close are skipped as bad data or capital returns. Checked
  against Yahoo's adjusted closes for CBA, TLS and FMG (factors agree to 4
  decimal places). The dividends table covers ~790 of these codes, mostly
  current ones; `div_covered` says whether a code has any. Uncovered codes
  are 20-27% of liquid stock-days — mostly non-payers (miners, growth
  stocks), but also ~90% of delisted codes, which stay unadjusted.
- **Indicators** (float32, per symbol over its own rows, each known at that
  day's close): `sma5`, `sma20`, `sma200`, `sma200_rising` (200-day SMA ≥
  its value 20 trading days earlier), `ema10`, `std20` (population SD;
  Bollinger bands are `sma20 ± k·std20`), `atr14` (Wilder), `rsi2` (Wilder),
  `adv20` (20-day average $ turnover at traded prices).
  `analysis/strategies/indicators.py` has the functions (also `zscore`,
  `bollinger`); tests check them against reference loops and hand-worked
  values.
- `load_index(db, 'XAO')` gives an index's closes for the benchmark and
  market regime.

### Benchmark: XJOA

`XJOA` (S&P/ASX 200 Accumulation, Yahoo `^AXJT`, from 2019-04-29) is in
`endofday` as an index (`symbols.industry = 'Index'`). It's mapped in
`stockdb/exchanges.py` `yf_index_overrides`, so the nightly
`fetch_eod_daily.py` keeps it current. `scripts/fetch_index_history.py
--symbol XJOA` did the backfill and does the same for any other mapped index.
The All Ordinaries Accumulation Index isn't on Yahoo.

### Signal study — `analysis/strategies/signals.py`

Entry triggers for the rulebook's models (`m1_triggers`, `m2_triggers`,
`m3_triggers`, flagged on the signal day), `forward_returns` (next day's open
to the close h days later, to the final close if the code stops trading) and
`study`: each trigger's excess return over every liquid stock bought on the
same day, each signal date weighted equally, with a t-stat across dates, split
by trend filter, market regime (XAO vs its 200-day SMA), turnover and
dividend coverage.

```bash
python -m analysis.cli.run_strategy_signals --db stockdb/stockdb.db --period dev|secondary
```

Writes `analysis/results/strategy_signals_<period>.csv`. Periods: `dev` (signal
days 2019-01 → 2023-11) and `secondary` (2000-01 → 2018-11); the hold-out
(2024 on) is deliberately not available here. ~10 s from the cached panel.

First results (Dec 2026, gross of costs):
- Model 1's trigger (2 ATR below SMA20, then an up-close) underperforms the
  same-day universe: −1.0% over 20 days in dev (t −4.5), −0.7% in secondary
  (t −4.1). Waiting for the up-close is worse than buying straight after the
  stretch.
- Model 2's (back inside the 2 SD band): −0.8% over 20 days in dev (t −3.8).
- Model 3's (RSI2 < 10 above SMA200): small positive edge — +0.15% over 5
  days in dev (t 1.2; RSI2 < 5: +0.32%, t 2.1), larger in the
  survivorship-biased secondary period (+0.43% over 20 days, t 2.6). Under
  the ~0.4–0.8% round-trip costs in dev.
- Triggers in codes without dividend data do markedly worse (more
  speculative stocks, and unadjusted ex-dividend drops).

Codes passing a $1M/day turnover, $0.50 price and 15-of-20 traded days
filter: ~57 in 2000, ~250 by 2010, ~500 since 2020. The CLI prints this per
year with the no-dividend share and the number of codes ending each year.


### Backtest — `trades.py`, `portfolio.py`, `metrics.py`, `config.py`

Two layers. `trades.py` simulates every qualifying trigger on its own, bar
by bar (a trade's path doesn't depend on its size): entry at the next open,
intraday stops from the previous close (a gap fills at the open), close-based
exits at the next traded open, the hand-off to the momentum phase, partial
exits (Model 2's half at the midline), slippage (0.2% / 0.4% per fill by
turnover), delisted codes out at their final close, and the period end as a
hard cut. `portfolio.py` then runs a daily loop over those trades: $100k,
1% of equity at risk to the stop (Model 3: a flat 10%), max 10% per position
and 10 positions, ranking by trigger depth, one position per code, 5-day
re-entry wait after a loss, $10 brokerage per fill. `metrics.py` gives CAGR,
Sharpe, Sortino, max drawdown, alpha/beta against the benchmark (XJOA in dev,
XAO + 4%/yr in secondary), trade statistics and the author's six success
criteria. `config.py` has each model's settings, with every rulebook variant
and ablation as a named switch (`VARIANTS`).

```bash
python -m analysis.cli.run_strategy_backtest --db stockdb/stockdb.db \
    [--period dev|secondary] [--model m1 m2 m3] [--variant core no_handoff ... | all]
python -m analysis.cli.run_strategy_backtest --db stockdb/stockdb.db --model m1 \
    --trace APT 2020-03-20     # one trade day by day, to check against a chart
                               # (Afterpay, the +584% 2020-rebound winner)
```

Writes `analysis/results/strategy_backtest_<period>.json` (metrics and
criteria per run), `strategy_trades_<period>.csv` and
`strategy_equity_<period>.csv`. ~4 s from the cached panel. Tests check each
exit rule on hand-built price paths, that changing later bars changes
nothing earlier (no look-ahead), and that a fixed-horizon mode reproduces the
signal study's forward returns exactly.

Data guards (found by checking the most extreme trades): no-trade rows
carry the last traded close (some, like Easter 2020's, held a stale
unadjusted price that faked a +158% exit), and an overnight gap beyond 3x or
1/3 between traded rows is a data break (`gap_break`: unadjusted splits such
as IVV's 15:1 or PPH's 4:1, demergers, reused codes). Triggers within 200
rows after a break are dropped and a trade open across one exits at the
last close before it (`data_break`). The biggest remaining winners (APT,
TPW, PBH in the 2020 rebound; FMG, NVX) are real.

First results (dev, panel cache v5 with data to 2026-12-16; figures from 2019-04-29 when XJOA starts:
CAGR +8.0%, Sharpe 0.51, max drawdown −36%):

| Model | Costs | CAGR | Alpha | Sharpe | Max DD | Profit factor | Win/loss | Trades | Criteria met |
|---|---|---|---|---|---|---|---|---|---|
| 1 (ATR) | rulebook | −33.5% | −44.3% (t −6.5) | −1.83 | −86% | 0.55 | 2.17 | 1,304 | 1/6 |
| 1 (ATR) | none | −7.7% | −12.7% (t −2.0) | −0.29 | −45% | 0.86 | 1.47 | 1,205 | 0/6 |
| 2 (Bollinger) | rulebook | −48.5% | −67.5% (t −12.2) | −4.13 | −96% | 0.54 | 1.37 | 2,029 | 0/6 |
| 2 (Bollinger) | none | −3.9% | −7.6% (t −1.4) | −0.18 | −32% | 0.99 | 1.34 | 2,417 | 0/6 |
| 3 (RSI-2) | rulebook | −2.0% | −6.0% (t −1.3) | −0.06 | −36% | 1.08 | 2.20 | 155 | 1/6 |
| 3 (RSI-2) | none | +0.2% | −3.9% (t −0.8) | 0.08 | −33% | 1.21 | 2.26 | 155 | 1/6 |

Even with no costs, Models 1 and 2 lose and none beats XJOA, so the entries
themselves carry no edge (as the signal study found); costs turn that into
heavy losses for the two high-turnover models. The median trade loses
across all signals (Model 1's small positive mean comes from a few +300–580%
2020-rebound winners). With $10 brokerage each way on ~$4.5k positions,
round trips cost ~0.45% before slippage, more than the 0.5% breakeven
buffer covers, so breakeven exits (a sixth of Model 1's) are net losers.
Model 3 takes few trades (10% each, long trailing holds), so its result
swings on a handful of them: the data clean-up alone moved its CAGR from
+3.8% to −2.0%.

### Robustness checks — `analysis/cli/run_strategy_robustness.py`

```bash
python -m analysis.cli.run_strategy_robustness --db stockdb/stockdb.db [--period dev|secondary] [--model m1 m2 m3]
```

RULEBOOK section 9 for each model: parameter grids (Model 1 stretch × stop ×
trail, 64 points; Model 2 k; Model 3 RSI2 threshold × trailing %), every named
variant (ablations, doubled/zero costs, delisting haircut, model-specific
alternatives), splits of the core signals by year, market regime, turnover
band and dividend coverage, calendar-year returns against the benchmark, and
a **control**: the model's own exits applied to random entry days (Model 3:
random days above SMA200), which shows whether the entry signal adds
anything. Each run reports portfolio metrics plus trade statistics across
every signal, including mean R (return over initial risk, what a risk-sized
portfolio earns per trade). Writes `analysis/results/strategy_robustness_<period>.json`
and `_grid/_variants/_splits/_controls/_years.csv`. ~2 min (dev), ~5 min
(secondary).

Findings (Dec 2026):
- **Model 1:** all 64 grid points lose in both periods (best dev CAGR −11%);
  mean R is negative everywhere. Deeper stretches with wider trails raise the
  mean % return (+1.7% at 3 ATR / 3 ATR trail) but not R: the big % winners
  are volatile stocks with wide stops, which risk sizing keeps small. The
  trigger beats random entry days with the same exits in dev (R −0.06 vs
  −0.16) but not in 2000–2018. Skipping reporting seasons helps most (dev
  CAGR −8% vs −33%) but doesn't make it positive.
- **Model 2:** negative in every grid point, variant, split and year of both
  periods. Without costs it's about flat.
- **Model 3:** dev results swing from −10% to +11% CAGR across neighbouring
  grid points on 60–290 trades, with signal-level returns ~0 throughout: no
  stable region, so the good-looking cells are noise. In 2000–2018 it
  returns +9.8% a year (alpha +4.8% over XAO + 4%, t 2.0), but random entry
  days above SMA200 with the same exits do as well (+8.4% vs +7.7% per
  trade): the gain is the long trailing hold in a survivorship-biased
  sample (every code in that data survived to 2018; e.g. RHC held
  2009–2015), not the RSI-2 entry.
- Splits: the mean-reversion entries do better when the All Ordinaries is
  below its 200-day SMA (mostly the 2020 crash rebound), in higher-turnover
  stocks and in codes with dividend data, but none of these subsets is
  positive in R terms in both periods.

Conclusion: no model meets the success criteria, no parameter neighbourhood
or variant rescues one, and the one positive result (Model 3, 2000–2018) is
explained by survivorship and the exit, not the entry.

### Hold-out (2024-01-01 → 2026-12-16), run once

The core rules weren't tuned on the development period (only the data
guards changed), so they went to the hold-out as they were, once, on
2026-12-16 (commit f1be815; `--period holdout --confirm-holdout`, logged in
`analysis/results/strategy_holdout_log.json`). XJOA over the period: CAGR
+8.3%, Sharpe 0.70, max drawdown −13%.

| Model | Costs | CAGR | Alpha | Sharpe | Max DD | Profit factor | Win/loss | Trades | Criteria met |
|---|---|---|---|---|---|---|---|---|---|
| 1 (ATR) | rulebook | −22.6% | −31.4% (t −3.4) | −1.15 | −63% | 0.66 | 1.99 | 716 | 0/6 |
| 1 (ATR) | none | +0.9% | −5.0% (t −0.6) | 0.14 | −28% | 1.02 | 1.70 | 681 | 0/6 |
| 2 (Bollinger) | rulebook | −35.6% | −48.2% (t −7.4) | −2.90 | −73% | 0.60 | 1.27 | 1,452 | 0/6 |
| 2 (Bollinger) | none | +4.4% | −1.0% (t −0.2) | 0.37 | −22% | 1.06 | 1.47 | 1,431 | 0/6 |
| 3 (RSI-2) | rulebook | +2.4% | −2.7% (t −0.5) | 0.25 | −18% | 1.17 | 2.16 | 71 | 2/6 |
| 3 (RSI-2) | none | +4.2% | −0.9% (t −0.2) | 0.40 | −16% | 1.33 | 2.45 | 71 | 2/6 |

The hold-out confirms the development result: Models 1 and 2 lose heavily
after costs and are about flat before them; Model 3 makes a little but
trails the index, meeting only the drawdown and win/loss criteria, on 71
trades (a fifth still open at the end, marked at the last close).

Result files record the panel snapshot they came from (`panel`: data end
date, cache key, cache version, cleaning counts).

### Regime attribution (Dec 2026)

Would a market-regime filter rescue a model? `analysis/cli/regime_attribution.py`
tags every signal (no portfolio slots, so the same trades before and after
costs) with the regime on its signal day and reports win rate, profit
factor and mean return per bucket, gross and net, over 2000–2006,
2007–2012, 2013–2018 and 2019–2023. It never touches the hold-out.

```bash
python -m analysis.cli.regime_attribution --db stockdb/stockdb.db   # ~1.5 min, writes analysis/results/regime_attribution.json
```

Tags, fixed before looking: XAO above its 200-day SMA; XAO 20-day realised
volatility over its 252-day value above 1.25; breadth (share of the
tradeable universe above its own 200-day SMA) above 50%. Net = core
variant (slippage) less 0.2% brokerage. "Case A" (a regime filter would
work) = a bucket with net profit factor ≥ 1.3 on ≥ 200 trades and > 1 in
3 of the 4 sub-periods with ≥ 30 of its trades.

Findings:
- **Model 2:** gross profit factor about 1.0 in every bucket; net 0.25–0.71
  in every bucket with real numbers. No regime edge.
- **Model 1:** no bucket qualifies. It does better in weak markets (below
  the 200-day, high volatility, low breadth: net PF 1.06), the opposite of
  the usual "trend filter" routing, but 2000–2018 sub-periods are all
  below 1 and the 2019–2023 gain is March 2020 alone (2022's bear: PF 0.72).
- **Model 3:** every bucket "qualifies", so it isn't regime-specific: it's
  the 2000–2018 survivorship result found above (2000–2006 net PF 6.4).
  In 2019–2023 it's flat overall (0.99); weak-market signals did better
  (driven by mid-2020; 2022 PF 0.73).

Conclusion: case B. A regime filter doesn't rescue any model.

### Website — `/strategies` in asx-web

```bash
python -m analysis.cli.run_strategy_backtest --db stockdb/stockdb.db \
    --period dev --traces      # also secondary, holdout
```

`--traces` re-simulates every taken trade in `strategy_trades_<period>.csv`
and writes its day-by-day path (OHLC, SMA5/20, EMA10, ATR14, RSI-2, entry
and exit legs) to `strategy_traces_<period>.json`, checking each against the
CSV's exit date and return. It makes no decisions, so it runs on the
hold-out without `--confirm-holdout` and isn't logged as a hold-out run: the
hold-out traces were regenerated from the recorded trades. ~1 min per period.

The backend serves the result files (NaN as null; `period` is `dev`,
`secondary` or `holdout`):

| Endpoint | Returns |
|---|---|
| `GET /api/analysis/strategy-backtest` | every period's runs (metrics, criteria, exit reasons, panel snapshot) and the hold-out log |
| `GET /api/analysis/strategy-backtest/equity?period=` | `{dates, series: {run or benchmark: [equity]}}` |
| `GET /api/analysis/strategy-backtest/trades?period=&run=m3:core` | taken trades of one run |
| `GET /api/analysis/strategy-backtest/trace?period=&run=&symbol=&signal_date=` | one trade day by day |
| `GET /api/analysis/strategy-robustness?period=` | grid, variants, splits, controls, calendar years (dev, secondary) |
