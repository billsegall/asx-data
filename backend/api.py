#! /usr/bin/env python3
# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
# Stock data REST API — backend service for asx-data. Deploy via deploy.sh.
# No user auth — internal network only.
# Frontend calls this instead of importing stockdb directly.

import bisect, datetime, hmac, json, math, os, signal, sqlite3, threading, time
from concurrent.futures import ThreadPoolExecutor
import requests
import yfinance as yf
from flask import Flask, jsonify, request, abort, make_response, Response

# stockdb is on PYTHONPATH (../stockdb when running locally, /stockdb in Docker)
import stockdb
import exchanges
import symbol_status

app = Flask(__name__)

@app.after_request
def add_cors(response):
    response.headers['Access-Control-Allow-Origin'] = '*'
    return response

DATABASE     = os.environ.get('DATABASE', '../stockdb/stockdb.db')
FRONTEND_URL = os.environ.get('FRONTEND_URL', '')
VOLUME_CONFIG_FILE = os.path.dirname(DATABASE) + '/volume_config.json'

stocks = stockdb.StockDB(DATABASE, False)


@app.teardown_appcontext
def _close_stockdb(exc):
    # flask run serves each request on a new thread, and StockDB keeps one
    # connection per thread, so a finished request's connection was only ever
    # closed by garbage collection. Python 3.14 collects those late enough
    # that ~1000 accumulated and the process hit its open-files limit
    # (EMFILE on every request, 2026-12-07). Close it when the request ends.
    stocks.close()

# Load volume config
def _load_volume_config():
    """Load volume bracket configuration from JSON file."""
    try:
        with open(VOLUME_CONFIG_FILE) as f:
            return json.load(f)
    except Exception as e:
        app.logger.warning('Failed to load volume config: %s', e)
        return None

volume_config = _load_volume_config()

# Signal handler to reload volume config on SIGHUP
def _reload_volume_config(signum, frame):
    global volume_config
    volume_config = _load_volume_config()
    app.logger.info('Reloaded volume config')

signal.signal(signal.SIGHUP, _reload_volume_config)


def _migrate_endofday_date_index():
    """Covering index endofday(date, symbol). Serves MAX(date) (e.g.
    /api/last-trading-day) as a seek, and lets "symbols with EOD since X"
    (_migrate_and_refresh_currency, below) range-scan only that date slice
    instead of all of idx_endofday_symbol_date. stockdb.db lives on a
    spinning disk, so from a cold page cache the full scan took 15-36s —
    timing out the asx-web proxy, and delaying startup until port bind.
    Supersedes the earlier date-only index (not covering for symbol)."""
    c = stocks.cursor()
    c.execute('CREATE INDEX IF NOT EXISTS idx_endofday_date_symbol ON endofday(date, symbol)')
    c.execute('DROP INDEX IF EXISTS idx_endofday_date')
    stocks.commit()


# Before _migrate_and_refresh_currency, which relies on it.
_migrate_endofday_date_index()


def _migrate_and_refresh_currency():
    """Add current/delisted_on columns if missing, then switch off symbols with no EOD in the past year.

    Runs on every process start, so it's a blunt liveness heuristic (no trade
    for a year = not current). It never switches a code on, except for recent
    renames below — it knows nothing else about ASX code renames. A symbol
    freshly renamed to a new code has no EOD history yet under that new code
    (real trading data takes time to arrive) and would get wrongly demoted
    here; the old, superseded code usually *does* still have recent EOD
    history and would get wrongly left as current. fetch_symbol_changes.py
    is the authoritative source for identity in that case — its
    old_symbol/new_symbol/effective_date rows override the EOD-based guess
    made above, applied last so they win — via symbol_status.apply_rename_status,
    where only each code's most recent rename counts and a code with EOD after
    it was renamed away (reissued to a new listing) is never switched off.
    """
    c = stocks.cursor()
    try:
        c.execute('ALTER TABLE symbols ADD COLUMN current INTEGER NOT NULL DEFAULT 1')
        stocks.commit()
    except Exception:
        pass  # column already exists
    symbol_status.ensure_delisted_column(c)
    # Only ever switches codes off. It used to set every code current first,
    # which revived long-dead codes on each restart (and each test run that
    # imported this module); fetch_eod_daily's re-enable check is what switches
    # codes back on, by probing for trades.
    one_year_ago = time.time() - 365 * 24 * 3600
    c.execute('''UPDATE symbols SET current = 0
                 WHERE current = 1 AND symbol NOT IN (
                     -- no DISTINCT: with it SQLite picks the (symbol, date)
                     -- index and scans all of it; NOT IN dedups anyway
                     SELECT symbol FROM endofday WHERE date > ?
                 )''', (one_year_ago,))
    try:
        # Latest rename event per code wins; reissued codes are left alone (see symbol_status)
        symbol_status.apply_rename_status(stocks.db)
    except sqlite3.OperationalError:
        pass  # symbol_changes table not created yet (fresh DB)
    stocks.commit()


_migrate_and_refresh_currency()


def _migrate_kronos_history():
    """Create kronos_predictions table for historical prediction snapshots."""
    c = stocks.cursor()
    c.execute('''CREATE TABLE IF NOT EXISTS kronos_predictions (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        generated_at TEXT NOT NULL,
        symbol       TEXT NOT NULL,
        score        REAL NOT NULL,
        date         INTEGER NOT NULL,
        name         TEXT,
        industry     TEXT
    )''')
    c.execute('CREATE INDEX IF NOT EXISTS idx_kronos_pred_run ON kronos_predictions (generated_at)')
    c.execute('CREATE INDEX IF NOT EXISTS idx_kronos_pred_sym ON kronos_predictions (symbol)')
    stocks.commit()


_migrate_kronos_history()


def _migrate_currencies():
    """Create currency_meta and currency_prices tables if absent."""
    c = stocks.cursor()
    c.execute('''CREATE TABLE IF NOT EXISTS currency_meta (
        id              TEXT PRIMARY KEY,
        base            TEXT NOT NULL,
        quote           TEXT NOT NULL,
        yf_symbol       TEXT NOT NULL,
        group_name      TEXT,
        price           REAL,
        change_pct_24h  REAL,
        updated_at      TEXT
    )''')
    c.execute('''CREATE TABLE IF NOT EXISTS currency_prices (
        id      TEXT    NOT NULL,
        date    INTEGER NOT NULL,
        close   REAL    NOT NULL,
        PRIMARY KEY (id, date)
    )''')
    c.execute('CREATE INDEX IF NOT EXISTS idx_currency_prices ON currency_prices(id, date)')
    stocks.commit()


_migrate_currencies()


## Utility

def millify(n):
    millnames = ['', ' Thousand', ' Million', ' Billion', ' Trillion']
    n = float(n)
    millidx = max(0, min(len(millnames) - 1, int(math.floor(0 if n == 0 else math.log10(abs(n)) / 3))))
    return '{:.0f}{}'.format(n / 10 ** (3 * millidx), millnames[millidx])


def date2human(ts):
    return datetime.datetime.fromtimestamp(ts).strftime('%Y%m%d')


## Quote cache (live prices from Yahoo Finance)

_quote_cache = {}
_QUOTE_TTL   = 300  # seconds


def _yf_quote(yf_sym, ndigits=3):
    """{price, prev_close, change, change_pct, date} from Yahoo daily bars, or
    None. price is the last bar's close (live during the session) and
    prev_close the bar before it, so both come from one series and `date` (the
    price's session, exchange-local YYYY-MM-DD) says which day the move is
    for. Not fast_info.previous_close: it takes the second-last day of hourly
    bars, which until Yahoo's delayed data shows today's first trade (ASX:
    ~20 minutes after the open) is the day before the last session, so
    "today's move" was really the previous session's. Unadjusted closes, so
    prev_close is the price that traded (no dividend adjustment)."""
    h = yf.Ticker(yf_sym).history(period='5d', interval='1d', auto_adjust=False)
    if h is None or h.empty or 'Close' not in h:
        return None
    closes = h['Close'].dropna()
    closes = closes[closes > 0]
    if closes.empty:
        return None
    # One bar per session (Yahoo occasionally repeats today's row)
    days = [ts.date() for ts in closes.index]
    by_day = {}
    for d, c in zip(days, closes):
        by_day[d] = float(c)
    ordered = sorted(by_day)
    price = by_day[ordered[-1]]
    prev = by_day[ordered[-2]] if len(ordered) >= 2 else None
    return {
        'price':      round(price, ndigits),
        'prev_close': round(prev, ndigits) if prev else None,
        'change':     round(price - prev, ndigits) if prev else None,
        'change_pct': round((price - prev) / prev * 100, 2) if prev else None,
        'date':       ordered[-1].isoformat(),
    }


## Enrichment cache

_enrich_cache = {}
_ENRICH_TTL   = 300  # seconds


def _enrich_batch(symbols):
    """Return dict of symbol -> metrics. Batched queries, 5-minute cache per symbol."""
    if not symbols:
        return {}

    now_ts = time.time()
    result = {}
    stale  = []
    for s in symbols:
        entry = _enrich_cache.get(s)
        if entry and now_ts - entry[0] < _ENRICH_TTL:
            result[s] = entry[1]
        else:
            result[s] = {}
            stale.append(s)

    if not stale:
        return result

    placeholders = ','.join('?' * len(stale))
    c   = stocks.cursor()
    now = datetime.datetime.now()

    # Query 1: last 30 trading days for price, 1d change, 1w return
    c.execute(f'SELECT MAX(date) FROM endofday WHERE symbol IN ({placeholders})', stale)
    max_eod_date = c.fetchone()[0] or 0
    recent_cutoff = max_eod_date - 30 * 86400
    c.execute(f'''
        SELECT symbol, date, close, volume FROM endofday
        WHERE symbol IN ({placeholders}) AND date >= ?
        ORDER BY symbol, date DESC
    ''', stale + [recent_cutoff])
    recent_by_sym = {}
    for row in c.fetchall():
        recent_by_sym.setdefault(row[0], []).append((row[1], row[2], row[3]))

    week_cutoff = (now - datetime.timedelta(days=7)).timestamp()
    for sym, rows in recent_by_sym.items():
        price = rows[0][1]
        result[sym]['price']  = price
        result[sym]['volume'] = rows[0][2]
        if len(rows) >= 2:
            prev = rows[1][1]
            result[sym]['change_1d']     = round(price - prev, 4)
            result[sym]['change_1d_pct'] = round((price - prev) / prev * 100, 2) if prev else None
        candidates = [r for r in rows if r[0] <= week_cutoff] or rows
        ref = candidates[-1][1]
        if ref:
            result[sym]['change_1w_pct'] = round((price - ref) / ref * 100, 2)

    # Fallback for symbols outside the 30-day window (e.g. low-liquidity options)
    no_price = [s for s in stale if 'price' not in result[s]]
    if no_price:
        ph2 = ','.join('?' * len(no_price))
        c.execute(f'''
            SELECT e.symbol, e.date, e.close, e.volume FROM endofday e
            INNER JOIN (SELECT symbol, MAX(date) AS max_date FROM endofday
                        WHERE symbol IN ({ph2}) GROUP BY symbol) m
            ON e.symbol = m.symbol AND e.date = m.max_date
        ''', no_price)
        for row in c.fetchall():
            result[row[0]]['price']  = row[2]
            result[row[0]]['volume'] = row[3]

    # Query 2: monthly closes for period returns (1m, 3m, 6m, 1y, 3y, 5y)
    lookbacks = {
        'change_1m_pct': now - datetime.timedelta(days=31),
        'change_3m_pct': now - datetime.timedelta(days=92),
        'change_6m_pct': now - datetime.timedelta(days=183),
        'change_1y_pct': now - datetime.timedelta(days=365),
        'change_3y_pct': now - datetime.timedelta(days=365 * 3),
        'change_5y_pct': now - datetime.timedelta(days=365 * 5),
    }
    cutoff_ts = min(dt.timestamp() for dt in lookbacks.values())
    c.execute(f'''
        SELECT symbol, date, close FROM endofmonth
        WHERE symbol IN ({placeholders}) AND date >= ?
        ORDER BY symbol, date ASC
    ''', stale + [cutoff_ts])
    monthly = {}
    for row in c.fetchall():
        monthly.setdefault(row[0], []).append((row[1], row[2]))

    for sym, rows in monthly.items():
        price = result[sym].get('price')
        if not price or not rows:
            continue
        dates = [r[0] for r in rows]
        for key, target_dt in lookbacks.items():
            idx = bisect.bisect_left(dates, target_dt.timestamp())
            ref_price = rows[idx][1] if idx < len(rows) else (rows[-1][1] if rows else None)
            if ref_price:
                result[sym][key] = round((price - ref_price) / ref_price * 100, 2)

    # Query 3: 52-week high/low
    cutoff_52w = (now - datetime.timedelta(days=365)).timestamp()
    c.execute(f'''
        SELECT symbol, MAX(high), MIN(low) FROM endofday
        WHERE symbol IN ({placeholders}) AND date >= ?
        GROUP BY symbol
    ''', stale + [cutoff_52w])
    for row in c.fetchall():
        result[row[0]]['high_52w'] = row[1]
        result[row[0]]['low_52w']  = row[2]

    # Query 4: latest short %
    c.execute(f'''
        SELECT s.symbol, s.short FROM shorts s
        INNER JOIN (
            SELECT symbol, MAX(date) as max_date FROM shorts
            WHERE symbol IN ({placeholders})
            GROUP BY symbol
        ) m ON s.symbol = m.symbol AND s.date = m.max_date
    ''', stale)
    for row in c.fetchall():
        result[row[0]]['short_pct'] = row[1]

    # Query 5: name, industry, mcap
    c.execute(f'''
        SELECT symbol, name, industry, shares, current, delisted_on FROM symbols
        WHERE symbol IN ({placeholders})
    ''', stale)
    for row in c.fetchall():
        result[row[0]]['name']     = row[1]
        result[row[0]]['industry'] = row[2]
        result[row[0]]['current']  = bool(row[4])
        # Last trade date of a code judged delisted (symbol_status.update_delisted), else None
        result[row[0]]['delisted_on'] = row[5]
        price = result[row[0]].get('price')
        if row[3] and price:
            mcap_val = row[3] * price
            result[row[0]]['mcap']     = millify(mcap_val)
            result[row[0]]['mcap_raw'] = mcap_val

    # Query 6: key fundamentals (weekly snapshot)
    try:
        c.execute(f'''
            SELECT symbol, trailing_pe, forward_pe, dividend_yield,
                   recommendation_key, target_low_price, target_mean_price, target_high_price, beta
            FROM fundamentals
            WHERE symbol IN ({placeholders})
              AND (symbol, date) IN (SELECT symbol, MAX(date) FROM fundamentals GROUP BY symbol)
        ''', stale)
        for row in c.fetchall():
            result[row[0]]['trailing_pe']      = row[1]
            result[row[0]]['forward_pe']       = row[2]
            result[row[0]]['div_yield']        = row[3]
            result[row[0]]['recommendation']   = row[4]
            result[row[0]]['target_low_price'] = row[5]
            result[row[0]]['target_mean_price'] = row[6]
            result[row[0]]['target_high_price'] = row[7]
            result[row[0]]['beta']             = row[8]
    except Exception:
        pass  # fundamentals table may not exist yet

    # Query 7: expiry of ASX-listed options (YYYY-MM-DD), so clients can treat
    # a lapsed option as gone without waiting for the 90-day delisting rule
    try:
        c.execute(f'SELECT option_symbol, expiry FROM asx_options '
                  f'WHERE option_symbol IN ({placeholders})', stale)
        for row in c.fetchall():
            result[row[0]]['expiry'] = row[1]
    except Exception:
        pass  # asx_options table may not exist yet

    for s in stale:
        _enrich_cache[s] = (now_ts, result[s])

    return result


## Routes

@app.route('/api/stock/<symbol>')
def api_stock(symbol):
    symbol = symbol.strip().upper()
    exchange = request.args.get('exchange', exchanges.DEFAULT_EXCHANGE)
    start_str = request.args.get('start')
    end_str   = request.args.get('end')

    try:
        start_ts = time.mktime(time.strptime(start_str, '%Y%m%d')) if start_str else 0
    except Exception:
        start_ts = 0
    try:
        end_ts = time.mktime(time.strptime(end_str, '%Y%m%d')) if end_str else time.time()
    except Exception:
        end_ts = time.time()

    c = stocks.cursor()
    # See api_symbol_info: a freshly-renamed code can be a known current listing
    # with no price history yet under the new code — don't 404 the chart page,
    # just return empty series (same as a stock the day it lists).
    has_eod = c.execute('SELECT 1 FROM endofday WHERE symbol = ? LIMIT 1', (symbol,)).fetchone()
    in_symbols = c.execute('SELECT 1 FROM symbols WHERE symbol = ?', (symbol,)).fetchone()
    # Nor for a newly listed option that hasn't traded
    is_option = c.execute('SELECT 1 FROM asx_options WHERE option_symbol = ?', (symbol,)).fetchone()
    if not has_eod and not in_symbols and not is_option:
        abort(404)

    name, industry, shares = stocks.LookupSymbol(symbol)
    mcap = None
    if shares:
        row = stocks.cursor().execute(
            'SELECT close FROM endofday WHERE symbol = ? ORDER BY date DESC LIMIT 1', (symbol,)
        ).fetchone()
        if row:
            mcap = shares * row[0]

    c.execute(
        'SELECT date, open, high, low, close, volume FROM endofday '
        'WHERE symbol = ? AND date >= ? AND date <= ? ORDER BY date ASC',
        (symbol, start_ts, end_ts)
    )
    ohlcv = [[int(r[0]) * 1000, r[1], r[2], r[3], r[4], r[5]] for r in c.fetchall()]

    index_overlay_symbol = exchanges.get_exchange(exchange)['index_overlay_symbol']
    c.execute(
        'SELECT date, close FROM endofday '
        'WHERE symbol = ? AND date >= ? AND date <= ? ORDER BY date ASC',
        (index_overlay_symbol, start_ts, end_ts)
    )
    xao = [[int(r[0]) * 1000, r[1]] for r in c.fetchall()]

    c.execute(
        'SELECT date, short FROM shorts '
        'WHERE symbol = ? AND date >= ? AND date <= ? ORDER BY date ASC',
        (symbol, start_ts, end_ts)
    )
    shorts_data = [[int(r[0]) * 1000, r[1]] for r in c.fetchall()]

    try:
        c.execute(
            'SELECT date*1000, ratio, event_type, description FROM corporate_events '
            'WHERE symbol = ? ORDER BY date ASC',
            (symbol,)
        )
        splits = [{'date': r[0], 'ratio': r[1], 'type': r[2], 'description': r[3]}
                  for r in c.fetchall()]
    except Exception:
        splits = []

    return jsonify({
        'symbol': symbol,
        'info': {
            'name': name,
            'industry': industry,
            'mcap': millify(mcap) if mcap else None,
        },
        'ohlcv': ohlcv,
        'xao': xao,
        'shorts': shorts_data,
        'splits': splits,
    })


@app.route('/api/stock/batch-closes')
def api_batch_closes():
    """Daily closes for multiple symbols over a date range.

    Query params: symbols (comma-sep), start/end (YYYY-MM-DD).
    Returns: {symbol: [[date_iso, close], ...], ...}
    """
    symbols_str = request.args.get('symbols', '')
    start_str   = request.args.get('start', '')
    end_str     = request.args.get('end', '')
    symbols = [s.strip().upper() for s in symbols_str.split(',') if s.strip()]
    if not symbols or len(symbols) > 300:
        return jsonify({})

    try:
        start_ts = int(datetime.datetime.strptime(start_str, '%Y-%m-%d').timestamp())
    except Exception:
        start_ts = 0
    try:
        end_ts = int(datetime.datetime.strptime(end_str, '%Y-%m-%d').timestamp()) + 86399
    except Exception:
        end_ts = int(time.time())

    c = stocks.cursor()
    ph = ','.join('?' * len(symbols))
    c.execute(
        f'SELECT symbol, date, close FROM endofday'
        f' WHERE symbol IN ({ph}) AND date >= ? AND date <= ?'
        f' ORDER BY symbol, date ASC',
        symbols + [start_ts, end_ts]
    )
    result = {}
    for row in c.fetchall():
        sym, ts, close = row[0], int(row[1]), row[2]
        result.setdefault(sym, []).append(
            [datetime.datetime.fromtimestamp(ts).strftime('%Y-%m-%d'), close]
        )
    return jsonify(result)


@app.route('/api/stock/batch-ohlc')
def api_batch_ohlc():
    """Market sessions since a date, plus open/close for some symbols.

    Query params: symbols (comma-sep, optional), start (YYYY-MM-DD).
    Returns {"sessions": [date_iso, ...], "prices": {symbol: {date_iso: [open, close]}}}.
    sessions lists every date any stock traded, so a day missing from it was
    not a market day (or its EOD data hasn't landed yet).
    """
    symbols = [s.strip().upper() for s in request.args.get('symbols', '').split(',') if s.strip()]
    if len(symbols) > 300:
        return jsonify({'error': 'too many symbols'}), 400
    try:
        start_ts = int(datetime.datetime.strptime(request.args.get('start', ''), '%Y-%m-%d').timestamp())
    except ValueError:
        return jsonify({'error': 'start=YYYY-MM-DD required'}), 400

    def _iso(ts):
        return datetime.datetime.fromtimestamp(int(ts)).strftime('%Y-%m-%d')

    c = stocks.cursor()
    sessions = [_iso(r[0]) for r in c.execute(
        'SELECT DISTINCT date FROM endofday WHERE date >= ? ORDER BY date', (start_ts,))]
    prices = {}
    if symbols:
        ph = ','.join('?' * len(symbols))
        for sym, ts, o, cl in c.execute(
                f'SELECT symbol, date, open, close FROM endofday'
                f' WHERE symbol IN ({ph}) AND date >= ? ORDER BY symbol, date',
                symbols + [start_ts]):
            prices.setdefault(sym, {})[_iso(ts)] = [o, cl]
    return jsonify({'sessions': sessions, 'prices': prices})


@app.route('/api/last-trading-day')
def api_last_trading_day():
    """Most recent date with EOD price data — the last session actually
    reflected in prices, as opposed to the calendar date (which may be a
    weekend/holiday, or a trading day whose EOD fetch hasn't landed yet)."""
    c = stocks.cursor()
    c.execute('SELECT MAX(date) FROM endofday')
    max_date = c.fetchone()[0]
    date_str = datetime.datetime.fromtimestamp(max_date).strftime('%Y-%m-%d') if max_date else None
    return jsonify({'date': date_str})


@app.route('/api/symbols/all')
def api_symbols_all():
    """Return ASX symbols. Defaults to current only; pass ?all=1 to include delisted."""
    include_all = request.args.get('all', '0') == '1'
    c = stocks.cursor()
    if include_all:
        c.execute('SELECT symbol, name, current FROM symbols ORDER BY symbol')
    else:
        c.execute('SELECT symbol, name, current FROM symbols WHERE current = 1 ORDER BY symbol')
    return jsonify([{'symbol': r[0], 'name': r[1], 'current': bool(r[2])} for r in c.fetchall()])


@app.route('/api/symbols')
def api_symbols():
    q = request.args.get('q', '').strip()
    if not q:
        return jsonify([])
    include_all = request.args.get('all', '0') == '1'
    c = stocks.cursor()
    pattern = q.upper() + '%'
    like    = '%' + q.upper() + '%'
    currency_filter = '' if include_all else 'AND current = 1'
    c.execute(f'''
        SELECT symbol, name, current FROM (
            SELECT symbol, name, current,
                   CASE WHEN symbol LIKE ? THEN 0 ELSE 1 END AS prio
            FROM symbols
            WHERE (symbol LIKE ? OR upper(name) LIKE ?) {currency_filter}
            UNION ALL
            SELECT option_symbol,
                   share_name || ' option exp ' || expiry || ' @$' || CAST(exercise AS TEXT),
                   1,
                   CASE WHEN option_symbol LIKE ? THEN 0 ELSE 1 END
            FROM asx_options
            WHERE option_symbol LIKE ?
        ) ORDER BY prio, symbol
        LIMIT 10
    ''', (pattern, pattern, like, pattern, pattern))
    return jsonify([{'symbol': r[0], 'name': r[1], 'current': bool(r[2])} for r in c.fetchall()])


@app.route('/api/shorts')
def api_shorts():
    c = stocks.cursor()
    # Get the two most recent dates so we can show change
    c.execute('SELECT DISTINCT date FROM shorts ORDER BY date DESC LIMIT 2')
    dates = [r[0] for r in c.fetchall()]
    latest_date = dates[0] if dates else None
    prev_date   = dates[1] if len(dates) > 1 else None

    c.execute('''SELECT s.symbol, s.short, sym.name
                 FROM shorts s LEFT JOIN symbols sym ON s.symbol = sym.symbol
                 WHERE s.date = ? AND length(s.symbol) = 3
                 ORDER BY s.short DESC''', (latest_date,))
    current = {r[0]: {'short': r[1], 'name': r[2] or ''} for r in c.fetchall()}

    prev = {}
    if prev_date:
        c.execute('SELECT symbol, short FROM shorts WHERE date = ? AND length(symbol) = 3',
                  (prev_date,))
        prev = {r[0]: r[1] for r in c.fetchall()}

    rows = [{'symbol': sym, 'short': v['short'], 'name': v['name'],
             'prev_short': prev.get(sym), 'date': date2human(latest_date) if latest_date else None}
            for sym, v in current.items()]

    return jsonify({
        'data': rows,
        'latest_date': date2human(latest_date) if latest_date else None,
        'prev_date':   date2human(prev_date)   if prev_date   else None,
    })


@app.route('/api/enrich', methods=['POST'])
def api_enrich():
    """Batch enrichment: POST {"symbols": ["BHP", "CBA", ...]}
    Returns dict of symbol -> metrics (price, change%, mcap, shorts, etc.)."""
    data = request.get_json(force=True) or {}
    symbols = data.get('symbols', [])
    if not isinstance(symbols, list) or len(symbols) > 500:
        abort(400)
    symbols = [s.strip().upper() for s in symbols if isinstance(s, str)]
    return jsonify(_enrich_batch(symbols))


@app.route('/api/symbol/<symbol>')
def api_symbol_info(symbol):
    """Quick lookup: name, industry, mcap, shares, options for a single symbol (used by stock page).
    If the symbol is itself an ASX-listed option (in asx_options), returns is_option=True
    with the option's metadata instead of the normal share fields.
    """
    symbol = symbol.strip().upper()
    exchange = request.args.get('exchange', exchanges.DEFAULT_EXCHANGE)
    c = stocks.cursor()

    # Check if this symbol is itself an ASX-listed option
    opt_row = c.execute(
        'SELECT share_symbol, share_name, expiry, exercise, note FROM asx_options WHERE option_symbol = ?',
        (symbol,)
    ).fetchone()
    if opt_row:
        share_symbol, share_name, expiry, exercise, note = opt_row
        return jsonify({
            'is_option': True,
            'name': f'{share_name} Option' if share_name else f'{share_symbol} Option',
            'underlying': share_symbol,
            'expiry': expiry,
            'exercise': exercise,
            'note': note,
            'industry': None, 'mcap': None, 'shares': None, 'options': [],
        })

    # A symbol is valid if it has price history OR is a known current listing —
    # the latter covers a freshly-renamed code (e.g. after a consolidation/rebrand)
    # that hasn't traded yet under the new code, so no endofday rows exist for it.
    has_eod = c.execute('SELECT 1 FROM endofday WHERE symbol = ? LIMIT 1', (symbol,)).fetchone()
    in_symbols = c.execute('SELECT current, delisted_on FROM symbols WHERE symbol = ?', (symbol,)).fetchone()
    if not has_eod and not in_symbols:
        abort(404)
    name, industry, shares = stocks.LookupSymbol(symbol)
    if not shares:
        fund_row = c.execute(
            'SELECT shares_outstanding FROM fundamentals WHERE symbol = ? ORDER BY date DESC LIMIT 1',
            (symbol,)
        ).fetchone()
        if fund_row and fund_row[0]:
            shares = fund_row[0]
    mcap = None
    if shares:
        row = stocks.cursor().execute(
            'SELECT close FROM endofday WHERE symbol = ? ORDER BY date DESC LIMIT 1', (symbol,)
        ).fetchone()
        if row:
            mcap = shares * row[0]
    options = [
        dict(zip(['option_symbol', 'expiry', 'exercise', 'note'], r))
        for r in c.execute(
            'SELECT option_symbol, expiry, exercise, note FROM asx_options'
            ' WHERE share_symbol = ? ORDER BY expiry, exercise',
            (symbol,)
        ).fetchall()
    ]
    short_row = c.execute(
        '''SELECT short FROM shorts WHERE symbol = ?
           ORDER BY date DESC LIMIT 1''',
        (symbol,)
    ).fetchone()
    return jsonify({
        'is_option': False,
        'name': name,
        'industry': industry,
        'mcap': millify(mcap) if mcap else None,
        'mcap_raw': mcap,
        'shares': millify(shares) if shares else None,
        'short_pct': short_row[0] if short_row else None,
        'options': options,
        'current': bool(in_symbols[0]) if in_symbols else False,
        'delisted_on': in_symbols[1] if in_symbols else None,
    })


@app.route('/api/fundamentals/<symbol>')
def api_fundamentals(symbol):
    """Full fundamentals row for one symbol."""
    symbol = symbol.strip().upper()
    exchange = request.args.get('exchange', exchanges.DEFAULT_EXCHANGE)
    c = stocks.cursor()
    try:
        row = c.execute(
            'SELECT * FROM fundamentals WHERE symbol = ? ORDER BY date DESC LIMIT 1', (symbol,)
        ).fetchone()
    except Exception:
        return jsonify({'error': 'fundamentals table not available'}), 503
    if not row:
        return jsonify({'error': 'No fundamentals data'}), 404
    cols = [d[0] for d in c.description]
    result = dict(zip(cols, row))

    # Add average daily volume in dollar terms and volume bucket
    try:
        avg_dollar_vol = c.execute(
            'SELECT AVG(close * volume) FROM endofday WHERE symbol = ?', (symbol,)
        ).fetchone()[0]
        if avg_dollar_vol:
            result['avg_daily_dollar_volume'] = avg_dollar_vol
            # Determine volume bucket based on config file
            if volume_config and 'brackets' in volume_config:
                for bracket in volume_config['brackets']:
                    max_val = bracket.get('max')
                    if max_val is None or avg_dollar_vol < max_val:
                        result['volume_bucket'] = bracket['bucket']
                        break
            else:
                # Fallback if config not loaded
                result['volume_bucket'] = 5
    except Exception:
        pass

    # Check for consolidations in the last 12 months
    try:
        cutoff_ts = time.time() - 365 * 86400
        consolidation = c.execute(
            'SELECT date, description FROM corporate_events WHERE symbol = ? AND event_type = ? AND date >= ? ORDER BY date DESC LIMIT 1',
            (symbol, 'consolidation', cutoff_ts)
        ).fetchone()
        if consolidation:
            event_date, description = consolidation
            result['recent_consolidation'] = {
                'date': event_date,
                'description': description or 'Stock consolidation'
            }
    except Exception:
        pass

    # Check for trading suspension status from announcements database
    try:
        announcements_db = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(__file__))),
                                       'asx-announcements', 'announcements.db')
        if os.path.exists(announcements_db):
            ann_conn = sqlite3.connect(announcements_db, timeout=5)
            ann_c = ann_conn.cursor()
            # Get the most recent suspension/reinstatement announcement
            suspension = ann_c.execute('''
                SELECT suspension_type, announced_at FROM extracted_suspensions
                WHERE ticker = ? ORDER BY announced_at DESC LIMIT 1
            ''', (symbol,)).fetchone()
            ann_conn.close()

            if suspension:
                suspension_type, announced_at = suspension
                # Check if it's a reinstatement or an active suspension
                is_suspended = suspension_type != 'reinstatement'
                result['trading_suspension'] = {
                    'is_suspended': is_suspended,
                    'type': suspension_type,
                    'announced_at': announced_at
                }
    except Exception:
        pass

    return jsonify(result)


@app.route('/api/financials/<symbol>')
def api_financials(symbol):
    """Annual financial statements for one symbol, sorted oldest first."""
    symbol = symbol.strip().upper()
    exchange = request.args.get('exchange', exchanges.DEFAULT_EXCHANGE)
    c = stocks.cursor()
    try:
        rows = c.execute(
            '''SELECT fiscal_year_end, total_revenue, gross_profit, operating_income,
                      net_income, ebitda, basic_eps, operating_cashflow, free_cashflow,
                      capital_expenditure, total_debt, stockholders_equity, cash
               FROM financials_annual WHERE symbol = ?
               ORDER BY fiscal_year_end''',
            (symbol,)
        ).fetchall()
    except Exception:
        return jsonify({'error': 'financials_annual table not available'}), 503
    if not rows:
        return jsonify([])
    cols = ['fiscal_year_end','total_revenue','gross_profit','operating_income',
            'net_income','ebitda','basic_eps','operating_cashflow','free_cashflow',
            'capital_expenditure','total_debt','stockholders_equity','cash']
    return jsonify([dict(zip(cols, r)) for r in rows])


@app.route('/api/shares/<symbol>')
def api_shares(symbol):
    """Annual shares-on-issue history for one symbol, oldest first."""
    symbol = symbol.strip().upper()
    c = stocks.cursor()
    try:
        rows = c.execute(
            'SELECT year, shares FROM shares_history WHERE symbol = ? ORDER BY year',
            (symbol,)
        ).fetchall()
    except Exception:
        return jsonify([])
    return jsonify([{'year': r[0], 'shares': r[1]} for r in rows])


@app.route('/api/dividends/<symbol>')
def api_dividends(symbol):
    """Historical dividend payments for one symbol, newest first."""
    symbol = symbol.strip().upper()
    exchange = request.args.get('exchange', exchanges.DEFAULT_EXCHANGE)
    c = stocks.cursor()
    try:
        rows = c.execute(
            'SELECT ex_date, amount, currency FROM dividends WHERE symbol = ? ORDER BY ex_date DESC',
            (symbol,)
        ).fetchall()
    except Exception:
        return jsonify({'error': 'dividends table not available'}), 503
    return jsonify([{
        'ex_date':  r[0] * 1000,  # ms for JS/Plotly
        'amount':   r[1],
        'currency': r[2],
    } for r in rows])


@app.route('/api/dividends/batch', methods=['POST'])
def api_dividends_batch():
    """Recent dividend history for multiple symbols. Body: {"symbols": [...], "limit": 6}"""
    data    = request.get_json(force=True) or {}
    symbols = [s.strip().upper() for s in (data.get('symbols') or []) if s]
    limit   = int(data.get('limit', 6))
    if not symbols:
        return jsonify({})
    placeholders = ','.join('?' * len(symbols))
    c = stocks.cursor()
    try:
        rows = c.execute(
            f'''SELECT symbol, ex_date, amount, currency
                FROM dividends WHERE symbol IN ({placeholders})
                ORDER BY symbol, ex_date DESC''',
            symbols,
        ).fetchall()
    except Exception:
        return jsonify({'error': 'dividends table not available'}), 503
    result = {}
    for sym, ex_date, amount, currency in rows:
        if sym not in result:
            result[sym] = []
        if len(result[sym]) < limit:
            result[sym].append({'ex_date': ex_date, 'amount': amount, 'currency': currency})
    return jsonify(result)


@app.route('/api/events/range')
def api_events_range():
    """Return events between two absolute dates.
    Params: from=YYYY-MM-DD, to=YYYY-MM-DD, symbols=A,B,C (optional)
    """
    import datetime as _dt
    from_str = request.args.get('from', '')
    to_str   = request.args.get('to',   '')
    symbols_param = request.args.get('symbols', '')
    try:
        from_ts = int(_dt.datetime.strptime(from_str, '%Y-%m-%d').timestamp())
        to_ts   = int(_dt.datetime.strptime(to_str,   '%Y-%m-%d').timestamp()) + 86399
    except (ValueError, TypeError):
        return jsonify({'error': 'from and to required (YYYY-MM-DD)'}), 400
    c = stocks.cursor()
    try:
        if symbols_param:
            syms = [s.strip().upper() for s in symbols_param.split(',') if s.strip()]
            placeholders = ','.join('?' * len(syms))
            rows = c.execute(f'''
                SELECT e.id, e.symbol, s.name, e.event_date, e.end_date,
                       e.event_type, e.title, e.description, e.is_estimate
                FROM events e JOIN symbols s ON e.symbol = s.symbol
                WHERE e.symbol IN ({placeholders})
                  AND e.event_date BETWEEN ? AND ?
                ORDER BY e.event_date
            ''', (*syms, from_ts, to_ts)).fetchall()
        else:
            rows = c.execute('''
                SELECT e.id, e.symbol, s.name, e.event_date, e.end_date,
                       e.event_type, e.title, e.description, e.is_estimate
                FROM events e JOIN symbols s ON e.symbol = s.symbol
                WHERE e.event_date BETWEEN ? AND ?
                ORDER BY e.event_date
            ''', (from_ts, to_ts)).fetchall()
    except Exception as e:
        app.logger.warning('api_events_range: %s', e)
        return jsonify([])
    cols = ['id','symbol','name','event_date','end_date','event_type','title','description','is_estimate']
    return jsonify([dict(zip(cols, r)) for r in rows])


@app.route('/api/events/upcoming')
def api_events_upcoming():
    days = min(int(request.args.get('days', 90)), 365)
    past = min(int(request.args.get('past', 1)), 30)   # days to look back (default 1)
    symbols_param = request.args.get('symbols', '')
    c = stocks.cursor()
    try:
        if symbols_param:
            syms = [s.strip().upper() for s in symbols_param.split(',') if s.strip()]
            placeholders = ','.join('?' * len(syms))
            rows = c.execute(f'''
                SELECT e.id, e.symbol, s.name, e.event_date, e.end_date,
                       e.event_type, e.title, e.description, e.is_estimate
                FROM events e JOIN symbols s ON e.symbol = s.symbol
                WHERE e.symbol IN ({placeholders})
                  AND e.event_date BETWEEN strftime('%s','now','-'||?||' days')
                  AND strftime('%s','now','+'||?||' days')
                ORDER BY e.event_date
            ''', (*syms, past, days)).fetchall()
        else:
            rows = c.execute('''
                SELECT e.id, e.symbol, s.name, e.event_date, e.end_date,
                       e.event_type, e.title, e.description, e.is_estimate
                FROM events e JOIN symbols s ON e.symbol = s.symbol
                WHERE e.event_date BETWEEN strftime('%s','now','-'||?||' days')
                  AND strftime('%s','now','+'||?||' days')
                ORDER BY e.event_date
            ''', (past, days)).fetchall()
    except Exception as e:
        app.logger.warning('api_events_upcoming: %s', e)
        return jsonify([])
    cols = ['id','symbol','name','event_date','end_date','event_type','title','description','is_estimate']
    return jsonify([dict(zip(cols, r)) for r in rows])


@app.route('/api/events/<int:event_id>/ics')
def api_event_ics(event_id):
    c = stocks.cursor()
    try:
        row = c.execute(
            'SELECT symbol, event_date, end_date, event_type, title, description, is_estimate FROM events WHERE id=?',
            (event_id,)
        ).fetchone()
    except Exception:
        return jsonify({'error': 'not found'}), 404
    if not row:
        return jsonify({'error': 'not found'}), 404
    symbol, event_date, end_date, event_type, title, description, is_estimate = row
    dt_start = datetime.datetime.fromtimestamp(event_date, tz=datetime.timezone.utc)
    dt_end   = datetime.datetime.fromtimestamp(end_date or event_date, tz=datetime.timezone.utc)
    dtstamp  = datetime.datetime.now(tz=datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    dtstart  = dt_start.strftime('%Y%m%d')
    # DTEND for all-day events = day AFTER last day (RFC 5545 exclusive end)
    dtend = (dt_end + datetime.timedelta(days=1)).strftime('%Y%m%d')
    uid      = f'{symbol}-{event_type}-{dt_start.strftime("%Y%m%d")}@asx-toolkit'
    status   = 'TENTATIVE' if is_estimate else 'CONFIRMED'
    desc_str = (description or '').replace('\\', '\\\\').replace('\n', '\\n').replace(',', '\\,').replace(';', '\\;')
    title_str = (title or '').replace('\\', '\\\\').replace('\n', '\\n').replace(',', '\\,').replace(';', '\\;')
    ics = (
        'BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//ASX Toolkit//Event Calendar//EN\r\n'
        'CALSCALE:GREGORIAN\r\nMETHOD:PUBLISH\r\n'
        'BEGIN:VEVENT\r\n'
        f'UID:{uid}\r\nDTSTAMP:{dtstamp}\r\n'
        f'DTSTART;VALUE=DATE:{dtstart}\r\nDTEND;VALUE=DATE:{dtend}\r\n'
        f'SUMMARY:{title_str}\r\nDESCRIPTION:{desc_str}\r\nSTATUS:{status}\r\n'
        'END:VEVENT\r\nEND:VCALENDAR\r\n'
    )
    return Response(ics, mimetype='text/calendar',
                    headers={'Content-Disposition': f'attachment; filename="{symbol}-{event_type}.ics"'})


@app.route('/api/events/<symbol>')
def api_events_symbol(symbol):
    symbol = symbol.strip().upper()
    exchange = request.args.get('exchange', exchanges.DEFAULT_EXCHANGE)
    c = stocks.cursor()
    try:
        rows = c.execute('''
            SELECT id, event_date, end_date, event_type, title, description, is_estimate
            FROM events
            WHERE symbol = ?
              AND event_date >= strftime('%s','now','start of day')
            ORDER BY event_date
        ''', (symbol,)).fetchall()
    except Exception:
        return jsonify([])
    cols = ['id','event_date','end_date','event_type','title','description','is_estimate']
    return jsonify([dict(zip(cols, r)) for r in rows])


_indices_cache = {'ts': 0, 'data': None}
_INDICES_TTL   = 5 * 60  # 5 minutes

_YF_INDICES = {
    'XAO': '^AORD',
    'XJO': '^AXJO',
}

@app.route('/api/live-indices')
def api_live_indices():
    """Live index prices from Yahoo Finance, cached for 5 minutes.
    Returns dict keyed by Australian symbol (XAO, XJO)."""
    global _indices_cache
    now = time.time()
    if now - _indices_cache['ts'] < _INDICES_TTL and _indices_cache['data'] is not None:
        return jsonify(_indices_cache['data'])
    result = {}
    for asx_sym, yf_sym in _YF_INDICES.items():
        try:
            fi = yf.Ticker(yf_sym).fast_info
            price      = fi.last_price
            prev_close = fi.previous_close
            if price is not None and prev_close:
                change    = round(price - prev_close, 2)
                change_pct = round((price - prev_close) / prev_close * 100, 2)
            else:
                change = change_pct = None
            result[asx_sym] = {'price': price, 'change_1d': change, 'change_1d_pct': change_pct}
        except Exception:
            result[asx_sym] = {}
    _indices_cache = {'ts': now, 'data': result}
    return jsonify(result)


@app.route('/api/commodities')
def api_commodities():
    """All commodities with latest price, 24h change, 52-week range, and 30-day sparkline."""
    c = stocks.cursor()
    try:
        yr_ago = int(time.time() - 365 * 86400)
        rows = c.execute('''
            SELECT
                m.id, m.name, m.unit,
                cur.price  AS price,
                cur.date   AS date,
                prev.price AS prev_price,
                stats.high_52w,
                stats.low_52w,
                stats.data_start,
                stats.high_52w_date,
                stats.low_52w_date
            FROM commodity_meta m
            LEFT JOIN commodity_prices cur ON cur.id = m.id
                AND cur.date = (SELECT MAX(date) FROM commodity_prices WHERE id = m.id)
            LEFT JOIN commodity_prices prev ON prev.id = m.id
                AND prev.date = (SELECT MAX(date) FROM commodity_prices
                                 WHERE id = m.id AND date < cur.date)
            LEFT JOIN (
                SELECT
                    id,
                    MAX(price) AS high_52w,
                    MIN(price) AS low_52w,
                    MIN(date)  AS data_start,
                    (SELECT date FROM commodity_prices cp2 WHERE cp2.id = cp1.id AND cp2.date >= :yr_ago ORDER BY cp2.price DESC LIMIT 1) AS high_52w_date,
                    (SELECT date FROM commodity_prices cp3 WHERE cp3.id = cp1.id AND cp3.date >= :yr_ago ORDER BY cp3.price ASC LIMIT 1) AS low_52w_date
                FROM commodity_prices cp1 WHERE date >= :yr_ago GROUP BY id
            ) stats ON stats.id = m.id
            ORDER BY m.id
        ''', {'yr_ago': yr_ago}).fetchall()

        # Fetch last 30 days of prices per commodity for sparklines
        spark_cutoff = int(time.time() - 30 * 86400)
        spark_rows = c.execute(
            'SELECT id, date, price FROM commodity_prices WHERE date >= ? ORDER BY id, date',
            (spark_cutoff,)
        ).fetchall()
        sparklines = {}
        for r in spark_rows:
            sparklines.setdefault(r[0], []).append([r[1] * 1000, r[2]])

    except Exception:
        return jsonify({'error': 'commodity tables not available'}), 503

    result = []
    for r in rows:
        cid, name, unit, price, date, prev_price, high_52w, low_52w, data_start, high_52w_date, low_52w_date = r
        change_pct = None
        if price is not None and prev_price is not None and prev_price != 0:
            change_pct = (price - prev_price) / prev_price * 100
        result.append({
            'id':         cid,
            'name':       name,
            'unit':       unit,
            'price':      price,
            'date':       date * 1000 if date else None,
            'change_pct': round(change_pct, 2) if change_pct is not None else None,
            'high_52w':   high_52w,
            'low_52w':    low_52w,
            'data_start': data_start * 1000 if data_start else None,
            'high_52w_date': high_52w_date * 1000 if high_52w_date else None,
            'low_52w_date':  low_52w_date * 1000 if low_52w_date else None,
            'sparkline':  sparklines.get(cid, []),
        })
    return jsonify(result)


_commodity_live_cache = {'ts': 0, 'data': None}
_COMMODITY_LIVE_TTL = 10 * 60
_LIVE_MAX_JUMP = 1.8   # same sanity bound as fetch_trading_economics


def _finite_pos(v):
    """A usable quote number: positive and finite (Yahoo gives NaN or None
    for thin contracts)."""
    try:
        return v is not None and math.isfinite(v) and v > 0
    except TypeError:
        return False


@app.route('/api/commodities/live')
def api_commodities_live():
    """Intraday quotes (Yahoo futures, ~15 min delayed) for commodities with a
    yf_symbol: {id: {price, prev_close}}. Cached 10 minutes. A quote that is
    non-positive or more than 1.8x away from the last stored close is left out
    (bad tick or contract-roll glitch). Thin futures with no previous close
    (TIO=F, JKM=F) are left out too: their fast_info last price is
    unreliable (TIO=F showed 161.91 against daily closes of ~90.7, 1.785x
    -- inside the jump bound), so alerts use their stored closes."""
    global _commodity_live_cache
    now = time.time()
    if now - _commodity_live_cache['ts'] < _COMMODITY_LIVE_TTL and _commodity_live_cache['data'] is not None:
        return jsonify(_commodity_live_cache['data'])
    c = stocks.cursor()
    try:
        rows = c.execute('''SELECT m.id, m.yf_symbol,
                                   (SELECT price FROM commodity_prices p WHERE p.id = m.id ORDER BY date DESC LIMIT 1)
                            FROM commodity_meta m WHERE m.yf_symbol IS NOT NULL AND m.yf_symbol != ''
                         ''').fetchall()
    except Exception:
        return jsonify({'error': 'commodity tables not available'}), 503

    def quote(row):
        cid, sym, last = row
        try:
            fi = yf.Ticker(sym).fast_info
            price, prev = fi.last_price, fi.previous_close
        except Exception:
            return cid, None
        if not _finite_pos(price) or not _finite_pos(prev):
            return cid, None
        if last and last > 0 and not (1 / _LIVE_MAX_JUMP <= price / last <= _LIVE_MAX_JUMP):
            return cid, None
        return cid, {'price': float(price), 'prev_close': float(prev)}

    with ThreadPoolExecutor(max_workers=6) as ex:
        result = {cid: q for cid, q in ex.map(quote, rows) if q}
    _commodity_live_cache = {'ts': now, 'data': result}
    return jsonify(result)


@app.route('/api/commodities/stats')
def api_commodities_stats():
    """Per-commodity statistics for alerts and the digest: latest price and
    date, % change over 1d/1w/1m/3m/6m/12m (with the reference point used),
    52-week high/low excluding the latest point, 50/200-day averages, and
    cadence (daily/weekly). Statistics the history can't support are null;
    see stockdb/commodity_stats.py."""
    import commodity_stats  # noqa: PLC0415
    c = stocks.cursor()
    try:
        meta = c.execute('SELECT id, name, unit FROM commodity_meta ORDER BY id').fetchall()
        since = int(time.time() - commodity_stats.LOOKBACK_DAYS * 86400)
        rows = c.execute('SELECT id, date, price FROM commodity_prices WHERE date >= ? ORDER BY id, date',
                         (since,)).fetchall()
        starts = dict(c.execute('SELECT id, MIN(date) FROM commodity_prices WHERE price > 0 GROUP BY id'))
    except Exception:
        return jsonify({'error': 'commodity tables not available'}), 503
    by_id = {}
    for cid, d, p in rows:
        by_id.setdefault(cid, []).append((d, p))
    out = {}
    for cid, name, unit in meta:
        s = commodity_stats.stats(by_id.get(cid, []))
        if s is None:
            continue
        if starts.get(cid):
            s['data_start'] = datetime.datetime.fromtimestamp(
                starts[cid], datetime.timezone.utc).date().isoformat()
        out[cid] = {'id': cid, 'name': name, 'unit': unit, **s}
    return jsonify(out)


@app.route('/api/commodity/<commodity_id>')
def api_commodity(commodity_id):
    """Time-series prices for one commodity. Optional ?start=YYYYMMDD&end=YYYYMMDD."""
    commodity_id = commodity_id.strip().upper()
    c = stocks.cursor()
    try:
        meta = c.execute(
            'SELECT id, name, unit FROM commodity_meta WHERE id = ?', (commodity_id,)
        ).fetchone()
        if not meta:
            return jsonify({'error': f'Unknown commodity {commodity_id!r}'}), 404
        start_ts = _parse_date_arg(request.args.get('start'), default_days_ago=365 * 100)
        end_ts   = _parse_date_arg(request.args.get('end'),   default_days_ago=0)
        rows = c.execute(
            'SELECT date, price FROM commodity_prices WHERE id = ? AND date >= ? AND date <= ? ORDER BY date',
            (commodity_id, start_ts, end_ts)
        ).fetchall()
    except Exception as e:
        return jsonify({'error': 'commodity tables not available'}), 503
    return jsonify({
        'id':     meta[0],
        'name':   meta[1],
        'unit':   meta[2],
        'prices': [[r[0] * 1000, r[1]] for r in rows],  # ms timestamps for JS/Plotly
    })


CRYPTO_STALE_DAYS = 3   # a coin that dropped out of the top N stops updating


@app.route('/api/crypto/stats')
def api_crypto_stats():
    """Per-coin statistics for crypto alerts, the same shape as
    /api/commodities/stats (unit 'USD', plus rank). Coins whose latest close is
    more than CRYPTO_STALE_DAYS old (they dropped out of the top N, so
    fetch_crypto no longer updates them) are left out."""
    import commodity_stats  # noqa: PLC0415
    c = stocks.cursor()
    try:
        meta = c.execute('SELECT id, name, rank FROM crypto_meta ORDER BY rank').fetchall()
        since = int(time.time() - commodity_stats.LOOKBACK_DAYS * 86400)
        rows = c.execute('SELECT id, date, close FROM crypto_prices WHERE date >= ? ORDER BY id, date',
                         (since,)).fetchall()
        starts = dict(c.execute('SELECT id, MIN(date) FROM crypto_prices WHERE close > 0 GROUP BY id'))
    except Exception:
        return jsonify({'error': 'crypto tables not available'}), 503
    by_id = {}
    for cid, d, p in rows:
        by_id.setdefault(cid, []).append((d, p))
    cutoff = (datetime.datetime.now(datetime.timezone.utc).date()
              - datetime.timedelta(days=CRYPTO_STALE_DAYS)).isoformat()
    out = {}
    for cid, name, rank in meta:
        s = commodity_stats.stats(by_id.get(cid, []))
        if s is None or s['date'] < cutoff:
            continue
        if starts.get(cid):
            s['data_start'] = datetime.datetime.fromtimestamp(
                starts[cid], datetime.timezone.utc).date().isoformat()
        out[cid] = {'id': cid, 'name': name, 'unit': 'USD', 'rank': rank, **s}
    return jsonify(out)


_crypto_live_cache = {'ts': 0, 'data': None}
_CRYPTO_LIVE_TTL = 10 * 60


@app.route('/api/crypto/live')
def api_crypto_live():
    """Current USD prices from CoinGecko for coins in crypto_meta, in one
    request: {id: {price, prev_close}} (prev_close is always None; 1-day
    changes use stored closes). Cached 10 minutes. A price that is
    non-positive or more than 1.8x away from the last stored close is left
    out."""
    global _crypto_live_cache
    now = time.time()
    if now - _crypto_live_cache['ts'] < _CRYPTO_LIVE_TTL and _crypto_live_cache['data'] is not None:
        return jsonify(_crypto_live_cache['data'])
    c = stocks.cursor()
    try:
        rows = c.execute('''SELECT m.id, m.cg_id,
                                   (SELECT close FROM crypto_prices p WHERE p.id = m.id ORDER BY date DESC LIMIT 1)
                            FROM crypto_meta m WHERE m.cg_id IS NOT NULL AND m.cg_id != ''
                         ''').fetchall()
    except Exception:
        return jsonify({'error': 'crypto tables not available'}), 503
    by_cg = {cg: (cid, last) for cid, cg, last in rows}
    result = {}
    try:
        r = requests.get('https://api.coingecko.com/api/v3/simple/price',
                         params={'ids': ','.join(by_cg), 'vs_currencies': 'usd'}, timeout=15)
        r.raise_for_status()
        prices = r.json()
    except Exception as e:
        app.logger.warning(f'crypto live prices failed: {e}')
        return jsonify({}), 200
    for cg, q in prices.items():
        if cg not in by_cg or not isinstance(q, dict):
            continue
        cid, last = by_cg[cg]
        price = q.get('usd')
        if not price or price <= 0:
            continue
        if last and last > 0 and not (1 / _LIVE_MAX_JUMP <= price / last <= _LIVE_MAX_JUMP):
            continue
        result[cid] = {'price': float(price), 'prev_close': None}
    _crypto_live_cache = {'ts': now, 'data': result}
    return jsonify(result)


@app.route('/api/crypto')
def api_crypto():
    """Top-N crypto coins from crypto_meta with 30-day sparklines."""
    c = stocks.cursor()
    try:
        rows = c.execute('''
            SELECT id, name, rank, price, change_pct_24h, market_cap, volume_24h, updated_at
            FROM crypto_meta
            ORDER BY rank ASC
        ''').fetchall()
    except Exception:
        return jsonify({'error': 'crypto tables not available'}), 503

    spark_cutoff = int(time.time() - 30 * 86400)
    try:
        spark_rows = c.execute(
            'SELECT id, date, close FROM crypto_prices WHERE date >= ? ORDER BY id, date',
            (spark_cutoff,)
        ).fetchall()
    except Exception:
        spark_rows = []

    sparklines = {}
    for r in spark_rows:
        sparklines.setdefault(r[0], []).append([r[1] * 1000, r[2]])

    result = []
    for r in rows:
        cid, name, rank, price, change_pct_24h, market_cap, volume_24h, updated_at = r
        result.append({
            'id':             cid,
            'name':           name,
            'rank':           rank,
            'price':          price,
            'change_pct_24h': change_pct_24h,
            'market_cap':     market_cap,
            'volume_24h':     volume_24h,
            'updated_at':     updated_at,
            'sparkline':      sparklines.get(cid, []),
        })
    return jsonify(result)


@app.route('/api/currencies')
def api_currencies():
    """FX currency pairs from currency_meta with 30-day sparklines."""
    c = stocks.cursor()
    try:
        rows = c.execute(
            'SELECT id, base, quote, group_name, price, change_pct_24h, updated_at '
            'FROM currency_meta ORDER BY group_name, id'
        ).fetchall()
    except Exception:
        return jsonify({'error': 'currency tables not available'}), 503

    spark_cutoff = int(time.time() - 30 * 86400)
    try:
        spark_rows = c.execute(
            'SELECT id, date, close FROM currency_prices WHERE date >= ? ORDER BY id, date',
            (spark_cutoff,)
        ).fetchall()
    except Exception:
        spark_rows = []

    sparklines = {}
    for r in spark_rows:
        sparklines.setdefault(r[0], []).append([r[1] * 1000, r[2]])

    result = []
    for r in rows:
        cid, base, quote, group_name, price, change_pct_24h, updated_at = r
        result.append({
            'id':             cid,
            'base':           base,
            'quote':          quote,
            'group_name':     group_name,
            'price':          price,
            'change_pct_24h': change_pct_24h,
            'updated_at':     updated_at,
            'sparkline':      sparklines.get(cid, []),
        })
    return jsonify(result)


@app.route('/api/currencies/<pair_id>')
def api_currency_detail(pair_id):
    """Full close history for one FX pair. Optional ?start=YYYYMMDD&end=YYYYMMDD."""
    pair_id = pair_id.strip().upper()
    c = stocks.cursor()
    try:
        meta = c.execute(
            'SELECT id, base, quote, group_name, price, change_pct_24h, updated_at FROM currency_meta WHERE id = ?',
            (pair_id,)
        ).fetchone()
        if not meta:
            return jsonify({'error': f'Unknown pair {pair_id!r}'}), 404
        start_ts = _parse_date_arg(request.args.get('start'), default_days_ago=365 * 100)
        end_ts   = _parse_date_arg(request.args.get('end'),   default_days_ago=0)
        rows = c.execute(
            'SELECT date, close FROM currency_prices WHERE id = ? AND date >= ? AND date <= ? ORDER BY date',
            (pair_id, start_ts, end_ts)
        ).fetchall()
    except Exception:
        return jsonify({'error': 'currency tables not available'}), 503

    cid, base, quote, group_name, price, change_pct_24h, updated_at = meta
    prices = [[r[0] * 1000, r[1]] for r in rows]
    closes = [r[1] for r in rows if r[1] is not None]
    return jsonify({
        'id':             cid,
        'base':           base,
        'quote':          quote,
        'group_name':     group_name,
        'price':          price,
        'change_pct_24h': change_pct_24h,
        'updated_at':     updated_at,
        'prices':         prices,
        'high_52w':       max(closes[-365:]) if len(closes) >= 1 else None,
        'low_52w':        min(closes[-365:]) if len(closes) >= 1 else None,
    })


@app.route('/api/crypto/<crypto_id>')
def api_crypto_detail(crypto_id):
    """OHLCV history for one crypto. Optional ?start=YYYYMMDD&end=YYYYMMDD."""
    crypto_id = crypto_id.strip().upper()
    c = stocks.cursor()
    try:
        meta = c.execute(
            'SELECT id, name, yf_symbol, rank, price, change_pct_24h, market_cap, volume_24h FROM crypto_meta WHERE id = ?',
            (crypto_id,)
        ).fetchone()
        if not meta:
            return jsonify({'error': f'Unknown crypto {crypto_id!r}'}), 404
        start_ts = _parse_date_arg(request.args.get('start'), default_days_ago=365 * 100)
        end_ts   = _parse_date_arg(request.args.get('end'),   default_days_ago=0)
        rows = c.execute(
            'SELECT date, open, high, low, close, volume FROM crypto_prices WHERE id = ? AND date >= ? AND date <= ? ORDER BY date',
            (crypto_id, start_ts, end_ts)
        ).fetchall()
    except Exception as e:
        return jsonify({'error': 'crypto tables not available'}), 503

    cid, name, yf_symbol, rank, price, change_pct_24h, market_cap, volume_24h = meta
    return jsonify({
        'id':             cid,
        'name':           name,
        'yf_symbol':      yf_symbol,
        'rank':           rank,
        'price':          price,
        'change_pct_24h': change_pct_24h,
        'market_cap':     market_cap,
        'volume_24h':     volume_24h,
        'prices':         [[r[0] * 1000, r[1], r[2], r[3], r[4], r[5]] for r in rows],
    })


def _parse_date_arg(val, default_days_ago: int) -> int:
    """Parse YYYYMMDD query param to Unix timestamp. Falls back to now - default_days_ago."""
    if val:
        try:
            return int(datetime.datetime.strptime(val, '%Y%m%d').replace(tzinfo=datetime.timezone.utc).timestamp())
        except ValueError:
            pass
    return int(time.time() - default_days_ago * 86400)


def _compute_multi_year_metrics(c):
    """Compute per-symbol multi-year derived metrics from financials_annual.
    Returns dict: symbol -> {rev_cagr_3yr, rev_cagr_5yr, fcf_margin_3yr, roe_avg_3yr}
    """
    try:
        fin_rows = c.execute('''
            SELECT symbol, fiscal_year_end, total_revenue, net_income,
                   free_cashflow, stockholders_equity
            FROM financials_annual
            WHERE total_revenue IS NOT NULL
            ORDER BY symbol, fiscal_year_end
        ''').fetchall()
    except Exception:
        return {}

    from collections import defaultdict
    by_sym = defaultdict(list)
    for sym, fy, rev, ni, fcf, eq in fin_rows:
        by_sym[sym].append((fy, rev, ni, fcf, eq))

    def _cagr(v_new, v_old, n_years):
        if v_new and v_old and v_old > 0 and v_new > 0 and n_years > 0:
            return (v_new / v_old) ** (1.0 / n_years) - 1
        return None

    def _avg(vals):
        vals = [v for v in vals if v is not None]
        return sum(vals) / len(vals) if vals else None

    derived = {}
    for sym, rows in by_sym.items():
        # rows sorted ascending by fiscal_year_end
        latest = rows[-1]
        rev_latest = latest[1]

        # 3yr CAGR: latest vs row 3 positions back
        rev_cagr_3yr = None
        if len(rows) >= 3 and rows[-3][1]:
            n3_row = rows[-3]
            n_yrs = (datetime.date.fromisoformat(latest[0]) -
                     datetime.date.fromisoformat(n3_row[0])).days / 365.25
            rev_cagr_3yr = _cagr(rev_latest, n3_row[1], n_yrs)

        # 5yr CAGR: latest vs oldest available with non-null revenue (minimum ~2.5 year span)
        rev_cagr_5yr = None
        if len(rows) >= 4:
            # Iterate oldest→newest to find the earliest row with revenue
            for old_row in rows[:-1]:
                if old_row[1]:
                    n_yrs = (datetime.date.fromisoformat(latest[0]) -
                             datetime.date.fromisoformat(old_row[0])).days / 365.25
                    if n_yrs >= 2.5:
                        rev_cagr_5yr = _cagr(rev_latest, old_row[1], n_yrs)
                    break

        # FCF margin avg over last 3 years with revenue
        last3 = rows[-3:]
        fcf_margins = [fcf / rev for _, rev, _, fcf, _ in last3
                       if rev and fcf is not None and rev != 0]
        fcf_margin_3yr = _avg(fcf_margins)

        # ROE avg over last 3 years (net_income / stockholders_equity)
        roe_vals = [ni / eq for _, _, ni, _, eq in last3
                    if ni is not None and eq and eq != 0]
        roe_avg_3yr = _avg(roe_vals)

        derived[sym] = {
            'rev_cagr_3yr':   rev_cagr_3yr,
            'rev_cagr_5yr':   rev_cagr_5yr,
            'fcf_margin_3yr': fcf_margin_3yr,
            'roe_avg_3yr':    roe_avg_3yr,
        }
    return derived


@app.route('/api/fundamentals/all')
def api_fundamentals_all():
    """All current symbols with key fundamentals columns, sorted by market cap desc. Used by screener."""
    c = stocks.cursor()
    try:
        rows = c.execute('''
            SELECT f.symbol, s.name, s.industry,
                   f.market_cap, f.trailing_pe, f.forward_pe, f.price_to_book,
                   f.enterprise_to_ebitda, f.profit_margins, f.return_on_equity,
                   f.return_on_assets, f.revenue_growth, f.earnings_growth,
                   f.dividend_yield, f.five_year_avg_div_yield, f.payout_ratio, f.debt_to_equity,
                   f.current_ratio, f.beta, f.week52_change,
                   f.recommendation_key, f.analyst_count,
                   f.target_mean_price, f.target_low_price, f.target_high_price,
                   f.eps_trailing, f.eps_forward, f.total_revenue, f.ebitda,
                   f.net_income, f.total_cash, f.total_debt, f.free_cashflow,
                   f.shares_outstanding, f.held_pct_insiders, f.held_pct_institutions,
                   f.fetched_at
            FROM fundamentals f
            JOIN symbols s ON f.symbol = s.symbol
            WHERE s.current = 1
              AND f.date = (SELECT MAX(f2.date) FROM fundamentals f2 WHERE f2.symbol = f.symbol)
            ORDER BY f.market_cap DESC
        ''').fetchall()
    except Exception as e:
        app.logger.warning('api_fundamentals_all: %s', e)
        return jsonify([])

    derived = _compute_multi_year_metrics(c)

    cols = [
        'symbol','name','industry','market_cap','trailing_pe','forward_pe','price_to_book',
        'enterprise_to_ebitda','profit_margins','return_on_equity','return_on_assets',
        'revenue_growth','earnings_growth','dividend_yield','five_year_avg_div_yield','payout_ratio','debt_to_equity',
        'current_ratio','beta','week52_change','recommendation_key','analyst_count',
        'target_mean_price','target_low_price','target_high_price',
        'eps_trailing','eps_forward','total_revenue','ebitda','net_income',
        'total_cash','total_debt','free_cashflow',
        'shares_outstanding','held_pct_insiders','held_pct_institutions','fetched_at',
    ]
    result = []
    for r in rows:
        d = dict(zip(cols, r))
        sym_derived = derived.get(d['symbol'], {})
        d['rev_cagr_3yr']   = sym_derived.get('rev_cagr_3yr')
        d['rev_cagr_5yr']   = sym_derived.get('rev_cagr_5yr')
        d['fcf_margin_3yr'] = sym_derived.get('fcf_margin_3yr')
        d['roe_avg_3yr']    = sym_derived.get('roe_avg_3yr')
        result.append(d)
    return jsonify(result)


def _serve_html(filename):
    """Serve an HTML file, injecting FRONTEND_URL as a JS global."""
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), filename)
    with open(path) as f:
        content = f.read()
    inject = f'<script>window.FRONTEND_URL = {json.dumps(FRONTEND_URL)};</script>\n'
    content = content.replace('</head>', inject + '</head>', 1)
    return Response(content, mimetype='text/html')


@app.route('/signals')
def signals_page():
    return _serve_html('signals.html')

@app.route('/portfolio')
def portfolio_page():
    return _serve_html('portfolio.html')

@app.route('/api/analysis/portfolio')
def api_analysis_portfolio():
    data = _load_analysis_file('portfolio_backtest.json')
    if data is None:
        return jsonify({'error': 'No portfolio backtest results available'}), 404
    return jsonify(data)


## Analysis endpoints (serve pre-computed results from analysis/results/)

ANALYSIS_RESULTS_DIR = os.environ.get('ANALYSIS_RESULTS_DIR', '../analysis/results')


def _load_analysis_file(filename: str):
    """Load a JSON file from the analysis results directory."""
    path = os.path.join(ANALYSIS_RESULTS_DIR, filename)
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return json.load(f)


@app.route('/api/analysis/signals')
def api_analysis_signals():
    """Signal rankings. ?signal=short_trend&industry=Gold&top=50"""
    signal_name = request.args.get('signal', 'short_trend')
    industry_filter = request.args.get('industry', '').strip()
    top_n = min(int(request.args.get('top', 50)), 500)

    data = _load_analysis_file(f'predictions_{signal_name}.json')
    if data is None:
        # Try generic signal file
        data = _load_analysis_file(f'signal_{signal_name}.json')
    if data is None:
        return jsonify({'error': f'No results for signal: {signal_name}'}), 404

    predictions = data.get('predictions') or data.get('scores', [])
    if industry_filter:
        predictions = [p for p in predictions if industry_filter.lower() in p.get('industry', '').lower()]
    predictions = predictions[:top_n]

    return jsonify({
        'signal': signal_name,
        'generated_at': data.get('generated_at'),
        'n_total': data.get('n_symbols', len(predictions)),
        'results': predictions,
    })


@app.route('/api/analysis/signal/<symbol>')
def api_analysis_signal_symbol(symbol):
    """Per-symbol signal scores across all signals."""
    symbol = symbol.strip().upper()
    result = {'symbol': symbol, 'signals': {}}

    for fname in os.listdir(ANALYSIS_RESULTS_DIR) if os.path.isdir(ANALYSIS_RESULTS_DIR) else []:
        if not (fname.startswith('predictions_') and fname.endswith('.json')):
            continue
        data = _load_analysis_file(fname)
        if not data:
            continue
        predictions = data.get('predictions', [])
        match = next((p for p in predictions if p.get('symbol') == symbol), None)
        if match:
            signal_name = data.get('signal', fname)
            result['signals'][signal_name] = {
                'score': match.get('score'),
                'generated_at': data.get('generated_at'),
            }

    return jsonify(result)


@app.route('/api/analysis/backtest')
def api_analysis_backtest():
    """Latest backtest reports for all signals."""
    reports = {}
    if not os.path.isdir(ANALYSIS_RESULTS_DIR):
        return jsonify({'error': 'No results directory'}), 404

    for fname in os.listdir(ANALYSIS_RESULTS_DIR):
        if fname.startswith('backtest_') and fname.endswith('.json'):
            data = _load_analysis_file(fname)
            if data:
                signal_name = data.get('signal_name', fname)
                reports[signal_name] = data

    if not reports:
        return jsonify({'error': 'No backtest results available'}), 404

    return jsonify(reports)


## Strategy rulebook backtests (analysis/cli/run_strategy_backtest.py and
## run_strategy_robustness.py). Periods: dev 2019-2023, secondary 2000-2018,
## holdout 2024 on (run once). Files are cached in memory by mtime; NaN and
## inf become null so browsers can parse the JSON.

STRATEGY_PERIODS = {
    'dev': {'label': 'Development 2019–2023', 'benchmark': 'XJOA'},
    'secondary': {'label': 'Secondary 2000–2018', 'benchmark': 'XAO + 4%/yr'},
    'holdout': {'label': 'Hold-out 2024 on', 'benchmark': 'XJOA'},
}
_strategy_cache = {}


def _clean_json(v):
    """Replace NaN/inf with None, recursively."""
    if isinstance(v, float):
        return None if (math.isnan(v) or math.isinf(v)) else v
    if isinstance(v, dict):
        return {k: _clean_json(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_clean_json(x) for x in v]
    return v


def _strategy_file(filename, parse):
    """Parsed (and NaN-cleaned) results file, or None if missing; cached by mtime."""
    path = os.path.join(ANALYSIS_RESULTS_DIR, filename)
    try:
        mtime = os.path.getmtime(path)
    except OSError:
        return None
    hit = _strategy_cache.get(path)
    if hit and hit[0] == mtime:
        return hit[1]
    with open(path, newline='') as f:
        data = _clean_json(parse(f))
    _strategy_cache[path] = (mtime, data)
    return data


def _strategy_csv(f):
    import csv
    rows = list(csv.reader(f))
    return {'header': rows[0], 'rows': rows[1:]} if rows else {'header': [], 'rows': []}


def _strategy_period():
    period = request.args.get('period', 'dev')
    if period not in STRATEGY_PERIODS:
        abort(400, description=f'period must be one of {", ".join(STRATEGY_PERIODS)}')
    return period


def _to_float(s):
    try:
        v = float(s)
    except (TypeError, ValueError):
        return None
    return None if (math.isnan(v) or math.isinf(v)) else v


@app.route('/api/analysis/strategy-backtest')
def api_strategy_backtest():
    """Summary of every period's runs (metrics, criteria, exit reasons), the
    hold-out log, and which robustness/trace files exist."""
    periods = {}
    for p, meta in STRATEGY_PERIODS.items():
        bt = _strategy_file(f'strategy_backtest_{p}.json', json.load)
        if bt is None:
            continue
        periods[p] = {**meta, 'panel': bt.get('panel'), 'runs': bt.get('runs', {}),
                      'robustness': os.path.exists(os.path.join(ANALYSIS_RESULTS_DIR, f'strategy_robustness_{p}.json')),
                      'traces': os.path.exists(os.path.join(ANALYSIS_RESULTS_DIR, f'strategy_traces_{p}.json'))}
    if not periods:
        return jsonify({'error': 'No strategy backtest results available'}), 404
    return jsonify({'periods': periods,
                    'holdout_log': _strategy_file('strategy_holdout_log.json', json.load) or []})


@app.route('/api/analysis/strategy-backtest/equity')
def api_strategy_backtest_equity():
    """Daily equity per run plus the benchmark: {dates, series: {name: [..]}}."""
    period = _strategy_period()
    eq = _strategy_file(f'strategy_equity_{period}.csv', _strategy_csv)
    if eq is None:
        return jsonify({'error': f'No equity curves for {period}'}), 404
    names = eq['header'][1:]
    return jsonify({'dates': [r[0] for r in eq['rows']],
                    'series': {n: [_to_float(r[i + 1]) for r in eq['rows']] for i, n in enumerate(names)}})


@app.route('/api/analysis/strategy-backtest/trades')
def api_strategy_backtest_trades():
    """Taken trades of one run (?period=&run=m3:core), oldest first."""
    period = _strategy_period()
    run = request.args.get('run', '')
    tr = _strategy_file(f'strategy_trades_{period}.csv', _strategy_csv)
    if tr is None:
        return jsonify({'error': f'No trades for {period}'}), 404
    h = tr['header']
    text = {'symbol', 'signal_date', 'entry_date', 'exit_date', 'reason', 'run'}
    ri = h.index('run')
    out = [{k: (v if k in text else _to_float(v)) for k, v in zip(h, r)} for r in tr['rows'] if r[ri] == run]
    if not out:
        return jsonify({'error': f'No trades for run {run!r} in {period}'}), 404
    out.sort(key=lambda t: (t['entry_date'], t['symbol']))
    return jsonify(out)


@app.route('/api/analysis/strategy-backtest/trace')
def api_strategy_backtest_trace():
    """One trade day by day (?period=&run=&symbol=&signal_date=)."""
    period = _strategy_period()
    data = _strategy_file(f'strategy_traces_{period}.json', json.load)
    if data is None:
        return jsonify({'error': f'No traces for {period}'}), 404
    key = '|'.join([request.args.get('run', ''), request.args.get('symbol', '').upper(),
                    request.args.get('signal_date', '')])
    t = data['traces'].get(key)
    if t is None:
        return jsonify({'error': 'No such trade'}), 404
    return jsonify({'columns': data['columns'], **t})


@app.route('/api/analysis/strategy-robustness')
def api_strategy_robustness():
    """Parameter grid, variants, splits, random-entry controls and calendar
    years for a period (dev or secondary)."""
    period = _strategy_period()
    data = _strategy_file(f'strategy_robustness_{period}.json', json.load)
    if data is None:
        return jsonify({'error': f'No robustness results for {period}'}), 404
    return jsonify(data)


@app.route('/api/analysis/kronos-backtest')
def api_analysis_kronos_backtest():
    """Kronos portfolio backtest results."""
    data = _load_analysis_file('backtest_kronos.json')
    if data is None:
        return jsonify({'error': 'No Kronos backtest results available'}), 404
    return jsonify(data)


@app.route('/api/analysis/kronos-backtest/summary')
def api_analysis_kronos_backtest_summary():
    """IC summary of the Kronos backtest without per-date data (for page text)."""
    data = _load_analysis_file('backtest_kronos.json')
    if data is None:
        return jsonify({'error': 'No Kronos backtest results available'}), 404
    ic = dict(data.get('ic') or {})
    series = [p['ic'] for p in ic.pop('ic_series', []) if p.get('ic') is not None]
    dates = [r['date'] for r in data.get('dates', [])]
    return jsonify({
        **ic,
        'min_ic': min(series) if series else None,
        'max_ic': max(series) if series else None,
        'first_date': dates[0] if dates else None,
        'last_date': dates[-1] if dates else None,
        'generated_at': data.get('generated_at'),
        'params': data.get('params', {}),
        'portfolios': {k: {f: v.get(f) for f in ('mean_return', 'hit_rate', 'p_value', 'final_equity')}
                       for k, v in (data.get('portfolios') or {}).items() if v},
    })


@app.route('/api/analysis/kronos-history')
def api_analysis_kronos_history():
    """Historical Kronos prediction runs.
    ?run=<generated_at> → predictions for that run (top=N optional, default 500)
    No params → list of available runs with count.
    """
    run = request.args.get('run', '').strip()
    top_n = min(int(request.args.get('top', 500)), 5000)
    c = stocks.cursor()
    if not run:
        rows = c.execute('''SELECT generated_at, COUNT(*) as n
                            FROM kronos_predictions
                            GROUP BY generated_at
                            ORDER BY generated_at DESC''').fetchall()
        return jsonify({'runs': [{'generated_at': r[0], 'n_symbols': r[1]} for r in rows]})
    rows = c.execute('''SELECT symbol, score, date, name, industry
                        FROM kronos_predictions
                        WHERE generated_at = ?
                        ORDER BY score DESC
                        LIMIT ?''', (run, top_n)).fetchall()
    if not rows:
        return jsonify({'error': f'No predictions found for run: {run}'}), 404
    predictions = [{'symbol': r[0], 'score': r[1], 'date': r[2],
                    'name': r[3], 'industry': r[4]} for r in rows]
    return jsonify({'generated_at': run, 'n_symbols': len(predictions), 'predictions': predictions})


@app.route('/api/analysis/discovery')
def api_analysis_discovery():
    """Full IC sweep results — all (feature, lag) pairs."""
    import csv
    csv_path = os.path.join(ANALYSIS_RESULTS_DIR, 'ic_sweep_results.csv')
    if not os.path.exists(csv_path):
        return jsonify({'error': 'No IC sweep results available'}), 404

    rows = []
    with open(csv_path) as f:
        reader = csv.DictReader(f)
        for row in reader:
            rows.append({
                'feature': row.get('feature'),
                'lag': int(row.get('lag', 0)),
                'mean_ic': float(row.get('mean_ic', 0) or 0),
                'std_ic': float(row.get('std_ic', 0) or 0),
                'ic_ir': float(row.get('ic_ir', 0) or 0),
                't_stat': float(row.get('t_stat', 0) or 0),
                'p_value': float(row.get('p_value', 1) or 1),
                'n': int(float(row.get('n', 0) or 0)),
                'fdr_significant': row.get('fdr_significant', 'False') == 'True',
                'fdr_corrected_p': float(row.get('fdr_corrected_p', 1) or 1),
            })

    return jsonify({'results': rows, 'n': len(rows)})

@app.route('/api/analysis/warrants')
def api_analysis_warrants():
    """Current warrant recommendations ranked by composite signal score."""
    import json as _json
    path = os.path.join(ANALYSIS_RESULTS_DIR, 'predictions_warrants.json')
    if not os.path.exists(path):
        return jsonify({'error': 'No warrant predictions available', 'predictions': []}), 404

    with open(path) as f:
        data = _json.load(f)

    preds = data.get('predictions', [])

    # Optional query filters
    call_put  = request.args.get('call_put', '').upper()
    min_dte   = request.args.get('min_dte',  type=int, default=0)
    max_dte   = request.args.get('max_dte',  type=int, default=9999)
    top       = request.args.get('top',      type=int, default=0)

    if call_put in ('C', 'P'):
        preds = [p for p in preds if p.get('call_put') == call_put]
    preds = [p for p in preds if min_dte <= p.get('dte', 0) <= max_dte]
    if top > 0:
        preds = preds[:top]

    return jsonify({
        'generated_at':  data.get('generated_at'),
        'n_considered':  data.get('n_considered'),
        'n_recommended': len(preds),
        'predictions':   preds,
    })


@app.route('/discovery')
def discovery_page():
    return _serve_html('discovery.html')


# Correlations cache (loaded once, refreshed when file changes)
_correlations_cache = {'mtime': 0, 'rows': [], 'meta': {}}


def _load_correlations():
    """Load correlations.csv + meta.json, returning (rows, meta). Cached by mtime."""
    import csv
    csv_path  = os.path.join(ANALYSIS_RESULTS_DIR, 'correlations.csv')
    meta_path = os.path.join(ANALYSIS_RESULTS_DIR, 'correlations_meta.json')

    if not os.path.exists(csv_path):
        return [], {}

    mtime = os.path.getmtime(csv_path)
    if _correlations_cache['mtime'] == mtime:
        return _correlations_cache['rows'], _correlations_cache['meta']

    rows = []
    with open(csv_path) as f:
        for row in csv.DictReader(f):
            rows.append({
                'leader':          row['leader'],
                'follower':        row['follower'],
                'lag_days':        int(row['lag_days']),
                'direction':       row['direction'],
                'train_r':         float(row['train_r']),
                'backtest_r':      float(row['backtest_r']) if row.get('backtest_r') else None,
                'fdr_p':           float(row['fdr_p']),
                'stable':          row['stable'].lower() == 'true',
                'n_stable':        int(row['n_stable']),
                'market_adjusted': row['market_adjusted'].lower() == 'true',
            })

    meta = {}
    if os.path.exists(meta_path):
        with open(meta_path) as f:
            meta = json.load(f)

    _correlations_cache.update({'mtime': mtime, 'rows': rows, 'meta': meta})
    return rows, meta


@app.route('/api/analysis/correlations')
def api_analysis_correlations():
    """Lead-lag correlation pairs.

    Query params:
      leader=BHP   — filter by leading symbol
      follower=RIO — filter by following symbol
      min_r=0.20   — minimum |train_r|
      stable=1     — stable pairs only (significant in all 3 sub-periods)
      lag=5        — specific lag day
    """
    rows, meta = _load_correlations()
    if not rows and not meta:
        return jsonify({'error': 'No correlation results available'}), 404

    leader   = request.args.get('leader', '').strip().upper()
    follower = request.args.get('follower', '').strip().upper()
    min_r    = float(request.args.get('min_r', 0))
    stable   = request.args.get('stable', '0') == '1'
    lag      = request.args.get('lag')

    filtered = rows
    if leader:
        filtered = [r for r in filtered if r['leader'] == leader]
    if follower:
        filtered = [r for r in filtered if r['follower'] == follower]
    if min_r > 0:
        filtered = [r for r in filtered if abs(r['train_r']) >= min_r]
    if stable:
        filtered = [r for r in filtered if r['stable']]
    if lag:
        try:
            lag_int = int(lag)
            filtered = [r for r in filtered if r['lag_days'] == lag_int]
        except ValueError:
            pass

    return jsonify({'meta': meta, 'results': filtered})


# ---------------------------------------------------------------------------
# Industry correlations — SQLite-backed (per-industry pipeline results)
# ---------------------------------------------------------------------------

CORR_DB_PATH = os.path.join(ANALYSIS_RESULTS_DIR, 'correlations.db')


def _corr_db_conn():
    """Open correlations.db read-only. Caller must close."""
    conn = sqlite3.connect(CORR_DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA query_only = ON')
    return conn


@app.route('/api/analysis/correlations/industries')
def api_analysis_correlations_industries():
    """List all industries in correlation_runs with run metadata."""
    if not os.path.exists(CORR_DB_PATH):
        return jsonify({'error': 'No correlations database available'}), 404
    try:
        conn = _corr_db_conn()
        rows = conn.execute(
            """SELECT industry, run_at, n_symbols, n_pairs_tested,
                      n_significant, n_stable, train_start, train_end,
                      backtest_start, backtest_end, max_lag, min_r, elapsed_seconds
               FROM correlation_runs
               ORDER BY industry ASC"""
        ).fetchall()
        conn.close()
    except Exception as exc:
        return jsonify({'error': str(exc)}), 500
    return jsonify([dict(r) for r in rows])


@app.route('/api/analysis/correlations/db')
def api_analysis_correlations_db():
    """Filtered query on the correlations table.

    Query params:
      industry   — exact match
      leader     — exact match (uppercased)
      follower   — exact match (uppercased)
      min_r      — minimum |train_r| (default 0)
      min_stable — minimum n_stable (0–5, default 0)
      lag_min    — minimum lag_days (default 1)
      lag_max    — maximum lag_days (default 20)
      direction  — 'positive' | 'negative' | '' (both)
      sort       — column name (default 'train_r')
      order      — 'asc' | 'desc' (default 'desc')
      limit      — max rows, capped at 5000 (default 500)
    """
    if not os.path.exists(CORR_DB_PATH):
        return jsonify({'error': 'No correlations database available'}), 404

    industry  = request.args.get('industry', '').strip()
    leader    = request.args.get('leader', '').strip().upper()
    follower  = request.args.get('follower', '').strip().upper()
    min_r     = abs(float(request.args.get('min_r', 0) or 0))
    min_stable = max(0, min(5, int(request.args.get('min_stable', 0) or 0)))
    lag_min   = max(1,   int(request.args.get('lag_min', 1)  or 1))
    lag_max   = min(100, int(request.args.get('lag_max', 20) or 20))
    direction = request.args.get('direction', '').strip().lower()
    sort_col  = request.args.get('sort', 'train_r').strip()
    order_dir = request.args.get('order', 'desc').strip().lower()
    limit     = min(5000, max(1, int(request.args.get('limit', 500) or 500)))

    _ALLOWED_SORT = {'leader', 'follower', 'lag_days', 'train_r', 'backtest_r',
                     'fdr_p', 'n_stable', 'recency_score', 'stability', 'industry'}
    if sort_col not in _ALLOWED_SORT:
        sort_col = 'train_r'
    if order_dir not in ('asc', 'desc'):
        order_dir = 'desc'

    clauses = ['lag_days >= ?', 'lag_days <= ?']
    params  = [lag_min, lag_max]

    if industry:
        clauses.append('industry = ?');  params.append(industry)
    if leader:
        clauses.append('leader = ?');    params.append(leader)
    if follower:
        clauses.append('follower = ?');  params.append(follower)
    if min_r > 0:
        # Avoid ABS() so idx_corr_ind_r composite index can be used
        clauses.append('(train_r >= ? OR train_r <= ?)'); params.extend([min_r, -min_r])
    if min_stable > 0:
        clauses.append('n_stable >= ?'); params.append(min_stable)
    if direction == 'positive':
        clauses.append('train_r > 0 AND (backtest_r > 0 OR backtest_r IS NULL)')
    elif direction == 'negative':
        clauses.append('train_r < 0 AND (backtest_r < 0 OR backtest_r IS NULL)')

    where_sql = ' AND '.join(clauses)
    if sort_col == 'train_r':
        order_expr = f'ABS(train_r) {order_dir}'
    elif sort_col == 'stability':
        order_expr = f'n_stable {order_dir}, recency_score {order_dir}'
    else:
        order_expr = f'{sort_col} {order_dir}'
    sql = f"""
        SELECT leader, follower, industry, lag_days, direction,
               train_r, backtest_r, fdr_p, stability, n_stable, recency_score,
               market_adjusted, run_at
        FROM correlations
        WHERE {where_sql}
        ORDER BY {order_expr}
        LIMIT ?
    """
    params.append(limit)

    try:
        conn = _corr_db_conn()
        rows = conn.execute(sql, params).fetchall()
        conn.close()
    except Exception as exc:
        return jsonify({'error': str(exc)}), 500

    return jsonify({
        'n': len(rows),
        'results': [{
            'leader':          r['leader'],
            'follower':        r['follower'],
            'industry':        r['industry'],
            'lag_days':        r['lag_days'],
            'direction':       r['direction'],
            'train_r':         r['train_r'],
            'backtest_r':      r['backtest_r'],
            'fdr_p':           r['fdr_p'],
            'stability':       r['stability'],
            'n_stable':        r['n_stable'],
            'recency_score':   r['recency_score'],
            'market_adjusted': bool(r['market_adjusted']),
            'run_at':          r['run_at'],
        } for r in rows],
    })


# ---------------------------------------------------------------------------
# EOFY tax-loss/gain correlation — per-stock Q1-3 vs Q4 return correlation
# ---------------------------------------------------------------------------

EOFY_DB_PATH = os.path.join(ANALYSIS_RESULTS_DIR, 'eofy_correlation.db')


def _eofy_db_conn():
    """Open eofy_correlation.db read-only. Caller must close."""
    conn = sqlite3.connect(EOFY_DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA query_only = ON')
    return conn


@app.route('/api/analysis/eofy-correlations/industries')
def api_analysis_eofy_correlations_industries():
    """List industries present in eofy_correlation, with per-industry counts."""
    if not os.path.exists(EOFY_DB_PATH):
        return jsonify({'error': 'No EOFY correlation database available'}), 404
    try:
        conn = _eofy_db_conn()
        rows = conn.execute(
            """SELECT industry, COUNT(*) AS n_stocks,
                      SUM(CASE WHEN fdr_p < 0.05 THEN 1 ELSE 0 END) AS n_significant,
                      MAX(run_at) AS run_at
               FROM eofy_correlation
               GROUP BY industry
               ORDER BY industry ASC"""
        ).fetchall()
        conn.close()
    except Exception as exc:
        return jsonify({'error': str(exc)}), 500
    return jsonify([dict(r) for r in rows])


@app.route('/api/analysis/eofy-correlations')
def api_analysis_eofy_correlations():
    """Filtered query on the eofy_correlation table.

    Query params:
      industry     — exact match
      mcap_min     — minimum market cap (raw dollars)
      mcap_max     — maximum market cap (raw dollars)
      min_r        — minimum |r| (default 0)
      min_n_years  — minimum included FYs (default 0)
      max_fdr_p    — maximum fdr_p (default 1.0, i.e. no filter)
      direction    — 'positive' | 'negative' | '' (both)
      sort         — 'r' | 'fdr_p' | 'n_years' | 'symbol' | 'industry' (default 'r')
      order        — 'asc' | 'desc' (default 'desc')
      limit        — max rows, capped at 5000 (default 500)
    """
    if not os.path.exists(EOFY_DB_PATH):
        return jsonify({'error': 'No EOFY correlation database available'}), 404

    industry    = request.args.get('industry', '').strip()
    mcap_min    = request.args.get('mcap_min', '').strip()
    mcap_max    = request.args.get('mcap_max', '').strip()
    min_r       = abs(float(request.args.get('min_r', 0) or 0))
    min_n_years = max(0, int(request.args.get('min_n_years', 0) or 0))
    max_fdr_p   = float(request.args.get('max_fdr_p', 1.0) or 1.0)
    direction   = request.args.get('direction', '').strip().lower()
    sort_col    = request.args.get('sort', 'r').strip()
    order_dir   = request.args.get('order', 'desc').strip().lower()
    limit       = min(5000, max(1, int(request.args.get('limit', 500) or 500)))

    _ALLOWED_SORT = {'r', 'fdr_p', 'n_years', 'symbol', 'industry'}
    if sort_col not in _ALLOWED_SORT:
        sort_col = 'r'
    if order_dir not in ('asc', 'desc'):
        order_dir = 'desc'

    clauses = []
    params  = []

    if industry:
        clauses.append('industry = ?'); params.append(industry)
    if mcap_min:
        clauses.append('market_cap >= ?'); params.append(float(mcap_min))
    if mcap_max:
        clauses.append('market_cap <= ?'); params.append(float(mcap_max))
    if min_r > 0:
        clauses.append('(r >= ? OR r <= ?)'); params.extend([min_r, -min_r])
    if min_n_years > 0:
        clauses.append('n_years >= ?'); params.append(min_n_years)
    if direction in ('positive', 'negative'):
        clauses.append('direction = ?'); params.append(direction)
    clauses.append('fdr_p <= ?'); params.append(max_fdr_p)

    where_sql = ' AND '.join(clauses)
    order_expr = f'ABS(r) {order_dir}' if sort_col == 'r' else f'{sort_col} {order_dir}'
    sql = f"""
        SELECT symbol, industry, n_years, r, p_value, fdr_p, direction,
               mean_q13_return, mean_q4_return, std_q13_return, std_q4_return,
               first_fy, last_fy, market_cap, n_outliers_excluded, run_at
        FROM eofy_correlation
        WHERE {where_sql}
        ORDER BY {order_expr}
        LIMIT ?
    """
    params.append(limit)

    try:
        conn = _eofy_db_conn()
        rows = conn.execute(sql, params).fetchall()
        conn.close()
    except Exception as exc:
        return jsonify({'error': str(exc)}), 500

    return jsonify({
        'n': len(rows),
        'results': [dict(r) for r in rows],
    })


@app.route('/api/analysis/eofy-correlations/<symbol>')
def api_analysis_eofy_correlations_symbol(symbol):
    """Per-symbol FY-by-FY detail with a fitted OLS regression line."""
    if not os.path.exists(EOFY_DB_PATH):
        return jsonify({'error': 'No EOFY correlation database available'}), 404
    symbol = symbol.strip().upper()
    try:
        conn = _eofy_db_conn()
        row = conn.execute(
            """SELECT symbol, industry, n_years, r, p_value, fdr_p, direction,
                      mean_q13_return, mean_q4_return, std_q13_return, std_q4_return,
                      first_fy, last_fy, market_cap, n_outliers_excluded, fy_detail_json, run_at
               FROM eofy_correlation WHERE symbol = ?""",
            (symbol,)
        ).fetchone()
        conn.close()
    except Exception as exc:
        return jsonify({'error': str(exc)}), 500

    if row is None:
        return jsonify({'error': f'No EOFY correlation data for {symbol}'}), 404

    fy_detail = json.loads(row['fy_detail_json'])
    included = [d for d in fy_detail if not d['excluded']]

    slope = intercept = None
    if len(included) >= 2:
        xs = [d['q13_return'] for d in included]
        ys = [d['q4_return'] for d in included]
        n = len(xs)
        mean_x = sum(xs) / n
        mean_y = sum(ys) / n
        var_x = sum((x - mean_x) ** 2 for x in xs)
        if var_x > 0:
            cov_xy = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys))
            slope = cov_xy / var_x
            intercept = mean_y - slope * mean_x

    return jsonify({
        'symbol':          row['symbol'],
        'industry':        row['industry'],
        'n_years':         row['n_years'],
        'r':               row['r'],
        'p_value':         row['p_value'],
        'fdr_p':           row['fdr_p'],
        'direction':       row['direction'],
        'mean_q13_return': row['mean_q13_return'],
        'mean_q4_return':  row['mean_q4_return'],
        'std_q13_return':  row['std_q13_return'],
        'std_q4_return':   row['std_q4_return'],
        'first_fy':        row['first_fy'],
        'last_fy':         row['last_fy'],
        'market_cap':      row['market_cap'],
        'n_outliers_excluded': row['n_outliers_excluded'],
        'run_at':          row['run_at'],
        'slope':           slope,
        'intercept':       intercept,
        'fy_detail':       fy_detail,
    })


@app.route('/api/analysis/eofy-correlations/windows')
def api_analysis_eofy_correlations_windows():
    """List the sub-window definitions (day57-70 / day71-91) with run stats."""
    if not os.path.exists(EOFY_DB_PATH):
        return jsonify({'error': 'No EOFY correlation database available'}), 404
    try:
        conn = _eofy_db_conn()
        rows = conn.execute(
            """SELECT window, label, start_day, end_day, n_tested, n_significant, run_at
               FROM eofy_window_definitions ORDER BY window ASC"""
        ).fetchall()
        conn.close()
    except sqlite3.OperationalError:
        return jsonify([])
    except Exception as exc:
        return jsonify({'error': str(exc)}), 500
    return jsonify([dict(r) for r in rows])


@app.route('/api/analysis/eofy-correlations/window/<window>')
def api_analysis_eofy_correlations_window(window):
    """Filtered query on eofy_window_correlation for one window ('A' or 'B').

    Same query params as /api/analysis/eofy-correlations.
    """
    window = window.strip().upper()
    if window not in ('A', 'B', 'C'):
        return jsonify({'error': "window must be 'A', 'B', or 'C'"}), 400
    if not os.path.exists(EOFY_DB_PATH):
        return jsonify({'error': 'No EOFY correlation database available'}), 404

    industry    = request.args.get('industry', '').strip()
    mcap_min    = request.args.get('mcap_min', '').strip()
    mcap_max    = request.args.get('mcap_max', '').strip()
    min_r       = abs(float(request.args.get('min_r', 0) or 0))
    min_n_years = max(0, int(request.args.get('min_n_years', 0) or 0))
    max_fdr_p   = float(request.args.get('max_fdr_p', 1.0) or 1.0)
    direction   = request.args.get('direction', '').strip().lower()
    sort_col    = request.args.get('sort', 'r').strip()
    order_dir   = request.args.get('order', 'desc').strip().lower()
    limit       = min(5000, max(1, int(request.args.get('limit', 500) or 500)))

    _ALLOWED_SORT = {'r', 'fdr_p', 'n_years', 'symbol', 'industry'}
    if sort_col not in _ALLOWED_SORT:
        sort_col = 'r'
    if order_dir not in ('asc', 'desc'):
        order_dir = 'desc'

    clauses = ['window = ?']
    params  = [window]

    if industry:
        clauses.append('industry = ?'); params.append(industry)
    if mcap_min:
        clauses.append('market_cap >= ?'); params.append(float(mcap_min))
    if mcap_max:
        clauses.append('market_cap <= ?'); params.append(float(mcap_max))
    if min_r > 0:
        clauses.append('(r >= ? OR r <= ?)'); params.extend([min_r, -min_r])
    if min_n_years > 0:
        clauses.append('n_years >= ?'); params.append(min_n_years)
    if direction in ('positive', 'negative'):
        clauses.append('direction = ?'); params.append(direction)
    clauses.append('fdr_p <= ?'); params.append(max_fdr_p)

    where_sql = ' AND '.join(clauses)
    order_expr = f'ABS(r) {order_dir}' if sort_col == 'r' else f'{sort_col} {order_dir}'
    sql = f"""
        SELECT symbol, industry, n_years, r, p_value, fdr_p, direction,
               mean_q13_return, mean_window_return, std_q13_return, std_window_return,
               first_fy, last_fy, market_cap, n_outliers_excluded, run_at
        FROM eofy_window_correlation
        WHERE {where_sql}
        ORDER BY {order_expr}
        LIMIT ?
    """
    params.append(limit)

    try:
        conn = _eofy_db_conn()
        rows = conn.execute(sql, params).fetchall()
        conn.close()
    except sqlite3.OperationalError as exc:
        return jsonify({'error': str(exc)}), 404
    except Exception as exc:
        return jsonify({'error': str(exc)}), 500

    return jsonify({
        'n': len(rows),
        'results': [dict(r) for r in rows],
    })


@app.route('/api/analysis/eofy-correlations/window/<window>/<symbol>')
def api_analysis_eofy_correlations_window_symbol(window, symbol):
    """Per-symbol FY-by-FY detail (Q1-3 vs sub-window return) with OLS fit."""
    window = window.strip().upper()
    if window not in ('A', 'B', 'C'):
        return jsonify({'error': "window must be 'A', 'B', or 'C'"}), 400
    if not os.path.exists(EOFY_DB_PATH):
        return jsonify({'error': 'No EOFY correlation database available'}), 404
    symbol = symbol.strip().upper()
    try:
        conn = _eofy_db_conn()
        row = conn.execute(
            """SELECT symbol, industry, n_years, r, p_value, fdr_p, direction,
                      mean_q13_return, mean_window_return, std_q13_return, std_window_return,
                      first_fy, last_fy, market_cap, n_outliers_excluded, fy_detail_json, run_at
               FROM eofy_window_correlation WHERE symbol = ? AND window = ?""",
            (symbol, window)
        ).fetchone()
        conn.close()
    except sqlite3.OperationalError as exc:
        return jsonify({'error': str(exc)}), 404
    except Exception as exc:
        return jsonify({'error': str(exc)}), 500

    if row is None:
        return jsonify({'error': f'No EOFY window-{window} data for {symbol}'}), 404

    fy_detail = json.loads(row['fy_detail_json'])

    slope = intercept = None
    if len(fy_detail) >= 2:
        xs = [d['q13_return'] for d in fy_detail]
        ys = [d['window_return'] for d in fy_detail]
        n = len(xs)
        mean_x = sum(xs) / n
        mean_y = sum(ys) / n
        var_x = sum((x - mean_x) ** 2 for x in xs)
        if var_x > 0:
            cov_xy = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys))
            slope = cov_xy / var_x
            intercept = mean_y - slope * mean_x

    return jsonify({
        'symbol':          row['symbol'],
        'window':          window,
        'industry':        row['industry'],
        'n_years':         row['n_years'],
        'r':               row['r'],
        'p_value':         row['p_value'],
        'fdr_p':           row['fdr_p'],
        'direction':       row['direction'],
        'mean_q13_return':    row['mean_q13_return'],
        'mean_window_return': row['mean_window_return'],
        'std_q13_return':     row['std_q13_return'],
        'std_window_return':  row['std_window_return'],
        'first_fy':        row['first_fy'],
        'last_fy':         row['last_fy'],
        'market_cap':      row['market_cap'],
        'n_outliers_excluded': row['n_outliers_excluded'],
        'run_at':          row['run_at'],
        'slope':           slope,
        'intercept':       intercept,
        'fy_detail':       fy_detail,
    })


ANNOUNCEMENT_CORR_DB_PATH = os.path.join(ANALYSIS_RESULTS_DIR, 'announcement_correlation.db')


def _annc_db_conn():
    """Open announcement_correlation.db read-only. Caller must close."""
    conn = sqlite3.connect(ANNOUNCEMENT_CORR_DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA query_only = ON')
    return conn


@app.route('/api/analysis/announcement-correlations')
def api_analysis_announcement_correlations():
    """Filtered query on the announcement_correlation table.

    Query params:
      type             — exact match
      horizon          — 1 | 5 | 20 | 60
      price_sensitive  — '0' | '1' | 'both' (default: no filter, all three)
      min_n            — minimum sample size (default 0)
      max_fdr_p        — maximum fdr_p (default 1.0, i.e. no filter; only
                         meaningful for price_sensitive='both' rows, which
                         are the only ones FDR-corrected)
      sort             — 'type' | 'horizon' | 'mean_excess' | 'hit_rate' | 'n' | 'fdr_p' (default 'type')
      order            — 'asc' | 'desc' (default 'asc')
      limit            — max rows, capped at 5000 (default 500)
    """
    if not os.path.exists(ANNOUNCEMENT_CORR_DB_PATH):
        return jsonify({'error': 'No announcement correlation database available'}), 404

    type_     = request.args.get('type', '').strip()
    horizon   = request.args.get('horizon', '').strip()
    price_sensitive = request.args.get('price_sensitive', '').strip()
    min_n     = max(0, int(request.args.get('min_n', 0) or 0))
    max_fdr_p = float(request.args.get('max_fdr_p', 1.0) or 1.0)
    sort_col  = request.args.get('sort', 'type').strip()
    order_dir = request.args.get('order', 'asc').strip().lower()
    limit     = min(5000, max(1, int(request.args.get('limit', 500) or 500)))

    _ALLOWED_SORT = {'type', 'horizon', 'mean_excess', 'hit_rate', 'n', 'fdr_p'}
    if sort_col not in _ALLOWED_SORT:
        sort_col = 'type'
    if order_dir not in ('asc', 'desc'):
        order_dir = 'asc'

    clauses = []
    params  = []

    if type_:
        clauses.append('type = ?'); params.append(type_)
    if horizon:
        clauses.append('horizon = ?'); params.append(int(horizon))
    if price_sensitive in ('0', '1', 'both'):
        clauses.append('price_sensitive = ?'); params.append(price_sensitive)
    if min_n > 0:
        clauses.append('n >= ?'); params.append(min_n)
    clauses.append('(fdr_p IS NULL OR fdr_p <= ?)'); params.append(max_fdr_p)

    where_sql = ' AND '.join(clauses) if clauses else '1=1'
    sql = f"""
        SELECT type, horizon, price_sensitive, n, mean_raw, mean_excess, median_excess,
               std_excess, hit_rate, t_stat, p_value, sign_test_p, fdr_p, display_cutoff, run_at
        FROM announcement_correlation
        WHERE {where_sql}
        ORDER BY {sort_col} {order_dir}
        LIMIT ?
    """
    params.append(limit)

    try:
        conn = _annc_db_conn()
        rows = conn.execute(sql, params).fetchall()
        conn.close()
    except Exception as exc:
        return jsonify({'error': str(exc)}), 500

    return jsonify({
        'n': len(rows),
        'results': [dict(r) for r in rows],
    })


@app.route('/api/analysis/announcement-correlations/meta')
def api_analysis_announcement_correlations_meta():
    """Latest run's event-count and exclusion-reason breakdown."""
    if not os.path.exists(ANNOUNCEMENT_CORR_DB_PATH):
        return jsonify({'error': 'No announcement correlation database available'}), 404
    try:
        conn = _annc_db_conn()
        row = conn.execute(
            """SELECT run_at, n_events_total, n_excluded_outside_range, n_excluded_no_valid_base,
                      n_excluded_corporate_event, n_excluded_outlier, n_type_other, elapsed_seconds
               FROM announcement_correlation_runs ORDER BY run_at DESC LIMIT 1"""
        ).fetchone()
        conn.close()
    except Exception as exc:
        return jsonify({'error': str(exc)}), 500
    if row is None:
        return jsonify({'error': 'No announcement correlation run recorded yet'}), 404
    return jsonify(dict(row))


@app.route('/api/analysis/announcement-correlations/<type_>/<int:horizon>')
def api_analysis_announcement_correlations_detail(type_, horizon):
    """Per-(type, horizon) rows across all price_sensitive values, plus a
    sample of underlying events for drill-down/hand-verification."""
    if not os.path.exists(ANNOUNCEMENT_CORR_DB_PATH):
        return jsonify({'error': 'No announcement correlation database available'}), 404
    try:
        conn = _annc_db_conn()
        cells = conn.execute(
            """SELECT type, horizon, price_sensitive, n, mean_raw, mean_excess, median_excess,
                      std_excess, hit_rate, t_stat, p_value, sign_test_p, fdr_p, display_cutoff, run_at
               FROM announcement_correlation WHERE type = ? AND horizon = ?
               ORDER BY price_sensitive ASC""",
            (type_, horizon)
        ).fetchall()
        raw_col, excess_col = f'raw_return_{horizon}', f'excess_return_{horizon}'
        events = conn.execute(
            f"""SELECT ids_id, ticker, price_sensitive, announced_at, t0_lag_days,
                       event_day_reaction, {raw_col} AS raw_return, {excess_col} AS excess_return
                FROM announcement_correlation_events
                WHERE type = ? AND {excess_col} IS NOT NULL
                ORDER BY ABS({excess_col}) DESC
                LIMIT 50""",
            (type_,)
        ).fetchall()
        conn.close()
    except sqlite3.OperationalError as exc:
        return jsonify({'error': str(exc)}), 404
    except Exception as exc:
        return jsonify({'error': str(exc)}), 500

    if not cells:
        return jsonify({'error': f'No data for type={type_} horizon={horizon}'}), 404

    return jsonify({
        'cells': [dict(r) for r in cells],
        'sample_events': [dict(r) for r in events],
    })


# ---------------------------------------------------------------------------
# Correlation backtests — parameterized, multi-config
# ---------------------------------------------------------------------------

BACKTEST_START_TS = 1740787200  # 2025-03-01 UTC


def _session_ds(ts):
    """'YYYY-MM-DD' trading day of an endofday/shorts timestamp. They are
    midnight in Brisbane or Sydney, 14:00 or 13:00 UTC the day before, so the
    plain UTC date is a day early (Monday's session read as Sunday)."""
    return datetime.datetime.fromtimestamp(ts + 12 * 3600, datetime.timezone.utc).strftime('%Y-%m-%d')

_BT_POSITION_SIZE = 1000
_BT_FEE_FLAT      = 6.0
_BT_FEE_PCT       = 0.0008   # 0.08%
_BT_START_BALANCE = 50000


def _bt_fee(trade_value):
    """Fee per leg: $6 flat or 0.08% of trade value, whichever is higher."""
    return max(_BT_FEE_FLAT, _BT_FEE_PCT * trade_value)

BACKTEST_CONFIGS = [
    {
        'id':          'v1',
        'name':        'Baseline',
        'description': 'All positive-direction pairs, no overlap constraint.',
        'params': {
            'min_train_r':    0.90,
            'min_backtest_r': 0.10,
            'min_lag_days':   1,
            'no_overlap':     False,
        },
    },
    {
        'id':          'v2',
        'name':        'Conservative',
        'description': 'Lag ≥ 3d, no overlapping follower positions, tighter r thresholds.',
        'params': {
            'min_train_r':      0.91,
            'min_backtest_r':   0.15,
            'min_lag_days':     3,
            'no_overlap':       True,
            'deduplicate_pairs': False,
        },
    },
    {
        'id':          'v3',
        'name':        'Conservative + Dedup',
        'description': 'As v2, but for each symbol pair {A,B} only the stronger train_r direction is kept.',
        'params': {
            'min_train_r':      0.91,
            'min_backtest_r':   0.15,
            'min_lag_days':     3,
            'no_overlap':       True,
            'deduplicate_pairs': True,
        },
    },
    {
        'id':          'v5',
        'name':        'Dedup, lag ≥ 3d, high backtest_r',
        'description': 'As v4 but lag ≥ 3d, train_r ≥ 0.85, backtest_r ≥ 0.40.',
        'params': {
            'min_train_r':       0.85,
            'min_backtest_r':    0.40,
            'min_lag_days':      3,
            'no_overlap':        True,
            'deduplicate_pairs': True,
        },
    },
    {
        'id':          'v4',
        'name':        'Dedup, lag ≥ 2d',
        'description': 'As v3 but lag ≥ 2d, train_r ≥ 0.94, backtest_r ≥ 0.20.',
        'params': {
            'min_train_r':       0.94,
            'min_backtest_r':    0.20,
            'min_lag_days':      2,
            'no_overlap':        True,
            'deduplicate_pairs': True,
        },
    },
    {
        'id':          'v6',
        'name':        'Sweep hot zone',
        'description': 'Best sweep combo: train_r ≥ 0.80, backtest_r ≥ 0.10, lag ≥ 15d, dedup + no overlap.',
        'params': {
            'min_train_r':       0.80,
            'min_backtest_r':    0.10,
            'min_lag_days':      15,
            'no_overlap':        True,
            'deduplicate_pairs': True,
        },
    },
    {
        'id':          'v7',
        'name':        'Hot zone — Materials + C&PS only',
        'description': 'v6 filtered to Materials and Commercial & Professional Services industries only.',
        'params': {
            'min_train_r':       0.80,
            'min_backtest_r':    0.10,
            'min_lag_days':      15,
            'no_overlap':        True,
            'deduplicate_pairs': True,
            'industries':        ['Materials', 'Commercial & Professional Services'],
        },
    },
    {
        'id':          'v8',
        'name':        'Two-pair core',
        'description': 'Most durable pairs from prior-year analysis: RIO→SBM (lag 15) and BXB→DOW (lag 17).',
        'params': {
            'min_train_r':       0.80,
            'min_backtest_r':    0.10,
            'min_lag_days':      15,
            'no_overlap':        True,
            'deduplicate_pairs': True,
            'symbol_pairs':      [['RIO', 'SBM'], ['BXB', 'DOW']],
        },
    },
]

_backtest_caches = {cfg['id']: {'result': None, 'date': None} for cfg in BACKTEST_CONFIGS}


def _run_backtest(cfg):
    """Compute virtual portfolio backtest for a given config."""
    params            = cfg['params']
    min_train_r       = params['min_train_r']
    min_backtest_r    = params['min_backtest_r']
    min_lag_days      = params.get('min_lag_days', 1)
    no_overlap        = params.get('no_overlap', False)
    deduplicate_pairs = params.get('deduplicate_pairs', False)
    industries   = params.get('industries')    # optional list of industry names
    symbol_pairs = params.get('symbol_pairs')  # optional [[leader, follower], ...] whitelist

    if not os.path.exists(CORR_DB_PATH):
        return None
    cconn = sqlite3.connect(CORR_DB_PATH, check_same_thread=False)
    sql = """SELECT leader, follower, lag_days, train_r, backtest_r
             FROM correlations
             WHERE direction = 'positive' AND train_r >= ? AND backtest_r > ? AND lag_days >= ?"""
    qparams = [min_train_r, min_backtest_r, min_lag_days]
    if industries:
        sql += f" AND industry IN ({','.join('?'*len(industries))})"
        qparams.extend(industries)
    pairs = cconn.execute(sql, qparams).fetchall()
    cconn.close()
    if symbol_pairs:
        allowed = {(a, b) for a, b in symbol_pairs}
        pairs = [p for p in pairs if (p[0], p[1]) in allowed]
    if not pairs:
        return None

    if deduplicate_pairs:
        # For each unordered symbol pair {A, B}, keep only the direction with higher |train_r|
        best = {}
        for p in pairs:
            key = tuple(sorted([p[0], p[1]]))
            if key not in best or abs(p[3]) > abs(best[key][3]):
                best[key] = p
        pairs = list(best.values())

    all_symbols = set()
    for leader, follower, *_ in pairs:
        all_symbols.add(leader)
        all_symbols.add(follower)

    sconn = sqlite3.connect(DATABASE, check_same_thread=False)
    placeholders = ','.join('?' * len(all_symbols))
    rows = sconn.execute(
        f"""SELECT symbol, date, open, close FROM endofday
            WHERE symbol IN ({placeholders}) AND date >= ?
            ORDER BY symbol, date ASC""",
        list(all_symbols) + [BACKTEST_START_TS]
    ).fetchall()
    sconn.close()

    eod = {}
    date_set = set()
    for symbol, ts, open_p, close_p in rows:
        ds = _session_ds(ts)
        eod.setdefault(symbol, {})[ds] = (open_p, close_p)
        date_set.add(ds)

    calendar = sorted(date_set)
    if len(calendar) < 2:
        return None

    transactions = []
    # follower -> sell_date of open position (only used when no_overlap=True)
    follower_busy_until = {}

    for i in range(1, len(calendar)):
        d      = calendar[i]
        d_prev = calendar[i - 1]

        for leader, follower, lag_days, train_r, backtest_r in pairs:
            if i + lag_days >= len(calendar):
                continue

            lc_today = eod.get(leader, {}).get(d)
            lc_prev  = eod.get(leader, {}).get(d_prev)
            if not lc_today or not lc_prev or lc_prev[1] == 0:
                continue

            leader_ret = (lc_today[1] - lc_prev[1]) / lc_prev[1]
            if leader_ret <= 0:
                continue

            buy_date  = calendar[i + 1]
            sell_date = calendar[i + lag_days]

            if no_overlap:
                if buy_date < follower_busy_until.get(follower, ''):
                    continue

            buy_data  = eod.get(follower, {}).get(buy_date)
            sell_data = eod.get(follower, {}).get(sell_date)
            if not buy_data or not sell_data:
                continue

            buy_price  = buy_data[0]   # open
            sell_price = sell_data[1]  # close
            if not buy_price or buy_price <= 0:
                continue

            # Shares: start assuming min (flat) fee, then verify actual fee fits
            shares = int((_BT_POSITION_SIZE - _BT_FEE_FLAT) / buy_price)
            buy_fee = _bt_fee(shares * buy_price)
            while shares > 0 and shares * buy_price + buy_fee > _BT_POSITION_SIZE:
                shares -= 1
                buy_fee = _bt_fee(shares * buy_price)
            if shares < 1:
                continue

            sell_fee = _bt_fee(shares * sell_price)
            cost     = shares * buy_price + buy_fee
            proceeds = shares * sell_price - sell_fee
            pnl      = proceeds - cost

            if no_overlap and sell_date > follower_busy_until.get(follower, ''):
                follower_busy_until[follower] = sell_date

            transactions.append({
                'signal_date': d,
                'buy_date':    buy_date,
                'sell_date':   sell_date,
                'leader':      leader,
                'follower':    follower,
                'lag_days':    lag_days,
                'train_r':     round(train_r, 4),
                'backtest_r':  round(backtest_r, 4),
                'buy_price':   round(buy_price, 4),
                'sell_price':  round(sell_price, 4),
                'shares':      shares,
                'cost':        round(cost, 2),
                'proceeds':    round(proceeds, 2),
                'pnl':         round(pnl, 2),
            })

    transactions.sort(key=lambda t: (t['sell_date'], t['signal_date']))

    balance = _BT_START_BALANCE
    balance_by_date = {}
    for t in transactions:
        balance += t['pnl']
        t['balance_after'] = round(balance, 2)
        balance_by_date[t['sell_date']] = round(balance, 2)

    balance_series = [{'date': d, 'balance': b} for d, b in sorted(balance_by_date.items())]
    balance_series.insert(0, {'date': calendar[0], 'balance': _BT_START_BALANCE})

    n_trades   = len(transactions)
    n_wins     = sum(1 for t in transactions if t['pnl'] > 0)
    n_losses   = n_trades - n_wins
    total_fees = round(sum(t['cost'] - t['shares'] * t['buy_price'] +
                          t['shares'] * t['sell_price'] - t['proceeds']
                          for t in transactions), 2)
    avg_pnl    = round(sum(t['pnl'] for t in transactions) / n_trades, 2) if n_trades else 0
    end_bal    = round(balance, 2)
    total_ret  = round((end_bal - _BT_START_BALANCE) / _BT_START_BALANCE * 100, 2)

    today     = calendar[-1]
    today_idx = len(calendar) - 1
    recommendations = []
    for leader, follower, lag_days, train_r, backtest_r in pairs:
        if today_idx < 1:
            continue
        lc_today = eod.get(leader, {}).get(today)
        lc_prev  = eod.get(leader, {}).get(calendar[today_idx - 1])
        if not lc_today or not lc_prev or lc_prev[1] == 0:
            continue
        leader_ret = (lc_today[1] - lc_prev[1]) / lc_prev[1]
        if leader_ret <= 0:
            continue
        follower_today = eod.get(follower, {}).get(today)
        recommendations.append({
            'leader':              leader,
            'leader_return_pct':   round(leader_ret * 100, 2),
            'follower':            follower,
            'lag_days':            lag_days,
            'train_r':             round(train_r, 4),
            'backtest_r':          round(backtest_r, 4),
            'follower_last_close': round(follower_today[1], 4) if follower_today else None,
            'signal_date':         today,
        })
    recommendations.sort(key=lambda r: r['leader_return_pct'], reverse=True)

    return {
        'id':   cfg['id'],
        'name': cfg['name'],
        'strategy': {
            'min_train_r':        min_train_r,
            'min_backtest_r':     min_backtest_r,
            'min_lag_days':       min_lag_days,
            'no_overlap':         no_overlap,
            'deduplicate_pairs':  deduplicate_pairs,
            'position_size':      _BT_POSITION_SIZE,
            'fee_flat':           _BT_FEE_FLAT,
            'fee_pct':            _BT_FEE_PCT,
            'start_balance':      _BT_START_BALANCE,
            'backtest_start':     '2025-03-01',
            'n_qualifying_pairs': len(pairs),
        },
        'summary': {
            'end_balance':      end_bal,
            'total_return_pct': total_ret,
            'n_trades':         n_trades,
            'n_wins':           n_wins,
            'n_losses':         n_losses,
            'win_rate':         round(n_wins / n_trades * 100, 1) if n_trades else 0,
            'avg_trade_pnl':    avg_pnl,
            'total_fees':       total_fees,
        },
        'balance_series':  balance_series,
        'transactions':    list(reversed(transactions)),
        'recommendations': recommendations,
    }


def _get_backtest(cfg_id):
    """Return cached backtest result, recomputing if stale (once per calendar day)."""
    cfg = next((c for c in BACKTEST_CONFIGS if c['id'] == cfg_id), None)
    if not cfg:
        return None
    cache = _backtest_caches[cfg_id]
    today = datetime.date.today().isoformat()
    if cache['date'] != today or cache['result'] is None:
        result = _run_backtest(cfg)
        if result is None:
            return None
        cache['result'] = result
        cache['date']   = today
    return cache['result']


@app.route('/api/analysis/correlations/backtests')
def api_analysis_correlations_backtests_list():
    """List all backtest configs with summaries (computes each if not cached)."""
    today = datetime.date.today().isoformat()
    out = []
    for cfg in BACKTEST_CONFIGS:
        result = _get_backtest(cfg['id'])
        if result is None:
            out.append({'id': cfg['id'], 'name': cfg['name'],
                        'description': cfg['description'], 'params': cfg['params'],
                        'run_date': None, 'available': False})
        else:
            out.append({'id': cfg['id'], 'name': cfg['name'],
                        'description': cfg['description'], 'params': cfg['params'],
                        'run_date': today, 'available': True,
                        'strategy': result['strategy'], 'summary': result['summary']})
    return jsonify(out)


@app.route('/api/analysis/correlations/backtests/<cfg_id>')
def api_analysis_correlations_backtest_detail(cfg_id):
    """Full backtest detail for a single config id."""
    if not any(c['id'] == cfg_id for c in BACKTEST_CONFIGS):
        return jsonify({'error': 'Unknown backtest id'}), 404
    result = _get_backtest(cfg_id)
    if result is None:
        return jsonify({'error': 'No correlation data available'}), 404
    return jsonify(result)


# Keep old singular endpoint as alias for v1
@app.route('/api/analysis/correlations/backtest')
def api_analysis_correlations_backtest():
    result = _get_backtest('v1')
    if result is None:
        return jsonify({'error': 'No correlation data available'}), 404
    return jsonify(result)


@app.route('/api/analysis/correlations/backtest-sweep')
def api_analysis_correlations_backtest_sweep():
    """Serve pre-computed sweep results from backtest_sweep.json."""
    data = _load_analysis_file('backtest_sweep.json')
    if data is None:
        return jsonify({'error': 'No sweep results — run analysis/backtest_sweep.py first'}), 404
    return jsonify(data)


# ---------------------------------------------------------------------------
# Signal backtests — factor-based cross-sectional strategies
# ---------------------------------------------------------------------------

SIGNAL_BT_CONFIGS = [
    {
        'id': 's1',
        'name': 'Short Interest',
        'description': 'Stocks with elevated short positions tend to outperform (short-squeeze). Buy top-10 by short_pct, hold 3 days.',
        'params': {
            'factor': 'short_pct',
            'lag': 3,
            'direction': 'long_top',
            'top_n': 10,
            'no_overlap': True,
        },
    },
    {
        'id': 's2',
        'name': 'Low Volatility',
        'description': 'High intraday range stocks tend to underperform. Buy the 10 lowest hl_spread stocks, hold 9 days.',
        'params': {
            'factor': 'hl_spread',
            'lag': 9,
            'direction': 'long_bottom',
            'top_n': 10,
            'no_overlap': True,
        },
    },
    {
        'id': 's3',
        'name': 'Mean Reversion',
        'description': 'Buy the most oversold stocks (lowest returns_z20). 20-day mean reversion with 1-day hold.',
        'params': {
            'factor': 'returns_z20',
            'lag': 1,
            'direction': 'long_bottom',
            'top_n': 10,
            'no_overlap': True,
        },
    },
    {
        'id': 's4',
        'name': 'Gap Momentum',
        'description': 'Buy stocks with the largest overnight gap up. Gap continuation, hold 2 days.',
        'params': {
            'factor': 'gap',
            'lag': 2,
            'direction': 'long_top',
            'top_n': 10,
            'no_overlap': True,
        },
    },
    {
        'id': 's5',
        'name': 'Volume Anomaly',
        'description': 'Unusual volume spike (20-day z-score). Buy top-10 volume anomaly stocks, hold 3 days.',
        'params': {
            'factor': 'volume_z20',
            'lag': 3,
            'direction': 'long_top',
            'top_n': 10,
            'no_overlap': True,
        },
    },
    {
        'id': 's7',
        'name': 'Short Interest Z-Score',
        'description': 'Stocks with elevated short interest relative to their own 20-day history tend to underperform. Buy lowest short_z20, lag 1. IC_IR −0.090, 100% same-sign across all lags.',
        'params': {
            'factor': 'short_z20',
            'lag': 1,
            'direction': 'long_bottom',
            'top_n': 10,
            'no_overlap': True,
        },
    },
    {
        'id': 's8',
        'name': 'Volume Spike (5-day)',
        'description': 'Unusual volume relative to the 5-day baseline predicts outperformance. Buy top volume_z5 stocks, lag 4. IC_IR +0.094, 100% same-sign across all lags.',
        'params': {
            'factor': 'volume_z5',
            'lag': 4,
            'direction': 'long_top',
            'top_n': 10,
            'no_overlap': True,
        },
    },
    {
        'id': 's9',
        'name': 'Short Trend (20-day slope)',
        'description': 'Rising short interest trend predicts underperformance. Buy lowest short_slope20 stocks, lag 1. IC_IR −0.046, significant at lag 1 only — weakest of the directional set.',
        'params': {
            'factor': 'short_slope20',
            'lag': 1,
            'direction': 'long_bottom',
            'top_n': 10,
            'no_overlap': True,
        },
    },
    {
        'id': 's6',
        'name': 'Top-6 Positive Combined',
        'description': 'Union of signals from the 6 highest positive-IC factors: short_pct, returns_1d, gap, volume_z20, volume_z5. Top-8 per factor.',
        'params': {
            'factors': [
                ('short_pct',  3, 'long_top'),
                ('returns_1d', 1, 'long_top'),
                ('gap',        2, 'long_top'),
                ('volume_z20', 3, 'long_top'),
                ('volume_z5',  2, 'long_top'),
            ],
            'top_n_per_factor': 8,
            'no_overlap': True,
        },
    },
    # Fundamentals-based configs (use the weekly Yahoo Finance snapshot known on the day, so they
    # start at the first one, March 2026; factor prefix 'f_')
    {
        'id': 'f1',
        'name': 'Low P/E',
        'description': 'Buy the 10 cheapest stocks by trailing P/E. Value factor — low PE tends to outperform over medium horizons.',
        'params': {
            'factor': 'f_trailing_pe',
            'lag': 5,
            'direction': 'long_bottom',
            'top_n': 10,
            'no_overlap': True,
        },
    },
    {
        'id': 'f2',
        'name': 'High ROE',
        'description': 'Buy the 10 stocks with the highest return on equity. Quality factor — high ROE firms tend to sustain outperformance.',
        'params': {
            'factor': 'f_return_on_equity',
            'lag': 5,
            'direction': 'long_top',
            'top_n': 10,
            'no_overlap': True,
        },
    },
    {
        'id': 'f3',
        'name': 'High Dividend Yield',
        'description': 'Buy the 10 highest dividend yield stocks. Income factor — high yield may signal undervaluation or income support.',
        'params': {
            'factor': 'f_dividend_yield',
            'lag': 5,
            'direction': 'long_top',
            'top_n': 10,
            'no_overlap': True,
        },
    },
    {
        'id': 'f4',
        'name': 'Low Leverage',
        'description': 'Buy the 10 stocks with the lowest debt/equity ratio. Balance sheet quality — low leverage reduces downside risk.',
        'params': {
            'factor': 'f_debt_to_equity',
            'lag': 5,
            'direction': 'long_bottom',
            'top_n': 10,
            'no_overlap': True,
        },
    },
]

_signal_bt_caches = {cfg['id']: {'result': None, 'date': None} for cfg in SIGNAL_BT_CONFIGS}
_signal_bt_lock   = threading.Lock()
_signal_bt_thread = None  # background computation thread

SIGNAL_BT_LOOKBACK = 60  # extra days before backtest start for rolling calculations

# ASIC publishes a day's short positions four trading days later. The figures for
# session D reach us before the open that follows session D+4, so a signal on day S,
# traded at the next open, can use short data up to S-4 and no later.
SHORT_PUBLICATION_LAG = 4


def _published_shorts(short_by_date, calendar, lag=None):
    """Re-key one symbol's {session: short %} by the session it can first be used on."""
    lag = SHORT_PUBLICATION_LAG if lag is None else lag
    out = {}
    for ds, pct in short_by_date.items():
        i = bisect.bisect_left(calendar, ds) + lag
        if i < len(calendar):
            out[calendar[i]] = pct
    return out


def _known_fundamentals(snapshots, date_str):
    """The newest fundamentals dated on or before date_str. snapshots: [(date, dict)],
    oldest first. None before the first one: later figures weren't known then."""
    i = bisect.bisect_right([d for d, _ in snapshots], date_str)
    return snapshots[i - 1][1] if i else None


def _linreg_slope(ys):
    """Least-squares slope of ys (x = 0..n-1). Returns None if fewer than 2 points."""
    n = len(ys)
    if n < 2:
        return None
    sx = n * (n - 1) / 2
    sx2 = n * (n - 1) * (2 * n - 1) / 6
    sy = sum(ys)
    sxy = sum(i * y for i, y in enumerate(ys))
    denom = n * sx2 - sx * sx
    if denom == 0:
        return None
    return (n * sxy - sx * sy) / denom


def _zscore(vals, window):
    """Z-score of the last value in vals using up to the last `window` values."""
    if len(vals) < 2:
        return None
    w = vals[-window:] if len(vals) >= window else vals
    n = len(w)
    if n < 2:
        return None
    mean = sum(w) / n
    var = sum((x - mean) ** 2 for x in w) / n
    if var <= 0:
        return None
    return (w[-1] - mean) / var ** 0.5


def _compute_factor(factor, history_eod, history_short, date_str, sym_fund=None):
    """
    Compute a scalar factor value for (symbol, date_str).
    history_eod:   list of (open, high, low, close, volume) sorted by date ascending,
                   including date_str at index [-1].
    history_short: list of short_pct values aligned to the same dates, may have None gaps.
    sym_fund:      dict of fundamentals column -> value known on date_str, or None.
    Returns float or None.
    """
    # Fundamentals factors — latest weekly snapshot at the time, column name follows 'f_' prefix
    if factor.startswith('f_'):
        if not sym_fund:
            return None
        col = factor[2:]  # strip 'f_' prefix → column name in fundamentals table
        v = sym_fund.get(col)
        return float(v) if v is not None else None

    if not history_eod:
        return None
    cur = history_eod[-1]
    o, h, l, c, vol = cur

    if factor == 'short_pct':
        return history_short[-1] if history_short else None

    if factor == 'hl_spread':
        if not c or c == 0:
            return None
        return (h - l) / c

    if factor == 'gap':
        if len(history_eod) < 2:
            return None
        prev_c = history_eod[-2][3]
        if not prev_c or prev_c == 0:
            return None
        return (o - prev_c) / prev_c

    if factor == 'returns_1d':
        if len(history_eod) < 2:
            return None
        prev_c = history_eod[-2][3]
        if not prev_c or prev_c == 0:
            return None
        return (c - prev_c) / prev_c

    if factor == 'returns_z20':
        if len(history_eod) < 3:
            return None
        rets = []
        for i in range(1, len(history_eod)):
            pc = history_eod[i - 1][3]
            cc = history_eod[i][3]
            if pc and cc and pc != 0:
                rets.append((cc - pc) / pc)
        return _zscore(rets, 20)

    if factor == 'volume_z20':
        vols = [r[4] for r in history_eod if r[4] and r[4] > 0]
        return _zscore(vols, 20)

    if factor == 'volume_z5':
        vols = [r[4] for r in history_eod if r[4] and r[4] > 0]
        return _zscore(vols, 5)

    if factor == 'short_z20':
        vals = [v for v in history_short if v is not None]
        return _zscore(vals, 20)

    if factor == 'returns_slope20':
        if len(history_eod) < 3:
            return None
        rets = []
        for i in range(1, len(history_eod)):
            pc = history_eod[i - 1][3]
            cc = history_eod[i][3]
            if pc and cc and pc != 0:
                rets.append((cc - pc) / pc)
        w = rets[-20:] if len(rets) >= 20 else rets
        return _linreg_slope(w)

    if factor == 'short_slope20':
        vals = [v for v in history_short if v is not None]
        w = vals[-20:] if len(vals) >= 20 else vals
        return _linreg_slope(w)

    return None


def _run_signal_backtest(cfg):
    """Compute a factor-based cross-sectional backtest."""
    params     = cfg['params']
    no_overlap = params.get('no_overlap', True)
    multi      = 'factors' in params

    # Load all current symbols
    sconn = sqlite3.connect(DATABASE, check_same_thread=False)
    # Restrict to equities and ETFs: exclude market indices (XAO etc.) and ASX-listed options.
    # 'Delisted' industry symbols that are still current=1 are mostly legitimate ETFs/LICs
    # (data quality issue in the symbols table) so they are retained.
    symbols_rows = sconn.execute(
        "SELECT symbol FROM symbols WHERE current = 1 AND industry != 'Index' "
        "AND symbol NOT IN (SELECT option_symbol FROM asx_options)"
    ).fetchall()
    all_symbols = [r[0] for r in symbols_rows]
    if not all_symbols:
        sconn.close()
        return None

    load_start_ts = BACKTEST_START_TS - SIGNAL_BT_LOOKBACK * 86400

    # Load EOD — GROUP BY deduplicates split/consolidation double-rows.
    # MAX(open/close) selects the split-adjusted (higher) price for consolidations,
    # giving a continuous price series across corporate events.
    ph = ','.join('?' * len(all_symbols))
    eod_rows = sconn.execute(
        f"SELECT symbol, date, MAX(open), MAX(high), MAX(low), MAX(close), MAX(volume) FROM endofday "
        f"WHERE symbol IN ({ph}) AND date >= ? GROUP BY symbol, date ORDER BY symbol, date ASC",
        all_symbols + [load_start_ts]
    ).fetchall()

    # Load shorts — GROUP BY to match EOD dedup approach
    short_rows = sconn.execute(
        f"SELECT symbol, date, MAX(short) FROM shorts "
        f"WHERE symbol IN ({ph}) AND date >= ? GROUP BY symbol, date ORDER BY symbol, date ASC",
        all_symbols + [load_start_ts]
    ).fetchall()

    # Load the weekly fundamentals snapshots (for f_ prefixed factors)
    _FUND_COLS = [
        'trailing_pe','forward_pe','price_to_book','enterprise_to_ebitda',
        'profit_margins','return_on_equity','return_on_assets','revenue_growth',
        'earnings_growth','dividend_yield','payout_ratio','debt_to_equity',
        'current_ratio','beta',
    ]
    sym_fund = {}  # symbol -> [(snapshot date, {column: value})], oldest first
    try:
        fund_rows = sconn.execute(
            f"SELECT symbol, date, {','.join(_FUND_COLS)} FROM fundamentals"
            f" WHERE symbol IN ({ph}) ORDER BY symbol, date",
            all_symbols
        ).fetchall()
        for row in fund_rows:
            sym_fund.setdefault(row[0], []).append((row[1][:10], dict(zip(_FUND_COLS, row[2:]))))
    except Exception:
        pass  # fundamentals table may not be populated yet

    sconn.close()

    # Build per-symbol dicts: date_str -> (o,h,l,c,v) and date_str -> short_pct
    sym_eod   = {}  # symbol -> [(date_str, o,h,l,c,v)]
    sym_short = {}  # symbol -> {date_str: short_pct}

    date_set_all = set()
    for symbol, ts, o, h, l, c, vol in eod_rows:
        ds = _session_ds(ts)
        sym_eod.setdefault(symbol, []).append((ds, o, h, l, c, vol))
        date_set_all.add(ds)

    for symbol, ts, short_pct in short_rows:
        ds = _session_ds(ts)
        sym_short.setdefault(symbol, {})[ds] = short_pct

    full_calendar = sorted(date_set_all)
    sym_short = {sym: _published_shorts(m, full_calendar) for sym, m in sym_short.items()}
    backtest_start_str = datetime.datetime.utcfromtimestamp(BACKTEST_START_TS).strftime('%Y-%m-%d')
    if sym_fund and not multi and params['factor'].startswith('f_'):
        backtest_start_str = max(backtest_start_str, min(snaps[0][0] for snaps in sym_fund.values()))
    backtest_calendar = [d for d in full_calendar if d >= backtest_start_str]
    if len(backtest_calendar) < 3:
        return None

    # Pre-build sorted date lists per symbol for fast history lookup
    sym_dates = {sym: [row[0] for row in rows] for sym, rows in sym_eod.items()}
    sym_eod_vals = {
        sym: {row[0]: (row[1], row[2], row[3], row[4], row[5]) for row in rows}
        for sym, rows in sym_eod.items()
    }

    # Detect price discontinuities caused by partially-applied split/consolidation adjustments.
    # When fetch_splits re-downloads adjusted history, some rows may be missed, leaving the
    # unadjusted price alongside an adjusted price on adjacent dates (e.g., $0.002 followed by
    # $0.125 the next day). Flag any date where close/prev_close > 4× or < 0.25× as a
    # "bad date". Trades spanning a bad date are excluded.
    _DISCONTINUITY_THRESHOLD = 4.0
    sym_bad_dates = {}  # symbol -> set of date strings with price discontinuities
    for sym, rows in sym_eod.items():
        bad = set()
        prev_close = None
        for ds, o, h, l, c, vol in rows:
            if prev_close and c and prev_close > 0:
                ratio = c / prev_close
                if ratio > _DISCONTINUITY_THRESHOLD or ratio < 1.0 / _DISCONTINUITY_THRESHOLD:
                    bad.add(ds)
            prev_close = c if c else prev_close
        if bad:
            sym_bad_dates[sym] = bad

    def get_history(symbol, up_to_date, n=25):
        """Return last n EOD rows up to and including up_to_date."""
        dates = sym_dates.get(symbol, [])
        idx = bisect.bisect_right(dates, up_to_date)
        slice_dates = dates[max(0, idx - n):idx]
        vals_map = sym_eod_vals.get(symbol, {})
        short_map = sym_short.get(symbol, {})
        eod_h   = [vals_map[d] for d in slice_dates if d in vals_map]
        short_h = [short_map.get(d) for d in slice_dates]
        return eod_h, short_h

    transactions = []
    symbol_busy_until = {}  # symbol -> sell_date str (no_overlap guard)

    if multi:
        factors_list   = params['factors']   # [(factor, lag, direction), ...]
        top_n_per      = params['top_n_per_factor']
    else:
        factors_list   = [(params['factor'], params['lag'], params['direction'])]
        top_n_per      = params['top_n']

    for i, signal_date in enumerate(backtest_calendar):
        if i + 1 >= len(backtest_calendar):
            break

        buy_date = backtest_calendar[i + 1]

        for factor, lag, direction in factors_list:
            if i + lag >= len(backtest_calendar):
                continue
            sell_date = backtest_calendar[i + lag]

            # Compute factor for all symbols on signal_date
            factor_vals = {}
            for symbol in all_symbols:
                # Skip if the symbol has a price discontinuity in its recent history window:
                # a corporate event within the last 25 trading days would corrupt rolling calcs.
                bad = sym_bad_dates.get(symbol)
                if bad:
                    sym_d = sym_dates.get(symbol, [])
                    idx_end = bisect.bisect_right(sym_d, signal_date)
                    window_start = idx_end - 25
                    if any(sym_d[k] in bad for k in range(max(0, window_start), idx_end)):
                        continue

                eod_h, short_h = get_history(symbol, signal_date, n=25)
                if not eod_h:
                    continue
                # Only use symbol if it has EOD data ON signal_date
                if eod_h[-1][3] is None:  # close must exist
                    continue
                # Check latest date in history is signal_date
                last_date_in_hist = sym_dates.get(symbol, [])
                if last_date_in_hist:
                    ld = last_date_in_hist[bisect.bisect_right(last_date_in_hist, signal_date) - 1] if bisect.bisect_right(last_date_in_hist, signal_date) > 0 else None
                    if ld != signal_date:
                        continue  # no data on this exact date
                val = _compute_factor(factor, eod_h, short_h, signal_date,
                                     sym_fund=_known_fundamentals(sym_fund.get(symbol, []), signal_date)
                                     if factor.startswith('f_') else None)
                if val is None:
                    continue
                factor_vals[symbol] = val

            if len(factor_vals) < 2:
                continue

            # Cross-sectional rank [0..1]
            sorted_syms = sorted(factor_vals, key=lambda s: factor_vals[s])
            rank = {s: i / (len(sorted_syms) - 1) for i, s in enumerate(sorted_syms)}

            if direction == 'long_top':
                selected = sorted_syms[-top_n_per:]
            else:  # long_bottom
                selected = sorted_syms[:top_n_per]

            for symbol in selected:
                if no_overlap and buy_date < symbol_busy_until.get(symbol, ''):
                    continue

                # Skip any trade that spans a price discontinuity (corporate event artifact).
                # Check all dates from buy_date through sell_date inclusive.
                bad = sym_bad_dates.get(symbol)
                if bad:
                    sym_d = sym_dates.get(symbol, [])
                    lo = bisect.bisect_left(sym_d, buy_date)
                    hi = bisect.bisect_right(sym_d, sell_date)
                    if any(sym_d[k] in bad for k in range(lo, hi)):
                        continue

                buy_vals  = sym_eod_vals.get(symbol, {}).get(buy_date)
                sell_vals = sym_eod_vals.get(symbol, {}).get(sell_date)
                if not buy_vals or not sell_vals:
                    continue

                buy_price  = buy_vals[0]   # open
                sell_price = sell_vals[3]  # close
                if not buy_price or buy_price <= 0:
                    continue

                shares = int((_BT_POSITION_SIZE - _BT_FEE_FLAT) / buy_price)
                buy_fee = _bt_fee(shares * buy_price)
                while shares > 0 and shares * buy_price + buy_fee > _BT_POSITION_SIZE:
                    shares -= 1
                    buy_fee = _bt_fee(shares * buy_price)
                if shares < 1:
                    continue

                sell_fee = _bt_fee(shares * sell_price)
                cost     = shares * buy_price + buy_fee
                proceeds = shares * sell_price - sell_fee
                pnl      = proceeds - cost

                if no_overlap and sell_date > symbol_busy_until.get(symbol, ''):
                    symbol_busy_until[symbol] = sell_date

                transactions.append({
                    'signal_date':   signal_date,
                    'buy_date':      buy_date,
                    'sell_date':     sell_date,
                    'symbol':        symbol,
                    'factor':        factor,
                    'factor_value':  round(factor_vals[symbol], 5),
                    'rank':          round(rank[symbol], 3),
                    'lag_days':      lag,
                    'buy_price':     round(buy_price, 4),
                    'sell_price':    round(sell_price, 4),
                    'shares':        shares,
                    'cost':          round(cost, 2),
                    'proceeds':      round(proceeds, 2),
                    'pnl':           round(pnl, 2),
                })

    transactions.sort(key=lambda t: (t['sell_date'], t['signal_date']))

    balance = _BT_START_BALANCE
    balance_by_date = {}
    for t in transactions:
        balance += t['pnl']
        t['balance_after'] = round(balance, 2)
        balance_by_date[t['sell_date']] = round(balance, 2)

    balance_series = [{'date': d, 'balance': b} for d, b in sorted(balance_by_date.items())]
    balance_series.insert(0, {'date': backtest_calendar[0], 'balance': _BT_START_BALANCE})

    n_trades   = len(transactions)
    n_wins     = sum(1 for t in transactions if t['pnl'] > 0)
    n_losses   = n_trades - n_wins
    total_fees = round(sum(
        t['cost'] - t['shares'] * t['buy_price'] +
        t['shares'] * t['sell_price'] - t['proceeds']
        for t in transactions
    ), 2)
    avg_pnl    = round(sum(t['pnl'] for t in transactions) / n_trades, 2) if n_trades else 0
    end_bal    = round(balance, 2)
    total_ret  = round((end_bal - _BT_START_BALANCE) / _BT_START_BALANCE * 100, 2)

    # Sharpe: annualised using daily P&L / start balance as daily return
    daily_pnl = {}
    for t in transactions:
        daily_pnl[t['sell_date']] = daily_pnl.get(t['sell_date'], 0.0) + t['pnl']
    daily_rets = [v / _BT_START_BALANCE for v in daily_pnl.values()]
    sharpe = None
    if len(daily_rets) >= 5:
        mean_r = sum(daily_rets) / len(daily_rets)
        var_r  = sum((r - mean_r) ** 2 for r in daily_rets) / len(daily_rets)
        std_r  = var_r ** 0.5
        if std_r > 0:
            sharpe = round(mean_r / std_r * (252 ** 0.5), 3)

    # Max drawdown
    peak = _BT_START_BALANCE
    max_dd = 0.0
    for pt in balance_series:
        b = pt['balance']
        if b > peak:
            peak = b
        dd = (peak - b) / peak * 100 if peak > 0 else 0
        if dd > max_dd:
            max_dd = dd
    max_dd = round(max_dd, 2)

    strategy_info = {
        'position_size':   _BT_POSITION_SIZE,
        'fee_flat':        _BT_FEE_FLAT,
        'fee_pct':         _BT_FEE_PCT,
        'start_balance':   _BT_START_BALANCE,
        'backtest_start':  backtest_start_str,
        'no_overlap':      no_overlap,
    }
    if multi:
        strategy_info['factors'] = [
            {'factor': f, 'lag': lg, 'direction': d}
            for f, lg, d in factors_list
        ]
        strategy_info['top_n_per_factor'] = params['top_n_per_factor']
    else:
        strategy_info['factor']    = params['factor']
        strategy_info['lag']       = params['lag']
        strategy_info['direction'] = params['direction']
        strategy_info['top_n']     = params['top_n']

    return {
        'id':      cfg['id'],
        'name':    cfg['name'],
        'strategy': strategy_info,
        'summary': {
            'end_balance':       end_bal,
            'total_return_pct':  total_ret,
            'n_trades':          n_trades,
            'n_wins':            n_wins,
            'n_losses':          n_losses,
            'win_rate':          round(n_wins / n_trades * 100, 1) if n_trades else 0,
            'avg_trade_pnl':     avg_pnl,
            'total_fees':        total_fees,
            'sharpe_ratio':      sharpe,
            'max_drawdown_pct':  max_dd,
        },
        'balance_series': balance_series,
        'transactions':   list(reversed(transactions)),
    }


def _bg_compute_signal_backtests():
    """Compute all signal backtests sequentially in a background thread."""
    today = datetime.date.today().isoformat()
    for cfg in SIGNAL_BT_CONFIGS:
        try:
            result = _run_signal_backtest(cfg)
            if result:
                with _signal_bt_lock:
                    _signal_bt_caches[cfg['id']]['result'] = result
                    _signal_bt_caches[cfg['id']]['date']   = today
        except Exception as e:
            print(f'Signal backtest {cfg["id"]} error: {e}')


def _ensure_signal_bt_computing():
    """Start background computation if cache is stale and no thread is running."""
    global _signal_bt_thread
    today = datetime.date.today().isoformat()
    with _signal_bt_lock:
        stale = any(c['date'] != today or c['result'] is None
                    for c in _signal_bt_caches.values())
        running = _signal_bt_thread is not None and _signal_bt_thread.is_alive()
    if stale and not running:
        t = threading.Thread(target=_bg_compute_signal_backtests, daemon=True)
        t.start()
        with _signal_bt_lock:
            _signal_bt_thread = t


def _get_signal_bt_cached(cfg_id):
    """Return cached result for cfg_id, or None if not yet computed."""
    today = datetime.date.today().isoformat()
    with _signal_bt_lock:
        cache = _signal_bt_caches.get(cfg_id, {})
        return cache.get('result') if cache.get('date') == today else None


# Kick off background computation at startup so first page load is instant.
_ensure_signal_bt_computing()


@app.route('/api/analysis/signal-backtests')
def api_analysis_signal_backtests_list():
    _ensure_signal_bt_computing()
    today = datetime.date.today().isoformat()
    computing = _signal_bt_thread is not None and _signal_bt_thread.is_alive()
    out = []
    for cfg in SIGNAL_BT_CONFIGS:
        result = _get_signal_bt_cached(cfg['id'])
        if result is None:
            out.append({'id': cfg['id'], 'name': cfg['name'],
                        'description': cfg['description'], 'params': cfg['params'],
                        'run_date': None, 'available': False, 'computing': computing})
        else:
            out.append({'id': cfg['id'], 'name': cfg['name'],
                        'description': cfg['description'], 'params': cfg['params'],
                        'run_date': today, 'available': True, 'computing': False,
                        'strategy': result['strategy'], 'summary': result['summary']})
    return jsonify(out)


@app.route('/api/analysis/signal-backtests/<cfg_id>')
def api_analysis_signal_backtest_detail(cfg_id):
    if not any(c['id'] == cfg_id for c in SIGNAL_BT_CONFIGS):
        return jsonify({'error': 'Unknown signal backtest id'}), 404
    _ensure_signal_bt_computing()
    result = _get_signal_bt_cached(cfg_id)
    if result is None:
        return jsonify({'computing': True}), 202
    return jsonify(result)


@app.route('/symbol-changes')
def api_symbol_changes():
    """Look up rename for a symbol. ?symbol=EMS → {found, new_symbol?, effective_date?}"""
    symbol = request.args.get('symbol', '').strip().upper()
    if not symbol:
        abort(400)
    c = stocks.cursor()
    try:
        row = c.execute(
            'SELECT new_symbol, effective_date FROM symbol_changes'
            ' WHERE old_symbol = ? ORDER BY effective_date DESC LIMIT 1',
            (symbol,)
        ).fetchone()
    except Exception:
        return jsonify({'found': False})
    if row:
        return jsonify({'found': True, 'symbol': symbol,
                        'new_symbol': row[0], 'effective_date': row[1]})
    return jsonify({'found': False})


@app.route('/api/corporate-events/<symbol>')
def api_corporate_events(symbol):
    """Consolidation/split events for a symbol → [{date, ratio, event_type, description}, ...].
    ratio is new_shares/old_shares (e.g. 0.0667 for a 1-for-15 consolidation)."""
    symbol = symbol.strip().upper()
    c = stocks.cursor()
    try:
        rows = c.execute(
            "SELECT date, ratio, event_type, description FROM corporate_events "
            "WHERE symbol = ? AND event_type IN ('consolidation','split') ORDER BY date ASC",
            (symbol,)
        ).fetchall()
    except Exception:
        rows = []
    return jsonify([{'date': r[0], 'ratio': r[1], 'event_type': r[2], 'description': r[3]}
                    for r in rows])


@app.route('/options')
def api_options():
    """Options for a symbol. ?symbol=BHP → [{option_symbol, expiry, exercise, eod_price, eod_date, ...}, ...]
    Also supports ?option_symbol=VR1O for reverse lookup (warrant → underlying)."""
    symbol = request.args.get('symbol', '').strip().upper()
    option_symbol = request.args.get('option_symbol', '').strip().upper()
    c = stocks.cursor()
    eod_join = (
        " LEFT JOIN endofday e ON e.symbol = o.option_symbol"
        " AND e.date = (SELECT MAX(date) FROM endofday WHERE symbol = o.option_symbol)"
    )
    cols = ("o.option_symbol, o.expiry, o.exercise, o.share_symbol, o.share_name, o.note, o.fetched_at,"
            " e.close AS eod_price, date(e.date, 'unixepoch', '+10 hours') AS eod_date")
    try:
        if option_symbol:
            rows = c.execute(
                f'SELECT {cols} FROM asx_options o{eod_join}'
                ' WHERE o.option_symbol = ?',
                (option_symbol,)
            ).fetchall()
        elif symbol:
            rows = c.execute(
                f'SELECT {cols} FROM asx_options o{eod_join}'
                ' WHERE o.share_symbol = ? ORDER BY o.expiry, o.exercise',
                (symbol,)
            ).fetchall()
        else:
            rows = c.execute(
                f'SELECT {cols} FROM asx_options o{eod_join}'
                ' ORDER BY o.share_symbol, o.expiry, o.exercise'
            ).fetchall()
    except Exception:
        return jsonify([])
    return jsonify([{
        'option_symbol': r[0], 'expiry': r[1], 'exercise': r[2],
        'share_symbol': r[3], 'share_name': r[4], 'note': r[5], 'fetched_at': r[6],
        'eod_price': r[7], 'eod_date': r[8],
    } for r in rows])


@app.route('/api/quotes', methods=['POST'])
def api_quotes():
    """Batch live prices from Yahoo Finance, each cached for 5 minutes."""
    symbols = [s.strip().upper() for s in (request.get_json(force=True) or {}).get('symbols', [])[:60]]
    now_ts = time.time()
    result = {}
    stale = []
    for sym in symbols:
        entry = _quote_cache.get(sym)
        if entry and now_ts - entry[0] < _QUOTE_TTL:
            result[sym] = entry[1]
        else:
            stale.append(sym)

    def _is_option(sym):
        """ASX options have 'O' as their fourth character (e.g. GNMO, EXROB)."""
        return len(sym) >= 4 and sym[3] == 'O'

    def _fetch_asx(sym):
        """Fetch latest price from ASX chart API."""
        url = f'https://www.asx.com.au/asx/1/chart/highcharts?asx_code={sym}&complete=true'
        resp = requests.get(url, timeout=10, headers={'User-Agent': 'Mozilla/5.0'})
        rows = resp.json()
        if not (rows and isinstance(rows, list) and len(rows) >= 1):
            return None
        price = float(rows[-1][4])
        prev  = float(rows[-2][4]) if len(rows) >= 2 else None
        return {
            'price':      round(price, 4),
            'prev_close': round(prev, 4) if prev else None,
            'change':     round(price - prev, 4) if prev else None,
            'change_pct': round((price - prev) / prev * 100, 2) if prev else None,
            'source':     'asx',
        }

    def fetch_one(sym):
        if _is_option(sym):
            # Try Markit API first for options (live data via authenticated endpoint)
            markit_token = os.environ.get('MARKIT_TOKEN')
            if markit_token:
                try:
                    resp = requests.get(
                        f'https://asx.api.markitdigital.com/asx-research/1.0/companies/{sym}/header',
                        headers={'Authorization': f'Bearer {markit_token}'},
                        timeout=10,
                    )
                    if resp.ok:
                        d = resp.json().get('data', {})
                        if d.get('priceLast'):
                            return sym, {
                                'price':      round(float(d['priceLast']), 4),
                                'prev_close': round(float(d['priceLast']) - float(d.get('priceChange', 0)), 4),
                                'change':     round(float(d.get('priceChange', 0)), 4),
                                'change_pct': round(float(d.get('priceChangePercent', 0)), 2),
                                'source':     'markit',
                            }
                except Exception:
                    pass
            # Fallback to Yahoo Finance
            try:
                q = _yf_quote(exchanges.yf_ticker(sym), 4)
                if q:
                    return sym, {**q, 'source': 'yf'}
            except Exception:
                pass
            # Final fallback to ASX chart API
            try:
                return sym, _fetch_asx(sym)
            except Exception:
                return sym, None
        # Non-options: use Yahoo Finance daily bars (see _yf_quote)
        try:
            return sym, _yf_quote(exchanges.yf_ticker(sym), 3)
        except Exception:
            return sym, None

    if stale:
        with ThreadPoolExecutor(max_workers=10) as ex:
            for sym, data in ex.map(fetch_one, stale):
                if data:
                    _quote_cache[sym] = (now_ts, data)
                    result[sym] = data

    return jsonify(result)


@app.route('/api/quote/<symbol>')
def api_quote(symbol):
    """Live price from Markit (for options), Yahoo Finance, or ASX chart API, cached for 5 minutes."""
    symbol = symbol.strip().upper()
    now_ts = time.time()
    entry = _quote_cache.get(symbol)
    if entry and now_ts - entry[0] < _QUOTE_TTL:
        return jsonify(entry[1])

    # Check if this is an option (4th character is 'O')
    if len(symbol) >= 4 and symbol[3] == 'O':
        data = None
        # Try Markit API first for options (live data via authenticated endpoint)
        markit_token = os.environ.get('MARKIT_TOKEN')
        if markit_token:
            try:
                resp = requests.get(
                    f'https://asx.api.markitdigital.com/asx-research/1.0/companies/{symbol}/header',
                    headers={'Authorization': f'Bearer {markit_token}'},
                    timeout=10,
                )
                if resp.ok:
                    d = resp.json().get('data', {})
                    if d.get('priceLast'):
                        data = {
                            'symbol':     symbol,
                            'price':      round(float(d['priceLast']), 4),
                            'prev_close': round(float(d['priceLast']) - float(d.get('priceChange', 0)), 4),
                            'change':     round(float(d.get('priceChange', 0)), 4),
                            'change_pct': round(float(d.get('priceChangePercent', 0)), 2),
                            'source':     'markit',
                        }
            except Exception:
                pass

        # Fallback to Yahoo Finance if Markit doesn't have data
        if not data:
            try:
                yf_sym = exchanges.yf_ticker(symbol)
                fi = yf.Ticker(yf_sym).fast_info
                price = fi.last_price
                prev  = fi.previous_close
                if price:
                    data = {
                        'symbol':     symbol,
                        'price':      round(float(price), 4),
                        'prev_close': round(float(prev), 4) if prev else None,
                        'change':     round(float(price - prev), 4) if prev else None,
                        'change_pct': round(float((price - prev) / prev * 100), 2) if prev else None,
                        'source':     'yf',
                    }
            except Exception:
                pass

        # Fallback to ASX chart API if neither Markit nor Yahoo Finance have data
        if not data:
            try:
                url = f'https://www.asx.com.au/asx/1/chart/highcharts?asx_code={symbol}&complete=true'
                resp = requests.get(url, timeout=10, headers={'User-Agent': 'Mozilla/5.0'})
                rows = resp.json()
                if rows and isinstance(rows, list) and len(rows) >= 1:
                    price = float(rows[-1][4])
                    prev  = float(rows[-2][4]) if len(rows) >= 2 else None
                    data = {
                        'symbol':     symbol,
                        'price':      round(price, 4),
                        'prev_close': round(prev, 4) if prev else None,
                        'change':     round(price - prev, 4) if prev else None,
                        'change_pct': round((price - prev) / prev * 100, 2) if prev else None,
                        'source':     'asx',
                    }
            except Exception:
                pass

        if data:
            _quote_cache[symbol] = (now_ts, data)
            return jsonify(data)
        abort(503)

    try:
        q = _yf_quote(exchanges.yf_ticker(symbol), 3)
    except Exception:
        q = None
    if not q:
        abort(503)
    data = {'symbol': symbol, **q}

    _quote_cache[symbol] = (now_ts, data)
    return jsonify(data)


# IB Gateway rejects a second connection that reuses a live clientId (error 326).
# Requests for /api/ib/price overlap (each holds its connection ~2s), so random
# ids collided often; hand them out round-robin from this process's range
# instead, and retry with the next id if the connect still fails.
_IB_CLIENT_IDS = range(100, 200)
_ib_client_id_lock = threading.Lock()
_ib_client_id_next = 0


def _next_ib_client_id():
    global _ib_client_id_next
    with _ib_client_id_lock:
        cid = _IB_CLIENT_IDS[_ib_client_id_next % len(_IB_CLIENT_IDS)]
        _ib_client_id_next += 1
        return cid


def _ib_connect(ib, attempts=3, **kwargs):
    for attempt in range(attempts):
        try:
            ib.connect('127.0.0.1', 4001, clientId=_next_ib_client_id(), **kwargs)
            return
        except Exception:
            try:
                ib.disconnect()
            except Exception:
                pass
            if attempt == attempts - 1:
                raise


def _ib_key_ok():
    """True if IB_API_KEY is unset, or the X-API-Key header matches it.

    Constant-time compare on bytes: compare_digest raises TypeError on
    non-ASCII str, which would turn a bad key into a 500. Header only, so the
    key never lands in access logs via the query string.
    """
    required_key = os.environ.get('IB_API_KEY')
    if not required_key:
        return True
    provided_key = request.headers.get('X-API-Key', '')
    return hmac.compare_digest(provided_key.encode(), required_key.encode())


@app.route('/api/ib/price/<symbol>')
def api_ib_price(symbol):
    """Last price from IB Gateway. Strips .AX suffix; returns last or close price."""
    if not _ib_key_ok():
        return jsonify({'error': 'unauthorized'}), 401
    symbol = symbol.strip().upper().removesuffix('.AX')
    # Outside trading hours the official close beats IB's last trade (which
    # misses the closing auction) — use it once the EOD load has it.
    if not _asx_session_open():
        eod = _latest_eod(symbol)
        if eod is not None and eod[0] == _last_completed_session().isoformat():
            return jsonify({'symbol': symbol, 'price': round(float(eod[1]), 3),
                            'source': 'eod', 'date': eod[0]})
    try:
        import asyncio
        asyncio.set_event_loop(asyncio.new_event_loop())
        from ib_insync import IB, Stock, Contract
        ib = IB()
        _ib_connect(ib, readonly=True, timeout=5)
        ib.reqMarketDataType(4)  # delayed-frozen: returns last available price outside market hours
        is_warrant = len(symbol) >= 4 and symbol[3] == 'O'
        ib_exchange, ib_currency = exchanges.ib_contract_args()
        if is_warrant:
            contract = Contract(secType='WAR', localSymbol=symbol, exchange=ib_exchange, currency=ib_currency)
        else:
            contract = Stock(symbol, ib_exchange, ib_currency)
        if not ib.qualifyContracts(contract):
            ib.disconnect()
            return jsonify({'error': f'not found: {symbol}'}), 404
        ticker = ib.reqMktData(contract, genericTickList='', snapshot=True)
        ib.sleep(2)

        def _price(val):
            import math
            if val is None or (isinstance(val, float) and (math.isnan(val) or val == -1.0)):
                return None
            return val

        last  = _price(ticker.last)
        close = _price(ticker.close)
        price = last if last is not None else close

        ib.cancelMktData(contract)

        # Fall back to last historical bar when market data unavailable (weekend / no subscription)
        if price is None:
            bars = ib.reqHistoricalData(contract, endDateTime='', durationStr='5 D',
                                        barSizeSetting='1 day', whatToShow='TRADES', useRTH=True)
            if bars:
                price = bars[-1].close

        ib.disconnect()

        if price is None:
            return _eod_price_fallback(symbol, 'no price available')
        return jsonify({'symbol': symbol, 'price': round(float(price), 3), 'source': 'ib'})
    except Exception as e:
        try:
            ib.disconnect()
        except Exception:
            pass
        app.logger.warning('api_ib_price %s failed: %s', symbol, e)
        return _eod_price_fallback(symbol, str(e))


_ASX_SESSION_START = datetime.time(10, 0)
_ASX_SESSION_END = datetime.time(16, 15)  # after the 16:10-16:12 closing auction


def _asx_now():
    from zoneinfo import ZoneInfo
    return datetime.datetime.now(ZoneInfo(exchanges.get_exchange()['timezone']))


def _is_trading_day(day):
    return day.weekday() < 5 and not exchanges.is_market_closed(day)


def _asx_session_open(now=None):
    """True from the open until just after the closing auction on a trading day."""
    now = now or _asx_now()
    return _is_trading_day(now.date()) and _ASX_SESSION_START <= now.time() < _ASX_SESSION_END


def _last_completed_session(now=None):
    """Date of the most recent trading session whose close is final."""
    now = now or _asx_now()
    day = now.date()
    if now.time() < _ASX_SESSION_END:
        day -= datetime.timedelta(days=1)
    while not _is_trading_day(day):
        day -= datetime.timedelta(days=1)
    return day


def _latest_eod(symbol):
    """(date ISO string, close) of the symbol's latest endofday row, or None."""
    row = stocks.cursor().execute(
        'SELECT date, close FROM endofday WHERE symbol = ? ORDER BY date DESC LIMIT 1',
        (symbol,)
    ).fetchone()
    if not row:
        return None
    import datetime
    return datetime.date.fromtimestamp(row[0]).isoformat(), row[1]


def _eod_price_fallback(symbol, ib_error):
    """Answer /api/ib/price from our own last close when IB has nothing.

    IB's snapshot is empty outside trading hours for thinly traded options, its
    5-day history has no bar when the option hasn't traded for a week (VR1O,
    GNMO), and the whole history service is down during IB's weekend
    maintenance — each of those used to be a 503 for the caller.
    """
    eod = _latest_eod(symbol)
    if eod is None:
        return jsonify({'error': ib_error}), 503
    date_str, close = eod
    return jsonify({'symbol': symbol, 'price': round(float(close), 3),
                    'source': 'eod', 'date': date_str})


@app.route('/api/eod/<symbol>')
def api_eod_price(symbol):
    """Last EOD close price from the endofday table. Authenticated via IB_API_KEY."""
    if not _ib_key_ok():
        return jsonify({'error': 'unauthorized'}), 401
    symbol = symbol.strip().upper().removesuffix('.AX')
    eod = _latest_eod(symbol)
    if eod is None:
        return jsonify({'error': f'not found: {symbol}'}), 404
    date_str, close = eod
    return jsonify({'symbol': symbol, 'date': date_str, 'close': round(close, 4)})
