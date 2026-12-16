# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""Daily price panel for strategy backtests: cleaned, dividend-adjusted OHLC
with indicators, one row per (symbol, trading day), sorted by symbol then date.

Columns:
    symbol, date                    datetime64 (UTC midnight of the trading day)
    open, high, low, close          dividend-adjusted (back-adjusted, so the
                                    latest prices are real ones)
    close_raw                       the price as traded (endofday is already
                                    split-adjusted), for $ turnover and
                                    minimum-price filters
    volume
    adj_factor                      close / close_raw
    traded                          volume > 0 (no-trade days carry the last
                                    price; they can't fill an order)
    traded20                        traded days in the last 20 (NaN for the first 19)
    last_bar                        the final row of a code that stopped trading:
                                    a position still open there exits at its close
    div_covered                     the dividends table has rows for the code
    gap_break                       a traded open over 3x or under 1/3 of the
                                    previous close (unadjusted split, demerger,
                                    reused code): backtests treat it as a break
    plus INDICATORS (see add_indicators)

Cleaning (counts are in panel.attrs['stats']):
- Rows with a zero or negative price are dropped; they're artefacts of old
  adjustments (e.g. -12.0 for every field), not trades.
- high/low are widened to include open and close where a row has them the
  wrong way round.
- No-trade rows (volume 0) get the last traded close as open, high, low and
  close; a few hold a stale, unadjusted price instead.
- Only ordinary 3-character codes (shares, ETFs, trusts); index codes (industry
  'Index', e.g. XAO) are left out. Longer codes are options, warrants and
  hybrids.

Survivorship: no code's data in endofday ends before 2018, so companies
that delisted from 2000 to ~2017 are missing entirely; only survivors are
there for those years. Delistings are present from about 2019 (several
percent of codes a year), so backtests that need to be free of survivorship
bias should start in 2019. About a quarter of delisted codes had no trades
in their final 20 rows (suspended before delisting), so exiting at the last
close flatters those.

Dividend adjustment: each ex-date multiplies every earlier row's prices by
(1 - dividend / close on the last trading day before the ex-date), the usual
total-return back-adjustment, so an ex-dividend drop doesn't look like a
pullback. Dividends of 50% or more of that close (likely bad data or a
capital return) are skipped. The dividends table only covers about 1,150
codes, mostly current ones, so many delisted codes stay unadjusted.
"""

import hashlib
import logging
import os
import pickle
import sqlite3
import time

import numpy as np
import pandas as pd

from . import indicators as ind

log = logging.getLogger(__name__)

CACHE_VERSION = 5              # bump whenever build_panel's output changes
MAX_GAP = 3.0                # overnight ratio beyond which a row is a data break
MAX_DIVIDEND_FRACTION = 0.5
WARMUP_CALENDAR_DAYS = 400      # ~270 trading days: covers the 200-day SMA plus its 20-day slope

# name -> (function of one symbol's columns, dtype). float32 keeps the full
# panel (~10M rows) to a few GB.
INDICATORS = {
    'sma5':     lambda s: ind.sma(s['close'], 5),
    'sma20':    lambda s: ind.sma(s['close'], 20),
    'sma200':   lambda s: ind.sma(s['close'], 200),
    'ema10':    lambda s: ind.ema(s['close'], 10),
    'std20':    lambda s: ind.rolling_std(s['close'], 20),   # Bollinger: sma20 ± k * std20
    'atr14':    lambda s: ind.atr(s['high'], s['low'], s['close'], 14),
    'rsi2':     lambda s: ind.rsi(s['close'], 2),
    'adv20':    lambda s: ind.sma(s['close_raw'] * s['volume'], 20),   # average $ turnover
}
DERIVED = {
    # 200-day SMA at or above its value 20 trading days earlier
    'sma200_rising': lambda s, cols: ind.rising(cols['sma200'], 20),
}


def to_trading_date(unix_seconds):
    """stockdb timestamps -> naive trading dates. endofday stores midnight
    Brisbane time (14:00 UTC the day before) and dividends midnight Sydney
    time (13:00 UTC in daylight saving), so read as UTC they land on the
    previous day; Sydney local time gets both right."""
    return (pd.to_datetime(unix_seconds, unit='s', utc=True)
            .dt.tz_convert('Australia/Sydney').dt.normalize().dt.tz_localize(None))


def _ts(day):
    """A date bound -> stockdb timestamp (midnight Sydney)."""
    return int(pd.Timestamp(day).tz_localize('Australia/Sydney').timestamp())


def _connect(db_path):
    conn = sqlite3.connect(f'file:{db_path}?mode=ro', uri=True)
    conn.execute('PRAGMA cache_size=-262144')
    return conn


def _index_codes(conn):
    return {r[0] for r in conn.execute("SELECT symbol FROM symbols WHERE industry = 'Index'")}


def load_eod(db_path, start=None, end=None, symbols=None):
    """Raw endofday rows for ordinary 3-character codes, as a long DataFrame,
    plus counts of what was cleaned."""
    where, args = ['length(symbol) = 3'], []
    if start is not None:
        where.append('date >= ?')
        args.append(_ts(start) - 3600)
    if end is not None:
        where.append('date <= ?')
        args.append(_ts(end) + 3600)
    if symbols:
        where.append(f"symbol IN ({','.join('?' * len(symbols))})")
        args += list(symbols)
    with _connect(db_path) as conn:
        df = pd.read_sql_query(
            f"SELECT symbol, date, open, high, low, close, volume FROM endofday "
            f"WHERE {' AND '.join(where)} ORDER BY symbol, date", conn, params=args)
        indices = _index_codes(conn)
    stats = {'rows_loaded': len(df)}
    df = df[~df['symbol'].isin(indices)]
    stats['index_rows_dropped'] = stats['rows_loaded'] - len(df)
    bad = (df[['open', 'high', 'low', 'close']] <= 0).any(axis=1) | df[['open', 'high', 'low', 'close']].isna().any(axis=1)
    stats['bad_price_rows_dropped'] = int(bad.sum())
    df = df[~bad].copy()
    hi = df[['open', 'high', 'close']].max(axis=1)
    lo = df[['open', 'low', 'close']].min(axis=1)
    stats['high_low_repaired'] = int(((hi != df['high']) | (lo != df['low'])).sum())
    df['high'], df['low'] = hi, lo
    df['volume'] = df['volume'].fillna(0)
    # A no-trade row's price is the last trade's. Some (e.g. holiday rows
    # like Easter 2020) hold a stale, unadjusted price instead, which would
    # feed close-based rules and indicators a bogus close
    traded = df['volume'] > 0
    last = df['close'].where(traded).groupby(df['symbol'], sort=False).ffill()
    flat = ~traded & last.notna()
    stats['no_trade_rows_reset'] = int((flat & ((df['close'] / last - 1).abs() > 0.005)).sum())
    for k in ('open', 'high', 'low', 'close'):
        df.loc[flat, k] = last[flat]
    df['date'] = to_trading_date(df['date'])
    return df.reset_index(drop=True), stats


def load_dividends(db_path, symbols=None):
    with _connect(db_path) as conn:
        q = "SELECT symbol, ex_date, amount FROM dividends WHERE currency = 'AUD' AND amount > 0"
        df = pd.read_sql_query(q, conn)
    df['ex_date'] = to_trading_date(df['ex_date'])
    if symbols is not None:
        df = df[df['symbol'].isin(set(symbols))]
    return df


def adjustment_factors(dates, closes, ex_dates, amounts):
    """Back-adjustment factor per row for one symbol (1.0 after the last
    ex-date), and the number of dividends applied and skipped.

    dates: the symbol's trading days, ascending (numpy datetime64).
    A dividend going ex on a day with no row still adjusts the rows before it.
    """
    n = len(dates)
    mult = np.ones(n)
    applied = skipped = 0
    for ex, amt in zip(ex_dates, amounts):
        i = np.searchsorted(dates, ex, side='left')   # first row on or after the ex-date
        if i == 0 or i == n:
            continue                                   # no price before it, or none after (not yet ex)
        frac = amt / closes[i - 1]
        if not 0 < frac < MAX_DIVIDEND_FRACTION:
            skipped += 1
            continue
        mult[i - 1] *= 1.0 - frac
        applied += 1
    # Row t is multiplied by every factor at or after it
    return np.cumprod(mult[::-1])[::-1], applied, skipped


STALE_DAYS = 30   # a code whose data stops this long before the panel's end has gone


def _last_bars(db_path, df):
    """Final row of each code that's no longer trading: its data stops
    STALE_DAYS or more before the panel's last day, or symbols.current = 0
    and it stops before that day. (About 100 codes that stopped trading
    aren't in symbols at all, so current alone misses them.)"""
    with _connect(db_path) as conn:
        gone = {r[0] for r in conn.execute('SELECT symbol FROM symbols WHERE current = 0')}
    last = df.groupby('symbol', sort=False).tail(1)
    end = df['date'].max()
    stopped = last['date'] < end - pd.Timedelta(days=STALE_DAYS)
    idx = last.index[stopped | (last['symbol'].isin(gone) & (last['date'] < end))]
    out = np.zeros(len(df), dtype=bool)
    out[idx] = True
    return out


def _segments(symbols):
    """(start, stop) row ranges of each symbol in a symbol-sorted column."""
    s = symbols.to_numpy()
    cut = np.flatnonzero(s[1:] != s[:-1]) + 1
    starts = np.concatenate([[0], cut])
    stops = np.concatenate([cut, [len(s)]])
    return list(zip(starts, stops))


def add_indicators(df, names=None):
    """Add indicator columns (float32), computed per symbol over its own
    trading rows. names: subset of INDICATORS / DERIVED (default all)."""
    names = list(names or (list(INDICATORS) + list(DERIVED)))
    base = {k: df[k].to_numpy(np.float64) for k in ('open', 'high', 'low', 'close', 'close_raw', 'volume')}
    need = [n for n in names if n in INDICATORS]
    derived = [n for n in names if n in DERIVED]
    if 'sma200_rising' in derived and 'sma200' not in need:
        need.append('sma200')
    out = {n: np.full(len(df), np.nan, dtype=np.float32) for n in need + derived}
    for a, b in _segments(df['symbol']):
        s = {k: v[a:b] for k, v in base.items()}
        cols = {}
        for n in need:
            cols[n] = INDICATORS[n](s)
            out[n][a:b] = cols[n]
        for n in derived:
            out[n][a:b] = DERIVED[n](s, cols)
    for n, v in out.items():
        df[n] = v
    return df


def build_panel(db_path, start='2000-01-01', end=None, symbols=None, indicators=None):
    """The panel from `start` (indicators are warmed up on the
    WARMUP_CALENDAR_DAYS before it). Not cached; see load_panel."""
    t0 = time.time()
    load_from = pd.Timestamp(start) - pd.Timedelta(days=WARMUP_CALENDAR_DAYS) if start else None
    df, stats = load_eod(db_path, load_from, end, symbols)
    df['close_raw'] = df['close']

    # Dividend adjustment
    divs = load_dividends(db_path, df['symbol'].unique())
    by_sym = {s: g for s, g in divs.groupby('symbol')}
    factor = np.ones(len(df))
    dates = df['date'].to_numpy()
    closes = df['close'].to_numpy(np.float64)
    applied = skipped = 0
    sym_col = df['symbol'].to_numpy()
    for a, b in _segments(df['symbol']):
        g = by_sym.get(sym_col[a])
        if g is None:
            continue
        f, ap, sk = adjustment_factors(dates[a:b], closes[a:b], g['ex_date'].to_numpy(), g['amount'].to_numpy())
        factor[a:b] = f
        applied += ap
        skipped += sk
    for k in ('open', 'high', 'low', 'close'):
        df[k] = df[k].to_numpy(np.float64) * factor
    df['adj_factor'] = factor
    stats.update(dividends_applied=applied, dividends_skipped=skipped,
                 symbols_with_dividends=len(by_sym))

    df['traded'] = df['volume'].to_numpy() > 0
    # Traded days in the last 20: no-trade days carry the last price (true
    # range ~0), which understates ATR, and one big day can lift adv20
    df['traded20'] = (df.groupby('symbol', sort=False)['traded']
                      .transform(lambda t: t.rolling(20, min_periods=20).sum()).astype(np.float32))
    # Data breaks: a traded open more than 3x or under 1/3 of the previous
    # close (as traded). Almost all are unadjusted splits/consolidations,
    # demergers or a reused code, not trades anyone could have made
    prev = df.groupby('symbol', sort=False)['close_raw'].shift()
    ratio = (df['open'] / df['adj_factor']) / prev
    df['gap_break'] = df['traded'] & ((ratio > MAX_GAP) | (ratio < 1 / MAX_GAP))
    stats['gap_breaks'] = int(df['gap_break'].sum())
    df['last_bar'] = _last_bars(db_path, df)
    # Whether the dividends table has any rows for the code: uncovered codes
    # (most delisted ones) aren't dividend-adjusted, so an ex-dividend drop
    # can look like a pullback
    df['div_covered'] = df['symbol'].isin(set(by_sym))
    add_indicators(df, indicators)

    if start:
        df = df[df['date'] >= pd.Timestamp(start)].reset_index(drop=True)
    stats.update(rows=len(df), symbols=int(df['symbol'].nunique()),
                 first_date=str(df['date'].min().date()) if len(df) else None,
                 last_date=str(df['date'].max().date()) if len(df) else None,
                 seconds=round(time.time() - t0, 1))
    df.attrs['stats'] = stats
    return df


def _cache_key(db_path, start, end, symbols, indicators):
    with _connect(db_path) as conn:
        max_eod = conn.execute('SELECT max(date) FROM endofday').fetchone()[0]
        n_div, max_div = conn.execute('SELECT count(*), max(ex_date) FROM dividends').fetchone()
    raw = f"{CACHE_VERSION}|{max_eod}|{n_div}|{max_div}|{start}|{end}|{sorted(symbols or [])}|{indicators}"
    return hashlib.md5(raw.encode()).hexdigest()[:12]


def panel_info(df):
    """The panel snapshot a result was computed from, for result files."""
    st = df.attrs.get('stats', {})
    return {'cache_key': df.attrs.get('cache_key'), 'cache_version': CACHE_VERSION,
            **{k: st.get(k) for k in ('last_date', 'rows', 'symbols', 'dividends_applied',
                                      'no_trade_rows_reset', 'gap_breaks')}}


def load_panel(db_path, start='2000-01-01', end=None, symbols=None, indicators=None,
               cache_dir='analysis/cache'):
    """build_panel, cached as a pickle until endofday or dividends change."""
    key = _cache_key(db_path, start, end, symbols, indicators)
    path = os.path.join(cache_dir, f'strategy_panel_{key}.pkl')
    if os.path.exists(path):
        with open(path, 'rb') as f:
            df = pickle.load(f)
        log.info('Loaded panel from %s (%d rows)', path, len(df))
        df.attrs['cache_key'] = key
        return df
    df = build_panel(db_path, start, end, symbols, indicators)
    df.attrs['cache_key'] = key
    os.makedirs(cache_dir, exist_ok=True)
    tmp = path + '.tmp'
    with open(tmp, 'wb') as f:
        pickle.dump(df, f, protocol=pickle.HIGHEST_PROTOCOL)
    os.replace(tmp, path)
    log.info('Built panel in %.0fs, cached to %s', df.attrs['stats']['seconds'], path)
    return df


def load_index(db_path, symbol='XAO', start=None, end=None):
    """An index's daily closes (Series indexed by date), e.g. the All
    Ordinaries for the benchmark and the market regime."""
    with _connect(db_path) as conn:
        q, args = 'SELECT date, close FROM endofday WHERE symbol = ? AND close > 0', [symbol]
        if start is not None:
            q += ' AND date >= ?'
            args.append(_ts(start) - 3600)
        if end is not None:
            q += ' AND date <= ?'
            args.append(_ts(end) + 3600)
        df = pd.read_sql_query(q + ' ORDER BY date', conn, params=args)
    return pd.Series(df['close'].to_numpy(), index=pd.DatetimeIndex(to_trading_date(df['date'])), name=symbol)
