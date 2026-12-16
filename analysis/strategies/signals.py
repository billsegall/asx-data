# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""Entry triggers for the rulebook's three models, and the signal study:
does a trigger predict the stock's return over the next days, compared with
every other liquid stock bought on the same day?

Triggers are flagged on the signal day t (known at its close); the trade
would enter at the open of t+1 (RULEBOOK 3.1). Everything here works on the
long panel from data.load_panel, vectorised within each symbol's rows.
"""

import numpy as np
import pandas as pd

HORIZONS = (1, 3, 5, 10, 20)


# ---------------------------------------------------------------------------
# Per-symbol helpers on the long panel
# ---------------------------------------------------------------------------

def _first_rows(df):
    """True on each symbol's first row."""
    s = df['symbol'].to_numpy()
    first = np.ones(len(s), dtype=bool)
    first[1:] = s[1:] != s[:-1]
    return first


def _segment_bounds(df):
    """(segment start, segment end exclusive) row index for every row."""
    first = _first_rows(df)
    starts = np.flatnonzero(first)
    stops = np.append(starts[1:], len(df))
    seg = np.cumsum(first) - 1
    return starts[seg], stops[seg]


def _prev(x, first, fill=np.nan):
    """x one row earlier within the symbol."""
    out = np.empty(len(x), dtype=np.float64 if fill is np.nan else np.asarray(x).dtype)
    out[0] = fill
    out[1:] = x[:-1]
    out[first] = fill
    return out


def _last_true_index_before(flag, first):
    """For each row, the index of the latest row strictly before it (same
    symbol) where flag is True, or -1."""
    idx = np.where(flag, np.arange(len(flag)), -1)
    # Running max within symbol: reset at each symbol's first row
    seg_start = np.maximum.accumulate(np.where(first, np.arange(len(flag)), 0))
    run = np.maximum.accumulate(idx)
    run = np.where(run >= seg_start, run, -1)
    out = np.full(len(flag), -1)
    out[1:] = run[:-1]
    out[first] = -1
    return out


def universe_mask(df, min_adv=1_000_000, min_price=0.5, min_traded=15):
    """RULEBOOK 2.1-2.3, evaluated on each row as a signal day."""
    return ((df['adv20'].to_numpy() >= min_adv) & (df['close_raw'].to_numpy() >= min_price)
            & df['traded'].to_numpy() & (df['traded20'].to_numpy() >= min_traded))


# ---------------------------------------------------------------------------
# Triggers: boolean arrays over panel rows (signal day t), plus a stretch score
# ---------------------------------------------------------------------------

def m1_triggers(df, stretch=2.0, window=3, stabilise=True):
    """Model 1 (RULEBOOK 5.1-5.2). A stretch day s: close <= SMA20 - stretch x
    ATR14. Trigger: the first up-close t with s < t <= s + window (no up-close
    between s and t; s is the latest stretch day after the previous up-close). stabilise=False triggers on the first stretch day of a
    run instead (no waiting for the up-close), for comparison.
    Score: (SMA20 - close) / ATR on the latest stretch day."""
    first = _first_rows(df)
    close = df['close'].to_numpy(np.float64)
    sma20, atr = df['sma20'].to_numpy(np.float64), df['atr14'].to_numpy(np.float64)
    depth = (sma20 - close) / atr
    is_stretch = depth >= stretch
    if not stabilise:
        prev = _prev(is_stretch.astype(float), first, 0.0) > 0
        return is_stretch & ~prev, depth
    trig, s = after_up_close(df, is_stretch, window)
    score = np.where(s >= 0, depth[np.maximum(s, 0)], np.nan)
    return trig, score


def after_up_close(df, flag, window=3):
    """(trigger, s): the first up-close t with s < t <= s + window, where s
    is the latest flagged row before t and came after the previous up-close
    (so an up-close that's itself still flagged doesn't start a new wait).
    s is -1 where there's no flagged row before."""
    first = _first_rows(df)
    close = df['close'].to_numpy(np.float64)
    up = close > _prev(close, first)
    s = _last_true_index_before(flag, first)
    u = _last_true_index_before(up, first)
    rows = np.arange(len(df))
    return up & (s >= 0) & (rows - s <= window) & (u < s), s


def m2_triggers(df, k=2.0):
    """Model 2 (RULEBOOK 6.1-6.2): the first close back at or above the lower
    band after one or more closes below it. Score: -(z-score the day before),
    so deeper is larger."""
    first = _first_rows(df)
    close = df['close'].to_numpy(np.float64)
    mid, sd = df['sma20'].to_numpy(np.float64), df['std20'].to_numpy(np.float64)
    below = close < mid - k * sd
    prev_below = _prev(below.astype(float), first, 0.0) > 0
    inside = (close >= mid - k * sd) & ~np.isnan(sd)
    with np.errstate(divide='ignore', invalid='ignore'):
        z = (close - mid) / sd
    return inside & prev_below, -_prev(z, first)


def m3_triggers(df, rsi_max=10.0, wait_up_close=False, window=3):
    """Model 3 (RULEBOOK 7.1): RSI2 < rsi_max with close > SMA200, first day
    of a run (a stock already in the condition yesterday isn't a new entry).
    wait_up_close (variant): trigger on the first up-close within `window`
    days after a day in the condition instead.
    Score: rsi_max - RSI2 (on the condition day)."""
    first = _first_rows(df)
    close = df['close'].to_numpy(np.float64)
    rsi2, sma200 = df['rsi2'].to_numpy(np.float64), df['sma200'].to_numpy(np.float64)
    cond = (rsi2 < rsi_max) & (close > sma200)
    score = rsi_max - rsi2
    if wait_up_close:
        trig, s = after_up_close(df, cond, window)
        return trig, np.where(s >= 0, score[np.maximum(s, 0)], np.nan)
    prev = _prev(cond.astype(float), first, 0.0) > 0
    return cond & ~prev, score


# ---------------------------------------------------------------------------
# Forward returns
# ---------------------------------------------------------------------------

def forward_returns(df, horizons=HORIZONS):
    """Return from the open of t+1 (the entry) to the close of t+h, per row
    as signal day t, in dividend-adjusted prices. If the code stops trading
    first (last_bar), the return runs to its final close. NaN where t+1
    isn't a traded day (no fill) or the horizon runs past the data."""
    start, stop = _segment_bounds(df)
    rows = np.arange(len(df))
    opn, close = df['open'].to_numpy(np.float64), df['close'].to_numpy(np.float64)
    traded, last_bar = df['traded'].to_numpy(), df['last_bar'].to_numpy()
    entry = rows + 1
    ok = (entry < stop)
    entry_c = np.minimum(entry, len(df) - 1)
    ok &= traded[entry_c]
    out = {}
    seg_last = stop - 1
    ended = last_bar[seg_last]          # the code stopped trading within the data
    for h in horizons:
        j = rows + h
        beyond = j > seg_last
        jj = np.where(beyond & ended, seg_last, np.minimum(j, len(df) - 1))
        valid = ok & (~beyond | ended) & (jj >= entry_c)
        r = np.where(valid, close[jj] / opn[entry_c] - 1.0, np.nan)
        out[h] = r
    return out


# ---------------------------------------------------------------------------
# The study
# ---------------------------------------------------------------------------

def _summarise(r, excess, dates):
    """Stats for one horizon. The t-stat is across signal dates (each date's
    mean excess return), so stocks moving together on a day count once."""
    m = ~np.isnan(r)
    r, excess, dates = r[m], excess[m], dates[m]
    if not len(r):
        return None
    per_date = pd.Series(excess).groupby(dates).mean()
    nd = len(per_date)
    t = per_date.mean() / (per_date.std(ddof=1) / np.sqrt(nd)) if nd > 2 and per_date.std() > 0 else np.nan
    # excess: each signal date weighted equally (matches the t-stat), so a
    # crash day with hundreds of triggers doesn't swamp the rest;
    # excess_per_trade weights every trigger equally
    return {'n': int(len(r)), 'dates': nd,
            'mean': float(r.mean()), 'median': float(np.median(r)),
            'excess': float(per_date.mean()), 'excess_per_trade': float(excess.mean()),
            'hit': float((r > 0).mean()), 'beat': float((excess > 0).mean()), 't': float(t)}


def study(df, triggers, fwd, base_mask, groups, horizons=HORIZONS):
    """triggers: {name: bool array}. fwd: forward_returns(df). base_mask: the
    universe rows of the period (the comparison set). groups: {group name:
    bool array} splits applied to every trigger ('all' is added).
    Excess return = the trigger's return minus the mean return of every
    universe row with the same signal date.
    Returns a long DataFrame: trigger, group, horizon, stats."""
    dates = df['date'].to_numpy()
    rows = []
    groups = {'all': np.ones(len(df), dtype=bool), **groups}
    for h in horizons:
        r = fwd[h]
        base = base_mask & ~np.isnan(r)
        day_mean = pd.Series(r[base]).groupby(dates[base]).mean()
        bench = pd.Series(dates).map(day_mean).to_numpy(np.float64)
        excess = r - bench
        s = _summarise(r[base], excess[base], dates[base])
        rows.append({'trigger': 'universe (every liquid stock-day)', 'group': 'all', 'horizon': h, **s})
        for tname, trig in triggers.items():
            for gname, g in groups.items():
                m = trig & base & g
                s = _summarise(r[m], excess[m], dates[m])
                if s:
                    rows.append({'trigger': tname, 'group': gname, 'horizon': h, **s})
    return pd.DataFrame(rows)


def market_regime(df, index_close):
    """True on rows whose date has the index above its own 200-day SMA
    (index_close: Series by date, e.g. data.load_index(db, 'XAO'))."""
    up = index_close > index_close.rolling(200).mean()
    return pd.Series(df['date'].to_numpy()).map(up).fillna(False).to_numpy(bool)
