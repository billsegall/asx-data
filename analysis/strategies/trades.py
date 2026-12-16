# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""Trade layer: every qualifying trigger simulated on its own, bar by bar,
from the entry to the exit, under the RULEBOOK's rules.

A trade's path doesn't depend on its size (fractional dollar positions,
percentage slippage), so each trigger is simulated once here and the
portfolio layer (portfolio.py) only chooses which trades to take and how big.

Per bar the order is (RULEBOOK 3.4-3.6):
  0. a data break (panel 'gap_break': an unadjusted split, demerger or
     reused code) ends the trade at the previous close ('data_break');
  1. an exit decided at the previous close fills at this open, if the stock
     trades today (otherwise it waits for the next traded day);
  2. intraday levels, all fixed at the previous close: the hard stop, the
     breakeven floor (from the day after it's set), and Model 2's midline.
     A gap through a stop fills at the open; a touch fills at the stop; a
     stop and a profit level in the same bar: the stop wins. Not on no-trade
     rows, whose low is just the carried price;
  3. at the close: a delisted code's final row exits at that close; the last
     row before the period end exits there ('period_end'); otherwise the
     model updates its state (hand-off) and then applies its exits for the
     current phase.

Prices are dividend-adjusted throughout (RULEBOOK 3.3). Slippage is applied
to every fill here; brokerage ($ per fill) is applied by the portfolio.
"""

import math

import numpy as np
import pandas as pd

from . import signals as sg
from .config import FIXED, M1, M2, M3

FIELDS = ('open', 'high', 'low', 'close', 'sma5', 'sma20', 'ema10', 'std20', 'atr14', 'rsi2',
          'adv20', 'traded20', 'sma200', 'sma200_rising', 'close_raw')


class Arrays:
    """Numpy columns of a panel slice (sorted by symbol, date), with each
    row's segment end (exclusive)."""

    def __init__(self, df):
        self.df = df
        for f in FIELDS:
            setattr(self, f, df[f].to_numpy(np.float64))
        self.traded = df['traded'].to_numpy(bool)
        self.gap_break = (df['gap_break'].to_numpy(bool) if 'gap_break' in df
                          else np.zeros(len(df), bool))
        self.last_bar = df['last_bar'].to_numpy(bool)
        self.date = df['date'].to_numpy()
        self.symbol = df['symbol'].to_numpy()
        _, self.seg_stop = sg._segment_bounds(df)


def slice_panel(panel, start, end, lookback_days=60):
    """Rows from a little before `start` (for the previous-close levels at
    entry) to `end`. Cutting at `end` makes every trade stop there: no path
    can read past the period."""
    lo = pd.Timestamp(start) - pd.Timedelta(days=lookback_days)
    m = (panel['date'] >= lo) & (panel['date'] <= pd.Timestamp(end))
    return panel[m].reset_index(drop=True)


def _in_seasons(dates):
    d = pd.DatetimeIndex(dates)
    md = d.month * 100 + d.day
    return ((md >= 201) & (md <= 315)) | ((md >= 801) & (md <= 915))


def candidates(df, cfg, start, end):
    """Signal rows t (with a ranking score) whose trigger fires on a
    universe day inside [start, end]."""
    if cfg.model == FIXED:
        return candidates(df, cfg.trigger_cfg, start, end)
    if cfg.model == M1:
        trig, score = sg.m1_triggers(df, stretch=cfg.stretch, window=cfg.window)
    elif cfg.model == M2:
        trig, score = sg.m2_triggers(df, cfg.k)
    elif cfg.model == M3:
        trig, score = sg.m3_triggers(df, cfg.rsi_max, wait_up_close=cfg.wait_up_close)
    else:
        raise ValueError(cfg.model)
    u = cfg.common.universe
    dates = df['date'].to_numpy()
    m = trig & sg.universe_mask(df, u.min_adv, u.min_price, u.min_traded)
    m &= (dates >= np.datetime64(pd.Timestamp(start))) & (dates <= np.datetime64(pd.Timestamp(end)))
    if getattr(cfg, 'trend_filter', False):
        m &= df['sma200_rising'].to_numpy() == 1
    if u.skip_reporting_seasons:
        m &= ~_in_seasons(dates)
    m &= ~near_break(df)
    rows = np.flatnonzero(m)
    return rows, score[rows]


BREAK_LOOKBACK = 200
MIN_RISK = 0.001          # below this initial risk (fraction of entry), R is undefined


def near_break(df, lookback=BREAK_LOOKBACK):
    """Rows with a data break (panel 'gap_break') in the previous `lookback`
    rows of the code or on the next row (the entry): their indicators span
    the break, so a trigger there may be the break itself."""
    if 'gap_break' not in df:
        return np.zeros(len(df), bool)
    b = df['gap_break'].to_numpy(bool).astype(np.int64)
    first = sg._first_rows(df)
    seg = np.cumsum(first)
    c = np.concatenate([[0], np.cumsum(b)])
    rows = np.arange(len(df))
    start = np.maximum.accumulate(np.where(first, rows, 0))
    lo = np.maximum(rows - lookback, start)
    nxt = np.minimum(rows + 1, len(df) - 1)
    same = seg[nxt] == seg
    hi = np.where(same, nxt, rows)
    return (c[hi + 1] - c[lo]) > 0


def swing_low(A, t, k):
    """Lowest low from the first close below the lower band (SMA20 - k SD20)
    in the excursion that ends at trigger row t, to t itself."""
    stop = A.seg_stop[t]
    lo = A.low[t]
    r = t - 1
    while r >= 0 and A.seg_stop[r] == stop and A.close[r] < A.sma20[r] - k * A.std20[r]:
        lo = min(lo, A.low[r])
        r -= 1
    return lo


def simulate(A, t, cfg):
    """One trade from signal row t, or None if it can't enter (the next row
    isn't a traded day in the period) or, for Model 2, a dict with only
    'skipped' when the entry opens at or below the stop."""
    c = cfg.common
    e = t + 1
    last = A.seg_stop[t] - 1
    if e > last or not A.traded[e]:
        return None
    slip = c.costs.slippage(A.adv20[t])
    entry = A.open[e] * (1 + slip)
    atr_t = A.atr14[t]
    model = cfg.model

    stop = -math.inf
    if model == M1:
        stop = A.open[e] - cfg.stop_atr * atr_t
    elif model == M2:
        stop = swing_low(A, t, cfg.k)
        if A.open[e] <= stop:
            return {'skipped': 'opened at or below the swing low', 'signal_row': t}
    elif model == M3 and cfg.catastrophe_atr:
        stop = A.open[e] - cfg.catastrophe_atr * atr_t
    risk_frac = (entry - stop) / entry if stop > -math.inf else math.nan

    be_level = entry * (1 + c.breakeven_buffer)
    be_from = None            # day index from which the breakeven floor is active
    phase = 'rev'
    remaining = 1.0
    legs = []                 # (fraction, row, price, reason, timing)
    pending = None            # exit reason decided at a close, filled at the next traded open
    highest = -math.inf
    lo_seen, hi_seen = math.inf, -math.inf
    handoff_run = 0
    rsi_ok = False
    partial_done = False

    def sell(frac, r, price, reason, timing):
        nonlocal remaining
        legs.append((frac, r, price, reason, timing))
        remaining -= frac

    r = e
    while r <= last:
        k = r - e
        traded = A.traded[r]
        # 0. A data break (unadjusted split etc.): out at the last close before it
        if A.gap_break[r] and r > e:
            sell(remaining, r - 1, A.close[r - 1] * (1 - slip), 'data_break', 'close')
            break
        # 1. Exit decided at the previous close
        if pending and traded:
            sell(remaining, r, A.open[r] * (1 - slip), pending, 'open')
            break
        # 2. Intraday levels (set at the previous close)
        if traded and not pending:
            be_on = be_from is not None and k >= be_from
            level = max(stop, be_level if be_on else -math.inf)
            if level > -math.inf and (A.open[r] <= level or A.low[r] <= level):
                px = A.open[r] if A.open[r] <= level else level
                reason = 'breakeven' if be_on and be_level >= stop else 'stop'
                lo_seen = min(lo_seen, A.low[r])
                hi_seen = max(hi_seen, A.high[r])
                sell(remaining, r, px * (1 - slip), reason, 'intraday')
                break
            if model == M2 and not partial_done:
                mid = A.sma20[r - 1]
                if A.high[r] >= mid:
                    px = max(A.open[r], mid) * (1 - slip)
                    lo_seen = min(lo_seen, A.low[r])
                    hi_seen = max(hi_seen, A.high[r])
                    if not cfg.handoff:
                        sell(remaining, r, px, 'midline', 'intraday')
                        break
                    sell(cfg.partial * remaining, r, px, 'midline', 'intraday')
                    partial_done = True
                    if cfg.breakeven:
                        be_from = k + 1
        if traded:
            lo_seen = min(lo_seen, A.low[r])
            hi_seen = max(hi_seen, A.high[r])
        # 3. The close
        cl = A.close[r]
        highest = max(highest, cl)
        if A.last_bar[r]:
            px = cl * 0.5 if (c.delist_haircut and A.traded20[r] == 0) else cl
            sell(remaining, r, px * (1 - slip), 'delisted', 'close')
            break
        if r == last:
            sell(remaining, r, cl * (1 - slip), 'period_end', 'close')
            break
        if pending:
            r += 1
            continue
        exit_reason = None
        if model == FIXED:
            if k == cfg.horizon - 1:
                sell(remaining, r, cl, 'horizon', 'close')
                break
        elif model == M1:
            if phase == 'rev':
                handoff_run = handoff_run + 1 if cl > A.sma20[r] else 0
                if handoff_run >= cfg.handoff_closes:
                    if not cfg.handoff:
                        exit_reason = 'mean_reached'
                    else:
                        phase = 'mom'
                        if cfg.breakeven:
                            be_from = k + 1
                if phase == 'rev' and not exit_reason:
                    if k == cfg.day3 and cfg.day3_test != 'off':
                        if cfg.day3_test == 'pnl':
                            fail = cl < entry
                        else:
                            fail = not (cl >= entry + 0.5 * atr_t or cl > A.sma5[r])
                        if fail:
                            exit_reason = 'day3'
                    if not exit_reason and k >= cfg.max_days:
                        exit_reason = 'time_limit'
            elif cl < highest - cfg.trail_atr * A.atr14[r]:
                exit_reason = 'trail'
        elif model == M2:
            if not partial_done:
                if k >= cfg.max_days:
                    exit_reason = 'time_limit'
            elif cl < A.ema10[r]:
                exit_reason = 'ema10'
        elif model == M3:
            if phase == 'rev':
                if A.rsi2[r] > cfg.rsi_exit_above:
                    rsi_ok = True
                if cl > A.sma5[r]:
                    if not cfg.handoff:
                        exit_reason = 'sma5_reached'
                    else:
                        phase = 'mom'
                if phase == 'rev' and not exit_reason:
                    if cfg.rsi_test and k >= cfg.rsi_days and not rsi_ok:
                        exit_reason = 'rsi_test'
                    elif k >= cfg.max_days:
                        exit_reason = 'time_limit'
            elif cl < (1 - cfg.trail_pct) * highest:
                exit_reason = 'trail'
        if exit_reason:
            if c.exit_fill == 'close':
                sell(remaining, r, cl * (1 - slip), exit_reason, 'close')
                break
            pending = exit_reason
        r += 1

    ret = sum(f * px for f, _, px, _, _ in legs) / entry - 1.0
    exit_row = legs[-1][1]
    return {
        'symbol': A.symbol[t], 'signal_row': t, 'signal_date': A.date[t],
        'entry_row': e, 'entry_date': A.date[e], 'entry': entry, 'stop': stop,
        'risk_frac': risk_frac, 'legs': legs,
        'exit_row': exit_row, 'exit_date': A.date[exit_row], 'reason': legs[-1][3],
        'ret': ret, 'r_multiple': ret / risk_frac if risk_frac >= MIN_RISK else math.nan,
        'mae': lo_seen / entry - 1.0, 'mfe': hi_seen / entry - 1.0,
        'days': exit_row - e, 'adv20': A.adv20[t],
    }


def simulate_all(A, cfg, start, end):
    """(trades DataFrame, number skipped) for every candidate in [start, end]."""
    rows, scores = candidates(A.df, cfg, start, end)
    out, skipped = [], 0
    for t, s in zip(rows, scores):
        tr = simulate(A, t, cfg)
        if tr is None:
            continue
        if 'skipped' in tr:
            skipped += 1
            continue
        tr['score'] = s
        out.append(tr)
    return pd.DataFrame(out), skipped


def random_control(A, cfg, start, end, n=20000, seed=7):
    """The model's exits applied to n random entry days instead of its
    triggers: universe days in [start, end] away from data breaks (Model 3:
    also close > SMA200, its trend condition). If the triggers don't beat
    this, the entry adds nothing. Not for Model 2 (its stop needs a band
    excursion). Returns a trades DataFrame."""
    df = A.df
    u = cfg.common.universe
    dates = df['date'].to_numpy()
    m = sg.universe_mask(df, u.min_adv, u.min_price, u.min_traded) & ~near_break(df)
    m &= (dates >= np.datetime64(pd.Timestamp(start))) & (dates <= np.datetime64(pd.Timestamp(end)))
    if cfg.model == M3:
        m &= df['close'].to_numpy() > df['sma200'].to_numpy()
    pool = np.flatnonzero(m)
    rng = np.random.default_rng(seed)
    out = []
    for t in rng.choice(pool, size=min(n, len(pool)), replace=False):
        x = simulate(A, t, cfg)
        if x is not None and 'skipped' not in x:
            out.append(x)
    return pd.DataFrame(out)


def trace(A, tr):
    """A trade day by day: date, OHLC and the levels, for checking against a
    chart. Returns a DataFrame."""
    rows = range(tr['signal_row'], tr['exit_row'] + 1)
    cols = {'date': A.date, 'open': A.open, 'high': A.high, 'low': A.low, 'close': A.close,
            'sma5': A.sma5, 'sma20': A.sma20, 'ema10': A.ema10, 'atr14': A.atr14, 'rsi2': A.rsi2}
    df = pd.DataFrame({k: [v[r] for r in rows] for k, v in cols.items()})
    df.insert(1, 'day', [r - tr['entry_row'] for r in rows])
    legs = {r: f"{reason} {frac:.0%} @ {px:.4g} ({timing})" for frac, r, px, reason, timing in tr['legs']}
    df['event'] = [('ENTRY @ %.4g' % tr['entry'] if r == tr['entry_row'] else '') + legs.get(r, '') for r in rows]
    return df
