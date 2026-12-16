# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""Portfolio layer: which of the trade layer's trades are taken, and how big
(RULEBOOK 3.9-3.10, 4).

A daily loop over the period's trading dates. On each date D:
  1. exits that fill at D's open (decided at D-1's close) pay out, freeing
     cash and slots before the open's entries;
  2. entries at D's open, from the trades signalled at D-1's close, biggest
     score first, while slots and cash last. Sized from equity marked at
     D-1's close: 1% of equity at risk to the initial stop, capped at 10% of
     equity (Model 3, with no stop: a flat 10%), and at the cash on hand;
  3. intraday and closing exits pay out (that cash is free from D+1);
  4. equity is marked at D's close.
One position per code; after a losing exit the code is blocked for
`reentry_wait` trading days. Brokerage is charged per fill here; slippage is
already in the trade layer's prices.
"""

import numpy as np
import pandas as pd

from .config import M3, Portfolio


def run(A, trades, cfg, pcfg=Portfolio(), start=None, end=None):
    """(equity Series by date, taken trades DataFrame with $ columns)."""
    dates = np.unique(A.date)
    if start is not None:
        dates = dates[dates >= np.datetime64(pd.Timestamp(start))]
    if end is not None:
        dates = dates[dates <= np.datetime64(pd.Timestamp(end))]
    day_index = {d: i for i, d in enumerate(dates)}
    brok = cfg.common.costs.brokerage
    flat = cfg.model == M3

    # Trades by entry date; legs by date
    by_entry = {}
    for rec in trades.to_dict('records') if len(trades) else []:
        by_entry.setdefault(rec['entry_date'], []).append(rec)
    for lst in by_entry.values():
        lst.sort(key=lambda r: -(r['score'] if r['score'] == r['score'] else -np.inf))

    cash = pcfg.capital
    equity_prev = pcfg.capital
    open_pos = {}          # symbol -> position dict
    blocked = {}           # symbol -> last blocked day index
    taken = []
    equity = np.empty(len(dates))
    exposure = np.zeros(len(dates))

    def pay(pos, leg):
        nonlocal cash
        frac, _, px, _, _ = leg
        proceeds = pos['dollars'] * frac * px / pos['entry']
        cash += proceeds - brok
        pos['proceeds'] += proceeds
        pos['fills'] += 1
        pos['remaining'] -= frac

    def close_out(sym, i):
        pos = open_pos.pop(sym)
        rec = pos['trade']
        pnl = pos['proceeds'] - pos['dollars'] - brok * pos['fills']
        taken.append({**{k: rec[k] for k in ('symbol', 'signal_date', 'entry_date', 'exit_date', 'reason',
                                              'ret', 'r_multiple', 'mae', 'mfe', 'days', 'score', 'risk_frac')},
                      'dollars': pos['dollars'], 'pnl': pnl, 'net_ret': pnl / pos['dollars']})
        if rec['ret'] < 0:
            blocked[sym] = i + pcfg.reentry_wait

    for i, d in enumerate(dates):
        # 1. Exits at the open
        for sym in list(open_pos):
            pos = open_pos[sym]
            for leg in pos['legs_by_date'].get(d, []):
                if leg[4] == 'open':
                    pay(pos, leg)
            if pos['remaining'] <= 1e-9:
                close_out(sym, i)
        # 2. Entries at the open
        for rec in by_entry.get(d, []):
            if len(open_pos) >= pcfg.max_positions:
                break
            sym = rec['symbol']
            if sym in open_pos or blocked.get(sym, -1) >= i:
                continue
            if flat:
                dollars = getattr(cfg, 'position_pct', pcfg.max_position_pct) * equity_prev
            else:
                dollars = min(pcfg.risk_pct * equity_prev / rec['risk_frac'],
                              pcfg.max_position_pct * equity_prev)
            dollars = min(dollars, cash - brok)
            if dollars < pcfg.min_position:
                continue
            cash -= dollars + brok
            legs_by_date = {}
            for leg in rec['legs']:
                legs_by_date.setdefault(A.date[leg[1]], []).append(leg)
            rows = range(rec['entry_row'], rec['exit_row'] + 1)
            open_pos[sym] = {'trade': rec, 'dollars': dollars, 'entry': rec['entry'], 'remaining': 1.0,
                             'proceeds': 0.0, 'fills': 1, 'legs_by_date': legs_by_date,
                             'closes': {A.date[r]: A.close[r] for r in rows}, 'last_close': rec['entry']}
        # 3. Intraday and closing exits
        for sym in list(open_pos):
            pos = open_pos[sym]
            for leg in pos['legs_by_date'].get(d, []):
                if leg[4] != 'open':
                    pay(pos, leg)
            if pos['remaining'] <= 1e-9:
                close_out(sym, i)
        # 4. Mark to market
        value = 0.0
        for pos in open_pos.values():
            pos['last_close'] = pos['closes'].get(d, pos['last_close'])
            value += pos['dollars'] * pos['remaining'] * pos['last_close'] / pos['entry']
        equity[i] = cash + value
        equity_prev = equity[i]
        exposure[i] = value / equity[i] if equity[i] > 0 else 0.0

    eq = pd.Series(equity, index=pd.DatetimeIndex(dates), name='equity')
    eq.attrs['exposure'] = float(exposure.mean()) if len(dates) else 0.0
    eq.attrs['open_at_end'] = len(open_pos)
    return eq, pd.DataFrame(taken)
