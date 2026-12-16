# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""CLI: signal study for the strategy rulebook's entry triggers.

For each model's trigger (and a few variants), the return from the next
day's open to the close 1-20 trading days later, compared with every other
liquid stock-day on the same date, split by trend filter, market regime,
turnover and dividend coverage. Only the development and secondary periods:
the hold-out (2024 on) stays unseen until the rules are frozen.

Usage (from repo root):
    python -m analysis.cli.run_strategy_signals --db stockdb/stockdb.db \\
        [--period dev|secondary] [--output-dir analysis/results]

Writes strategy_signals_<period>.csv (every trigger x group x horizon).
"""

import argparse
import logging
import os
import sys

# Signal days stop a month before each period's end, so 20-day returns don't
# reach into the next period (for dev, the hold-out)
PERIODS = {
    'dev': ('2019-01-01', '2023-11-30'),
    'secondary': ('2000-01-01', '2018-11-30'),
}


def main():
    parser = argparse.ArgumentParser(description='Strategy entry-trigger signal study')
    parser.add_argument('--db', required=True)
    parser.add_argument('--period', choices=list(PERIODS), default='dev')
    parser.add_argument('--output-dir', default='analysis/results')
    parser.add_argument('--cache-dir', default='analysis/cache')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s  %(message)s', datefmt='%H:%M:%S', stream=sys.stdout)

    import numpy as np
    import pandas as pd
    from analysis.strategies import data, signals as sg

    panel = data.load_panel(args.db, cache_dir=args.cache_dir)
    start, end = (pd.Timestamp(d) for d in PERIODS[args.period])
    in_period = ((panel['date'] >= start) & (panel['date'] <= end)).to_numpy()
    base = sg.universe_mask(panel) & in_period

    m1, m1_score = sg.m1_triggers(panel)
    triggers = {
        'M1 ATR stretch 2.0 + up-close': m1,
        'M1 without waiting for up-close': sg.m1_triggers(panel, stabilise=False)[0],
        'M1 stretch 1.5 + up-close': sg.m1_triggers(panel, stretch=1.5)[0],
        'M1 stretch 2.5 + up-close': sg.m1_triggers(panel, stretch=2.5)[0],
        'M2 Bollinger 2.0 back inside': sg.m2_triggers(panel, 2.0)[0],
        'M2 Bollinger 2.5 back inside': sg.m2_triggers(panel, 2.5)[0],
        'M3 RSI2 < 10 above SMA200': sg.m3_triggers(panel, 10)[0],
        'M3 RSI2 < 5 above SMA200': sg.m3_triggers(panel, 5)[0],
    }
    rising = panel['sma200_rising'].to_numpy() == 1
    regime = sg.market_regime(panel, data.load_index(args.db, 'XAO'))
    adv = panel['adv20'].to_numpy()
    covered = panel['div_covered'].to_numpy()
    groups = {
        'trend filter on (SMA200 rising)': rising,
        'trend filter off-side (SMA200 falling)': ~rising,
        'market up (XAO > its SMA200)': regime,
        'market down (XAO < its SMA200)': ~regime,
        'turnover >= $5M/day': adv >= 5e6,
        'turnover $1-5M/day': adv < 5e6,
        'has dividend data': covered,
        'no dividend data': ~covered,
    }
    fwd = sg.forward_returns(panel)
    res = sg.study(panel, triggers, fwd, base, groups)
    res.insert(0, 'period', args.period)
    os.makedirs(args.output_dir, exist_ok=True)
    out = os.path.join(args.output_dir, f'strategy_signals_{args.period}.csv')
    res.to_csv(out, index=False)

    print(f'\nPeriod {args.period}: signal days {start.date()} → {end.date()}')
    print('Excess return vs every liquid stock bought the same day, %, each signal date weighted equally '
          '(t-stat across dates); n = triggers\n')
    wide = res.assign(cell=res.apply(lambda r: f"{100 * r.excess:+.2f} ({r.t:+.1f})", axis=1))
    for g in ['all'] + list(groups):
        sub = wide[wide.group == g]
        if sub.empty:
            continue
        tab = sub.pivot_table(index='trigger', columns='horizon', values='cell', aggfunc='first', sort=False)
        n = sub[sub.horizon == 5].set_index('trigger')['n']
        tab.insert(0, 'n', n.reindex(tab.index).fillna(0).astype(int))
        tab.columns = ['n'] + [f'{h}d' for h in tab.columns[1:]]
        print(f'== {g}')
        print(tab.to_string())
        print()
    # Raw returns for context, all groups pooled
    raw = res[res.group == 'all'].pivot_table(index='trigger', columns='horizon', values='mean', sort=False) * 100
    hit = res[res.group == 'all'].pivot_table(index='trigger', columns='horizon', values='hit', sort=False) * 100
    print('Raw mean return %, all:')
    print(raw.round(2).to_string())
    print('\nShare of trades up %, all:')
    print(hit.round(1).to_string())
    print(f'\nWrote {out}')


if __name__ == '__main__':
    main()
