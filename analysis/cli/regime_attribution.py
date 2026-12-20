# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""CLI: regime attribution of the strategy rulebook's trades.

Tags every trade with the market regime on its signal day and reports win
rate, profit factor and mean return per regime bucket, before and after
costs, over four sub-periods. Answers: do the models have an edge in one
regime that a regime filter would keep (case A), or lose everywhere (B)?

Usage (from repo root):
    python -m analysis.cli.regime_attribution --db stockdb/stockdb.db

Never touches the hold-out (2024+): it was run once on 2026-12-16, and any
filter chosen after looking at it can't be tested on it. Uses the
development (2019-2023) and secondary (2000-2018) periods.

Regime tags, fixed before looking (all known at the signal day's close):
  trend    XAO close above its 200-day SMA
  vol      20-day realised volatility of XAO daily returns over its 252-day
           value, above 1.25
  breadth  share of the tradeable universe (adv20 >= $1M, price >= $0.50,
           15+ traded days of 20, 200-day SMA available) above its 200-day
           SMA, above 50%

Trades are every signal (no portfolio slots), so each model's trade set is
the same before and after costs:
  gross  zero_costs variant's return
  net    core variant's return (slippage on both fills) less brokerage
         approximated as $20 a round trip on a $10,000 position (0.2%)

Case A test (fixed before looking): a bucket with net profit factor >= 1.3
on >= 200 trades, with net profit factor > 1 in at least 3 of the 4
sub-periods that have >= 30 of its trades.

Writes analysis/results/regime_attribution.json.
"""

import argparse
import json
import logging
import math
import os
import sys

import numpy as np
import pandas as pd

PERIODS = {'secondary': ('2000-01-01', '2018-12-31'), 'dev': ('2019-01-01', '2023-12-31')}
SUBPERIODS = [('2000-2006', '2000-01-01', '2006-12-31'), ('2007-2012', '2007-01-01', '2012-12-31'),
              ('2013-2018', '2013-01-01', '2018-12-31'), ('2019-2023', '2019-01-01', '2023-12-31')]
BROKERAGE_FRAC = 20.0 / 10_000.0
VOL_HIGH = 1.25
BREADTH_HIGH = 0.5
CASE_A = {'pf': 1.3, 'min_trades': 200, 'sub_min_trades': 30, 'sub_pass': 3}


def regimes(panel, xao):
    """DataFrame by date: trend, vol, breadth (bools) and the raw values."""
    sma200 = xao.rolling(200, min_periods=200).mean()
    r = xao.pct_change()
    vol_ratio = r.rolling(20, min_periods=20).std() / r.rolling(252, min_periods=252).std()
    ok = (panel['sma200'].notna() & (panel['adv20'] >= 1_000_000) & (panel['close_raw'] >= 0.5)
          & (panel['traded20'] >= 15))
    above = (panel['close'] > panel['sma200']) & ok
    g = pd.DataFrame({'date': panel['date'], 'ok': ok, 'above': above}).groupby('date')
    breadth = g['above'].sum() / g['ok'].sum()
    out = pd.DataFrame({'xao': xao, 'xao_sma200': sma200, 'vol_ratio': vol_ratio}).join(
        breadth.rename('breadth'), how='outer')
    out['breadth_n'] = g['ok'].sum()
    out = out.ffill()
    out['trend'] = out['xao'] > out['xao_sma200']
    out['vol'] = out['vol_ratio'] > VOL_HIGH
    out['breadth_hi'] = out['breadth'] > BREADTH_HIGH
    valid = out[['xao_sma200', 'vol_ratio', 'breadth']].notna().all(axis=1)
    return out[valid]


def stats(r):
    if not len(r):
        return {'n': 0}
    wins, losses = r[r > 0].sum(), -r[r <= 0].sum()
    return {'n': int(len(r)), 'win_rate': float((r > 0).mean()),
            'pf': float(wins / losses) if losses > 0 else math.inf,
            'mean': float(r.mean())}


def bucket_table(t, keys):
    rows = []
    for vals, g in t.groupby(keys) if keys else [((), t)]:
        vals = vals if isinstance(vals, tuple) else (vals,)
        row = dict(zip(keys, [bool(v) for v in vals]))
        row['gross'] = stats(g['gross'])
        row['net'] = stats(g['net'])
        row['sub'] = {}
        for name, a, b in SUBPERIODS:
            s = g[(g['signal_date'] >= a) & (g['signal_date'] <= b)]
            row['sub'][name] = {'gross': stats(s['gross']), 'net': stats(s['net'])}
        subs = [v['net'] for v in row['sub'].values() if v['net']['n'] >= CASE_A['sub_min_trades']]
        row['case_a'] = bool(row['net']['n'] >= CASE_A['min_trades'] and row['net']['pf'] >= CASE_A['pf']
                             and sum(s['pf'] > 1 for s in subs) >= CASE_A['sub_pass'])
        rows.append(row)
    return rows


def label(row):
    parts = []
    if 'trend' in row:
        parts.append('XAO>200d' if row['trend'] else 'XAO<200d')
    if 'vol' in row:
        parts.append('high vol' if row['vol'] else 'low vol')
    if 'breadth_hi' in row:
        parts.append('breadth>50%' if row['breadth_hi'] else 'breadth<50%')
    return ', '.join(parts) or 'all'


def fmt_pf(s):
    return '—' if s['n'] == 0 else ('inf' if math.isinf(s['pf']) else f"{s['pf']:.2f}")


def print_table(model, title, rows):
    print(f'\n{model} by {title}')
    print(f"{'bucket':38} {'n':>6} {'win%':>5} {'PF gross':>8} {'PF net':>7} {'mean net':>9}  "
          + ' '.join(f'{n:>11}' for n, _, _ in SUBPERIODS) + '  case A')
    for r in rows:
        n, g = r['net'], r['gross']
        subs = ' '.join(f"{fmt_pf(v['net'])}/{v['net']['n']}".rjust(11) for v in r['sub'].values())
        print(f"{label(r):38} {n['n']:>6} {100 * n['win_rate']:>5.1f} {fmt_pf(g):>8} {fmt_pf(n):>7} "
              f"{100 * n['mean']:>+8.2f}%  {subs}  {'YES' if r['case_a'] else ''}")


def main():
    parser = argparse.ArgumentParser(description='Regime attribution of the strategy trades')
    parser.add_argument('--db', required=True)
    parser.add_argument('--model', nargs='+', default=['m1', 'm2', 'm3'], choices=['m1', 'm2', 'm3'])
    parser.add_argument('--output-dir', default='analysis/results')
    parser.add_argument('--cache-dir', default='analysis/cache')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s  %(message)s', datefmt='%H:%M:%S', stream=sys.stdout)

    from analysis.strategies import data, trades as tr
    from analysis.strategies.config import variant

    panel = data.load_panel(args.db, cache_dir=args.cache_dir)
    info = data.panel_info(panel)
    reg = regimes(panel, data.load_index(args.db, 'XAO'))
    logging.info('Regimes: %s to %s', reg.index[0].date(), reg.index[-1].date())

    all_t = {m: [] for m in args.model}
    for period, (start, end) in PERIODS.items():
        A = tr.Arrays(tr.slice_panel(panel, start, end))
        for model in args.model:
            net, _ = tr.simulate_all(A, variant(model, 'core'), start, end)
            gross, _ = tr.simulate_all(A, variant(model, 'zero_costs'), start, end)
            key = ['symbol', 'signal_date']
            t = net[key + ['ret']].rename(columns={'ret': 'net'}).merge(
                gross[key + ['ret']].rename(columns={'ret': 'gross'}), on=key, how='inner')
            t['net'] -= BROKERAGE_FRAC
            t['period'] = period
            logging.info('%s %s: %d net, %d gross, %d matched', period, model, len(net), len(gross), len(t))
            all_t[model].append(t)
        del A
    del panel

    out = {'panel': info, 'settings': {'vol_high': VOL_HIGH, 'breadth_high': BREADTH_HIGH,
                                       'brokerage_frac': BROKERAGE_FRAC, 'case_a': CASE_A,
                                       'periods': PERIODS, 'subperiods': SUBPERIODS},
           'regime_share': {}, 'models': {}}
    days = reg[(reg.index >= '2000-01-01') & (reg.index <= '2023-12-31')]
    for k in ('trend', 'vol', 'breadth_hi'):
        out['regime_share'][k] = float(days[k].mean())
    print('Share of trading days 2000-2023: ' + ', '.join(f'{k} {100 * v:.0f}%' for k, v in out['regime_share'].items()))

    for model in args.model:
        t = pd.concat(all_t[model], ignore_index=True)
        t['signal_date'] = pd.to_datetime(t['signal_date'])
        t = t.join(reg[['trend', 'vol', 'breadth_hi']], on='signal_date', how='inner')
        t['signal_date'] = t['signal_date'].dt.strftime('%Y-%m-%d')
        res = {}
        for title, keys in [('all', []), ('trend', ['trend']), ('vol', ['vol']), ('breadth', ['breadth_hi']),
                            ('trend x vol x breadth', ['trend', 'vol', 'breadth_hi'])]:
            res[title] = bucket_table(t, keys)
            print_table(model, title, res[title])
        out['models'][model] = res

    os.makedirs(args.output_dir, exist_ok=True)
    path = os.path.join(args.output_dir, 'regime_attribution.json')
    with open(path, 'w') as f:
        json.dump(out, f, indent=1, default=str)
    print(f'\nWrote {path}')


if __name__ == '__main__':
    main()
