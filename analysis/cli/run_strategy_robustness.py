# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""CLI: the strategy rulebook's robustness checks (RULEBOOK 9).

Usage (from repo root):
    python -m analysis.cli.run_strategy_robustness --db stockdb/stockdb.db [--period dev|secondary]

For each model:
  9.1 parameter neighbourhoods (grids around the core settings);
  9.2/9.4 every named variant in config.VARIANTS (ablations, costs, delisting
      haircut, model-specific alternatives);
  control: the core exits from random entry days, against the triggers;
  9.3 splits of the core rules by year, market regime (XAO above/below its
      200-day SMA on the signal day), turnover band and dividend coverage,
      plus the portfolio's calendar-year returns against the benchmark.
Each run reports portfolio metrics and the trade-level statistics of every
signal (all triggers, not just those the portfolio took: less noisy).

Writes analysis/results/strategy_robustness_<period>.json, plus
strategy_robustness_<period>_{grid,variants,splits,controls,years}.csv.
The hold-out (2024 on) is not available here.
"""

import argparse
import itertools
import json
import logging
import math
import os
import sys

PERIODS = {'dev': ('2019-01-01', '2023-12-31'), 'secondary': ('2000-01-01', '2018-12-31')}

GRIDS = {
    'm1': {'stretch': [1.5, 2.0, 2.5, 3.0], 'stop_atr': [0.8, 1.2, 1.6, 2.0], 'trail_atr': [1.5, 2.0, 2.5, 3.0]},
    'm2': {'k': [1.5, 2.0, 2.5, 3.0]},
    'm3': {'rsi_max': [5.0, 10.0, 15.0, 20.0], 'trail_pct': [0.10, 0.15, 0.20, 0.25]},
}


def signal_stats(t):
    """Trade-level statistics of every signal's trade (net of slippage, no
    brokerage)."""
    if not len(t):
        return {'signals': 0}
    r = t['ret']
    loss = -r[r <= 0].sum()
    return {'signals': int(len(t)), 'sig_mean': float(r.mean()), 'sig_median': float(r.median()),
            'sig_trimmed': float(r.clip(r.quantile(0.01), r.quantile(0.99)).mean()),
            'sig_win': float((r > 0).mean()), 'sig_pf': float(r[r > 0].sum() / loss) if loss > 0 else math.inf,
            # Mean R (return / initial risk): what a risk-sized portfolio earns per trade
            'sig_r': float(t['r_multiple'].mean()) if t['r_multiple'].notna().any() else math.nan}


def main():
    parser = argparse.ArgumentParser(description='Strategy rulebook robustness checks')
    parser.add_argument('--db', required=True)
    parser.add_argument('--period', choices=list(PERIODS), default='dev')
    parser.add_argument('--model', nargs='+', default=['m1', 'm2', 'm3'], choices=['m1', 'm2', 'm3'])
    parser.add_argument('--output-dir', default='analysis/results')
    parser.add_argument('--cache-dir', default='analysis/cache')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s  %(message)s', datefmt='%H:%M:%S', stream=sys.stdout)

    from dataclasses import replace

    import numpy as np
    import pandas as pd

    from analysis.strategies import data, metrics, portfolio, signals as sg, trades as tr
    from analysis.strategies.config import BASE, VARIANTS, Portfolio, variant

    start, end = PERIODS[args.period]
    panel = data.load_panel(args.db, cache_dir=args.cache_dir)
    if 'gap_break' not in panel:
        sys.exit('panel has no gap_break column: stale cache, bump data.CACHE_VERSION')
    info = data.panel_info(panel)
    A = tr.Arrays(tr.slice_panel(panel, start, end))
    del panel
    xao = data.load_index(args.db, 'XAO')
    if args.period == 'dev':
        bench_close, add_yield = data.load_index(args.db, 'XJOA'), 0.0
    else:
        bench_close, add_yield = xao, 0.04
    regime = sg.market_regime(A.df, xao)
    div_cov = A.df['div_covered'].to_numpy(bool)

    def run(cfg):
        trades, skipped = tr.simulate_all(A, cfg, start, end)
        eq, taken = portfolio.run(A, trades, cfg, Portfolio(), start, end)
        bench = metrics.benchmark_series(bench_close, eq.index, add_yield)
        s = metrics.summarise(eq, taken, bench / bench.iloc[0] * eq.loc[bench.index[0]])
        e = s.get('strategy_over_benchmark_window') or s['equity']
        pt = s['portfolio_trades']
        crit = metrics.criteria(s)
        row = {'cagr': e['cagr'], 'alpha': s.get('alpha'), 'alpha_t': s.get('alpha_t'), 'sharpe': e['sharpe'],
               'sortino': e['sortino'], 'max_dd': e['max_dd'], 'pf': pt.get('profit_factor'),
               'win_loss': pt.get('win_loss_ratio'), 'win': pt.get('win_rate'), 'trades': pt.get('trades', 0),
               'criteria': sum(bool(p) for _, p in crit.values()), **signal_stats(trades)}
        return row, trades, eq, s

    out = {'panel': info, 'period': args.period, 'start': start, 'end': end, 'grid': [], 'variants': [], 'splits': [], 'controls': [], 'years': []}
    for model in args.model:
        # 9.2 / 9.4: named variants (core first; its trades feed the splits)
        core_trades = core_eq = core_s = None
        for name in VARIANTS:
            cfg = variant(model, name)
            if cfg is None:
                continue
            row, trades, eq, s = run(cfg)
            out['variants'].append({'model': model, 'variant': name, **row})
            if name == 'core':
                core_trades, core_eq, core_s = trades, eq, s
        logging.info('%s: %d variants', model, sum(v['model'] == model for v in out['variants']))

        # 9.1: parameter grid
        grid = GRIDS[model]
        keys = list(grid)
        for vals in itertools.product(*(grid[k] for k in keys)):
            cfg = replace(BASE[model], **dict(zip(keys, vals)))
            row, *_ = run(cfg)
            out['grid'].append({'model': model, **dict(zip(keys, vals)), **row})
        logging.info('%s: %d grid points', model, sum(g['model'] == model for g in out['grid']))

        # 9.3: splits of the core rules' signal trades
        t = core_trades.copy()
        sr = t['signal_row'].to_numpy()
        t['year'] = pd.DatetimeIndex(t['signal_date']).year.astype(str)
        t['regime'] = np.where(regime[sr], 'XAO above 200d', 'XAO below 200d')
        t['turnover'] = np.where(t['adv20'] >= 5e6, 'adv >= $5M', 'adv $1-5M')
        t['dividends'] = np.where(div_cov[sr], 'covered', 'not covered')
        for split in ('year', 'regime', 'turnover', 'dividends'):
            for key, g in t.groupby(split):
                out['splits'].append({'model': model, 'split': split, 'group': key, **signal_stats(g)})

        # Control: the same exits from random entry days
        if model != 'm2':
            ctl = tr.random_control(A, BASE[model], start, end)
            out['controls'].append({'model': model, 'entry': 'triggers', **signal_stats(core_trades)})
            out['controls'].append({'model': model, 'entry': 'random', **signal_stats(ctl)})

        # Calendar-year portfolio returns vs the benchmark
        bench = metrics.benchmark_series(bench_close, core_eq.index, add_yield)
        for y, g in core_eq.groupby(core_eq.index.year):
            prev = core_eq[core_eq.index.year < y]
            base = prev.iloc[-1] if len(prev) else g.iloc[0]
            b = bench[bench.index.year == y]
            bprev = bench[bench.index.year < y]
            bbase = bprev.iloc[-1] if len(bprev) else (b.iloc[0] if len(b) else math.nan)
            out['years'].append({'model': model, 'year': int(y), 'strategy': float(g.iloc[-1] / base - 1),
                                 'benchmark': float(b.iloc[-1] / bbase - 1) if len(b) else math.nan,
                                 'benchmark_partial': bool(len(b) and len(bprev) == 0 and b.index[0] > g.index[0])})

    os.makedirs(args.output_dir, exist_ok=True)
    base = os.path.join(args.output_dir, f'strategy_robustness_{args.period}')
    with open(base + '.json', 'w') as f:
        json.dump(out, f, indent=1, default=str)
    for k in ('grid', 'variants', 'splits', 'controls', 'years'):
        pd.DataFrame(out[k]).to_csv(f'{base}_{k}.csv', index=False)

    # Report
    pd.set_option('display.width', 250)
    pct = lambda x: '—' if x is None or (isinstance(x, float) and math.isnan(x)) else f'{100 * x:+.1f}%'
    num = lambda x: '—' if x is None or (isinstance(x, float) and math.isnan(x)) else f'{x:.2f}'

    def show(rows, cols):
        df = pd.DataFrame(rows)
        for c in ('cagr', 'alpha', 'max_dd', 'sig_mean', 'sig_median', 'sig_trimmed', 'strategy', 'benchmark'):
            if c in df:
                df[c] = df[c].map(pct)
        for c in ('alpha_t', 'sharpe', 'sortino', 'pf', 'win_loss', 'sig_pf', 'sig_r'):
            if c in df:
                df[c] = df[c].map(num)
        for c in ('win', 'sig_win'):
            if c in df:
                df[c] = df[c].map(lambda x: '—' if x is None or x != x else f'{100 * x:.0f}%')
        print(df[[c for c in cols if c in df]].to_string(index=False))

    pcols = ['cagr', 'alpha', 'alpha_t', 'sharpe', 'max_dd', 'pf', 'win_loss', 'trades', 'criteria',
             'signals', 'sig_mean', 'sig_trimmed', 'sig_win', 'sig_pf', 'sig_r']
    print(f'\n=== {args.period} ({start} → {end}); data to {info["last_date"]}, cache {info["cache_key"]} ===')
    print('\nVariants (9.2, 9.4):')
    show(out['variants'], ['model', 'variant'] + pcols)
    for model in args.model:
        print(f'\nParameter grid {model} (9.1):')
        g = [r for r in out['grid'] if r['model'] == model]
        show(g, list(GRIDS[model]) + pcols)
    print('\nSplits of core signals (9.3):')
    show(out['splits'], ['model', 'split', 'group', 'signals', 'sig_mean', 'sig_median', 'sig_trimmed', 'sig_win', 'sig_pf', 'sig_r'])
    print('\nControl: core exits from triggers vs from random entry days (Model 3: random days above SMA200):')
    show(out['controls'], ['model', 'entry', 'signals', 'sig_mean', 'sig_median', 'sig_trimmed', 'sig_win', 'sig_pf', 'sig_r'])
    print('\nCalendar years, core portfolio vs benchmark:')
    show(out['years'], ['model', 'year', 'strategy', 'benchmark'])
    print(f'\nWrote {base}.json and {base}_*.csv')


if __name__ == '__main__':
    main()
