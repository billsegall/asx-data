# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""CLI: backtest the strategy rulebook's models (trade engine + portfolio).

Usage (from repo root):
    python -m analysis.cli.run_strategy_backtest --db stockdb/stockdb.db \\
        [--period dev|secondary] [--model m1 m2 m3] [--variant core no_handoff ...]
    python -m analysis.cli.run_strategy_backtest --db stockdb/stockdb.db --model m1 \\
        --trace APT 2020-03-20          # one trade day by day (signal date)
    python -m analysis.cli.run_strategy_backtest --db stockdb/stockdb.db \\
        --period dev --traces           # day-by-day traces of every taken trade

Periods: dev (2019-2023) and secondary (2000-2018). The hold-out (2024 to
the latest data) needs --confirm-holdout: it's meant to be run once, on
frozen rules. Its first run is recorded in
analysis/results/strategy_holdout_log.json.
Writes to analysis/results/: strategy_backtest_<period>.json (every run's
metrics and criteria), strategy_trades_<period>.csv (taken trades),
strategy_equity_<period>.csv (daily equity per run, with the benchmark).
--traces re-simulates the trades already in strategy_trades_<period>.csv
and writes strategy_traces_<period>.json (for the website). It makes no
decisions, so it's allowed on the hold-out without --confirm-holdout and
isn't logged as a hold-out run.
"""

import argparse
import json
import logging
import math
import os
import sys

PERIODS = {'dev': ('2019-01-01', '2023-12-31'), 'secondary': ('2000-01-01', '2018-12-31'),
           'holdout': ('2024-01-01', None)}


def _fmt(v, pct=False):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return '—'
    return f'{100 * v:+.1f}%' if pct else f'{v:.2f}'


def main():
    from analysis.strategies.config import VARIANTS
    parser = argparse.ArgumentParser(description='Backtest the strategy rulebook models')
    parser.add_argument('--db', required=True)
    parser.add_argument('--period', choices=list(PERIODS), default='dev')
    parser.add_argument('--model', nargs='+', default=['m1', 'm2', 'm3'], choices=['m1', 'm2', 'm3'])
    parser.add_argument('--variant', nargs='+', default=['core'], choices=list(VARIANTS) + ['all'])
    parser.add_argument('--confirm-holdout', action='store_true',
                        help='allow --period holdout (run once, on frozen rules)')
    parser.add_argument('--trace', nargs=2, metavar=('SYMBOL', 'SIGNAL_DATE'))
    parser.add_argument('--traces', action='store_true',
                        help='write day-by-day traces of the trades in strategy_trades_<period>.csv')
    parser.add_argument('--output-dir', default='analysis/results')
    parser.add_argument('--cache-dir', default='analysis/cache')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s  %(message)s', datefmt='%H:%M:%S', stream=sys.stdout)

    import pandas as pd
    from analysis.strategies import data, metrics, portfolio, trades as tr
    from analysis.strategies.config import Portfolio, variant

    start, end = PERIODS[args.period]
    if args.period == 'holdout' and not args.confirm_holdout and not args.traces:
        sys.exit('The hold-out is run once, on frozen rules: pass --confirm-holdout')
    panel = data.load_panel(args.db, cache_dir=args.cache_dir)
    if 'gap_break' not in panel:
        sys.exit('panel has no gap_break column: stale cache, bump data.CACHE_VERSION')
    info = data.panel_info(panel)
    if end is None:
        end = info['last_date']
    if args.period == 'holdout' and not args.traces:
        import datetime
        log_path = os.path.join(args.output_dir, 'strategy_holdout_log.json')
        runs = json.load(open(log_path)) if os.path.exists(log_path) else []
        if runs:
            logging.warning('The hold-out has been run before (first: %s)', runs[0]['at'])
        import subprocess
        commit = subprocess.run(['git', 'rev-parse', 'HEAD'], capture_output=True, text=True).stdout.strip()
        dirty = subprocess.run(['git', 'status', '--porcelain', 'analysis/strategies'],
                               capture_output=True, text=True).stdout.strip()
        runs.append({'at': datetime.datetime.now().isoformat(timespec='seconds'), 'commit': commit,
                     'rules_modified_since_commit': bool(dirty), 'models': args.model,
                     'variants': args.variant, 'start': start, 'end': end, 'panel': info})
        os.makedirs(args.output_dir, exist_ok=True)
        with open(log_path, 'w') as f:
            json.dump(runs, f, indent=1)
    A = tr.Arrays(tr.slice_panel(panel, start, end))
    del panel

    if args.trace:
        sym, day = args.trace[0].upper(), pd.Timestamp(args.trace[1])
        for model in args.model:
            cfg = variant(model, args.variant[0])
            rows, _ = tr.candidates(A.df, cfg, start, end)
            hit = [t for t in rows if A.symbol[t] == sym and pd.Timestamp(A.date[t]) == day]
            if not hit:
                print(f'{model}: no {sym} trigger on {day.date()}')
                continue
            t = tr.simulate(A, hit[0], cfg)
            print(f'\n{model} {sym} signal {day.date()}: entry {t["entry"]:.4g}, stop {t["stop"]:.4g}, '
                  f'return {100 * t["ret"]:+.1f}%, exit {t["reason"]}')
            print(tr.trace(A, t).to_string(index=False, float_format=lambda x: f'{x:.4g}'))
        return

    if args.traces:
        write_traces(A, args.period, args.output_dir)
        return

    names = list(VARIANTS) if 'all' in args.variant else args.variant
    if args.period in ('dev', 'holdout'):
        bench_close, add_yield, bench_name = data.load_index(args.db, 'XJOA'), 0.0, 'XJOA'
    else:
        bench_close, add_yield, bench_name = data.load_index(args.db, 'XAO'), 0.04, 'XAO + 4%/yr'

    summary, all_trades, curves = {}, [], {}
    for model in args.model:
        for name in names:
            cfg = variant(model, name)
            if cfg is None:
                continue
            run_id = f'{model}:{name}'
            trades, skipped = tr.simulate_all(A, cfg, start, end)
            eq, taken = portfolio.run(A, trades, cfg, Portfolio(), start, end)
            bench = metrics.benchmark_series(bench_close, eq.index, add_yield)
            s = metrics.summarise(eq, taken, bench / bench.iloc[0] * eq.loc[bench.index[0]])
            s['signal_trades'] = metrics.trade_stats(trades, pnl='ret') if len(trades) else {'trades': 0}
            s['skipped_entries'] = skipped
            s['criteria'] = {k: {'value': v, 'pass': bool(p)} for k, (v, p) in metrics.criteria(s).items()}
            summary[run_id] = s
            curves[run_id] = eq
            if len(taken):
                all_trades.append(taken.assign(run=run_id))
            logging.info('%s: %d signals, %d taken, CAGR %s', run_id, len(trades), len(taken),
                         _fmt(s['equity']['cagr'], True))
    curves[f'benchmark ({bench_name})'] = metrics.benchmark_series(bench_close, next(iter(curves.values())).index, add_yield)

    os.makedirs(args.output_dir, exist_ok=True)
    base = os.path.join(args.output_dir, f'strategy_%s_{args.period}')
    with open(base % 'backtest' + '.json', 'w') as f:
        json.dump({'panel': info, 'runs': summary}, f, indent=1, default=str)
    if all_trades:
        pd.concat(all_trades).to_csv(base % 'trades' + '.csv', index=False)
    pd.DataFrame(curves).to_csv(base % 'equity' + '.csv')

    # Report
    print(f'\nPeriod {args.period} ({start} → {end}); benchmark {bench_name}; figures over the benchmark window')
    print(f"Panel: data to {info['last_date']}, cache {info['cache_key']} (v{info['cache_version']})")
    b = next(iter(summary.values())).get('benchmark')
    if b:
        print(f"Benchmark from {b['window_start']}: CAGR {_fmt(b['cagr'], True)}, Sharpe {_fmt(b['sharpe'])}, "
              f"max drawdown {_fmt(b['max_dd'], True)}")
    rows = []
    for run_id, s in summary.items():
        e = s.get('strategy_over_benchmark_window') or s['equity']
        pt, st = s['portfolio_trades'], s['signal_trades']
        c = s['criteria']
        rows.append({
            'run': run_id, 'CAGR': _fmt(e['cagr'], True), 'alpha': _fmt(s.get('alpha'), True),
            'alpha t': _fmt(s.get('alpha_t')), 'Sharpe': _fmt(e['sharpe']), 'Sortino': _fmt(e['sortino']),
            'maxDD': _fmt(e['max_dd'], True), 'PF': _fmt(pt.get('profit_factor')),
            'W/L': _fmt(pt.get('win_loss_ratio')), 'win%': _fmt(pt.get('win_rate'), True).lstrip('+'),
            'trades': pt.get('trades', 0), 'exposure': _fmt(s['exposure'], True).lstrip('+'),
            'signals': st.get('trades', 0), 'avg signal ret': _fmt(st.get('mean_trade_ret'), True),
            'criteria met': f"{sum(v['pass'] for v in c.values())}/6",
        })
    print(pd.DataFrame(rows).to_string(index=False))
    print('\nExit reasons (taken trades):')
    for run_id, s in summary.items():
        er = s['portfolio_trades'].get('exit_reasons', {})
        tot = sum(er.values()) or 1
        print(f'  {run_id:28} ' + ', '.join(f'{k} {100 * v / tot:.0f}%' for k, v in er.items()))
    print(f'\nWrote {base % "backtest"}.json, {base % "trades"}.csv, {base % "equity"}.csv')


def _num(v):
    v = float(v)
    return None if math.isnan(v) or math.isinf(v) else round(v, 6)


def write_traces(A, period, output_dir):
    """Re-simulate each taken trade in strategy_trades_<period>.csv and write
    its day-by-day trace to strategy_traces_<period>.json, keyed
    'run|symbol|signal_date'. Each re-simulated trade is checked against the
    CSV (exit date and return); mismatches are counted and reported."""
    import pandas as pd
    from analysis.strategies import trades as tr
    from analysis.strategies.config import variant

    path = os.path.join(output_dir, f'strategy_trades_{period}.csv')
    taken = pd.read_csv(path)
    wanted = set(zip(taken['symbol'], taken['signal_date']))
    dates = pd.to_datetime(A.date).strftime('%Y-%m-%d')
    index = {}
    for i, (sym, d) in enumerate(zip(A.symbol, dates)):
        if (sym, d) in wanted:
            index[(sym, d)] = i
    cols = ['date', 'day', 'open', 'high', 'low', 'close', 'sma5', 'sma20', 'ema10', 'atr14', 'rsi2', 'event']
    out, missing, mismatched = {}, 0, 0
    for run_id, grp in taken.groupby('run'):
        model, name = run_id.split(':', 1)
        cfg = variant(model, name)
        for row in grp.itertuples(index=False):
            t = index.get((row.symbol, row.signal_date))
            res = tr.simulate(A, t, cfg) if t is not None else None
            if not res or 'skipped' in res:
                missing += 1
                continue
            if (str(pd.Timestamp(res['exit_date']).date()) != row.exit_date
                    or abs(res['ret'] - row.ret) > 1e-9):
                mismatched += 1
            df = tr.trace(A, res)
            df['date'] = pd.to_datetime(df['date']).dt.strftime('%Y-%m-%d')
            rows = [[r[0], int(r[1])] + [_num(x) for x in r[2:11]] + [r[11]]
                    for r in df[cols].itertuples(index=False)]
            out[f'{run_id}|{row.symbol}|{row.signal_date}'] = {
                'entry': _num(res['entry']), 'stop': _num(res['stop']),
                'reason': res['reason'], 'ret': _num(res['ret']), 'rows': rows}
    dest = os.path.join(output_dir, f'strategy_traces_{period}.json')
    with open(dest, 'w') as f:
        json.dump({'columns': cols, 'traces': out}, f, separators=(',', ':'))
    print(f'Wrote {len(out)} traces to {dest}; {missing} not found, {mismatched} differ from the CSV')


if __name__ == '__main__':
    main()
