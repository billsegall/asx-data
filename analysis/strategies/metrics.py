# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""Performance metrics and the strategy author's success criteria
(RULEBOOK 8). Daily returns, 252 trading days a year, 0% risk-free rate."""

import math

import numpy as np
import pandas as pd

YEAR = 252


def _ann_return(eq):
    days = (eq.index[-1] - eq.index[0]).days
    return (eq.iloc[-1] / eq.iloc[0]) ** (365.25 / days) - 1 if days > 0 and eq.iloc[0] > 0 else math.nan


def max_drawdown(eq):
    return float((eq / eq.cummax() - 1).min())


def sharpe(r):
    s = r.std(ddof=1)
    return float(r.mean() / s * math.sqrt(YEAR)) if s > 0 else math.nan


def sortino(r):
    down = math.sqrt((np.minimum(r, 0) ** 2).mean())
    return float(r.mean() / down * math.sqrt(YEAR)) if down > 0 else math.nan


def alpha_beta(r, b):
    """Annualised alpha (OLS intercept x 252), its t-stat, and beta, of daily
    strategy returns r on benchmark returns b."""
    j = pd.concat([r, b], axis=1, keys=['r', 'b']).dropna()
    if len(j) < 30:
        return math.nan, math.nan, math.nan
    X = np.column_stack([np.ones(len(j)), j['b'].to_numpy()])
    y = j['r'].to_numpy()
    coef, *_ = np.linalg.lstsq(X, y, rcond=None)
    resid = y - X @ coef
    s2 = resid @ resid / (len(y) - 2)
    se = np.sqrt(np.diag(s2 * np.linalg.inv(X.T @ X)))
    return float(coef[0] * YEAR), float(coef[0] / se[0]) if se[0] > 0 else math.nan, float(coef[1])


def equity_stats(eq):
    r = eq.pct_change().dropna()
    return {'cagr': _ann_return(eq), 'vol': float(r.std(ddof=1) * math.sqrt(YEAR)),
            'sharpe': sharpe(r), 'sortino': sortino(r), 'max_dd': max_drawdown(eq)}


def trade_stats(t, pnl='pnl'):
    """Win rate, profit factor, average win / loss and more for trades with
    a P&L column (taken trades: $; all signals: 'ret')."""
    if not len(t):
        return {'trades': 0}
    p = t[pnl]
    wins, losses = p[p > 0], p[p <= 0]
    out = {
        'trades': int(len(t)),
        'win_rate': float((p > 0).mean()),
        'profit_factor': float(wins.sum() / -losses.sum()) if losses.sum() < 0 else math.inf,
        'win_loss_ratio': float(wins.mean() / -losses.mean()) if len(wins) and len(losses) and losses.mean() < 0 else math.nan,
        'avg_days': float(t['days'].mean()),
        'median_mae': float(t['mae'].median()),
        'median_mfe': float(t['mfe'].median()),
        'exit_reasons': {k: int(v) for k, v in t['reason'].value_counts().items()},
    }
    if 'ret' in t:
        out['mean_trade_ret'] = float(t['ret'].mean())
    if 'r_multiple' in t and t['r_multiple'].notna().any():
        out['mean_r'] = float(t['r_multiple'].mean())
    return out


def benchmark_series(bench_close, eq_index, add_yield=0.0):
    """Benchmark closes on the equity's dates (forward-filled within its own
    history; NaN before it starts), optionally with a flat yearly yield added
    (the secondary period's price-index-plus-4% stand-in)."""
    b = bench_close.reindex(eq_index.union(bench_close.index)).ffill().reindex(eq_index)
    b = b[b.index >= bench_close.index[0]]
    if add_yield:
        years = (b.index - b.index[0]).days / 365.25
        b = b * (1 + add_yield) ** years
    return b


def summarise(eq, taken, bench=None):
    """Everything the CLI prints and saves for one run."""
    out = {'equity': equity_stats(eq), 'portfolio_trades': trade_stats(taken),
           'exposure': eq.attrs.get('exposure'), 'start': str(eq.index[0].date()), 'end': str(eq.index[-1].date()),
           'final_equity': float(eq.iloc[-1])}
    years = (eq.index[-1] - eq.index[0]).days / 365.25
    out['trades_per_year'] = out['portfolio_trades']['trades'] / years if years > 0 else math.nan
    if bench is not None and len(bench) > 30:
        e2 = eq[eq.index >= bench.index[0]]
        out['benchmark'] = {**equity_stats(bench), 'window_start': str(bench.index[0].date())}
        out['strategy_over_benchmark_window'] = equity_stats(e2)
        a, t, beta = alpha_beta(e2.pct_change(), bench.pct_change())
        out.update(alpha=a, alpha_t=t, beta=beta)
    return out


def criteria(s):
    """The author's success criteria (RULEBOOK 8.2): {name: (value, pass)}.
    Measured over the benchmark's window when there is one. "Meaningfully
    below the index" for drawdown is taken as at least 25% shallower."""
    eq = s.get('strategy_over_benchmark_window') or s['equity']
    pt = s['portfolio_trades']
    bdd = s.get('benchmark', {}).get('max_dd')
    dd_ok = eq['max_dd'] > -0.20 or (bdd is not None and eq['max_dd'] > bdd * 0.75)
    a = s.get('alpha', math.nan)
    return {
        'net alpha > 0': (a, a > 0),
        'Sharpe > 1.0': (eq['sharpe'], eq['sharpe'] > 1.0),
        'Sortino > 1.3': (eq['sortino'], eq['sortino'] > 1.3),
        'max drawdown < 20% (or well below benchmark)': (eq['max_dd'], dd_ok),
        'profit factor > 1.5': (pt.get('profit_factor', math.nan), pt.get('profit_factor', 0) > 1.5),
        'avg win >= 2x avg loss': (pt.get('win_loss_ratio', math.nan), pt.get('win_loss_ratio', 0) >= 2.0),
    }
