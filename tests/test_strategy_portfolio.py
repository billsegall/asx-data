# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""analysis.strategies.portfolio and metrics on hand-built trades."""
import math

import numpy as np
import pandas as pd
import pytest

from analysis.strategies import metrics, portfolio, trades as tr
from analysis.strategies.config import Common, Costs, M1Config, M3Config, Portfolio


def arrays(symbols, n=10, close=100.0):
    """Flat prices for several symbols over n business days."""
    frames = []
    for s in symbols:
        frames.append(pd.DataFrame({
            'symbol': s, 'date': pd.bdate_range('2021-01-04', periods=n),
            'open': close, 'high': close, 'low': close, 'close': close, 'close_raw': close,
            'sma5': close, 'sma20': close, 'ema10': close, 'std20': 1.0, 'atr14': 1.0, 'rsi2': 50.0,
            'adv20': 1e7, 'traded20': 20.0, 'sma200': close, 'sma200_rising': 1.0,
            'traded': True, 'last_bar': False}))
    return tr.Arrays(pd.concat(frames, ignore_index=True))


def trade(A, sym, entry_day, exit_day, exit_px, timing='close', score=1.0, risk_frac=0.05, entry=100.0, legs=None):
    base = int(np.flatnonzero(A.symbol == sym)[0])
    e, x = base + entry_day, base + exit_day
    legs = legs or [(1.0, x, exit_px, 'test', timing)]
    return {'symbol': sym, 'signal_date': A.date[e - 1] if entry_day else A.date[e], 'entry_row': e,
            'entry_date': A.date[e], 'exit_row': x, 'exit_date': A.date[x], 'entry': entry,
            'legs': legs, 'reason': legs[-1][3], 'ret': sum(f * p for f, _, p, _, _ in legs) / entry - 1,
            'r_multiple': 0.0, 'mae': 0.0, 'mfe': 0.0, 'days': exit_day - entry_day, 'score': score,
            'risk_frac': risk_frac}


CFG = M1Config(common=Common(costs=Costs(brokerage=10.0)))


class TestSizingAndCosts:
    def test_risk_sizing_capped_at_10pct(self):
        A = arrays(['AAA'])
        # risk 5% -> 1% / 5% = 20% of equity, capped at 10%: $10,000
        eq, taken = portfolio.run(A, pd.DataFrame([trade(A, 'AAA', 1, 3, 110.0)]), CFG)
        assert taken.iloc[0]['dollars'] == pytest.approx(10_000)
        # +10% on $10,000 less $20 brokerage
        assert taken.iloc[0]['pnl'] == pytest.approx(1000 - 20)
        assert eq.iloc[-1] == pytest.approx(100_000 + 980)

    def test_risk_sizing_below_cap(self):
        A = arrays(['AAA'])
        eq, taken = portfolio.run(A, pd.DataFrame([trade(A, 'AAA', 1, 3, 100.0, risk_frac=0.2)]), CFG)
        assert taken.iloc[0]['dollars'] == pytest.approx(5_000)        # 1% / 20%

    def test_model3_flat_size(self):
        A = arrays(['AAA'])
        cfg = M3Config(common=Common(costs=Costs(brokerage=10.0)))
        _, taken = portfolio.run(A, pd.DataFrame([trade(A, 'AAA', 1, 3, 100.0, risk_frac=math.nan)]), cfg)
        assert taken.iloc[0]['dollars'] == pytest.approx(10_000)

    def test_mark_to_market(self):
        A = arrays(['AAA'])
        df = A.df.copy()
        df['close'] = [100, 100, 105, 110, 110, 110, 110, 110, 110, 110]
        A = tr.Arrays(df)
        eq, _ = portfolio.run(A, pd.DataFrame([trade(A, 'AAA', 1, 6, 110.0)]), CFG)
        # day 2: $10,000 position worth 10,500, cash 100,000 - 10,010
        assert eq.iloc[2] == pytest.approx(100_000 - 10_010 + 10_500)

    def test_partial_legs(self):
        A = arrays(['AAA'])
        base = 0
        legs = [(0.5, 2, 110.0, 'midline', 'intraday'), (0.5, 4, 100.0, 'ema10', 'open')]
        _, taken = portfolio.run(A, pd.DataFrame([trade(A, 'AAA', 1, 4, 0, legs=legs)]), CFG)
        assert taken.iloc[0]['pnl'] == pytest.approx(500 - 30)          # three fills


class TestSlotsAndOrder:
    def test_max_positions_and_ranking(self):
        A = arrays(['AAA', 'BBB', 'CCC'])
        ts = [trade(A, 'AAA', 1, 5, 100, score=1), trade(A, 'BBB', 1, 5, 100, score=3),
              trade(A, 'CCC', 1, 5, 100, score=2)]
        _, taken = portfolio.run(A, pd.DataFrame(ts), CFG, Portfolio(max_positions=2))
        assert sorted(taken['symbol']) == ['BBB', 'CCC']

    def test_open_exit_frees_slot_same_day_intraday_does_not(self):
        A = arrays(['AAA', 'BBB', 'CCC'])
        ts = [trade(A, 'AAA', 1, 3, 100, timing='open'),            # out at day 3's open
              trade(A, 'BBB', 3, 5, 100),                            # wants day 3's open: slot free
              trade(A, 'CCC', 1, 4, 100, timing='intraday'),         # out during day 4
              ]
        p = Portfolio(max_positions=2)
        _, taken = portfolio.run(A, pd.DataFrame(ts), CFG, p)
        assert 'BBB' in set(taken['symbol'])
        ts2 = [trade(A, 'AAA', 1, 3, 100, timing='intraday'), trade(A, 'CCC', 1, 6, 100),
               trade(A, 'BBB', 3, 5, 100)]
        _, taken2 = portfolio.run(A, pd.DataFrame(ts2), CFG, p)
        assert 'BBB' not in set(taken2['symbol'])                   # AAA's slot frees only after its stop

    def test_one_position_per_code_and_reentry_wait(self):
        A = arrays(['AAA'], n=20)
        ts = [trade(A, 'AAA', 1, 3, 90.0),                           # loss, out day 3
              trade(A, 'AAA', 2, 4, 100.0),                          # while held: skipped
              trade(A, 'AAA', 6, 8, 100.0),                          # within 5 days of the loss: skipped
              trade(A, 'AAA', 9, 10, 100.0)]                         # day 9 > 3 + 5: taken
        _, taken = portfolio.run(A, pd.DataFrame(ts), CFG)
        assert list(taken['entry_date'].dt.day) == [5, 15]

    def test_cash_limit(self):
        A = arrays([f'S{i}' for i in range(12)])
        ts = [trade(A, f'S{i}', 1, 5, 100) for i in range(12)]
        _, taken = portfolio.run(A, pd.DataFrame(ts), CFG, Portfolio(max_positions=12))
        # 10 x $10,000 + brokerage leaves under $10,000: the 10th is smaller, then nothing
        assert len(taken) == 10 and taken['dollars'].iloc[-1] < 10_000


class TestMetrics:
    def test_equity_stats(self):
        eq = pd.Series([100.0, 110.0, 99.0, 120.0], index=pd.bdate_range('2021-01-04', periods=4))
        s = metrics.equity_stats(eq)
        assert s['max_dd'] == pytest.approx(99 / 110 - 1)

    def test_alpha_beta(self):
        rng = np.random.default_rng(1)
        b = pd.Series(rng.normal(0.0004, 0.01, 2000))
        r = 0.0002 + 0.5 * b + pd.Series(rng.normal(0, 0.001, 2000))
        a, t, beta = metrics.alpha_beta(r, b)
        assert beta == pytest.approx(0.5, abs=0.01) and a == pytest.approx(0.0002 * 252, abs=0.01) and t > 5

    def test_trade_stats_and_criteria(self):
        t = pd.DataFrame({'pnl': [300.0, 100.0, -100.0, -50.0], 'days': [5, 5, 2, 2], 'mae': 0.0,
                          'mfe': 0.0, 'reason': ['trail', 'trail', 'stop', 'day3']})
        s = metrics.trade_stats(t)
        assert s['win_rate'] == 0.5 and s['profit_factor'] == pytest.approx(400 / 150)
        assert s['win_loss_ratio'] == pytest.approx(200 / 75)

    def test_benchmark_with_yield(self):
        idx = pd.bdate_range('2020-01-01', periods=300)
        b = metrics.benchmark_series(pd.Series(100.0, index=idx), idx, add_yield=0.04)
        days = (idx[-1] - idx[0]).days
        assert b.iloc[-1] == pytest.approx(100 * 1.04 ** (days / 365.25))
