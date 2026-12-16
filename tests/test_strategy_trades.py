# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""analysis.strategies.trades: each exit rule on hand-built price paths,
look-ahead, and reproducing the signal study's forward returns."""
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from analysis.strategies import signals as sg, trades as tr
from analysis.strategies.config import (Common, Costs, FixedConfig, M1Config, M2Config, M3Config)

NO_COSTS = Common(costs=Costs(0.0, 0.0, 0.0))


def market(bars, **over):
    """A one-symbol panel. bars: list of (open, high, low, close). Indicator
    columns default to constants; override with lists of the same length."""
    n = len(bars)
    o, h, l, c = (list(x) for x in zip(*bars))
    d = {'symbol': ['AAA'] * n, 'date': pd.bdate_range('2021-01-04', periods=n),
         'open': o, 'high': h, 'low': l, 'close': c, 'close_raw': c,
         'sma5': [100.0] * n, 'sma20': [110.0] * n, 'ema10': [90.0] * n, 'std20': [5.0] * n,
         'atr14': [5.0] * n, 'rsi2': [50.0] * n, 'adv20': [1e7] * n, 'traded20': [20.0] * n,
         'sma200': [50.0] * n, 'sma200_rising': [1.0] * n,
         'traded': [True] * n, 'last_bar': [False] * n}
    d.update(over)
    return tr.Arrays(pd.DataFrame(d))


def flat(n, px=100.0):
    return [(px, px + 1, px - 1, px)] * n


def m1(**kw):
    kw.setdefault('common', NO_COSTS)
    return M1Config(**kw)


class TestEntryAndStops:
    def test_entry_next_open_and_hard_stop_touch(self):
        # signal row 0; entry at row 1's open (100); stop 100 - 1.2 * 5 = 94
        bars = flat(1) + [(100, 101, 99, 100), (99, 100, 93, 95)]
        t = tr.simulate(market(bars), 0, m1())
        assert t['entry'] == 100 and t['stop'] == pytest.approx(94)
        assert t['reason'] == 'stop' and t['legs'][0][2] == pytest.approx(94)   # filled at the stop
        assert t['exit_row'] == 2 and t['r_multiple'] == pytest.approx(-1)

    def test_gap_through_stop_fills_at_open(self):
        bars = flat(2) + [(90, 91, 88, 89)]
        t = tr.simulate(market(bars), 0, m1())
        assert t['legs'][0][2] == 90 and t['reason'] == 'stop'
        assert t['r_multiple'] == pytest.approx(-10 / 6)

    def test_stop_active_on_entry_day(self):
        bars = flat(1) + [(100, 100, 93, 99)]
        assert tr.simulate(market(bars + flat(3)), 0, m1())['exit_row'] == 1

    def test_no_entry_if_next_day_untraded(self):
        A = market(flat(5), traded=[True, False, True, True, True])
        assert tr.simulate(A, 0, m1()) is None

    def test_no_trade_day_does_not_trigger_stop(self):
        # row 2 doesn't trade and its carried "low" is below the stop
        bars = flat(2) + [(93, 93, 93, 93)] + flat(1) + [(100, 101, 99, 99.5)] * 3
        A = market(bars, traded=[True, True, False, True, True, True, True])
        t = tr.simulate(A, 0, m1())
        assert t['reason'] != 'stop'

    def test_slippage_both_sides(self):
        cfg = M1Config(common=Common(costs=Costs(0.0, 0.002, 0.004)))
        bars = flat(2) + [(90, 91, 88, 89)]
        t = tr.simulate(market(bars), 0, cfg)
        assert t['entry'] == pytest.approx(100.2)
        assert t['legs'][0][2] == pytest.approx(90 * 0.998)
        A = market(bars, adv20=[2e6] * 3)              # thin: 0.4%
        assert tr.simulate(A, 0, cfg)['entry'] == pytest.approx(100.4)


class TestM1Exits:
    def test_day3_loss_exits_next_open(self):
        # entry 100 (row 1 = day 0); day 3 = row 4 closes 99 < 100 -> exit at row 5's open
        bars = flat(1) + [(100, 101, 99, 100)] * 3 + [(100, 101, 98.5, 99), (97, 98, 96, 97)]
        t = tr.simulate(market(bars), 0, m1())
        assert t['reason'] == 'day3' and t['exit_row'] == 5 and t['legs'][0][2] == 97
        assert t['legs'][0][4] == 'open'

    def test_day3_profit_keeps_going_until_time_limit(self):
        bars = flat(1) + [(100, 101, 99.5, 100.5)] * 22 + flat(3, 101)
        t = tr.simulate(market(bars), 0, m1())
        # never closes above SMA20 (110): time limit at the close of day 20, out next open
        assert t['reason'] == 'time_limit' and t['exit_row'] == 1 + 21

    def test_close_fills_variant(self):
        bars = flat(1) + [(100, 101, 99, 100)] * 3 + [(100, 101, 98.5, 99), (97, 98, 96, 97)]
        cfg = m1(common=Common(costs=Costs(0, 0, 0), exit_fill='close'))
        t = tr.simulate(market(bars), 0, cfg)
        assert t['exit_row'] == 4 and t['legs'][0][2] == 99

    def test_handoff_trailing_and_breakeven(self):
        # day 1 closes 111 > SMA20 110: hand-off. Then trail: highest close
        # 120 - 2 x ATR 5 = 110. Day 4 closes 109 -> exit at day 5's open.
        bars = (flat(1) + [(100, 101, 99, 100), (100, 112, 100, 111), (111, 121, 110, 120),
                           (120, 121, 111, 112), (112, 113, 108.5, 109), (108, 109, 107, 108)])
        t = tr.simulate(market(bars), 0, m1())
        assert t['reason'] == 'trail' and t['exit_row'] == 6 and t['legs'][0][2] == 108

    def test_breakeven_floor_from_next_day(self):
        # hand-off on day 1 (close 111); day 1's own low 99 is below the
        # floor (100.5) but the floor only starts on day 2; day 2 touches it
        bars = flat(1) + [(100, 101, 99, 100), (100, 112, 99, 111), (110, 111, 100, 101)]
        t = tr.simulate(market(bars + flat(2)), 0, m1())
        assert t['reason'] == 'breakeven' and t['exit_row'] == 3
        assert t['legs'][0][2] == pytest.approx(100.5)

    def test_no_breakeven_variant(self):
        bars = flat(1) + [(100, 101, 99, 100), (100, 112, 99, 111), (110, 111, 100, 101)]
        t = tr.simulate(market(bars + flat(2)), 0, m1(breakeven=False))
        assert t['reason'] != 'breakeven'

    def test_no_handoff_sells_at_mean(self):
        bars = flat(1) + [(100, 101, 99, 100), (100, 112, 100, 111), (112, 113, 111, 112)]
        t = tr.simulate(market(bars), 0, m1(handoff=False))
        assert t['reason'] == 'mean_reached' and t['exit_row'] == 3 and t['legs'][0][2] == 112

    def test_two_close_handoff(self):
        # one close above SMA20 then back below: no hand-off yet with 2 needed
        bars = flat(1) + [(100, 101, 99, 100), (100, 112, 100, 111), (110, 111, 104, 105)] + flat(30, 105)
        t1 = tr.simulate(market(bars), 0, m1())
        t2 = tr.simulate(market(bars), 0, m1(handoff_closes=2))
        # 1 close: momentum, trailing at 111 - 2 x 5 = 101, never hit (no time limit)
        assert t1['reason'] == 'period_end'
        assert t2['reason'] == 'time_limit'

    def test_delisted_exits_at_final_close(self):
        bars = flat(1) + [(100, 101, 99, 100), (100, 101, 99, 100.5)]
        A = market(bars, last_bar=[False, False, True], traded20=[20.0, 20.0, 0.0])
        t = tr.simulate(A, 0, m1())
        assert t['reason'] == 'delisted' and t['legs'][0][2] == 100.5
        hc = m1(common=Common(costs=Costs(0, 0, 0), delist_haircut=True))
        assert tr.simulate(A, 0, hc)['legs'][0][2] == pytest.approx(50.25)

    def test_period_end(self):
        t = tr.simulate(market(flat(1) + [(100, 101, 99.5, 100.5)] * 3), 0, m1())
        assert t['reason'] == 'period_end' and t['exit_row'] == 3


class TestM2:
    def _a(self, bars, **kw):
        n = len(bars)
        d = {'sma20': [100.0] * n, 'std20': [5.0] * n, 'ema10': [95.0] * n}
        d.update(kw)
        return market(bars, **d)

    def test_swing_low_stop(self):
        # rows 0-1 close below the band (100 - 10 = 90); row 2 back inside
        bars = [(89, 90, 85, 88), (88, 89, 84, 87), (88, 92, 86, 91), (91, 92, 83, 85)] + flat(3, 91)
        A = self._a(bars)
        assert tr.swing_low(A, 2, 2.0) == 84
        t = tr.simulate(A, 2, M2Config(common=NO_COSTS))
        assert t['stop'] == 84 and t['reason'] == 'stop' and t['legs'][0][2] == 84

    def test_skip_when_opening_below_swing_low(self):
        bars = [(89, 90, 85, 88), (88, 92, 86, 91), (83, 84, 80, 82)]
        assert 'skipped' in tr.simulate(self._a(bars), 1, M2Config(common=NO_COSTS))

    def test_midline_half_then_ema_exit(self):
        # entry 92 (row 2); row 3 high 101 >= SMA20 100: half sold at 100.
        # row 4 closes 94 < EMA10 95: the rest out at row 5's open.
        bars = [(89, 90, 85, 88), (88, 92, 86, 91), (92, 93, 91, 92.5), (95, 101, 94, 99),
                (99, 99.5, 93, 94), (93.5, 94, 92, 93)]
        t = tr.simulate(self._a(bars), 1, M2Config(common=NO_COSTS))
        assert [(round(f, 2), r, round(px, 2), why) for f, r, px, why, _ in t['legs']] == [
            (0.5, 3, 100, 'midline'), (0.5, 5, 93.5, 'ema10')]
        assert t['ret'] == pytest.approx((0.5 * 100 + 0.5 * 93.5) / 92 - 1)

    def test_midline_gap_above_sells_at_open(self):
        bars = [(89, 90, 85, 88), (88, 92, 86, 91), (103, 104, 102, 103)] + flat(3, 103)
        t = tr.simulate(self._a(bars, ema10=[95.0] * 6), 1, M2Config(common=NO_COSTS))
        assert t['legs'][0][2] == 103 and t['legs'][0][3] == 'midline'

    def test_time_limit_without_midline(self):
        bars = [(89, 90, 85, 88), (88, 92, 86, 91)] + [(92, 93, 91, 92)] * 8
        t = tr.simulate(self._a(bars), 1, M2Config(common=NO_COSTS))
        assert t['reason'] == 'time_limit' and t['exit_row'] == 2 + 6

    def test_no_handoff_sells_all_at_midline(self):
        bars = [(89, 90, 85, 88), (88, 92, 86, 91), (95, 101, 94, 99)] + flat(3, 99)
        t = tr.simulate(self._a(bars), 1, M2Config(common=NO_COSTS, handoff=False))
        assert len(t['legs']) == 1 and t['legs'][0][3] == 'midline'


class TestM3:
    def test_rsi_test_fails(self):
        # RSI2 never above 50 and price never above SMA5 (100): out after day 3
        bars = flat(1, 95) + [(95, 96, 94, 95)] * 6
        A = market(bars, rsi2=[5.0] * 7)
        t = tr.simulate(A, 0, M3Config(common=NO_COSTS))
        assert t['reason'] == 'rsi_test' and t['exit_row'] == 5 and np.isnan(t['risk_frac'])

    def test_handoff_then_trailing(self):
        # day 1 closes 101 > SMA5 100: hand-off; peak 120; trailing at 102
        bars = (flat(1, 95) + [(95, 96, 94, 95), (96, 102, 95, 101), (101, 121, 100, 120),
                               (118, 119, 110, 115), (110, 111, 100, 101), (100, 101, 98, 99)])
        t = tr.simulate(market(bars, rsi2=[5.0] * 7), 0, M3Config(common=NO_COSTS))
        assert t['reason'] == 'trail' and t['exit_row'] == 6 and t['legs'][0][2] == 100

    def test_no_stop_unless_catastrophe(self):
        bars = flat(1, 95) + [(95, 96, 80, 85)] + [(85, 86, 84, 85)] * 4
        A = market(bars, rsi2=[5.0] * 6)
        assert tr.simulate(A, 0, M3Config(common=NO_COSTS))['reason'] == 'rsi_test'
        t = tr.simulate(A, 0, M3Config(common=NO_COSTS, catastrophe_atr=3.0))
        assert t['reason'] == 'stop' and t['legs'][0][2] == pytest.approx(80)


def _random_panel(n_sym=6, n=260, seed=3):
    rng = np.random.default_rng(seed)
    frames = []
    from analysis.strategies import indicators as ind
    for i in range(n_sym):
        c = 10 * np.exp(np.cumsum(rng.normal(0, 0.03, n)))
        o = c * np.exp(rng.normal(0, 0.01, n))
        h = np.maximum(o, c) * (1 + rng.uniform(0, 0.02, n))
        l = np.minimum(o, c) * (1 - rng.uniform(0, 0.02, n))
        d = pd.DataFrame({'symbol': f'S{i}', 'date': pd.bdate_range('2020-01-01', periods=n),
                          'open': o, 'high': h, 'low': l, 'close': c, 'close_raw': c,
                          'volume': 1e6, 'traded': True, 'last_bar': False})
        d.loc[d.index[-1], 'last_bar'] = i == 0
        for name, v in {'sma5': ind.sma(c, 5), 'sma20': ind.sma(c, 20), 'sma200': ind.sma(c, 200),
                        'ema10': ind.ema(c, 10), 'std20': ind.rolling_std(c, 20),
                        'atr14': ind.atr(h, l, c, 14), 'rsi2': ind.rsi(c, 2)}.items():
            d[name] = v
        d['sma200_rising'] = ind.rising(d['sma200'].to_numpy(), 20)
        d['adv20'] = 1e7
        d['traded20'] = 20.0
        frames.append(d)
    return pd.concat(frames, ignore_index=True)


class TestAgainstSignalStudy:
    @pytest.mark.parametrize('trigger_cfg', [M1Config(stretch=1.0), M2Config(k=1.5), M3Config(rsi_max=20)])
    def test_fixed_horizon_reproduces_forward_returns(self, trigger_cfg):
        df = _random_panel()
        A = tr.Arrays(df)
        fwd = sg.forward_returns(df, horizons=(1, 5, 20))
        for h in (1, 5, 20):
            cfg = FixedConfig(horizon=h, trigger_cfg=trigger_cfg)
            trades, _ = tr.simulate_all(A, cfg, '2020-01-01', '2030-01-01')
            assert len(trades) > 5
            got = trades.set_index('signal_row')['ret']
            want = pd.Series(fwd[h][got.index], index=got.index)
            # Trades that hit the data's end early ('period_end') have no forward return
            ok = ~np.isnan(want)
            np.testing.assert_allclose(got[ok], want[ok], rtol=1e-12)
            assert ok.sum() >= len(got) - 2 * h


class TestNoLookAhead:
    @pytest.mark.parametrize('cfg', [M1Config(stretch=1.0), M2Config(k=1.5), M3Config(rsi_max=20)])
    def test_changing_later_bars_changes_nothing_before(self, cfg):
        df = _random_panel()
        A = tr.Arrays(df)
        base, _ = tr.simulate_all(A, cfg, '2020-01-01', '2030-01-01')
        cut = df['date'].iloc[235]          # after the 200-day warm-up (M3 needs SMA200)
        df2 = df.copy()
        later = df2['date'] > cut
        for col in ('open', 'high', 'low', 'close', 'sma5', 'sma20', 'ema10', 'atr14', 'rsi2', 'std20'):
            df2.loc[later, col] *= 1.7
        moved, _ = tr.simulate_all(tr.Arrays(df2), cfg, '2020-01-01', '2030-01-01')
        done = base[base['exit_date'] <= cut]
        assert len(done) > 3
        m = moved.set_index('signal_row').loc[done['signal_row']]
        np.testing.assert_allclose(m['ret'].to_numpy(), done['ret'].to_numpy())
        assert list(m['exit_row']) == list(done['exit_row'])


class TestDataBreaks:
    def test_break_exits_at_previous_close(self):
        bars = flat(1) + [(100, 101, 99.5, 100.5), (101, 102, 100, 101), (25, 26, 24, 25)] + flat(3, 25)
        A = market(bars, gap_break=[False, False, False, True, False, False, False])
        t = tr.simulate(A, 0, m1())
        assert t['reason'] == 'data_break' and t['exit_row'] == 2 and t['legs'][0][2] == 101

    def test_near_break_window(self):
        df = pd.DataFrame({'symbol': ['A'] * 6 + ['B'] * 4,
                           'gap_break': [False, False, True, False, False, False, False, False, False, False]})
        # A: row 1 (break on its entry row), rows 2-5 (break in lookback 3 -> rows 2..5? 5-3=2 yes)
        assert list(tr.near_break(df, lookback=3)) == [False, True, True, True, True, True,
                                                        False, False, False, False]
        assert list(tr.near_break(df, lookback=2)[:6]) == [False, True, True, True, True, False]


class TestRandomControl:
    def test_uses_the_models_exits_on_random_days(self):
        df = _random_panel()
        A = tr.Arrays(df)
        ctl = tr.random_control(A, M1Config(), '2020-01-01', '2030-01-01', n=50)
        assert 40 <= len(ctl) <= 50 and set(ctl['reason']) <= {'stop', 'day3', 'time_limit', 'trail', 'breakeven',
                                                              'period_end', 'delisted', 'data_break'}
        m3 = tr.random_control(A, M3Config(), '2020-01-01', '2030-01-01', n=30)
        assert (df['close'].to_numpy()[m3['signal_row']] > df['sma200'].to_numpy()[m3['signal_row']]).all()
