# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""analysis.strategies.signals: triggers and forward returns on hand-built
panels."""
import numpy as np
import pandas as pd
import pytest

from analysis.strategies import signals as sg


def panel(**cols):
    """A long panel from {symbol: {column: list}}; missing columns default."""
    frames = []
    for sym, c in cols.items():
        n = len(c['close'])
        d = {'symbol': [sym] * n, 'date': pd.bdate_range('2020-01-01', periods=n)}
        d.update({'open': c.get('open', c['close']), 'close': c['close'],
                  'traded': c.get('traded', [True] * n), 'last_bar': c.get('last_bar', [False] * n)})
        for k in ('sma20', 'atr14', 'std20', 'rsi2', 'sma200', 'adv20', 'close_raw', 'traded20'):
            if k in c:
                d[k] = c[k]
        frames.append(pd.DataFrame(d))
    return pd.concat(frames, ignore_index=True)


class TestM1:
    def _df(self, close):
        n = len(close)
        return panel(A={'close': close, 'sma20': [10.0] * n, 'atr14': [1.0] * n})

    def test_first_up_close_within_window(self):
        # stretch (close <= 8) on rows 1-2, up-closes on rows 3 and 4
        trig, score = sg.m1_triggers(self._df([9, 8, 7.5, 8.1, 8.2, 8.5]))
        assert list(np.flatnonzero(trig)) == [3]            # only the first up-close
        assert score[3] == pytest.approx(2.5)               # depth on the latest stretch day (7.5)

    def test_window_expires(self):
        # stretch only on row 1 (8 <= 10 - 2); the band then drops to 7, closes
        # flat, and the up-close on row 5 is 4 days after the stretch
        close = [9, 8, 8, 8, 8, 8.5]
        df = panel(A={'close': close, 'sma20': [10, 10, 9, 9, 9, 9], 'atr14': [1.0] * 6})
        assert not sg.m1_triggers(df, window=3)[0].any()
        assert list(np.flatnonzero(sg.m1_triggers(df, window=4)[0])) == [5]

    def test_still_stretched_up_close_is_not_a_new_stretch(self):
        # rows 1-3 stretched; row 3 is the first up-close (still stretched):
        # row 4's up-close doesn't trigger again
        trig, _ = sg.m1_triggers(self._df([9, 8, 7.5, 7.8, 8.2]))
        assert list(np.flatnonzero(trig)) == [3]

    def test_needs_new_stretch(self):
        # after a trigger, further up-closes don't trigger without a new stretch
        trig, _ = sg.m1_triggers(self._df([9, 8, 8.2, 8.4, 7.9, 8.1]))
        assert list(np.flatnonzero(trig)) == [2, 5]

    def test_no_stabilise_variant(self):
        trig, _ = sg.m1_triggers(self._df([9, 8, 7.5, 7.8, 9, 7.9]), stabilise=False)
        assert list(np.flatnonzero(trig)) == [1, 5]         # first stretch day of each run

    def test_does_not_cross_symbols(self):
        df = pd.concat([self._df([9, 9, 8]), self._df([8.5, 9, 9])], ignore_index=True)
        df.loc[3:, 'symbol'] = 'B'
        trig, _ = sg.m1_triggers(df)
        assert not trig[3:].any()                           # A's stretch on row 2 isn't B's


class TestM2:
    def test_back_inside_band(self):
        n = 6
        df = panel(A={'close': [10, 7.9, 7.5, 8.1, 8.5, 7.9], 'sma20': [10.0] * n, 'std20': [1.0] * n})
        trig, score = sg.m2_triggers(df, k=2.0)              # lower band 8.0
        assert list(np.flatnonzero(trig)) == [3]
        assert score[3] == pytest.approx(2.5)                # z = -2.5 the day before


class TestM3:
    def test_first_day_of_run_above_sma200(self):
        df = panel(A={'close': [10, 10, 10, 10, 10], 'rsi2': [50, 5, 4, 30, 8],
                      'sma200': [9, 9, 9, 9, 11]})
        trig, _ = sg.m3_triggers(df)
        assert list(np.flatnonzero(trig)) == [1]             # row 2 continues the run; row 4 below SMA200


class TestForwardReturns:
    def test_from_next_open(self):
        df = panel(A={'open': [9, 10, 11, 12, 13], 'close': [9.5, 10.5, 11.5, 12.5, 13.5]})
        f = sg.forward_returns(df, horizons=(1, 3))
        assert f[1][0] == pytest.approx(10.5 / 10 - 1)       # open of row 1 to its close
        assert f[3][0] == pytest.approx(12.5 / 10 - 1)       # to the close of row 3
        assert np.isnan(f[3][2])                             # runs past the data
        assert np.isnan(f[1][4])                             # no next day

    def test_no_fill_when_next_day_untraded(self):
        df = panel(A={'close': [1, 2, 3], 'traded': [True, False, True]})
        assert np.isnan(sg.forward_returns(df, horizons=(1,))[1][0])

    def test_delisted_runs_to_final_close(self):
        df = panel(A={'open': [10, 10, 8], 'close': [10, 9, 6], 'last_bar': [False, False, True]},
                   B={'close': [1, 1, 1, 1, 1]})
        f = sg.forward_returns(df, horizons=(5,))
        assert f[5][0] == pytest.approx(6 / 10 - 1)          # stopped trading: final close
        assert np.isnan(f[5][3])                             # B still trading past the data


class TestStudy:
    def test_excess_vs_same_day_universe(self):
        # Two stocks, same dates; A triggers on day 0
        df = panel(A={'open': [10, 10, 10], 'close': [10, 11, 11]},
                   B={'open': [10, 10, 10], 'close': [10, 10.5, 10.5]})
        fwd = sg.forward_returns(df, horizons=(1,))
        trig = np.array([True, False, False, False, False, False])
        res = sg.study(df, {'A': trig}, fwd, np.ones(6, dtype=bool), {}, horizons=(1,))
        a = res[(res.trigger == 'A')].iloc[0]
        # A +10%, universe that day mean (10% + 5%) / 2 -> excess +2.5%
        assert a['mean'] == pytest.approx(0.10) and a['excess'] == pytest.approx(0.025)
        assert a['excess_per_trade'] == pytest.approx(0.025)
        assert a['n'] == 1 and a['beat'] == 1.0
