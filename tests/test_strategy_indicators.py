# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""analysis.strategies.indicators against hand-computed values and plain
reference loops."""
import math

import numpy as np
import pytest

from analysis.strategies import indicators as ind

RNG = np.random.default_rng(7)


def _prices(n=300):
    close = 10 * np.exp(np.cumsum(RNG.normal(0, 0.02, n)))
    high = close * (1 + RNG.uniform(0, 0.03, n))
    low = close * (1 - RNG.uniform(0, 0.03, n))
    return high, low, close


# Reference implementations: obvious loops, no vectorisation tricks

def ref_sma(x, n):
    return [math.nan if i < n - 1 else sum(x[i - n + 1:i + 1]) / n for i in range(len(x))]


def ref_smooth(x, n, alpha):
    out, y = [], None
    for i, v in enumerate(x):
        if i < n - 1:
            out.append(math.nan)
            continue
        y = sum(x[:n]) / n if i == n - 1 else (1 - alpha) * y + alpha * v
        out.append(y)
    return out


def ref_rsi(c, n):
    out = [math.nan] * len(c)
    gains = [max(c[i] - c[i - 1], 0) for i in range(1, len(c))]
    losses = [max(c[i - 1] - c[i], 0) for i in range(1, len(c))]
    ag, al = ref_smooth(gains, n, 1 / n), ref_smooth(losses, n, 1 / n)
    for i in range(n - 1, len(gains)):
        g, l = ag[i], al[i]
        out[i + 1] = 50.0 if g == l == 0 else 100.0 if l == 0 else 100 - 100 / (1 + g / l)
    return out


def close_to(a, b):
    np.testing.assert_allclose(np.asarray(a, dtype=float), np.asarray(b, dtype=float), rtol=1e-9, atol=1e-12)


class TestSmaEma:
    def test_sma_hand(self):
        close_to(ind.sma([1, 2, 3, 4, 5], 3), [math.nan, math.nan, 2, 3, 4])

    def test_sma_matches_loop(self):
        _, _, c = _prices()
        close_to(ind.sma(c, 20), ref_sma(list(c), 20))

    def test_short_series_all_nan(self):
        assert np.isnan(ind.sma([1, 2], 3)).all()
        assert np.isnan(ind.ema([1, 2], 3)).all()
        assert np.isnan(ind.rsi([1, 2], 2)).all()

    def test_ema_hand(self):
        # n=3: alpha 0.5, seed = mean(2, 4, 6) = 4; then 0.5*4 + 0.5*8 = 6; 0.5*6 + 0.5*2 = 4
        close_to(ind.ema([2, 4, 6, 8, 2], 3), [math.nan, math.nan, 4, 6, 4])

    def test_ema_rma_match_loop(self):
        _, _, c = _prices()
        close_to(ind.ema(c, 10), ref_smooth(list(c), 10, 2 / 11))
        close_to(ind.rma(c, 14), ref_smooth(list(c), 14, 1 / 14))

    def test_exactly_n_values(self):
        close_to(ind.ema([1, 2, 3], 3), [math.nan, math.nan, 2])


class TestAtr:
    def test_true_range_hand(self):
        h, l, c = [10, 11, 12], [9, 10, 8], [9.5, 10.5, 11]
        # bar 2: max(1, |11-9.5|, |10-9.5|) = 1.5; bar 3: max(4, 1.5, 2.5) = 4
        close_to(ind.true_range(h, l, c), [1, 1.5, 4])

    def test_gap_counts(self):
        # gap down: previous close 10, today 7-8 -> TR 3, not 1
        close_to(ind.true_range([11, 8], [9, 7], [10, 7.5]), [2, 3])

    def test_atr_is_wilder_of_tr(self):
        h, l, c = _prices()
        close_to(ind.atr(h, l, c, 14), ref_smooth(list(ind.true_range(h, l, c)), 14, 1 / 14))
        assert np.isnan(ind.atr(h, l, c, 14)[12]) and not np.isnan(ind.atr(h, l, c, 14)[13])


class TestRsi:
    def test_stockcharts_example_hand(self):
        # StockCharts' RSI(14) worked example closes. First average gain
        # 3.34 / 14, loss 1.40 / 14 -> RSI = 100 - 100 / (1 + 3.34 / 1.40).
        # (Their published 70.53 is from unrounded closes.)
        c = [44.34, 44.09, 44.15, 43.61, 44.33, 44.83, 45.10, 45.42, 45.84, 46.08,
             45.89, 46.03, 45.61, 46.28, 46.28, 46.00]
        r = ind.rsi(c, 14)
        assert np.isnan(r[13])
        assert r[14] == pytest.approx(100 - 100 / (1 + 3.34 / 1.40))
        # Next: gains 3.34/14*13/14 + 0, losses (1.40/14*13 + 0.28)/14
        g, l = 3.34 / 14 * 13 / 14, (1.40 / 14 * 13 + 0.28) / 14
        assert r[15] == pytest.approx(100 - 100 / (1 + g / l))

    def test_rsi2_matches_loop(self):
        _, _, c = _prices()
        close_to(ind.rsi(c, 2), ref_rsi(list(c), 2))
        close_to(ind.rsi(c, 14), ref_rsi(list(c), 14))

    def test_edge_values(self):
        assert ind.rsi([1, 2, 3, 4], 2)[-1] == 100
        assert ind.rsi([4, 3, 2, 1], 2)[-1] == 0
        assert ind.rsi([5, 5, 5, 5], 2)[-1] == 50

    def test_rsi2_hand(self):
        # changes +1, -2, then +3: seed gain 0.5, loss 1 -> RSI 33.33;
        # then gain 0.5*0.5 + 0.5*3 = 1.75, loss 0.5 -> 100 - 100/4.5
        r = ind.rsi([10, 11, 9, 12], 2)
        assert r[2] == pytest.approx(100 / 3)
        assert r[3] == pytest.approx(100 - 100 / 4.5)


class TestBands:
    def test_population_sd(self):
        mid, up, lo = ind.bollinger([2, 4, 4, 4, 5, 5, 7, 9], 8, 2.0)
        # The textbook example: mean 5, population SD 2
        assert mid[-1] == 5 and up[-1] == 9 and lo[-1] == 1

    def test_std_matches_numpy(self):
        _, _, c = _prices()
        sd = ind.rolling_std(c, 20)
        assert sd[25] == pytest.approx(np.std(c[6:26]))

    def test_zscore(self):
        z = ind.zscore([2, 4, 4, 4, 5, 5, 7, 9], 8)
        assert z[-1] == pytest.approx((9 - 5) / 2)
        assert np.isnan(ind.zscore([3, 3, 3], 3)[-1])          # flat: no SD


class TestRising:
    def test_rising(self):
        r = ind.rising([1, 2, 3, 2, 2.5, math.nan], 2)
        # vs two bars earlier: 3>=1, 2>=2, 2.5<3, nan
        assert np.isnan(r[:2]).all()
        assert list(r[2:5]) == [1.0, 1.0, 0.0] and np.isnan(r[5])

    def test_causal(self):
        """No indicator at day i changes when later prices change."""
        h, l, c = _prices(260)
        h2, l2, c2 = h.copy(), l.copy(), c.copy()
        c2[200:] *= 1.5
        h2[200:] *= 1.5
        l2[200:] *= 1.5
        for f in (lambda h, l, c: ind.sma(c, 20), lambda h, l, c: ind.ema(c, 10),
                  lambda h, l, c: ind.atr(h, l, c, 14), lambda h, l, c: ind.rsi(c, 2),
                  lambda h, l, c: ind.rolling_std(c, 20)):
            close_to(f(h, l, c)[:200], f(h2, l2, c2)[:200])
