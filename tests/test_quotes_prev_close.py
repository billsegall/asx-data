# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""/api/quotes: price and prev_close from one series of daily bars, with the
session date, so callers can tell whether a quote's move is today's."""
import os
import sys
from unittest.mock import patch

import pandas as pd
import pytest

ROOT = os.path.join(os.path.dirname(__file__), '..')
sys.path.insert(0, os.path.join(ROOT, 'stockdb'))
sys.path.insert(0, os.path.join(ROOT, 'backend'))
os.environ.setdefault('DATABASE', os.path.abspath(os.path.join(ROOT, 'stockdb', 'stockdb.db')))
if not os.path.exists(os.environ['DATABASE']):
    pytest.skip('stockdb.db not present', allow_module_level=True)
api = pytest.importorskip('api')


def _bars(rows):
    idx = pd.DatetimeIndex([pd.Timestamp(d, tz='Australia/Sydney') for d, _ in rows])
    return pd.DataFrame({'Close': [c for _, c in rows]}, index=idx)


class _Ticker:
    def __init__(self, frame):
        self.frame = frame
        self.kwargs = None

    def history(self, **kwargs):
        self.kwargs = kwargs
        return self.frame


def _quote(rows):
    t = _Ticker(_bars(rows))
    with patch.object(api.yf, 'Ticker', lambda sym: t):
        return api._yf_quote('ALD.AX'), t


def test_prev_close_is_the_session_before_the_price():
    # ALD, 17 Dec 2026: yesterday's close 32.33, not the day before (35.23)
    q, t = _quote([('2026-12-15', 35.23), ('2026-12-16', 32.33), ('2026-12-17', 32.18)])
    assert q['price'] == 32.18 and q['prev_close'] == 32.33 and q['date'] == '2026-12-17'
    assert q['change_pct'] == round((32.18 - 32.33) / 32.33 * 100, 2)
    assert t.kwargs['auto_adjust'] is False   # traded prices, not dividend-adjusted


def test_before_todays_first_bar_the_quote_is_dated_yesterday():
    # Before Yahoo's delayed data shows today, the move is yesterday's, and says so
    q, _ = _quote([('2026-12-15', 35.23), ('2026-12-16', 32.33)])
    assert q['date'] == '2026-12-16' and q['prev_close'] == 35.23


def test_repeated_and_missing_bars():
    q, _ = _quote([('2026-12-16', 32.33), ('2026-12-17', float('nan')), ('2026-12-17', 32.1), ('2026-12-17 10:30', 32.2)])
    assert q['price'] == 32.2 and q['prev_close'] == 32.33 and q['date'] == '2026-12-17'
    q, _ = _quote([('2026-12-17', 32.2)])
    assert q['price'] == 32.2 and q['prev_close'] is None and q['change_pct'] is None
    q, _ = _quote([])
    assert q is None
