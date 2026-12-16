# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""analysis.strategies.data: cleaning, dividend adjustment, last bars and
indicators on a small synthetic database."""
import sqlite3

import numpy as np
import pandas as pd
import pytest

from analysis.strategies import data, indicators as ind

DAY = 86400
# Stored like stockdb: endofday at midnight Brisbane (14:00 UTC the day before)
T0 = int(pd.Timestamp('2020-01-01 00:00', tz='Australia/Brisbane').timestamp())


@pytest.fixture
def db(tmp_path):
    path = str(tmp_path / 'stockdb.db')
    conn = sqlite3.connect(path)
    conn.executescript('''
        CREATE TABLE symbols (symbol TEXT PRIMARY KEY, name TEXT, industry TEXT, shares REAL,
                              current INTEGER NOT NULL DEFAULT 1);
        CREATE TABLE endofday (symbol TEXT, date NUM, open REAL, high REAL, low REAL, close REAL, volume REAL);
        CREATE TABLE dividends (symbol TEXT, ex_date INTEGER, amount REAL, currency TEXT DEFAULT 'AUD');
    ''')
    conn.executemany('INSERT INTO symbols (symbol, industry, current) VALUES (?, ?, ?)',
                     [('AAA', 'Banks', 1), ('BBB', 'Mining', 0), ('XAO', 'Index', 1), ('CCC', 'Energy', 1)])
    rows = []
    for d in range(30):
        t = T0 + d * DAY
        rows.append(('AAA', t, 10, 10.2, 9.8, 10.0, 1000))
        rows.append(('XAO', t, 7000, 7000, 7000, 7000 + d, 0))
        rows.append(('CCCO', t, 1, 1, 1, 1, 1))                     # option: 4 characters
        if d < 20:
            rows.append(('BBB', t, 2, 2.1, 1.9, 2.0, 0 if d % 2 else 500))
        rows.append(('CCC', t, 5, 5.1, 4.9, 5.0, 100))
    # Bad rows: a negative-price artefact and a high below the close
    rows.append(('CCC', T0 + 30 * DAY, -12, -12, -12, -12, 10))
    rows.append(('CCC', T0 + 31 * DAY, 5, 4.8, 4.7, 5.2, 100))
    conn.executemany('INSERT INTO endofday VALUES (?,?,?,?,?,?,?)', rows)
    # Dividends at midnight Sydney (13:00 UTC in January's daylight saving)
    syd = lambda d: int((pd.Timestamp('2020-01-01', tz='Australia/Sydney') + pd.Timedelta(days=d)).timestamp())
    conn.executemany('INSERT INTO dividends (symbol, ex_date, amount, currency) VALUES (?,?,?,?)', [
        ('AAA', syd(10), 0.5, 'AUD'),           # 5% of the 10.00 close before it
        ('AAA', syd(20), 1.0, 'AUD'),           # 10%
        ('AAA', syd(25), 9.0, 'AUD'),           # 90%: bad data, skipped
        ('AAA', syd(99), 0.5, 'AUD'),           # after the data: not ex yet
        ('CCC', syd(5), 0.5, 'USD'),            # not AUD: ignored
    ])
    conn.commit()
    conn.close()
    return path


class TestAdjustmentFactors:
    def test_factors(self):
        dates = np.array(pd.to_datetime(['2020-01-01', '2020-01-02', '2020-01-03', '2020-01-06']), dtype='datetime64[ns]')
        closes = np.array([10.0, 10.0, 9.5, 9.0])
        # Ex on the 3rd (5% of the 10.00 before), and on the 4th: a weekend
        # day with no row, so it applies before the 6th (10% of 9.50 = 0.95)
        ex = np.array(pd.to_datetime(['2020-01-03', '2020-01-04']), dtype='datetime64[ns]')
        f, applied, skipped = data.adjustment_factors(dates, closes, ex, np.array([0.5, 0.95]))
        assert (applied, skipped) == (2, 0)
        np.testing.assert_allclose(f, [0.95 * 0.9, 0.95 * 0.9, 0.9, 1.0])

    def test_before_first_and_after_last_ignored(self):
        dates = np.array(pd.to_datetime(['2020-01-02', '2020-01-03']), dtype='datetime64[ns]')
        ex = np.array(pd.to_datetime(['2020-01-01', '2020-02-01']), dtype='datetime64[ns]')
        f, applied, _ = data.adjustment_factors(dates, np.array([1.0, 1.0]), ex, np.array([0.1, 0.1]))
        assert applied == 0 and list(f) == [1.0, 1.0]


class TestBuildPanel:
    def _panel(self, db, **kw):
        return data.build_panel(db, start=None, **kw)

    def test_universe(self, db):
        p = self._panel(db)
        assert set(p['symbol']) == {'AAA', 'BBB', 'CCC'}            # no index, no option
        assert p.attrs['stats']['index_rows_dropped'] == 30

    def test_cleaning(self, db):
        p = self._panel(db)
        ccc = p[p['symbol'] == 'CCC']
        assert len(ccc) == 31 and (ccc['close'] > 0).all()        # -12 row dropped
        last = ccc.iloc[-1]
        assert last['high'] == 5.2 and last['low'] == 4.7         # high widened to the close
        assert p.attrs['stats']['bad_price_rows_dropped'] == 1
        assert p.attrs['stats']['high_low_repaired'] == 1

    def test_dividend_adjustment(self, db):
        p = self._panel(db)
        aaa = p[p['symbol'] == 'AAA'].reset_index(drop=True)
        # Rows 0-9 x0.95 x0.9, 10-19 x0.9, 20+ unadjusted; the 90% one skipped
        np.testing.assert_allclose(aaa['close'][:10], 10 * 0.95 * 0.9)
        np.testing.assert_allclose(aaa['close'][10:20], 9.0)
        np.testing.assert_allclose(aaa['close'][20:], 10.0)
        np.testing.assert_allclose(aaa['high'][0], 10.2 * 0.95 * 0.9)
        assert (aaa['close_raw'] == 10.0).all()
        np.testing.assert_allclose(aaa['adj_factor'] * aaa['close_raw'], aaa['close'])
        s = p.attrs['stats']
        assert (s['dividends_applied'], s['dividends_skipped']) == (2, 1)
        # USD dividend ignored
        assert (p.loc[p['symbol'] == 'CCC', 'adj_factor'] == 1).all()

    def test_traded_and_last_bar(self, db):
        p = self._panel(db)
        bbb = p[p['symbol'] == 'BBB']
        assert list(bbb['traded'][:3]) == [True, False, True]
        assert np.isnan(bbb['traded20'].iloc[18]) and bbb['traded20'].iloc[19] == 10   # every other day
        assert bbb['last_bar'].sum() == 1 and bbb['last_bar'].iloc[-1]
        assert not p.loc[p['symbol'] != 'BBB', 'last_bar'].any()   # still trading
        assert set(p.loc[p['div_covered'], 'symbol']) == {'AAA'}    # CCC's is USD only

    def test_stopped_code_not_in_symbols_gets_last_bar(self, db):
        conn = sqlite3.connect(db)
        # DDD isn't in symbols; its data stops 2 months before everyone else's
        conn.executemany('INSERT INTO endofday VALUES (?,?,?,?,?,?,?)',
                         [('DDD', T0 + d * DAY - 60 * DAY, 1, 1, 1, 1, 10) for d in range(5)])
        conn.commit()
        conn.close()
        ddd = self._panel(db).query("symbol == 'DDD'")
        assert list(ddd['last_bar']) == [False] * 4 + [True]

    def test_indicators_per_symbol(self, db):
        p = self._panel(db)
        aaa = p[p['symbol'] == 'AAA']
        expected = ind.sma(aaa['close'].to_numpy(), 20)
        np.testing.assert_allclose(aaa['sma20'], expected.astype(np.float32), equal_nan=True)
        # Each symbol's window starts afresh: BBB's first 19 rows have no SMA20
        bbb = p[p['symbol'] == 'BBB']
        assert bbb['sma20'].isna().sum() == 19
        # $ turnover uses the traded price, not the adjusted one
        assert aaa['adv20'].iloc[-1] == pytest.approx(10.0 * 1000)
        assert p['sma20'].dtype == np.float32

    def test_start_trims_after_warmup(self, db):
        p = data.build_panel(db, start='2020-01-25')
        aaa = p[p['symbol'] == 'AAA']
        assert aaa['date'].min() == pd.Timestamp('2020-01-25')
        assert not np.isnan(aaa['sma20'].iloc[0])                  # warmed up on earlier rows

    def test_indicator_subset(self, db):
        p = self._panel(db, indicators=['atr14', 'sma200_rising'])
        assert 'atr14' in p and 'sma200_rising' in p and 'sma200' in p and 'rsi2' not in p


def test_cache_round_trip(db, tmp_path):
    a = data.load_panel(db, start=None, cache_dir=str(tmp_path / 'c'))
    b = data.load_panel(db, start=None, cache_dir=str(tmp_path / 'c'))
    pd.testing.assert_frame_equal(a, b)
    assert len(list((tmp_path / 'c').iterdir())) == 1


def test_load_index(db):
    s = data.load_index(db, 'XAO')
    assert len(s) == 30 and s.iloc[-1] == 7029


def test_trading_dates_from_both_conventions():
    # endofday: 14:00 UTC (midnight Brisbane); dividends: 13:00 UTC in
    # Sydney daylight saving, 14:00 UTC in winter
    s = pd.Series([1797256800, 1771333200, 1755612000])
    assert list(data.to_trading_date(s).dt.strftime('%Y-%m-%d')) == ['2026-12-15', '2026-02-18', '2025-08-20']


def test_no_trade_rows_reset_and_gap_breaks(tmp_path):
    path = str(tmp_path / 'g.db')
    conn = sqlite3.connect(path)
    conn.executescript('''
        CREATE TABLE symbols (symbol TEXT PRIMARY KEY, name TEXT, industry TEXT, shares REAL,
                              current INTEGER NOT NULL DEFAULT 1);
        CREATE TABLE endofday (symbol TEXT, date NUM, open REAL, high REAL, low REAL, close REAL, volume REAL);
        CREATE TABLE dividends (symbol TEXT, ex_date INTEGER, amount REAL, currency TEXT DEFAULT 'AUD');
        INSERT INTO symbols (symbol, industry) VALUES ('DDD', 'Tech');
    ''')
    px = [(4, 100), (4, 100), (0.5, 0), (4, 100), (1, 100), (1, 100)]   # stale holiday row; 4:1 split
    conn.executemany('INSERT INTO endofday VALUES (?,?,?,?,?,?,?)',
                     [('DDD', T0 + d * DAY, c, c, c, c, v) for d, (c, v) in enumerate(px)])
    conn.commit()
    conn.close()
    p = data.build_panel(path, start=None, indicators=['sma5'])
    assert list(p['close']) == [4, 4, 4, 4, 1, 1]
    assert list(p['gap_break']) == [False, False, False, False, True, False]
    assert p.attrs['stats']['no_trade_rows_reset'] == 1 and p.attrs['stats']['gap_breaks'] == 1
