# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""Backtests may only use what was known on the day: ASIC publishes short positions four
trading days later, and fundamentals are weekly snapshots."""
import os
import sys

import pytest

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), '..'))
for path in (ROOT, os.path.join(ROOT, 'stockdb'), os.path.join(ROOT, 'backend')):
    sys.path.insert(0, path)

DAYS = ['2026-12-10', '2026-12-11', '2026-12-14', '2026-12-15', '2026-12-16', '2026-12-17', '2026-12-18']


@pytest.fixture(scope='module')
def api():
    return pytest.importorskip('api')   # against conftest's empty database


def test_shorts_are_usable_four_sessions_later(api):
    # What the 08:00 fetch on 18 Dec 2026 brought in: 11 December. A signal on the 17th
    # is traded at that morning's open.
    out = api._published_shorts({'2026-12-10': 1.0, '2026-12-11': 2.0}, DAYS)
    assert out == {'2026-12-16': 1.0, '2026-12-17': 2.0}


def test_unpublished_shorts_are_left_out(api):
    assert api._published_shorts({'2026-12-16': 3.0}, DAYS) == {}


def test_fundamentals_are_the_latest_known_then(api):
    snaps = [('2026-03-17', {'trailing_pe': 10}), ('2026-03-20', {'trailing_pe': 12})]
    assert api._known_fundamentals(snaps, '2026-03-16') is None
    assert api._known_fundamentals(snaps, '2026-03-17') == {'trailing_pe': 10}
    assert api._known_fundamentals(snaps, '2026-03-19') == {'trailing_pe': 10}
    assert api._known_fundamentals(snaps, '2026-12-23') == {'trailing_pe': 12}
    assert api._known_fundamentals([], '2026-12-23') is None


def test_feature_matrix_shorts_lag_and_cache(tmp_path):
    pytest.importorskip('torch')
    pd = pytest.importorskip('pandas')
    from analysis.core.feature_matrix import SHORT_PUBLICATION_LAG, FeatureMatrix
    dates = pd.to_datetime(DAYS)
    eod = pd.DataFrame({'symbol': 'BHP', 'date': dates, 'open': 1.0, 'high': 1.0, 'low': 1.0,
                        'close': 1.0, 'volume': 100.0})
    shorts = pd.DataFrame({'symbol': 'BHP', 'date': dates, 'short': [float(i) for i in range(len(DAYS))]})

    def column(s):
        return FeatureMatrix(eod, s, cache_dir=str(tmp_path)).build()['short_pct'][0].cpu().tolist()
    got = column(shorts)
    assert SHORT_PUBLICATION_LAG == 4
    assert all(v != v for v in got[:4]) and got[4:] == [0.0, 1.0, 2.0]
    # filling in earlier short data must not be hidden by the cache
    assert column(shorts.iloc[1:])[5:] == [1.0, 2.0] and column(shorts.iloc[1:])[4] != 0.0


def test_feature_cache_keeps_only_the_newest_set_per_split(tmp_path):
    pytest.importorskip('torch')
    pd = pytest.importorskip('pandas')
    from analysis.core.feature_matrix import FeatureMatrix
    eod = pd.DataFrame({'symbol': 'BHP', 'date': pd.to_datetime(DAYS), 'open': 1.0, 'high': 1.0, 'low': 1.0,
                        'close': 1.0, 'volume': 100.0})
    shorts = pd.DataFrame({'symbol': 'BHP', 'date': pd.to_datetime(DAYS), 'short': 1.0})
    (tmp_path / 'strategy_panel_x.pkl').write_text('other cache')
    for split, days in (('train', 5), ('all', 6), ('all', 7)):
        FeatureMatrix(eod[:days], shorts[:days], split=split, cache_dir=str(tmp_path)).build()
    # The announcement analysis passes no shorts: it reuses the prices and evicts nothing
    before = sorted(tmp_path.iterdir())
    none = FeatureMatrix(eod, pd.DataFrame(columns=['symbol', 'date', 'short']), split='all', cache_dir=str(tmp_path))
    assert all(v != v for v in none.build()['short_pct'][0].cpu().tolist())
    assert sorted(tmp_path.iterdir()) == before
    names = sorted(p.name.rsplit('_', 1)[0] for p in tmp_path.glob('*.parquet'))
    assert names == sorted(f'{n}_{s}' for n in ('close', 'open', 'high', 'low', 'volume', 'short_pct') for s in ('all', 'train'))
    assert (tmp_path / 'strategy_panel_x.pkl').exists()


def test_short_trend_leaves_out_stocks_with_gaps():
    """No slope used to sort last, making incomplete stocks the top scores."""
    torch = pytest.importorskip('torch')
    from analysis.signals.short_trend import ShortTrendSignal
    days = torch.arange(25, dtype=torch.float32)
    short = torch.stack([5 - days / 10, 5 + days / 10, 5 - days / 20])     # falling, rising, falling slower
    short = torch.cat([short, short[:1]])
    short[3, 15] = float('nan')                                             # falling, with a gap
    last = ShortTrendSignal().compute({'short_pct': short}, torch.ones(4, 25, dtype=torch.bool))[:, -1]
    assert last[:3].tolist() == [1.0, 0.0, 0.5] and torch.isnan(last[3])
