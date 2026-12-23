"""Loading ASIC short positions: new years are picked up without a code change."""
import os
import sqlite3
import subprocess
import sys

import pytest

STOCKDB_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'stockdb')
STOCKDB_PY = os.path.join(STOCKDB_DIR, 'stockdb.py')

OLD_LAYOUT = (',,Trade Date,\n,,,\n,,Reported Short Positions,% Short\nProduct,Product Code,,\n')


def new_layout(dates, percents):
    head = ',Trade Date,' + ','.join(f'{d},{d}' for d in dates)
    sub = 'Product,Product Code,' + ','.join('Reported Short Positions,% Short' for _ in dates)
    row = 'BHP GROUP LIMITED ORDINARY,BHP,' + ','.join(f'100,{p}' for p in percents)
    return '\n'.join([head, sub, row]) + '\n'


@pytest.fixture
def workdir(tmp_path):
    shorts = tmp_path / 'shorts'
    shorts.mkdir()
    for year in range(2010, 2022):
        fmt = '01/02/%d' if year in (2010, 2011, 2014, 2015, 2020) else '%d-02-01'
        text = OLD_LAYOUT.replace('\n,,,\n', f'\n,,{fmt % year},\n')
        (shorts / f'{year}.csv').write_text(text)
    (shorts / '2026.csv').write_text(new_layout(['31/12/2026', '30/12/2026'], [1.4, 1.5]))
    return tmp_path


def load(workdir):
    return subprocess.run([sys.executable, STOCKDB_PY, '--db', 'test.db', '--shorts'],
                          cwd=workdir, capture_output=True, text=True, timeout=60)


def rows(workdir):
    con = sqlite3.connect(workdir / 'test.db')
    try:
        return con.execute("SELECT date(date, 'unixepoch', 'localtime'), short FROM shorts "
                           "WHERE symbol = 'BHP' ORDER BY date").fetchall()
    finally:
        con.close()


def test_new_year_loads_without_a_code_change(workdir):
    r = load(workdir)
    assert r.returncode == 0, r.stdout + r.stderr
    assert rows(workdir) == [('2026-12-30', 1.5), ('2026-12-31', 1.4)]

    (workdir / 'shorts' / '2027.csv').write_text(new_layout(['05/01/2027', '4/01/2027'], [1.7, 1.6]))
    r = load(workdir)
    assert r.returncode == 0, r.stdout + r.stderr
    assert rows(workdir)[2:] == [('2027-01-04', 1.6), ('2027-01-05', 1.7)]


def test_unreadable_date_stops_the_load(workdir):
    """A changed date format must not file figures under the wrong day."""
    (workdir / 'shorts' / '2027.csv').write_text(new_layout(['2027-01-05', '2027-01-04'], [1.7, 1.6]))
    r = load(workdir)
    assert r.returncode != 0
    assert '2027.csv' in r.stderr
    assert not (workdir / 'test.db').exists() or rows(workdir) == []
