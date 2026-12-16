# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""Backfill an index's daily history from Yahoo Finance into endofday.

For indices registered in exchanges.py's yf_index_overrides, e.g. XJOA
(the S&P/ASX 200 Accumulation Index, Yahoo ^AXJT, from 2019-04-29), the
strategy backtest benchmark. Adds the symbols row (industry 'Index') if
missing; after that the nightly fetch_eod_daily.py keeps it current, since
it fetches every current symbol through the same override.

Re-run safe: existing rows are left alone (INSERT OR IGNORE).

Usage (from repo root):
    python3 scripts/fetch_index_history.py --db stockdb/stockdb.db --symbol XJOA \\
        --name "S&P/ASX 200 Accumulation" [--start 2019-01-01]
"""

import argparse
import datetime
import os
import sqlite3
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'stockdb'))

from exchanges import get_exchange, yf_ticker  # noqa: E402
from fetch_eod_daily import download_rows, last_complete_day  # noqa: E402


def main():
    parser = argparse.ArgumentParser(description="Backfill an index's history into endofday")
    parser.add_argument('--db', required=True)
    parser.add_argument('--symbol', required=True, help='Bare code, e.g. XJOA')
    parser.add_argument('--name', help='symbols.name, if the row has to be added')
    parser.add_argument('--start', default='1990-01-01')
    args = parser.parse_args()

    sym = args.symbol.upper()
    if sym not in get_exchange()['yf_index_overrides']:
        sys.exit(f'{sym} is not in exchanges.py yf_index_overrides')
    ticker = yf_ticker(sym)

    db = sqlite3.connect(args.db)
    if not db.execute('SELECT 1 FROM symbols WHERE symbol = ?', (sym,)).fetchone():
        db.execute("INSERT INTO symbols (symbol, name, industry, current) VALUES (?, ?, 'Index', 1)",
                   (sym, args.name or sym))
        print(f'Added {sym} to symbols')

    start = datetime.date.fromisoformat(args.start)
    end = last_complete_day() + datetime.timedelta(days=1)          # exclusive
    rows = download_rows([ticker], {ticker: sym}, start, end) or []
    if not rows:
        sys.exit(f'No data from Yahoo for {ticker}')
    cur = db.executemany('INSERT OR IGNORE INTO endofday (symbol, date, open, high, low, close, volume) '
                         'VALUES (?, ?, ?, ?, ?, ?, ?)', rows)
    db.commit()
    first, last = (datetime.date.fromtimestamp(r[1]) for r in (rows[0], rows[-1]))
    print(f'{sym} ({ticker}): {len(rows)} bars {first} → {last}, {cur.rowcount} new')
    db.close()


if __name__ == '__main__':
    main()
