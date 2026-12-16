# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""CLI: build (and cache) the strategy backtest price panel and report on it.

Builds analysis.strategies.data.load_panel (cleaned, dividend-adjusted daily
OHLC with indicators) and prints the cleaning counts and how many codes pass
a liquidity filter each year, as a sanity check before any backtest.

Usage (from repo root):
    python -m analysis.cli.build_strategy_panel --db stockdb/stockdb.db \\
        [--start 2000-01-01] [--min-adv 1000000] [--min-price 0.5] [--no-cache]
"""

import argparse
import json
import logging
import sys


def main():
    parser = argparse.ArgumentParser(description='Build the strategy backtest price panel')
    parser.add_argument('--db', required=True, help='Path to stockdb.db')
    parser.add_argument('--start', default='2000-01-01')
    parser.add_argument('--end', default=None)
    parser.add_argument('--min-adv', type=float, default=1_000_000, help='Liquidity: 20-day average $ turnover')
    parser.add_argument('--min-price', type=float, default=0.5, help='Liquidity: minimum traded price')
    parser.add_argument('--min-traded', type=int, default=15, help='Liquidity: traded days out of the last 20')
    parser.add_argument('--cache-dir', default='analysis/cache')
    parser.add_argument('--no-cache', action='store_true', help='Rebuild without reading or writing the cache')
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format='%(asctime)s  %(levelname)-7s  %(message)s',
                        datefmt='%H:%M:%S', stream=sys.stdout)

    from analysis.strategies import data

    if args.no_cache:
        panel = data.build_panel(args.db, args.start, args.end)
    else:
        panel = data.load_panel(args.db, args.start, args.end, cache_dir=args.cache_dir)

    print(json.dumps(panel.attrs.get('stats', {}), indent=2))
    liquid = panel[(panel['adv20'] >= args.min_adv) & (panel['close_raw'] >= args.min_price) & panel['traded']
                   & (panel['traded20'] >= args.min_traded)]
    per_year = (liquid.assign(year=liquid['date'].dt.year)
                .groupby('year')
                .agg(codes=('symbol', 'nunique'), rows=('symbol', 'size'),
                     median_adv=('adv20', 'median'),
                     no_divs_pct=('div_covered', lambda c: round(100 * (1 - c.mean()), 1))))
    ends = panel.loc[panel['last_bar'], 'date'].dt.year.value_counts().sort_index()
    per_year['codes_ending'] = ends.reindex(per_year.index).fillna(0).astype(int)
    print(f'\nCodes passing the liquidity filter (20-day $ turnover >= {args.min_adv:,.0f}, '
          f'price >= ${args.min_price:g}, traded that day and {args.min_traded}+ of the last 20).\n'
          f'no_divs_pct: share of those rows from codes with no dividend data (not adjusted).\n'
          f'codes_ending: codes whose data stops that year (delistings; none before ~2018 '
          f'means survivorship bias there):')
    print(per_year.to_string(formatters={'median_adv': '{:,.0f}'.format}))


if __name__ == '__main__':
    main()
