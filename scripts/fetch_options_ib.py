#!/usr/bin/env python3
# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""
fetch_options_ib.py — Refresh asx_options metadata from IB Gateway warrants.

Looks up every unexpired option in asx_options at IB by its own code and updates
expiry / strike / share_name. New options are added by fetch_options_filings.py.

Usage:
  python3 fetch_options_ib.py [--db PATH] [--host HOST] [--port PORT]

Env vars:
  STOCKDB  (default: ../../asx-data/stockdb/stockdb.db relative to this script)
"""

import argparse
import asyncio
import logging
import os
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / 'stockdb'))
from exchanges import ib_contract_args

DEFAULT_DB = Path(__file__).parent.parent / 'stockdb' / 'stockdb.db'
IB_HOST    = '127.0.0.1'
IB_PORT    = 4001
CLIENT_ID  = 1200  # clear of the backend (100-199) and asx-web (50-999) ranges

# "No security definition" is an ordinary answer here, not an error to mail from cron
logging.getLogger('ib_insync.wrapper').setLevel(logging.CRITICAL)


def lookup_warrant(ib, code: str) -> dict | None:
    """IB's {expiry, strike, name} for one option code, or None if it doesn't list it.

    By code this takes under a second. Asking for all of a company's warrants
    (symbol=...) takes a minute or more, often without an answer.
    """
    from ib_insync import Contract
    ib_exchange, ib_currency = ib_contract_args()
    try:
        details = ib.reqContractDetails(
            Contract(secType='WAR', localSymbol=code, exchange=ib_exchange, currency=ib_currency))
    except Exception as e:
        print(f"  WARN IB error for {code}: {e!r}", file=sys.stderr)
        return None
    for d in details:
        ct = d.contract
        expiry = format_expiry(ct.lastTradeDateOrContractMonth or '')
        if len(expiry) == 10 and ct.strike:
            return {'expiry': expiry, 'strike': ct.strike, 'name': d.longName or ct.symbol}
    return None


def format_expiry(raw: str) -> str:
    if len(raw) == 8:
        return f"{raw[:4]}-{raw[4:6]}-{raw[6:]}"
    return raw


def adjust_for_splits(db, only=None):
    """Restate exercise prices for consolidations/splits since each option was last
    fetched. only: limit to these option codes (default: all)."""
    rows = db.execute("""
        SELECT o.option_symbol, o.exercise, e.ratio, e.description
        FROM asx_options o
        JOIN corporate_events e ON e.symbol = o.share_symbol
        WHERE e.event_type IN ('consolidation', 'split')
          AND e.date > strftime('%s', o.fetched_at)
        ORDER BY o.option_symbol, e.date
    """).fetchall()

    # Accumulate all events per warrant in chronological order
    pending: dict[str, dict] = {}
    for sym, exercise, ratio, description in rows:
        if only is not None and sym not in only:
            continue
        p = pending.setdefault(sym, {'original': exercise, 'exercise': exercise, 'descriptions': []})
        p['exercise'] = round(p['exercise'] / ratio, 6)
        p['descriptions'].append(description)

    for sym, data in pending.items():
        note = 'post ' + ', '.join(data['descriptions'])
        db.execute(
            "UPDATE asx_options SET exercise=?, note=?, fetched_at=datetime('now') WHERE option_symbol=?",
            (data['exercise'], note, sym)
        )
        print(f"  {sym}: exercise adjusted {data['original']:.6g} → {data['exercise']:.6g}  ({note})")
    return len(pending)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--db',        default=os.environ.get('STOCKDB', str(DEFAULT_DB)))
    parser.add_argument('--host',      default=IB_HOST)
    parser.add_argument('--port',      type=int, default=IB_PORT)
    parser.add_argument('--client-id', type=int, default=CLIENT_ID)
    args = parser.parse_args()

    # eventkit grabs the current loop at import time; Python 3.14 no longer creates one implicitly
    asyncio.set_event_loop(asyncio.new_event_loop())
    try:
        from ib_insync import IB
    except ImportError:
        sys.exit("ERROR: ib_insync not installed. pip install ib_insync")

    db = sqlite3.connect(args.db, timeout=30)
    codes = [r[0] for r in db.execute(
        "SELECT option_symbol FROM asx_options WHERE expiry >= date('now', 'localtime') ORDER BY option_symbol")]
    print(f"Unexpired options in {args.db}: {len(codes)}")

    ib = IB()
    ib.RequestTimeout = 20
    ib.connect(args.host, args.port, clientId=args.client_id, readonly=True, timeout=15)
    print(f"Connected to IB Gateway {args.host}:{args.port}")

    # Phase 1: query IB, collecting results in memory
    found = {}
    try:
        for code in codes:
            details = lookup_warrant(ib, code)
            if details:
                found[code] = details
                print(f"  {code}: {details['name']} | strike={details['strike']} | expiry={details['expiry']}")
    finally:
        ib.disconnect()

    # Phase 2: write all results in one transaction. An expiry within 3 days of ours is
    # kept: IB can give the day after the filed one when that falls before a weekend.
    print(f"\nUpdating {len(found)} warrants in database...")
    db.executemany("""
        UPDATE asx_options
        SET expiry = CASE WHEN abs(julianday(expiry) - julianday(:expiry)) <= 3 THEN expiry ELSE :expiry END,
            exercise = :strike, share_name = :name, fetched_at = datetime('now')
        WHERE option_symbol = :code
    """, [dict(d, code=code) for code, d in found.items()])
    db.commit()
    print(f"Done. Updated {len(found)}/{len(codes)} warrants.")
    missing = [c for c in codes if c not in found]
    if missing:
        print(f"Not listed at IB: {', '.join(missing)}")

    # Phase 3: warrants updated in Phase 2 have fetched_at=now, so only those IB
    # couldn't find (which keep an old fetched_at) are adjusted here.
    print("\nChecking for unadjusted consolidations/splits since last IB fetch...")
    adjusted = adjust_for_splits(db)
    db.commit()
    print(f"  Adjusted {adjusted} warrant(s)." if adjusted else "  None.")

    db.close()


if __name__ == '__main__':
    main()
