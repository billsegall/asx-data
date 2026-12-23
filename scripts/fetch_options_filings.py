#!/usr/bin/env python3
# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""
fetch_options_filings.py — Add newly listed ASX options to asx_options.

Every Appendix 2A and 3G ends with the company's full list of quoted securities
(section 4.1), one "CODE : OPTION EXPIRING 31-DEC-2028" line per listed option.
The newest such list for each company says which options it has listed now.

For each option there that asx_options lacks:
  - if the company changed its ASX code, the option's code changed with it
    (LIBO -> EDOO): the existing row and its prices move to the new code, and the
    change is recorded in symbol_changes so asx-web updates holdings
  - otherwise it is added. The exercise price comes from IB, or from the company's
    own filings when IB doesn't list the option yet
  - with no exercise price from either, it is reported and tried again next run

ASX reuses option codes. Prices stored before the option was listed belong to an
earlier one, and are moved to endofday_former.

Usage:
  python3 fetch_options_filings.py [--db PATH] [--announcements DIR] [--dry-run]
"""

import argparse
import asyncio
import datetime
import gzip
import os
import re
import sqlite3
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from fetch_options_ib import IB_HOST, IB_PORT, adjust_for_splits, lookup_warrant

ROOT = Path(__file__).parent.parent
DEFAULT_DB = ROOT / 'stockdb' / 'stockdb.db'
DEFAULT_ANNOUNCEMENTS = ROOT.parent / 'asx-announcements'
CLIENT_ID = 1201      # fetch_options_ib.py uses 1200
LOOKBACK_DAYS = 400   # a company with listed options files far more often than this
EXPIRY_SLACK = 3      # days IB's expiry may differ from the filed one (weekend expiries)
REUSE_GAP_DAYS = 90   # older prices this long before listing are an earlier option's
AEST = datetime.timezone(datetime.timedelta(hours=10))

_ISSUER = re.compile(r'1\.3\s+ASX issuer code\s+([A-Z0-9]{3})\b')
_DATE = r'(\d{1,2}-[A-Z]{3}-\d{4})'
_QUOTED = re.compile(r'\b([A-Z0-9]{3}O[A-Z]?)\s*:\s*OPTIONS?\s+EXPIRING\s+' + _DATE + r'(\s+DEFERRED)?')
_NEW_CLASS = re.compile(r'New class - code\s+to be confirmed\s*:\s*OPTIONS?\s+EXPIRING\s+' + _DATE
                        + r'\s+EX\s+(?:A?\$|AUD\s*)(\d*\.?\d+)')
_DETAILS = re.compile(r'AUD\s+(\d*\.\d+|\d+)\s+(\d{1,2}/\d{1,2}/\d{4})')


def _iso(text, fmt):
    try:
        return datetime.datetime.strptime(text.title(), fmt).date().isoformat()
    except ValueError:
        return None


def days_apart(a, b):
    return abs((datetime.date.fromisoformat(a) - datetime.date.fromisoformat(b)).days)


def parse_filing(text):
    """What one Appendix says about listed options, or None if it names no issuer.

    quoted:  {code: (expiry, deferred)} from section 4.1, None if it has no such section
    classes: [(expiry, strike)] new quoted classes, whose code ASX hasn't assigned yet
    details: [(expiry, strike)] from the form's own "Exercise price / Expiry date" fields
    applies_for_quotation: True for an Appendix 2A
    """
    issuer = _ISSUER.search(text)
    if not issuer:
        return None
    quoted, classes = None, []
    if '4.1 Quoted +' in text:
        section = text.split('4.1 Quoted +', 1)[1].split('4.2 Unquoted', 1)[0]
        quoted = {code: (_iso(exp, '%d-%b-%Y'), bool(deferred))
                  for code, exp, deferred in _QUOTED.findall(section) if _iso(exp, '%d-%b-%Y')}
        classes = [(_iso(exp, '%d-%b-%Y'), float(strike)) for exp, strike in _NEW_CLASS.findall(section)]
    details = [(_iso(exp, '%d/%m/%Y'), float(strike)) for strike, exp in _DETAILS.findall(text)]
    return {'issuer': issuer[1], 'quoted': quoted,
            'classes': [c for c in classes if c[0]],
            'details': [d for d in details if d[0]],
            'applies_for_quotation': 'Appendix 2A - Application' in text}


def read_filings(announcements_dir, since):
    """({issuer: [parsed filing with 'date', oldest first]}, filings with no saved text)."""
    base = Path(announcements_dir)
    conn = sqlite3.connect(f'file:{base / "announcements.db"}?mode=ro', uri=True, timeout=30)
    try:
        rows = conn.execute(
            "SELECT ids_id, MIN(announced_at) AS at FROM announcements WHERE announced_at >= ? AND "
            "(headline LIKE '%quotation%' OR headline LIKE '%unquoted%' OR headline LIKE '%Proposed issue%'"
            " OR headline LIKE '%Appendix 2A%' OR headline LIKE '%Appendix 3G%')"
            " GROUP BY ids_id ORDER BY at, ids_id", (since,)).fetchall()
    finally:
        conn.close()
    filings, missing = defaultdict(list), 0
    for ids_id, at in rows:
        path = base / '.cache' / 'text' / ids_id[:5] / f'{ids_id}.txt.gz'
        try:
            text = gzip.decompress(path.read_bytes()).decode('utf-8')
        except (OSError, EOFError, UnicodeDecodeError):
            missing += 1
            continue
        parsed = parse_filing(text)
        if parsed:
            filings[parsed['issuer']].append(dict(parsed, date=at[:10]))
    return filings, missing


def listed_now(filings, today):
    """Unexpired options on each issuer's newest quoted list:
    {code: {issuer, expiry, listed_on, first_seen, not_before}}.

    not_before is the date of the last list without the option, so it can't have traded
    earlier. None when the option is on the first list we have.
    """
    out = {}
    for issuer, docs in filings.items():
        lists = [d for d in docs if d['quoted'] is not None]
        if not lists:
            continue
        current = lists[-1]['quoted']
        settled = {exp for exp, deferred in current.values() if not deferred}
        for code, (expiry, deferred) in current.items():
            if expiry < today or not code.startswith(issuer):
                continue
            if deferred and expiry in settled:
                continue   # temporary line that merges into the settled code
            first = next(i for i, d in enumerate(lists) if d['quoted'].get(code, ('',))[0] == expiry)
            out[code] = {'issuer': issuer, 'expiry': expiry, 'listed_on': lists[-1]['date'],
                         'first_seen': lists[first]['date'],
                         'not_before': lists[first - 1]['date'] if first else None}
    return out


def filed_strike(docs, expiry):
    """(exercise price, filing date) for an issuer's quoted option, or None if the filings
    give none or disagree. Most specific source first: other classes, often unquoted
    staff options, can share the expiry date."""
    for pick in (lambda d: d['classes'],
                 lambda d: d['details'] if d['applies_for_quotation'] else [],
                 lambda d: d['details']):
        found = [(strike, d['date']) for d in docs for exp, strike in pick(d) if exp == expiry]
        if found:
            return found[-1] if len({s for s, _ in found}) == 1 else None
    return None


def offered_on(docs, expiry, strike, before):
    """Date of the first filing to propose this option as a new class, or None."""
    return min((d['date'] for d in docs if d['date'] <= before
                for exp, s in d['classes'] + d['details'] if exp == expiry and abs(s - strike) < 1e-9), default=None)


def follow_renames(listed, changes):
    """Re-key options whose company changed code after its newest list (IPTO -> AXMO).
    changes: [(old, new, effective date)]. Adds 'renamed_from' and 'renamed_on'. An option
    already filed under the new code is left to that filing."""
    out = {}
    for code, o in listed.items():
        o, issuer, since = dict(o), code[:3], o['listed_on']
        while True:
            later = sorted((date, new) for old, new, date in changes if old == issuer and date >= since)
            if not later or later[0][1] == issuer:
                break
            since, issuer = later[0]
            o.setdefault('renamed_from', code)
            o['renamed_on'] = since
            since = (datetime.date.fromisoformat(since) + datetime.timedelta(days=1)).isoformat()
        o['issuer'] = issuer
        new = issuer + code[3:]
        if new == code or new not in listed:
            out[new] = o
    return out


def _midnight(day):
    return int(datetime.datetime.combine(datetime.date.fromisoformat(day), datetime.time(), AEST).timestamp())


def move_former_prices(db, code, listed_from, gap_days=REUSE_GAP_DAYS):
    """Move prices of an earlier option that used this code out of endofday. Nothing moves
    unless they stop at least gap_days before listed_from. Returns the rows moved."""
    cutoff = _midnight(listed_from)
    last = db.execute('SELECT MAX(date) FROM endofday WHERE symbol = ? AND date < ?', (code, cutoff)).fetchone()[0]
    if last is None or last > cutoff - gap_days * 86400:
        return 0
    cols = 'symbol, date, open, high, low, close, volume, exchange'
    db.execute(f'''INSERT INTO endofday_former ({cols}, moved_at)
                   SELECT {cols}, datetime('now') FROM endofday WHERE symbol = ? AND date < ?''', (code, cutoff))
    moved = db.execute('DELETE FROM endofday WHERE symbol = ? AND date < ?', (code, cutoff)).rowcount
    # endofmonth is rebuilt from endofday
    db.execute('DELETE FROM endofmonth WHERE symbol = ? AND date < ?', (code, cutoff))
    return moved


def rename_option(db, old, new, effective, name):
    """Carry an option's row and prices over to its new code, and record the change.
    Prices stay put if we never tracked the option: they may be an earlier one's."""
    move_former_prices(db, new, effective, gap_days=0)
    moved = 0
    if db.execute('UPDATE asx_options SET option_symbol = ?, share_name = ? WHERE option_symbol = ?',
                  (new, name, old)).rowcount:
        moved = db.execute('UPDATE OR IGNORE endofday SET symbol = ? WHERE symbol = ?', (new, old)).rowcount
        db.execute('UPDATE OR IGNORE endofmonth SET symbol = ? WHERE symbol = ?', (new, old))
    db.execute('INSERT OR IGNORE INTO symbol_changes (old_symbol, new_symbol, effective_date) VALUES (?,?,?)',
               (old, new, effective))
    return moved


def share_name(db, issuer):
    row = db.execute('SELECT name FROM symbols WHERE symbol = ?', (issuer,)).fetchone()
    return (row[0] if row and row[0] else issuer).upper()


def sync(db, filings, today, lookup):
    """Bring asx_options up to date with the filings. lookup(code) returns IB's
    {expiry, strike, name} or None. Returns the codes that couldn't be added, with why."""
    changes = db.execute('SELECT old_symbol, new_symbol, effective_date FROM symbol_changes'
                         ' WHERE effective_date <= ? AND length(old_symbol) = 3', (today,)).fetchall()
    changes = [tuple(c) for c in changes]
    listed = follow_renames(listed_now(filings, today), changes)
    rows = {r[0]: (r[1], r[2].strip()) for r in
            db.execute('SELECT option_symbol, expiry, share_symbol FROM asx_options')}
    wanted = {}
    for code, o in sorted(listed.items()):
        have = rows.get(code)
        # A row that expires later is a newer option under the same code
        if not have or (have[0] < o['expiry'] and days_apart(have[0], o['expiry']) > EXPIRY_SLACK):
            wanted[code] = o
    # All of IB's answers before the first write, so stockdb.db isn't locked meanwhile
    answers = {code: lookup(code) for code in wanted}

    db.execute('BEGIN IMMEDIATE')
    db.execute('''CREATE TABLE IF NOT EXISTS endofday_former (
        symbol TEXT NOT NULL, date NUM NOT NULL, open REAL, high REAL, low REAL, close REAL, volume INT,
        exchange TEXT NOT NULL DEFAULT 'ASX', moved_at TEXT NOT NULL)''')
    added, unresolved = [], []

    for code, o in wanted.items():
        have, ib = rows.get(code), answers[code]
        if ib and days_apart(ib['expiry'], o['expiry']) > EXPIRY_SLACK:
            print(f"  {code}: IB expiry {ib['expiry']} is not the filed {o['expiry']}; IB ignored")
            ib = None

        # The same option under the company's previous code
        old = next((s for s, (exp, share) in rows.items()
                    if share == o['issuer'] and s[3:] == code[3:] and s[:3] != code[:3]
                    and days_apart(exp, o['expiry']) <= EXPIRY_SLACK), None)
        if (old or o.get('renamed_from')) and not have:
            if o.get('renamed_from') and not ib:
                # Nothing filed under the new code yet, so don't guess it
                unresolved.append((code, o, f"{o['renamed_from']} should now be {code}, not confirmed by IB"))
                continue
            source = old or o['renamed_from']
            effective = o.get('renamed_on') or max(
                (d for was, now, d in changes if was == source[:3] and now == o['issuer']), default=o['first_seen'])
            moved = rename_option(db, source, code, effective, ib['name'] if ib else share_name(db, o['issuer']))
            print(f"  {source} -> {code}: code changed {effective}, {moved} prices carried over")
            if old:
                rows[code] = rows.pop(old)
                continue

        if ib:
            strike, priced_on, source = ib['strike'], None, 'IB'
        else:
            filed = filed_strike(filings.get(o['issuer'], []), o['expiry'])
            if not filed:
                unresolved.append((code, o, 'no exercise price at IB or in filings'))
                continue
            (strike, priced_on), source = filed, 'filing'
        not_before = o['not_before'] or offered_on(
            filings.get(o['issuer'], []), o['expiry'], strike, o['first_seen'])
        if not_before and not o.get('renamed_from'):
            moved = move_former_prices(db, code, not_before)
            if moved:
                print(f"  {code}: {moved} prices from an earlier option moved to endofday_former")
        # A filed price is as old as its filing; adjust_for_splits() works from fetched_at
        db.execute('''INSERT OR REPLACE INTO asx_options
                      (option_symbol, expiry, exercise, share_symbol, share_name, fetched_at)
                      VALUES (?, ?, ?, ?, ?, COALESCE(?, datetime('now')))''',
                   (code, o['expiry'], strike, o['issuer'], ib['name'] if ib else share_name(db, o['issuer']),
                    priced_on and f'{priced_on} 23:59:59'))
        added.append(code)
        print(f"  {code}: {'replaces expired option, ' if have else ''}expiry={o['expiry']} strike={strike} ({source})")

    adjust_for_splits(db, only=added)
    print(f'{len(listed)} listed options in filings; added {len(added)}, could not add {len(unresolved)}')
    return unresolved


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--db', default=os.environ.get('STOCKDB', str(DEFAULT_DB)))
    parser.add_argument('--announcements', default=str(DEFAULT_ANNOUNCEMENTS))
    parser.add_argument('--host', default=IB_HOST)
    parser.add_argument('--port', type=int, default=IB_PORT)
    parser.add_argument('--dry-run', action='store_true', help='report changes without saving them')
    args = parser.parse_args()

    now = datetime.datetime.now()
    today = now.date().isoformat()
    print(f'{now:%Y-%m-%d %H:%M} new options from filings{" (dry run)" if args.dry_run else ""}')
    filings, missing = read_filings(args.announcements,
                                    (now.date() - datetime.timedelta(days=LOOKBACK_DAYS)).isoformat())
    if missing:
        print(f'  {missing} filings have no saved text')
    if not filings:
        sys.exit('ERROR: no option filings could be read')

    # eventkit grabs the current loop at import time; Python 3.14 no longer creates one implicitly
    asyncio.set_event_loop(asyncio.new_event_loop())
    from ib_insync import IB
    ib = IB()
    ib.RequestTimeout = 20
    try:
        ib.connect(args.host, args.port, clientId=CLIENT_ID, readonly=True, timeout=15)
    except Exception as e:
        print(f'WARNING: IB unavailable ({e!r}); using exercise prices from filings only', file=sys.stderr)

    db = sqlite3.connect(args.db, timeout=60)
    try:
        unresolved = sync(db, filings, today, lambda code: lookup_warrant(ib, code) if ib.isConnected() else None)
        if args.dry_run:
            db.rollback()
        else:
            db.commit()
    finally:
        db.close()
        ib.disconnect()

    week_ago = (now.date() - datetime.timedelta(days=7)).isoformat()
    for code, o, why in unresolved:
        # stderr reaches the cron mail: say so while it's news, then only log it
        print(f"  NOT ADDED {code} (expiry {o['expiry']}, first filed {o['first_seen']}): {why}",
              file=sys.stderr if o['first_seen'] >= week_ago else sys.stdout)


if __name__ == '__main__':
    main()
