# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""fetch_options_filings: which options a company has listed, and what they are."""
import datetime
import os
import sqlite3
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(__file__)), 'scripts'))
import fetch_options_filings as fof  # noqa: E402

TODAY = '2026-12-23'


def appendix(issuer, quoted, unquoted='', details='', form='Appendix 2A - Application for quotation'):
    return (f'{form} of securities\n1.3 ASX issuer code\n{issuer}\n1.4 The announcement is\n{details}\n'
            f'4.1 Quoted +securities (total number)\n{quoted}\n4.2 Unquoted +securities\n{unquoted}\n')


def filings(*docs):
    """docs: (date, text), oldest first."""
    out = {}
    for date, text in docs:
        parsed = fof.parse_filing(text)
        out.setdefault(parsed['issuer'], []).append(dict(parsed, date=date))
    return out


@pytest.fixture
def db():
    conn = sqlite3.connect(':memory:')
    conn.executescript('''
        CREATE TABLE asx_options (option_symbol TEXT PRIMARY KEY, expiry TEXT NOT NULL, exercise REAL NOT NULL,
            share_symbol TEXT NOT NULL, share_name TEXT NOT NULL, note TEXT,
            fetched_at TEXT NOT NULL DEFAULT (datetime('now')), exchange TEXT NOT NULL DEFAULT 'ASX');
        CREATE TABLE endofday (symbol TEXT, date NUM, open REAL, high REAL, low REAL, close REAL, volume INT,
            exchange TEXT NOT NULL DEFAULT 'ASX');
        CREATE UNIQUE INDEX i ON endofday(symbol, date);
        CREATE TABLE endofmonth (symbol TEXT, date NUM, close REAL);
        CREATE TABLE symbols (symbol TEXT PRIMARY KEY, name TEXT);
        CREATE TABLE symbol_changes (old_symbol TEXT NOT NULL, new_symbol TEXT NOT NULL, effective_date TEXT NOT NULL,
            exchange TEXT NOT NULL DEFAULT 'ASX', PRIMARY KEY (old_symbol, new_symbol, effective_date));
        CREATE TABLE corporate_events (symbol TEXT, date INTEGER, event_type TEXT, ratio REAL, description TEXT);
    ''')
    yield conn
    conn.close()


def price(db, code, day, close=0.02):
    db.execute('INSERT INTO endofday (symbol, date, close) VALUES (?,?,?)', (code, fof._midnight(day), close))


def options(db):
    return {r[0]: r[1:] for r in db.execute('SELECT option_symbol, expiry, exercise, share_symbol FROM asx_options')}


def prices(db, code, table='endofday'):
    return [datetime.datetime.fromtimestamp(r[0], fof.AEST).date().isoformat()
            for r in db.execute(f'SELECT date FROM {table} WHERE symbol = ? ORDER BY date', (code,))]


def sync(db, *args):
    db.commit()
    return fof.sync(db, *args)


def no_ib(code):
    return None


# First Au, December 2026: the code was assigned a week after the application, and two
# unquoted classes share the expiry date
FAU = filings(
    ('2026-12-16', appendix('FAU', 'FAU : ORDINARY FULLY PAID\n188\n'
                            'New class - code to be confirmed : OPTION EXPIRING 31-DEC-2028 EX $0.1054\n39',
                            details='Exercise price\nExpiry date\nAUD - Australian Dollar\nAUD 0.10540000\n31/12/2028')),
    ('2026-12-16', appendix('FAU', 'FAU : ORDINARY FULLY PAID', form='Appendix 3G - Notification',
                            details='AUD 0.52700000\n31/12/2028')),
    ('2026-12-23', appendix('FAU', 'FAU : ORDINARY FULLY PAID\nFAUO : OPTION EXPIRING 31-DEC-2028\n40',
                            'FAUAA : OPTION EXPIRING 31-DEC-2028 EX $0.527')))


def test_new_option_ib_does_not_know_uses_the_filed_price(db):
    db.execute("INSERT INTO symbols VALUES ('FAU', 'First Au Limited')")
    price(db, 'FAUO', '2023-12-29')
    price(db, 'FAUO', '2026-12-23')
    assert sync(db, FAU, TODAY, no_ib) == []
    assert options(db) == {'FAUO': ('2028-12-31', 0.1054, 'FAU')}
    assert db.execute('SELECT share_name FROM asx_options').fetchone()[0] == 'FIRST AU LIMITED'
    # the 2023 price was an earlier FAUO's
    assert prices(db, 'FAUO') == ['2026-12-23']
    assert prices(db, 'FAUO', 'endofday_former') == ['2023-12-29']


def test_second_run_changes_nothing(db):
    sync(db, FAU, TODAY, no_ib)
    db.commit()
    before = list(db.iterdump())
    asked = []
    sync(db, FAU, TODAY, lambda c: asked.append(c))
    assert list(db.iterdump()) == before and asked == []


def test_ib_price_wins_and_its_weekend_expiry_does_not(db):
    sync(db, FAU, TODAY, lambda c: {'expiry': '2029-01-01', 'strike': 0.11, 'name': 'FIRST AU LTD'})
    assert options(db) == {'FAUO': ('2028-12-31', 0.11, 'FAU')}


def test_ib_answer_for_an_earlier_option_is_ignored(db):
    sync(db, FAU, TODAY, lambda c: {'expiry': '2023-12-31', 'strike': 0.5, 'name': 'X'})
    assert options(db)['FAUO'][1] == 0.1054


def test_unknown_price_is_reported_not_guessed(db):
    f = filings(('2026-12-01', appendix('ABC', 'ABCO : OPTION EXPIRING 30-JUN-2028')))
    unresolved = sync(db, f, TODAY, no_ib)
    assert [u[0] for u in unresolved] == ['ABCO'] and options(db) == {}


def test_conflicting_filed_prices_are_not_used():
    docs = filings(('2026-05-01', appendix('ABC', '', details='AUD 0.05 30/6/2028', form='Appendix 3G - x')),
                   ('2026-06-01', appendix('ABC', '', details='AUD 0.08 30/6/2028', form='Appendix 3G - x')))['ABC']
    assert fof.filed_strike(docs, '2028-06-30') is None


def test_filed_price_is_restated_for_a_later_consolidation(db):
    f = filings(('2026-06-01', appendix('ABC', 'ABCO : OPTION EXPIRING 30-JUN-2028', details='AUD 0.003 30/6/2028')))
    db.execute("INSERT INTO corporate_events VALUES ('ABC', ?, 'consolidation', ?, '1:30 Consolidation')",
               (fof._midnight('2026-11-27'), 1 / 30))
    sync(db, f, TODAY, no_ib)
    assert options(db)['ABCO'][1] == pytest.approx(0.09)


def test_expired_and_dropped_options_are_left_out():
    f = filings(('2026-05-01', appendix('ABC', 'ABCO : OPTION EXPIRING 30-JUN-2028\nABCOA : OPTION EXPIRING 30-JUN-2029')),
                ('2026-06-01', appendix('ABC', 'ABCO : OPTION EXPIRING 30-JUN-2028\nABCOB : OPTION EXPIRING 01-JUL-2026')))
    assert list(fof.listed_now(f, TODAY)) == ['ABCO']
    assert list(fof.listed_now(f, '2028-06-30')) == ['ABCO']   # still trades on its last day
    assert fof.listed_now(f, '2028-07-01') == {}


def test_deferred_line_counts_unless_it_merges_into_a_settled_code():
    f = filings(('2026-12-22', appendix('NHE', 'NHEO : OPTION EXPIRING 31-DEC-2029 DEFERRED')),
                ('2026-12-22', appendix('EV1', 'EV1O : OPTION EXPIRING 17-SEP-2028\nEV1OA : OPTION EXPIRING 17-SEP-2028 DEFERRED')))
    assert sorted(fof.listed_now(f, TODAY)) == ['EV1O', 'NHEO']


def test_unquoted_options_are_not_listed():
    f = filings(('2026-12-01', appendix('ABC', 'ABC : ORDINARY FULLY PAID', 'ABCOX : OPTION EXPIRING 30-JUN-2028')))
    assert fof.listed_now(f, TODAY) == {}


def _tracked(db, code, share, expiry='2029-10-17', strike=0.075):
    db.execute('INSERT INTO asx_options (option_symbol, expiry, exercise, share_symbol, share_name)'
               " VALUES (?,?,?,?,'OLD NAME')", (code, expiry, strike, share))


def test_code_change_moves_the_option_we_have(db):
    db.execute("INSERT INTO symbol_changes (old_symbol, new_symbol, effective_date) VALUES ('LIB','EDO','2026-10-23')")
    db.execute("INSERT INTO symbols VALUES ('EDO', 'El Dorado')")
    _tracked(db, 'LIBO', 'EDO')
    price(db, 'LIBO', '2026-10-20')
    price(db, 'EDOO', '2012-03-01')
    f = filings(('2026-08-20', appendix('LIB', 'LIBO : OPTION EXPIRING 17-OCT-2029')),
                ('2026-12-18', appendix('EDO', 'EDOO : OPTION EXPIRING 17-OCT-2029')))
    assert sync(db, f, TODAY, no_ib) == []
    assert options(db) == {'EDOO': ('2029-10-17', 0.075, 'EDO')}
    assert prices(db, 'EDOO') == ['2026-10-20'] and prices(db, 'LIBO') == []
    assert prices(db, 'EDOO', 'endofday_former') == ['2012-03-01']
    assert ('LIBO', 'EDOO', '2026-10-23') in db.execute(
        'SELECT old_symbol, new_symbol, effective_date FROM symbol_changes').fetchall()


def test_code_change_with_no_filing_since_needs_ib(db):
    db.execute("INSERT INTO symbol_changes (old_symbol, new_symbol, effective_date) VALUES ('IPT','AXM','2026-12-03')")
    _tracked(db, 'IPTOC', 'AXM', '2027-09-28', 0.15)
    f = filings(('2026-09-18', appendix('IPT', 'IPTO : OPTION EXPIRING 16-MAR-2029\nIPTOC : OPTION EXPIRING 28-SEP-2027')))
    unresolved = sync(db, f, TODAY, no_ib)
    assert sorted(u[0] for u in unresolved) == ['AXMO', 'AXMOC'] and list(options(db)) == ['IPTOC']
    price(db, 'IPTO', '2024-07-09')
    known = {'AXMO': {'expiry': '2029-03-17', 'strike': 0.06, 'name': 'ALTRICA'},
             'AXMOC': {'expiry': '2027-09-28', 'strike': 0.15, 'name': 'ALTRICA'}}
    assert sync(db, f, TODAY, known.get) == []
    assert options(db) == {'AXMO': ('2029-03-16', 0.06, 'AXM'), 'AXMOC': ('2027-09-28', 0.15, 'AXM')}
    assert prices(db, 'AXMO') == []   # we never tracked IPTO, so its old prices may not be this option's


def test_code_changes_chain():
    listed = {'AAAO': {'issuer': 'AAA', 'listed_on': '2026-03-01'}}
    changes = [('BBB', 'CCC', '2026-09-01'), ('AAA', 'BBB', '2026-05-01'), ('AAA', 'ZZZ', '2019-01-01')]
    out = fof.follow_renames(listed, changes)
    assert list(out) == ['CCCO']
    assert out['CCCO']['renamed_from'] == 'AAAO' and out['CCCO']['renamed_on'] == '2026-09-01'


def test_reused_code_replaces_the_expired_option(db):
    _tracked(db, 'FAUO', 'FAU', '2024-06-30', 0.02)
    price(db, 'FAUO', '2024-06-28')
    sync(db, FAU, TODAY, no_ib)
    assert options(db) == {'FAUO': ('2028-12-31', 0.1054, 'FAU')}
    assert prices(db, 'FAUO') == []


def test_newer_option_we_hold_is_kept(db):
    _tracked(db, 'FAUO', 'FAU', '2031-06-30', 0.3)
    sync(db, FAU, TODAY, no_ib)
    assert options(db)['FAUO'][0] == '2031-06-30'


def test_recent_prices_are_never_treated_as_an_earlier_options(db):
    price(db, 'ABCO', '2026-10-01')
    f = filings(('2026-11-01', appendix('ABC', 'ABC : ORDINARY FULLY PAID')),
                ('2026-11-10', appendix('ABC', 'ABCO : OPTION EXPIRING 30-JUN-2028', details='AUD 0.05 30/6/2028')))
    sync(db, f, TODAY, no_ib)
    assert prices(db, 'ABCO') == ['2026-10-01']
