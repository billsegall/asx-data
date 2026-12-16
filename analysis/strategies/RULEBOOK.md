# Rulebook: Adaptive Mean-Reversion & Momentum Ride

The agreed, testable version of the strategy specification, after the
author's answers to the 31 questions (defaults accepted for 1–28, with notes
on 24 and 26; answers to 29–31). Anything marked **[assumption]** was not
covered by the questions and is ours to confirm.

Terms: *day t* is a trading day; a value "at close t" uses data up to and
including day t. All indicators are from `analysis/strategies/data.py`
(dividend-adjusted prices; Wilder ATR and RSI; population SD).

---

## 1. Data and periods

1.1 Daily OHLCV for 3-character ASX codes, dividend-adjusted (`load_panel`).

1.2 **Main period: 2019-01-01 → latest.** Delisted companies are only in the
data from ~2019 (see README, "Survivorship bias"), so earlier years hold
survivors only.
- **Development:** 2019-01-01 → 2023-12-31. All tuning and variant choices
  are made here. **[assumption]**
- **Hold-out:** 2024-01-01 → latest. Run once, after the rules and settings
  are frozen. **[assumption]**

1.3 **Secondary period: 2000-01-01 → 2018-12-31**, reported separately and
labelled optimistic (survivorship bias).

## 2. Universe (evaluated at close t, the signal day)

2.1 20-day average traded-dollar turnover (`adv20`) ≥ $1,000,000.

2.2 Traded price (`close_raw`) ≥ $0.50.

2.3 Traded on day t, and on at least 15 of the last 20 days (`traded20`).

2.4 ETFs and trusts are included; index codes, options, warrants and hybrids
are not.

2.5 Earnings filter: off. Variant: no entries in the February and August
reporting seasons (signal days 1 Feb – 15 Mar and 1 Aug – 15 Sep). Earnings
dates are only on file from March 2026. **[assumption: season windows]**

## 3. Execution (all models)

3.1 Signals are evaluated at close t. **Entries fill at the open of day t+1.**
If the stock doesn't trade on t+1, the signal is dropped.

3.2 **Day numbering:** the entry day is day 0. Day 1 is the first full
trading day after it.

3.3 **Price basis:** fills, stops and P&L all use dividend-adjusted prices, so
dividends are included as total return. Positions are dollar amounts
(fractional shares).

3.4 **Intraday stops** (hard stops and breakeven floors) are levels known
before the day starts. If the open is at or below the stop, the exit fills at
the open (gap). Otherwise, if the low touches the stop, it fills at the stop.
They're active from day 0.

3.5 **Close-based exits** (time stops, trailing exits on a close, RSI tests)
are decided at close t and **fill at the open of day t+1.** Variant: fill at
the close of t (optimistic). **[assumption: the spec says "at market close"
for time stops, which can't be known before the close]**

3.6 **Order within a day:** intraday stops are checked first, using levels
set at the previous close. Then close-based rules are evaluated at the close,
and new levels are set for the next day.

3.7 If the stop and a profit level are both inside the same day's range, the
stop is assumed to have filled first.

3.8 A position still open on a code's final row (`last_bar`: delisting or
suspension) exits at that close. Variant for robustness: exit at 50% of that
close if the code had no trades in its final 20 rows. **[assumption]**

3.9 **Costs:** $10 brokerage per fill, plus slippage per fill of 0.2% (adv20 ≥
$5M) or 0.4% (adv20 $1–5M). Variant: double both.

3.10 **One position per code.** After an exit at a loss, that code can't be
re-entered for 5 trading days. **[assumption: "after a stop-out" taken as any
losing exit]**

## 4. Portfolio (all models)

4.1 Starting capital $100,000. Profits are compounded. Uninvested cash earns
nothing. **[assumption]**

4.2 **Position size:** risk 1% of current equity, where risk = entry price −
initial stop. Capped at 10% of equity, and at the available cash.
- Model 3 has no stop, so its positions are a flat 10% of equity.
  **[assumption]**

4.3 At most 10 open positions per model.

4.4 When there are more signals than free slots, the deepest stretch is taken
first:
- Model 1: (SMA20 − close) / ATR on the stretch day;
- Model 2: the lowest z-score during the excursion;
- Model 3: the lowest RSI(2).

4.5 The three models run as separate portfolios first. A combined portfolio
comes later.

## 5. Model 1: Volatility-Normalized (ATR)

5.1 **Stretch:** close ≤ SMA20 − 2.0 × ATR14 on day s.

5.2 **Trigger:** the first up-close (close > previous close) on a day t with
s < t ≤ s + 3. Price need not still be stretched on day t. Entry: open of t+1.

5.3 **Trend filter:** off. Variant: SMA200 at or above its value 20 trading
days earlier (`sma200_rising`).

5.4 **Hard stop:** entry − 1.2 × ATR14 at close t. Fixed. Intraday.

5.5 **Day-3 test:** at the close of day 3, exit if close < entry. Variant
(spec section 4): exit unless close ≥ entry + 0.5 × ATR, or close > SMA5.

5.6 **Time limit:** exit at the close of day 20 if the hand-off hasn't
happened.

5.7 **Hand-off:** the first close > SMA20 switches the trade to momentum.
Then:
- **breakeven floor**, intraday: entry × 1.005 (covers costs);
- **trailing exit** on the close: close < highest close since entry − 2.0 ×
  current ATR14.

The hard stop stays active, but the breakeven floor is always above it.

Variant (spec section 5): the hand-off needs 2 consecutive closes > SMA20.

## 6. Model 2: Statistical Band & Trend

6.1 **Bands:** SMA20 ± k × SD20, where k = 2.0. Variant: k = 2.5.

6.2 **Excursion:** one or more closes below the lower band. **Trigger:** the
first close back at or above the lower band. Entry: open of t+1. Long side
only.

6.3 **Swing low:** the lowest low from the first excursion day to the trigger
day.

6.4 **Trend filter:** off. Variant: `sma200_rising`.

6.5 **Stop:** intraday, at the swing low. A new low below it exits.

6.6 **Time limit:** exit at the close of day 5 if the midline hasn't been
reached.

6.7 **Midline:** the day's high ≥ SMA20 as of the previous close. Sell 50% at
that level (at the open if it opens above). It can happen on day 0.

6.8 **After the 50% sale**, the remaining half has:
- a breakeven floor, intraday, at entry × 1.005;
- an exit on a close below EMA10.

The swing-low stop also stays.

## 7. Model 3: Relative Strength (RSI-2)

7.1 **Trigger:** RSI2 < 10 at close t, with close t > SMA200 (part of the
model). Entry: open of t+1. Variant: wait for the first up-close after the
trigger, within 3 days.

7.2 **No hard stop.** Variant: a catastrophe stop at 3 × ATR14 below entry,
intraday.

7.3 **RSI test:** before the hand-off, exit if RSI2 hasn't closed above 50 by
the close of day 3.

7.4 **Hand-off:** the first close > SMA5. Then a trailing exit on the close:
close < 85% of the highest close since entry.

7.5 **Time limit:** before the hand-off, exit at the close of day 10.

## 8. Benchmark and success criteria

8.1 **Benchmark:**
- **Main period:** the S&P/ASX 200 Accumulation Index (XJOA, from Yahoo
  `^AXJT`, available from 2019-04-29). The All Ordinaries Accumulation
  Index isn't available. XJOA includes dividends, like our adjusted prices.
  To be stored in stockdb by a small fetch script. **[assumption]**
- **Secondary period:** the All Ordinaries price index plus 4% a year,
  approximate.

8.2 **Success, after costs** (the author's criteria):
- positive net alpha over the benchmark;
- Sharpe > 1.0 and Sortino > 1.3;
- maximum drawdown < 20%, or clearly below the benchmark's over the same
  period;
- profit factor > 1.5, and average win ≥ 2× average loss (a 40–55% win
  rate is fine).

8.3 **Reporting assumptions:**
- Sharpe and Sortino use daily returns with a 0% risk-free rate.
  **[assumption]**
- Alpha is the annualised intercept of daily strategy returns regressed on
  benchmark returns.
- Also reported: CAGR, exposure (time invested), turnover, trades a year,
  average holding time, exit-reason breakdown, and how far trades went
  against and in favour before exiting.

## 9. Robustness checks (development period only, until the hold-out)

9.1 **Parameter neighbourhoods**:
- M1 stretch 1.5–3.0 ATR, stop 0.8–2.0 ATR, trail 1.5–3.0 ATR;
- M2 k 1.5–3.0;
- M3 entry RSI2 5–20, trail 10–25%.

Looking for broad regions that work, not peaks.

9.2 **Ablations** test the thesis:
- no hand-off (sell at SMA20);
- no early time stop;
- no trend filter / with trend filter;
- no breakeven floor.

9.3 **Splits:** by year, by market regime (the All Ordinaries above or below
its own 200-day SMA), by turnover band, and by `div_covered`.

9.4 **Costs:** doubled. **Delisting exits:** the 50% haircut variant.

## 10. Simulator decisions (gaps the rules above leave open)

10.1 **Model 2 entry at or below the swing low** (risk ≤ 0): the trade is
skipped and counted (`skipped_entries`).

10.2 **Model 2 midline on day 0, or a gap above it:** the midline is the
previous close's SMA20. If the open is already above it, half sells at the
open; otherwise at the midline when the high reaches it. It can happen on
the entry day.

10.3 **Order at a close:** the state updates first (hand-off), then the
current phase's exits apply. Once a trade hands off, its early-phase tests
(Model 1's day-3 test, Model 3's RSI test, the time limits) no longer apply.

10.4 **Intraday levels** (hard stop, breakeven floor, midline) come from the
previous close. The breakeven floor starts the day after the hand-off or the
50% sale, never the same day. Rows with no trades can't trigger a stop
(their low is the carried price). A close-based exit fills at the next
traded open.

10.5 **Period end:** the panel is cut at the period's last day. A trade still
open then exits at that close (`period_end`), so no path reads past the
period.

10.6 **Same-day slots and cash:** exits that fill at an open free cash and a
slot before that open's entries; intraday and closing exits free them from
the next day. Positions are sized from equity marked at the previous close,
with the risk measured from the actual entry fill (known at the open) to the
stop. Positions under $500 are skipped.

10.7 **Model 2 ranking:** −z on the day before the trigger (the last day
outside the band), not the lowest z of the whole excursion.

10.8 **Benchmark window:** XJOA starts 2019-04-29, so alpha, the benchmark
drawdown and the criteria are measured from then; the run itself starts
2019-01-01.

10.9 **Drawdown criterion:** "meaningfully below the index" is taken as at
least 25% shallower than the benchmark's drawdown over the same window.
