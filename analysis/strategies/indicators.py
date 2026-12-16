# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""Technical indicators on one symbol's daily series (1-D numpy arrays).

Every function takes arrays ordered oldest first, all the same length, with
no gaps or NaNs (build_panel drops bad rows rather than leaving NaNs), and
returns a float64 array of the same length with NaN where there isn't yet
enough history. Index i only uses data up to and including i, so a value is
known at that day's close.

Conventions (the usual charting-package ones):
- ema: alpha = 2 / (n + 1), seeded with the SMA of the first n values.
- rma (Wilder's smoothing): alpha = 1 / n, seeded the same way. ATR and RSI
  use it, as Wilder defined them.
- Bollinger Bands use the population standard deviation (ddof = 0).
- RSI is 100 when there were gains and no losses, 0 for losses and no
  gains, and 50 for a flat stretch with neither.
"""

import numpy as np
from scipy.signal import lfilter


def _nan(n):
    return np.full(n, np.nan)


def sma(x, n):
    """Simple moving average over the last n values."""
    x = np.asarray(x, dtype=np.float64)
    out = _nan(len(x))
    if n <= 0 or len(x) < n:
        return out
    c = np.cumsum(np.insert(x, 0, 0.0))
    out[n - 1:] = (c[n:] - c[:-n]) / n
    return out


def rolling_std(x, n):
    """Population standard deviation over the last n values."""
    x = np.asarray(x, dtype=np.float64)
    out = _nan(len(x))
    if n <= 0 or len(x) < n:
        return out
    w = np.lib.stride_tricks.sliding_window_view(x, n)
    out[n - 1:] = w.std(axis=1)
    return out


def _smooth(x, n, alpha):
    """Exponential smoothing with the given alpha, seeded with the SMA of
    the first n values (so the first value is at index n - 1)."""
    x = np.asarray(x, dtype=np.float64)
    out = _nan(len(x))
    if n <= 0 or len(x) < n:
        return out
    seed = x[:n].mean()
    out[n - 1] = seed
    if len(x) > n:
        # y[i] = (1 - alpha) * y[i-1] + alpha * x[i], starting from the seed
        y, _ = lfilter([alpha], [1.0, alpha - 1.0], x[n:], zi=[(1.0 - alpha) * seed])
        out[n:] = y
    return out


def ema(x, n):
    """Exponential moving average, alpha = 2 / (n + 1)."""
    return _smooth(x, n, 2.0 / (n + 1))


def rma(x, n):
    """Wilder's moving average, alpha = 1 / n."""
    return _smooth(x, n, 1.0 / n)


def true_range(high, low, close):
    """max(high - low, |high - previous close|, |low - previous close|);
    the first bar has no previous close, so it's high - low."""
    high, low, close = (np.asarray(a, dtype=np.float64) for a in (high, low, close))
    tr = high - low
    if len(close) > 1:
        prev = close[:-1]
        tr[1:] = np.maximum.reduce([tr[1:], np.abs(high[1:] - prev), np.abs(low[1:] - prev)])
    return tr


def atr(high, low, close, n=14):
    """Average True Range, Wilder's smoothing."""
    return rma(true_range(high, low, close), n)


def rsi(close, n=14):
    """Wilder's RSI. The first value is at index n (n price changes)."""
    close = np.asarray(close, dtype=np.float64)
    out = _nan(len(close))
    if len(close) <= n:
        return out
    d = np.diff(close)
    up = rma(np.where(d > 0, d, 0.0), n)
    dn = rma(np.where(d < 0, -d, 0.0), n)
    with np.errstate(divide='ignore', invalid='ignore'):
        r = 100.0 - 100.0 / (1.0 + up / dn)
    r = np.where(dn == 0, np.where(up == 0, 50.0, 100.0), r)
    r[np.isnan(up)] = np.nan
    out[1:] = r
    return out


def bollinger(close, n=20, k=2.0):
    """(middle, upper, lower) Bollinger Bands: SMA(n) ± k population SDs."""
    mid = sma(close, n)
    sd = rolling_std(close, n)
    return mid, mid + k * sd, mid - k * sd


def zscore(close, n=20):
    """(close - SMA(n)) / population SD(n); NaN when the SD is 0."""
    close = np.asarray(close, dtype=np.float64)
    sd = rolling_std(close, n)
    with np.errstate(divide='ignore', invalid='ignore'):
        z = (close - sma(close, n)) / sd
    z[sd == 0] = np.nan
    return z


def rising(x, lag=20):
    """1.0 where x is at or above its value `lag` bars earlier, 0.0 where
    it's below, NaN where either is unknown. Used for "the 200-day average
    is flat or sloping upward"."""
    x = np.asarray(x, dtype=np.float64)
    out = _nan(len(x))
    if len(x) > lag:
        now, then = x[lag:], x[:-lag]
        ok = ~(np.isnan(now) | np.isnan(then))
        out[lag:][ok] = (now[ok] >= then[ok]).astype(np.float64)
    return out
