# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""Build (N_sym × N_dates) GPU tensors from EOD + shorts DataFrames.

Parquet cache: keyed by split plus the latest date, row count and total of the data, so it
auto-invalidates when the DB updates or corrects history. Only the newest set per split
is kept.
"""

import glob
import hashlib
import os
import time
import numpy as np
import pandas as pd
import torch

# ASIC publishes a day's short positions four trading days later, so a signal computed
# on day T can only use the figures for T-4. Same rule as backend/api.py.
SHORT_PUBLICATION_LAG = 4

DEVICE = 'cuda' if torch.cuda.is_available() else 'cpu'


class FeatureMatrix:
    """Pivot EOD + shorts into dense (N_sym, N_dates) GPU tensors.

    Args:
        eod_df:    long-format DataFrame from DataLoader.load_eod()
        shorts_df: long-format DataFrame from DataLoader.load_shorts()
        split:     'train' | 'backtest' | 'all' — used for cache keying
        cache_dir: directory for parquet cache files
    """

    def __init__(self, eod_df: pd.DataFrame, shorts_df: pd.DataFrame,
                 split: str = 'train', cache_dir: str = 'analysis/cache'):
        self.eod_df = eod_df
        self.shorts_df = shorts_df
        self.split = split
        self.cache_dir = cache_dir
        os.makedirs(cache_dir, exist_ok=True)

        self._symbols: list[str] | None = None
        self._dates: np.ndarray | None = None
        self._mask: torch.Tensor | None = None
        self._features: dict[str, torch.Tensor] | None = None

    # ------------------------------------------------------------------
    # Cache helpers
    # ------------------------------------------------------------------

    def _cache_path(self, name: str) -> str:
        # Not just the latest date: past prices are restated for splits, short data gets
        # filled in, and the training split's latest date never changes at all.
        eod, shorts = self.eod_df, self.shorts_df
        key = f"{self.split}:{eod['date'].max()}:{len(eod)}:{float(eod['close'].sum())!r}"
        if name == 'short_pct':
            key += f":{len(shorts)}:{shorts['date'].max()}:{float(shorts['short'].sum())!r}"
        h = hashlib.md5(key.encode()).hexdigest()[:12]
        return os.path.join(self.cache_dir, f"{name}_{self.split}_{h}.parquet")

    def _save_cache(self, pivots: dict[str, pd.DataFrame]):
        """Save, then drop this split's older files: each new trading day makes a new set
        (about 170 MB), and an old one is never read again."""
        for name, df in pivots.items():
            path = self._cache_path(name)
            df.to_parquet(path)
            for old in glob.glob(os.path.join(glob.escape(self.cache_dir), f"{name}_{self.split}_*.parquet")):
                if old != path:
                    os.remove(old)

    def _cached(self, names: list[str], build) -> dict[str, pd.DataFrame]:
        """The named pivots from the cache, or from build() and then cached."""
        if all(os.path.exists(self._cache_path(n)) for n in names):
            print(f"[FeatureMatrix] Loading {names[0]}{'...' if names[1:] else ''} from parquet cache ({self.split})")
            return {n: pd.read_parquet(self._cache_path(n)) for n in names}
        t0 = time.time()
        pivots = build()
        self._save_cache(pivots)
        print(f"[FeatureMatrix] {names[0]}{'...' if names[1:] else ''} pivoted and cached in {time.time()-t0:.1f}s ({self.split})")
        return pivots

    # ------------------------------------------------------------------
    # Build
    # ------------------------------------------------------------------

    def build(self) -> dict[str, torch.Tensor]:
        """Build all feature tensors. Returns dict of (N_sym, N_dates) tensors."""
        if self._features is not None:
            return self._features

        pivots = self._cached(['close', 'open', 'high', 'low', 'volume'], self._build_prices)
        dates = pivots['close'].index
        if len(self.shorts_df) > 0:
            pivots.update(self._cached(['short_pct'], lambda: self._build_shorts(dates)))
        else:   # callers that don't need shorts; not worth a cache file
            pivots['short_pct'] = pd.DataFrame(index=dates, dtype=float)

        self._assemble(pivots)
        return self._features

    def _build_prices(self) -> dict[str, pd.DataFrame]:
        eod = self.eod_df.copy()

        # Deduplicate: keep last row per (date, symbol) — duplicates exist in EOD data
        before = len(eod)
        eod = eod.drop_duplicates(subset=['date', 'symbol'], keep='last')
        if len(eod) < before:
            print(f"[FeatureMatrix] Dropped {before - len(eod)} duplicate (date, symbol) rows")

        # Pivot each OHLCV field
        pivots = {}
        for col in ('open', 'high', 'low', 'close', 'volume'):
            pivots[col] = eod.pivot(index='date', columns='symbol', values=col)

        return pivots

    def _build_shorts(self, eod_dates) -> dict[str, pd.DataFrame]:
        spiv = self.shorts_df.pivot(index='date', columns='symbol', values='short')
        return {'short_pct': spiv.reindex(eod_dates, method='ffill')}

    def _assemble(self, pivots: dict[str, pd.DataFrame]):
        """Align columns, compute derived features, move to GPU."""
        close_piv = pivots['close']
        symbols = close_piv.columns.tolist()
        dates_idx = close_piv.index  # DatetimeIndex

        self._symbols = symbols
        # Unix seconds. NOT dates_idx.astype(np.int64) // 10**9 -- that assumed
        # datetime64[ns] (pandas' old universal resolution). Pandas 3.x's
        # flexible-resolution datetime64 means the pivoted index can come out
        # as [ms] or [s] depending on version/pipeline, and .astype(int64) then
        # gives THAT unit's raw count, not nanoseconds -- the //10**9 silently
        # produced values ~1e6x too small (e.g. 1790 instead of 1790863200) with
        # no error. Confirmed live on realiti (pandas 3.0.3): dates_idx came out
        # as datetime64[ms]. Force seconds resolution explicitly first so this
        # is correct regardless of whatever resolution pandas happens to pick.
        self._dates = dates_idx.astype('datetime64[s]').astype(np.int64).values

        N = len(symbols)
        T = len(dates_idx)

        def _to_tensor(df: pd.DataFrame, sym_list: list[str]) -> torch.Tensor:
            """Reindex to sym_list (columns) then convert to (N, T) float32 tensor."""
            aligned = df.reindex(columns=sym_list)
            arr = aligned.values.T.astype(np.float32)  # (N, T)
            return torch.from_numpy(arr).to(DEVICE)

        close_t = _to_tensor(close_piv, symbols)
        open_t  = _to_tensor(pivots['open'],   symbols)
        high_t  = _to_tensor(pivots['high'],   symbols)
        low_t   = _to_tensor(pivots['low'],    symbols)
        vol_t   = _to_tensor(pivots['volume'], symbols)

        # Short pct: only symbols present in shorts pivot. Column T holds what was
        # published by then, not day T's own figure.
        short_piv = pivots['short_pct'].shift(SHORT_PUBLICATION_LAG)
        short_t = _to_tensor(short_piv, symbols)  # NaN where no shorts data

        # Validity mask: close is non-NaN and volume > 0
        mask = ~torch.isnan(close_t) & (vol_t > 0)

        # Derived features
        returns = torch.full_like(close_t, float('nan'))
        valid_shift = mask[:, :-1] & mask[:, 1:]
        returns[:, 1:] = torch.where(
            valid_shift,
            (close_t[:, 1:] - close_t[:, :-1]) / close_t[:, :-1].clamp(min=1e-8),
            torch.tensor(float('nan'), device=DEVICE)
        )

        log_returns = torch.full_like(close_t, float('nan'))
        log_returns[:, 1:] = torch.where(
            valid_shift,
            torch.log((close_t[:, 1:] / close_t[:, :-1].clamp(min=1e-8)).clamp(min=1e-10)),
            torch.tensor(float('nan'), device=DEVICE)
        )

        hl_spread = torch.where(
            mask & ~torch.isnan(high_t) & ~torch.isnan(low_t),
            (high_t - low_t) / close_t.clamp(min=1e-8),
            torch.tensor(float('nan'), device=DEVICE)
        )

        gap = torch.full_like(close_t, float('nan'))
        gap[:, 1:] = torch.where(
            valid_shift & ~torch.isnan(open_t[:, 1:]),
            (open_t[:, 1:] - close_t[:, :-1]) / close_t[:, :-1].clamp(min=1e-8),
            torch.tensor(float('nan'), device=DEVICE)
        )

        self._mask = mask
        self._features = {
            'close':       close_t,
            'open':        open_t,
            'high':        high_t,
            'low':         low_t,
            'returns':     returns,
            'log_returns': log_returns,
            'volume':      vol_t,
            'short_pct':   short_t,
            'hl_spread':   hl_spread,
            'gap':         gap,
        }

    @property
    def mask(self) -> torch.Tensor:
        if self._mask is None:
            self.build()
        return self._mask

    @property
    def symbols(self) -> list[str]:
        if self._symbols is None:
            self.build()
        return self._symbols

    @property
    def dates(self) -> np.ndarray:
        if self._dates is None:
            self.build()
        return self._dates

    def symbol_index(self, sym: str) -> int:
        return self.symbols.index(sym)
