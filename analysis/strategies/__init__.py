# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""Rule-based trading strategy backtests (the adaptive mean-reversion /
momentum strategy and its three models). CPU only: unlike analysis.core it
doesn't import torch.

    data.py        daily price panel: cleaned, dividend-adjusted, with indicators
    indicators.py  SMA, EMA, Wilder ATR/RSI, Bollinger Bands, z-score, slope
"""
