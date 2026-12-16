# Copyright (c) 2019-2026, Bill Segall
# All rights reserved. See LICENSE for details.
"""Settings for the rulebook's models, with every RULEBOOK variant as a
switch. Defaults are the rulebook's core rules; VARIANTS names the
alternatives the robustness step compares."""

from dataclasses import dataclass, field, replace

# Model ids
M1, M2, M3, FIXED = 'm1', 'm2', 'm3', 'fixed'


@dataclass(frozen=True)
class Costs:
    brokerage: float = 10.0                 # $ per fill (portfolio layer)
    slip_liquid: float = 0.002              # per fill, adv20 >= liquid_adv
    slip_thin: float = 0.004                # per fill, below it
    liquid_adv: float = 5_000_000

    def slippage(self, adv20):
        return self.slip_liquid if adv20 >= self.liquid_adv else self.slip_thin

    def doubled(self):
        return replace(self, brokerage=self.brokerage * 2, slip_liquid=self.slip_liquid * 2,
                       slip_thin=self.slip_thin * 2)


@dataclass(frozen=True)
class Universe:
    min_adv: float = 1_000_000              # RULEBOOK 2.1
    min_price: float = 0.5                  # 2.2
    min_traded: int = 15                    # 2.3
    skip_reporting_seasons: bool = False    # 2.5 variant


@dataclass(frozen=True)
class Common:
    """Execution rules shared by every model (RULEBOOK 3)."""
    exit_fill: str = 'next_open'            # 3.5: 'next_open' or 'close' (optimistic variant)
    delist_haircut: bool = False            # 3.8 variant: 50% of the final close if suspended
    breakeven_buffer: float = 0.005         # 5.7 / 6.8: floor at entry x 1.005
    costs: Costs = field(default_factory=Costs)
    universe: Universe = field(default_factory=Universe)


@dataclass(frozen=True)
class M1Config:
    model: str = M1
    stretch: float = 2.0                    # 5.1: ATRs below SMA20
    window: int = 3                         # 5.2: days to wait for the up-close
    trend_filter: bool = False              # 5.3
    stop_atr: float = 1.2                   # 5.4
    day3_test: str = 'pnl'                  # 5.5: 'pnl', 'section4' (+0.5 ATR or > SMA5), or 'off'
    day3: int = 3
    max_days: int = 20                      # 5.6
    handoff: bool = True                    # 5.7; False = sell at the first close > SMA20 (ablation)
    handoff_closes: int = 1                 # 5.7 variant: 2
    breakeven: bool = True
    trail_atr: float = 2.0
    common: Common = field(default_factory=Common)


@dataclass(frozen=True)
class M2Config:
    model: str = M2
    k: float = 2.0                          # 6.1
    trend_filter: bool = False              # 6.4
    max_days: int = 5                       # 6.6
    handoff: bool = True                    # 6.7/6.8; False = sell everything at the midline (ablation)
    partial: float = 0.5
    breakeven: bool = True
    common: Common = field(default_factory=Common)


@dataclass(frozen=True)
class M3Config:
    model: str = M3
    rsi_max: float = 10.0                   # 7.1
    wait_up_close: bool = False             # 7.1 variant
    catastrophe_atr: float = 0.0            # 7.2 variant: e.g. 3.0
    rsi_test: bool = True                   # 7.3
    rsi_days: int = 3
    rsi_exit_above: float = 50.0
    handoff: bool = True                    # 7.4; False = sell at the first close > SMA5 (ablation)
    trail_pct: float = 0.15
    max_days: int = 10                      # 7.5
    position_pct: float = 0.10              # 4.2: flat size, no stop to size from
    common: Common = field(default_factory=Common)


@dataclass(frozen=True)
class FixedConfig:
    """Not a strategy: enter at the next open, exit at the close h days
    later, no stops or costs. Reproduces the signal study's forward returns,
    as a check on the trade engine."""
    model: str = FIXED
    horizon: int = 5
    trigger: str = M1                       # whose triggers to use
    trigger_cfg: object = None
    common: Common = field(default_factory=lambda: Common(costs=Costs(0.0, 0.0, 0.0)))


@dataclass(frozen=True)
class Portfolio:
    capital: float = 100_000.0              # 4.1
    risk_pct: float = 0.01                  # 4.2
    max_position_pct: float = 0.10
    max_positions: int = 10                 # 4.3
    reentry_wait: int = 5                   # 3.10: trading days after a losing exit
    min_position: float = 500.0             # skip positions smaller than this ($)


def _with_common(cfg, **kw):
    return replace(cfg, common=replace(cfg.common, **kw))


BASE = {M1: M1Config(), M2: M2Config(), M3: M3Config()}

# name -> function(base config) -> variant config
VARIANTS = {
    'core':            lambda c: c,
    'trend_filter':    lambda c: replace(c, trend_filter=True) if hasattr(c, 'trend_filter') else None,
    'no_handoff':      lambda c: replace(c, handoff=False),
    'no_time_stop':    lambda c: (replace(c, day3_test='off') if c.model == M1 else
                                  replace(c, rsi_test=False) if c.model == M3 else
                                  replace(c, max_days=10_000)),
    'no_breakeven':    lambda c: replace(c, breakeven=False) if hasattr(c, 'breakeven') else None,
    'close_fills':     lambda c: _with_common(c, exit_fill='close'),
    'double_costs':    lambda c: _with_common(c, costs=c.common.costs.doubled()),
    'zero_costs':      lambda c: _with_common(c, costs=Costs(0.0, 0.0, 0.0)),
    'delist_haircut':  lambda c: _with_common(c, delist_haircut=True),
    'skip_seasons':    lambda c: _with_common(c, universe=replace(c.common.universe, skip_reporting_seasons=True)),
    # model-specific
    'm1_section4_day3':  lambda c: replace(c, day3_test='section4') if c.model == M1 else None,
    'm1_two_close_handoff': lambda c: replace(c, handoff_closes=2) if c.model == M1 else None,
    'm2_k2.5':         lambda c: replace(c, k=2.5) if c.model == M2 else None,
    'm3_wait_up_close': lambda c: replace(c, wait_up_close=True) if c.model == M3 else None,
    'm3_catastrophe_3atr': lambda c: replace(c, catastrophe_atr=3.0) if c.model == M3 else None,
    'm3_rsi5':         lambda c: replace(c, rsi_max=5.0) if c.model == M3 else None,
}


def variant(model, name):
    """The config for a model's named variant, or None if it doesn't apply."""
    return VARIANTS[name](BASE[model])
