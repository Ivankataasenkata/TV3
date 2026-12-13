"""
Python port of the Pine Script v5 indicator "Support Resistance - Dynamic v2"
(SRv2) by LonesomeTheBlue.

Detects pivot highs/lows, clusters nearby pivots into support/resistance
"zones" bounded by a max channel width, keeps the strongest N zones, and
flags bars where price crosses a zone's midline.

Chart-drawing calls (plotshape, line.new, label.new, and all color/style
inputs) have no Python equivalent and are not ported — this module exposes
the underlying levels/strength/crossing series instead.

Usage:
    import pandas as pd
    from indicators.SRv2 import compute_srv2

    df = pd.DataFrame({...})  # columns: open, high, low, close
    result = compute_srv2(df)
    result["crossed_over"], result["crossed_under"], result["sr_up_levels"], ...
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional, Tuple

import numpy as np
import pandas as pd


# ---------------------------------------------------------------------------
# Pivot high / low (ta.pivothigh / ta.pivotlow equivalents)
# ---------------------------------------------------------------------------

def _pivot_high(source: pd.Series, left: int, right: int) -> pd.Series:
    """Value of `source` at bar i if it's a pivot high, else NaN.

    Matches Pine's tie-breaking: candidate must be >= all `left` bars before
    it, and strictly > all `right` bars after it. Index is the pivot bar
    itself (not yet shifted to the later confirmation bar).
    """
    n = len(source)
    src = source.to_numpy(dtype=float)
    result = np.full(n, np.nan)
    for i in range(left, n - right):
        pivot = src[i]
        if np.isnan(pivot):
            continue
        if all(src[i - j] <= pivot for j in range(1, left + 1)) and all(
            src[i + j] < pivot for j in range(1, right + 1)
        ):
            result[i] = pivot
    return pd.Series(result, index=source.index)


def _pivot_low(source: pd.Series, left: int, right: int) -> pd.Series:
    n = len(source)
    src = source.to_numpy(dtype=float)
    result = np.full(n, np.nan)
    for i in range(left, n - right):
        pivot = src[i]
        if np.isnan(pivot):
            continue
        if all(src[i - j] >= pivot for j in range(1, left + 1)) and all(
            src[i + j] > pivot for j in range(1, right + 1)
        ):
            result[i] = pivot
    return pd.Series(result, index=source.index)


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

@dataclass
class SRv2Config:
    pivot_period: int = 10
    pp_source: str = "High/Low"  # "High/Low" or "Close/Open"
    max_num_pivots: int = 20
    channel_width_pct: float = 10
    max_num_sr: int = 5
    min_strength: int = 2
    mintick: Optional[float] = None  # syminfo.mintick has no Python equivalent


def _round_to_mintick(value: float, mintick: Optional[float]) -> float:
    if mintick is None or mintick == 0:
        return value
    return round(value / mintick) * mintick


# ---------------------------------------------------------------------------
# Main indicator
# ---------------------------------------------------------------------------

def compute_srv2(df: pd.DataFrame, config: Optional[SRv2Config] = None) -> pd.DataFrame:
    """Compute dynamic support/resistance zones and crossing signals.

    Parameters
    ----------
    df : DataFrame with columns 'open', 'high', 'low', 'close' (time ascending).
    config : SRv2Config, optional overrides for the Pine script inputs.

    Returns
    -------
    DataFrame (same index as `df`) with columns:
        ph, pl                 -- confirmed pivot high/low price (NaN otherwise),
                                   aligned to the bar where confirmation happens
        sr_up_levels           -- list[float], zone tops, strongest-first (as of this bar)
        sr_dn_levels           -- list[float], zone bottoms, strongest-first
        sr_strength            -- list[int], strength per zone, aligned to the above
        crossed_over           -- close crossed above some zone's midline this bar
        crossed_under          -- close crossed below some zone's midline this bar
    """
    cfg = config or SRv2Config()

    high = df["high"]
    low = df["low"]
    close = df["close"]
    open_ = df["open"]

    if cfg.pp_source == "High/Low":
        src1, src2 = high, low
    else:
        src1 = pd.concat([close, open_], axis=1).max(axis=1)
        src2 = pd.concat([close, open_], axis=1).min(axis=1)

    prd = cfg.pivot_period
    ph = _pivot_high(src1, prd, prd).shift(prd)
    pl = _pivot_low(src2, prd, prd).shift(prd)

    prdhighest = high.rolling(300, min_periods=1).max()
    prdlowest = low.rolling(300, min_periods=1).min()
    cwidth_series = (prdhighest - prdlowest) * cfg.channel_width_pct / 100

    n = len(df)
    close_np = close.to_numpy(dtype=float)
    ph_np = ph.to_numpy(dtype=float)
    pl_np = pl.to_numpy(dtype=float)
    cwidth_np = cwidth_series.to_numpy(dtype=float)

    pivotvals: List[float] = []  # index 0 = most recent, matches array.unshift
    sr_up_level: List[float] = []
    sr_dn_level: List[float] = []
    sr_strength: List[float] = []

    def get_sr_vals(ind: int, cwidth: float) -> Tuple[float, float, int]:
        lo = pivotvals[ind]
        hi = lo
        numpp = 0
        for cpp in pivotvals:
            wdth = (hi - cpp) if cpp <= lo else (cpp - lo)
            if wdth <= cwidth:
                if cpp <= hi:
                    lo = min(lo, cpp)
                else:
                    hi = max(hi, cpp)
                numpp += 1
        return hi, lo, numpp

    def find_loc(strength: float) -> int:
        ret = len(sr_strength)
        for i in range(len(sr_strength) - 1, -1, -1):
            if strength <= sr_strength[i]:
                break
            ret = i
        return ret

    def check_sr(hi: float, lo: float, strength: float) -> bool:
        ret = True
        for i in range(len(sr_up_level)):
            if (lo <= sr_up_level[i] <= hi) or (lo <= sr_dn_level[i] <= hi):
                if strength >= sr_strength[i]:
                    del sr_strength[i]
                    del sr_up_level[i]
                    del sr_dn_level[i]
                else:
                    ret = False
                break
        return ret

    out_up: List[list] = [None] * n
    out_dn: List[list] = [None] * n
    out_strength: List[list] = [None] * n
    crossed_over = np.zeros(n, dtype=bool)
    crossed_under = np.zeros(n, dtype=bool)

    for i in range(n):
        has_ph = not np.isnan(ph_np[i])
        has_pl = not np.isnan(pl_np[i])

        if has_ph or has_pl:
            pivotvals.insert(0, ph_np[i] if has_ph else pl_np[i])
            if len(pivotvals) > cfg.max_num_pivots:
                pivotvals.pop()

            sr_up_level.clear()
            sr_dn_level.clear()
            sr_strength.clear()

            cwidth = cwidth_np[i]
            for x in range(len(pivotvals)):
                hi, lo, strength = get_sr_vals(x, cwidth)
                if check_sr(hi, lo, strength):
                    loc = find_loc(strength)
                    if loc < cfg.max_num_sr and strength >= cfg.min_strength:
                        sr_strength.insert(loc, strength)
                        sr_up_level.insert(loc, hi)
                        sr_dn_level.insert(loc, lo)
                        if len(sr_strength) > cfg.max_num_sr:
                            sr_strength.pop()
                            sr_up_level.pop()
                            sr_dn_level.pop()

        if i > 0:
            prev_c = close_np[i - 1]
            c = close_np[i]
            for x in range(len(sr_up_level)):
                mid = _round_to_mintick((sr_up_level[x] + sr_dn_level[x]) / 2, cfg.mintick)
                if prev_c <= mid < c:
                    crossed_over[i] = True
                if prev_c >= mid > c:
                    crossed_under[i] = True

        out_up[i] = list(sr_up_level)
        out_dn[i] = list(sr_dn_level)
        out_strength[i] = list(sr_strength)

    result = pd.DataFrame(
        {
            "ph": ph,
            "pl": pl,
            "sr_up_levels": out_up,
            "sr_dn_levels": out_dn,
            "sr_strength": out_strength,
            "crossed_over": crossed_over,
            "crossed_under": crossed_under,
        },
        index=df.index,
    )

    return result
