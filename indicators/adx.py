"""
Python port of the Pine Script v4 indicator "ADX and DI for v4" by BeikabuOyaji.

Classic Wilder ADX / DI+ / DI- using the original accumulation-style
smoothing (not a plain EMA): smoothed = smoothed_prev - smoothed_prev/len + current.

Usage:
    import pandas as pd
    from indicators.adx import compute_adx

    df = pd.DataFrame({...})  # columns: high, low, close
    result = compute_adx(df)
    result["di_plus"], result["di_minus"], result["adx"]
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

import numpy as np
import pandas as pd


def _wilder_smooth(x: pd.Series, length: int) -> pd.Series:
    """Port of the script's inline recursive smoothing (`prev - prev/len + x`).

    This is Wilder's original accumulation formula, distinct from ta.rma /
    an EMA with alpha=1/len, so it's computed with an explicit loop rather
    than pandas .ewm().
    """
    x_np = x.to_numpy(dtype=float)
    out = np.empty(len(x_np))
    prev = 0.0
    for i in range(len(x_np)):
        prev = prev - (prev / length) + x_np[i]
        out[i] = prev
    return pd.Series(out, index=x.index)


def _rma_seeded(x: pd.Series, length: int) -> pd.Series:
    """TradingView's ta.rma: the first value is the SMA of the first `length`
    valid inputs, then Wilder's recursion prev + (x - prev) / length. NaN
    inputs before the seed are skipped; after it they hold the previous
    value (Pine's na handling inside ta.rma)."""
    x_np = x.to_numpy(dtype=float)
    out = np.full(len(x_np), np.nan)
    buf = []
    prev = None
    for i, v in enumerate(x_np):
        if prev is None:
            if np.isnan(v):
                continue
            buf.append(v)
            if len(buf) == length:
                prev = float(np.mean(buf))
                out[i] = prev
            continue
        if not np.isnan(v):
            prev = prev + (v - prev) / length
        out[i] = prev
    return pd.Series(out, index=x.index)


@dataclass
class AdxConfig:
    length: int = 14
    threshold: float = 20  # only used for the script's `hline`, informational
    # Final smoothing of DX into ADX:
    #   "sma"    = the BeikabuOyaji script as published (sma(dx, len)) --
    #              the DEFAULT, what smart_app_2's ADX>20 gates were tuned on;
    #   "wilder" = Wilder's original ADX = TradingView's built-in ADX / DMI
    #              (ta.rma(dx, len)). DI+ / DI- are identical either way
    #              (measured 2026-11-26: <0.001 apart from ta.dmi); ADX
    #              differed by up to +-13 points on 1h bars between the two.
    adx_smoothing: str = "sma"


def compute_adx(df: pd.DataFrame, config: Optional[AdxConfig] = None) -> pd.DataFrame:
    """Compute ADX, DI+, and DI- (Wilder smoothing).

    Parameters
    ----------
    df : DataFrame with columns 'high', 'low', 'close' (time ascending).
    config : AdxConfig, optional overrides for the Pine script inputs.

    Returns
    -------
    DataFrame (same index as `df`) with columns: tr, di_plus, di_minus, dx, adx.
    """
    cfg = config or AdxConfig()

    high = df["high"]
    low = df["low"]
    close = df["close"]

    # nz(x[1]) -> na treated as 0, matching the script (including the bar-0 quirk)
    prev_close = close.shift(1).fillna(0)
    prev_high = high.shift(1).fillna(0)
    prev_low = low.shift(1).fillna(0)

    true_range = pd.concat(
        [high - low, (high - prev_close).abs(), (low - prev_close).abs()], axis=1
    ).max(axis=1)

    up_move = high - prev_high
    down_move = prev_low - low

    dm_plus = pd.Series(np.where(up_move > down_move, up_move.clip(lower=0), 0.0), index=df.index)
    dm_minus = pd.Series(np.where(down_move > up_move, down_move.clip(lower=0), 0.0), index=df.index)

    smoothed_tr = _wilder_smooth(true_range, cfg.length)
    smoothed_dm_plus = _wilder_smooth(dm_plus, cfg.length)
    smoothed_dm_minus = _wilder_smooth(dm_minus, cfg.length)

    di_plus = (smoothed_dm_plus / smoothed_tr * 100).replace([np.inf, -np.inf], np.nan)
    di_minus = (smoothed_dm_minus / smoothed_tr * 100).replace([np.inf, -np.inf], np.nan)
    dx = ((di_plus - di_minus).abs() / (di_plus + di_minus) * 100).replace([np.inf, -np.inf], np.nan)
    if cfg.adx_smoothing == "wilder":
        adx = _rma_seeded(dx, cfg.length)
    else:
        adx = dx.rolling(cfg.length).mean()

    return pd.DataFrame(
        {
            "tr": true_range,
            "di_plus": di_plus,
            "di_minus": di_minus,
            "dx": dx,
            "adx": adx,
        },
        index=df.index,
    )
