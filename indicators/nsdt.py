"""
Python port of the Pine Script v5 indicator "NSDT HAMA Candles".

Computes Heikin-Ashi-like "HAMA" candles (independent MAs per OHLC field),
a WMA trend line, and the PineCoders Advance/Decline gradient color used to
color both the candles and the trend line.

Usage:
    import pandas as pd
    from indicators.nsdt import compute_nsdt_hama

    df = pd.DataFrame({...})  # columns: open, high, low, close (volume optional)
    result = compute_nsdt_hama(df)
    result["candle_close"], result["ma1"], result["gradient_color"], ...
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Optional, Tuple

import numpy as np
import pandas as pd

RGBA = Tuple[int, int, int, int]


# ---------------------------------------------------------------------------
# Moving averages (ta.* equivalents)
# ---------------------------------------------------------------------------

def sma(source: pd.Series, length: int) -> pd.Series:
    return source.rolling(length).mean()


def ema(source: pd.Series, length: int) -> pd.Series:
    return source.ewm(span=length, adjust=False).mean()


def rma(source: pd.Series, length: int) -> pd.Series:
    # Wilder's smoothing: same recursion as ta.rma, seeded with the source
    # itself (matches ewm(alpha=1/length, adjust=False) to within the seed).
    return source.ewm(alpha=1 / length, adjust=False).mean()


def wma(source: pd.Series, length: int) -> pd.Series:
    weights = np.arange(1, length + 1)
    return source.rolling(length).apply(
        lambda x: np.dot(x, weights) / weights.sum(), raw=True
    )


def vwma(source: pd.Series, volume: pd.Series, length: int) -> pd.Series:
    return (source * volume).rolling(length).sum() / volume.rolling(length).sum()


def hma(source: pd.Series, length: int) -> pd.Series:
    half = max(1, length // 2)
    sqrt_len = max(1, round(math.sqrt(length)))
    return wma(2 * wma(source, half) - wma(source, length), sqrt_len)


def tma(source: pd.Series, length: int) -> pd.Series:
    return sma(sma(source, length), length)


def mat(source: pd.Series, length: int, ma_type: str) -> pd.Series:
    """Dispatch matching Pine's `mat()` helper."""
    ma_type = ma_type.upper()
    if ma_type == "SMA":
        return sma(source, length)
    if ma_type == "EMA":
        return ema(source, length)
    if ma_type == "RMA":
        return rma(source, length)
    if ma_type == "WMA":
        return wma(source, length)
    if ma_type == "VWMA":
        raise ValueError("VWMA requires a volume series; call vwma() directly")
    if ma_type == "HMA":
        return hma(source, length)
    if ma_type == "TMA":
        return tma(source, length)
    raise ValueError(f"Unknown MA type: {ma_type}")


# ---------------------------------------------------------------------------
# ta.* helpers used by the gradient / alert logic
# ---------------------------------------------------------------------------

def crossover(a: pd.Series, b: pd.Series) -> pd.Series:
    return (a.shift(1) <= b.shift(1)) & (a > b)


def crossunder(a: pd.Series, b: pd.Series) -> pd.Series:
    return (a.shift(1) >= b.shift(1)) & (a < b)


def rising(series: pd.Series, length: int) -> pd.Series:
    cond = pd.Series(True, index=series.index)
    for i in range(length):
        cond &= series.shift(i) > series.shift(i + 1)
    return cond.fillna(False)


def falling(series: pd.Series, length: int) -> pd.Series:
    cond = pd.Series(True, index=series.index)
    for i in range(length):
        cond &= series.shift(i) < series.shift(i + 1)
    return cond.fillna(False)


# ---------------------------------------------------------------------------
# Color gradient (PineCoders Advance/Decline Gradient Framework)
# ---------------------------------------------------------------------------

def _lerp_color(bottom: RGBA, top: RGBA, value: float, bottom_value: float, top_value: float) -> RGBA:
    if top_value == bottom_value:
        t = 0.0
    else:
        t = (value - bottom_value) / (top_value - bottom_value)
    t = min(1.0, max(0.0, t))
    return tuple(int(round(bottom[i] + (top[i] - bottom[i]) * t)) for i in range(4))  # type: ignore[return-value]


def gradient_adv_dec_pro(
    source: pd.Series,
    center: pd.Series,
    steps: int,
    c_bear_weak: RGBA,
    c_bear_strong: RGBA,
    c_bull_weak: RGBA,
    c_bull_strong: RGBA,
) -> list:
    """Direct port of `f_c_gradientAdvDecPro`.

    Stateful across bars (the "streak" counter persists), so this is
    computed with an explicit loop rather than vectorized pandas ops.
    """
    max_steps = max(1, steps)
    chg = source.diff()

    qty_adv_dec = 0.0
    colors = [None] * len(source)

    src = source.to_numpy()
    ctr = center.to_numpy()
    chg_np = chg.to_numpy()

    for i in range(len(src)):
        s, c = src[i], ctr[i]
        if np.isnan(s) or np.isnan(c):
            colors[i] = None
            continue

        x_up = i > 0 and not np.isnan(src[i - 1]) and not np.isnan(ctr[i - 1]) and src[i - 1] <= ctr[i - 1] and s > c
        x_dn = i > 0 and not np.isnan(src[i - 1]) and not np.isnan(ctr[i - 1]) and src[i - 1] >= ctr[i - 1] and s < c
        d = chg_np[i]
        up = not np.isnan(d) and d > 0
        dn = not np.isnan(d) and d < 0
        src_bull = s > c
        src_bear = s < c

        if src_bull:
            if x_up:
                qty_adv_dec = 1
            elif up:
                qty_adv_dec = min(max_steps, qty_adv_dec + 1)
            elif dn:
                qty_adv_dec = max(1, qty_adv_dec - 1)
        elif src_bear:
            if x_dn:
                qty_adv_dec = 1
            elif dn:
                qty_adv_dec = min(max_steps, qty_adv_dec + 1)
            elif up:
                qty_adv_dec = max(1, qty_adv_dec - 1)

        if src_bull:
            colors[i] = _lerp_color(c_bull_weak, c_bull_strong, qty_adv_dec, 1, max_steps)
        elif src_bear:
            colors[i] = _lerp_color(c_bear_weak, c_bear_strong, qty_adv_dec, 1, max_steps)
        else:
            colors[i] = colors[i - 1] if i > 0 else None

    return colors


# ---------------------------------------------------------------------------
# Main indicator
# ---------------------------------------------------------------------------

@dataclass
class NsdtHamaConfig:
    bull_color: RGBA = (0, 255, 0, 255)
    bear_color: RGBA = (255, 0, 0, 255)
    neutral_color: RGBA = (255, 255, 0, 255)  # color.rgb(255,255,0,0) -> 0% transparency == opaque
    use_gradient: bool = True
    step_n: int = 5

    open_length: int = 25
    open_type: str = "EMA"

    high_length: int = 20
    high_type: str = "EMA"

    low_length: int = 20
    low_type: str = "EMA"

    close_length: int = 20
    close_type: str = "EMA"

    ma_length: int = 55
    ma_type: str = "WMA"


def compute_nsdt_hama(df: pd.DataFrame, config: Optional[NsdtHamaConfig] = None) -> pd.DataFrame:
    """Compute NSDT HAMA candles + trend line + gradient color + alerts.

    Parameters
    ----------
    df : DataFrame with columns 'open', 'high', 'low', 'close' (index order = time ascending).
    config : NsdtHamaConfig, optional overrides for the Pine script inputs.

    Returns
    -------
    DataFrame (same index as `df`) with columns:
        candle_open, candle_high, candle_low, candle_close,
        ma1, gradient_color, body_color,
        ma_rising, ma_falling, high_cross_ma, low_cross_ma
    """
    cfg = config or NsdtHamaConfig()

    open_ = df["open"]
    high = df["high"]
    low = df["low"]
    close = df["close"]
    hl2 = (high + low) / 2

    source_open = (open_.shift(1) + close.shift(1)) / 2
    source_high = pd.concat([high, close], axis=1).max(axis=1)
    source_low = pd.concat([low, close], axis=1).min(axis=1)
    source_close = (open_ + high + low + close) / 4

    candle_open = mat(source_open, cfg.open_length, cfg.open_type)
    candle_high = mat(source_high, cfg.high_length, cfg.high_type)
    candle_low = mat(source_low, cfg.low_length, cfg.low_type)
    candle_close = mat(source_close, cfg.close_length, cfg.close_type)

    ma1 = mat(hl2, cfg.ma_length, cfg.ma_type)

    ma1_ema3 = ema(ma1, 3)
    gradient_color = gradient_adv_dec_pro(
        ma1,
        ma1_ema3,
        cfg.step_n,
        cfg.neutral_color,
        cfg.bear_color,
        cfg.neutral_color,
        cfg.bull_color,
    )

    body_color = np.where(candle_open > candle_open.shift(1), "green", "red")

    result = pd.DataFrame(
        {
            "candle_open": candle_open,
            "candle_high": candle_high,
            "candle_low": candle_low,
            "candle_close": candle_close,
            "ma1": ma1,
            "gradient_color": gradient_color,
            "body_color": body_color,
            "ma_rising": rising(ma1, 2),
            "ma_falling": falling(ma1, 2),
            "high_cross_ma": crossover(high, ma1),
            "low_cross_ma": crossunder(low, ma1),
        },
        index=df.index,
    )

    return result
