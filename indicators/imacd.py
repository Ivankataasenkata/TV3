"""
Python port of the Pine Script (v3) indicator "Impulse MACD [LazyBear]"
(shorttitle IMACD_LB), transcribed from the user's screenshot of the
TradingView source (2026-11-26):

    lengthMA = input(34)
    lengthSignal = input(9)
    calc_smma(src, len) =>
        smma = na(smma[1]) ? sma(src, len) : (smma[1] * (len - 1) + src) / len
    calc_zlema(src, length) =>
        ema1 = ema(src, length)
        ema2 = ema(ema1, length)
        ema1 + (ema1 - ema2)
    src = hlc3
    hi = calc_smma(high, lengthMA)
    lo = calc_smma(low, lengthMA)
    mi = calc_zlema(src, lengthMA)
    md = mi > hi ? mi - hi : mi < lo ? mi - lo : 0
    sb = sma(md, lengthSignal)
    sh = md - sb
    mdc = src > mi ? (src > hi ? lime : green) : (src < lo ? red : orange)

Pine's `ema` is seeded with `sma(src, length)` on the first bar where that
exists and runs alpha = 2/(length+1) from there; `calc_smma` is the same
recursion with alpha = 1/length. Both are reproduced with explicit loops
so the series match TradingView bar for bar (pandas' ewm would seed
differently).

Usage:
    from indicators.imacd import compute_imacd
    r = compute_imacd(df)            # columns: high, low, close
    r["md"], r["sb"], r["sh"], r["color"]   # color: lime/green/red/orange/None
"""

from __future__ import annotations

import numpy as np
import pandas as pd


def _seeded_recursive(x: pd.Series, length: int, alpha: float) -> pd.Series:
    """Pine-style recursive average: first value = sma(x, length) at the
    first bar where the full window is available, then
    out = alpha * x + (1 - alpha) * out_prev."""
    v = x.to_numpy(dtype=float)
    seed = x.rolling(length, min_periods=length).mean().to_numpy(dtype=float)
    out = np.full(len(v), np.nan)
    prev = np.nan
    for i in range(len(v)):
        if np.isnan(prev):
            if not np.isnan(seed[i]):
                prev = seed[i]
                out[i] = prev
            continue
        if np.isnan(v[i]):
            out[i] = prev
            continue
        prev = alpha * v[i] + (1.0 - alpha) * prev
        out[i] = prev
    return pd.Series(out, index=x.index)


def pine_ema(x: pd.Series, length: int) -> pd.Series:
    return _seeded_recursive(x, length, 2.0 / (length + 1))


def pine_smma(x: pd.Series, length: int) -> pd.Series:
    return _seeded_recursive(x, length, 1.0 / length)


def compute_imacd(df: pd.DataFrame, length_ma: int = 34, length_signal: int = 9) -> pd.DataFrame:
    high = df["high"].astype(float)
    low = df["low"].astype(float)
    close = df["close"].astype(float)
    src = (high + low + close) / 3.0          # hlc3

    hi = pine_smma(high, length_ma)
    lo = pine_smma(low, length_ma)
    ema1 = pine_ema(src, length_ma)
    ema2 = pine_ema(ema1, length_ma)
    mi = ema1 + (ema1 - ema2)                 # ZLEMA

    md = pd.Series(np.where(mi > hi, mi - hi, np.where(mi < lo, mi - lo, 0.0)), index=df.index)
    md[mi.isna() | hi.isna() | lo.isna()] = np.nan
    sb = md.rolling(length_signal, min_periods=length_signal).mean()
    sh = md - sb

    color = np.where(src > mi, np.where(src > hi, "lime", "green"),
                     np.where(src < lo, "red", "orange")).astype(object)
    color[md.isna().to_numpy()] = None

    return pd.DataFrame({"hi": hi, "lo": lo, "mi": mi, "md": md, "sb": sb, "sh": sh,
                         "color": color}, index=df.index)
