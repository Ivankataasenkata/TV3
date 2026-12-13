"""
Python port of the Pine Script v6 indicator "Adaptive Market Profile" by
Julien_Eche.

Ports the COMPUTATION only -- adaptive-period selection, the sloped
regression channel, and the volume/touch activity profile across that
channel -- not the chart drawing. Pine's `line.new`/`label.new`/
`linefill.new` calls (colors, styles, extend.right) have no meaning outside
TradingView and are not translated; every visual-only input (colors, line
styles, show/hide toggles, `selectOnClosedBars` -- a TradingView execution-
timing concept, not a math one) is dropped from MarketProfileConfig for the
same reason. What's kept is everything that changes the NUMBERS: the
candidate-period search, the switch-threshold hysteresis, the deviation
multiplier, log-scale, the activity method, and the section/threshold
counts.

A note on `slope`'s sign: the Pine source numbers bar positions so they
INCREASE going backward in time (position=1 at the newest bar, position=
length at the oldest). That makes `slope` come out NEGATIVE during an
uptrend and positive during a downtrend -- backwards from the usual
convention, but self-consistent throughout the original script (every
formula that consumes `slope` was derived under the same convention). This
port preserves that convention internally (see `_regression_stats`) so the
channel numbers are numerically identical to what the indicator would draw;
`slope` is still exposed on the result for anyone who wants it, with this
caveat documented on the field itself.

Usage:
    import pandas as pd
    from indicators.market_profile import compute_market_profile, MarketProfileConfig

    df = pd.DataFrame({...})  # columns: high, low, close, volume (optional
                               # for "touches" mode); oldest row first, like
                               # every candle list elsewhere in this project.
    result = compute_market_profile(df)
    if result:
        result.effective_period, result.pearson
        result.channel.upper_end, result.channel.lower_end   # current band edges
        result.most_active                                   # top N active levels

    # To replicate the Pine script's period hysteresis across repeated calls
    # (e.g. once per new candle), keep the previously detected period
    # yourself and pass it back in:
    result = compute_market_profile(df, previous_period=result.detected_period)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import List, Optional

import numpy as np
import pandas as pd

# The Pine script's fixed candidate-period ladder (its own literal list of
# calculatePearson(close, N, ...) calls) -- not a range/step formula, so kept
# as an explicit list to match exactly.
DEFAULT_CANDIDATE_PERIODS: List[int] = [
    50, 60, 70, 80, 90, 100, 115, 130, 145, 160,
    180, 200, 220, 250, 280, 310, 340, 370, 400,
]


@dataclass
class MarketProfileConfig:
    # -- Trend channel --
    use_adaptive: bool = True
    manual_period: int = 200          # used when use_adaptive is False, or as
                                        # the fallback if no candidate has enough
                                        # bars yet
    candidate_periods: List[int] = field(default_factory=lambda: list(DEFAULT_CANDIDATE_PERIODS))
    switch_threshold: float = 0.015   # minimum Pearson improvement before the
                                        # adaptively-selected period is allowed
                                        # to change (hysteresis) -- see
                                        # `previous_period` on compute_market_profile
    dev_multiplier: float = 2.0
    use_log_scale: bool = False

    # -- Activity profile --
    activity_method: str = "distributed_volume"  # or "touches"
    max_profile_sections: int = 23
    adaptive_sections: bool = True     # section count ~= sqrt(effective_period),
                                        # capped at max_profile_sections
    min_activity_percent: float = 10.0  # a section below this % of the max-
                                          # activity section is never reported
                                          # as a "most active" level
    num_activity_lines: int = 2         # how many top sections to report as
                                          # most_active


@dataclass
class ProfileSection:
    index: int                 # 0 = lowest-price band, ascending from there
    price_low_start: float     # band's lower edge at the OLDEST bar in the window
    price_high_start: float
    price_low_end: float       # band's lower edge at the NEWEST bar (current)
    price_high_end: float
    activity: float
    activity_pct: float        # activity / max activity across all sections, 0..1
    is_most_active: bool


@dataclass
class ActiveLevel:
    section_index: int
    activity: float
    activity_pct: float
    price_start: float         # this level's price at the oldest bar in the window
    price_end: float           # this level's price at the newest bar -- the number
                                # that matters for reading it as a live support/
                                # resistance level right now
    slope_per_bar: float       # (price_end - price_start) / (effective_period - 1);
                                # extend price_end forward by this per bar for a
                                # naive linear projection (exact only if
                                # use_log_scale is False -- see slope_per_bar_adjusted)
    slope_per_bar_adjusted: float  # same, in adjusted (log, if enabled) price space --
                                     # use this one for a log-scale-correct projection


@dataclass
class RegressionChannel:
    upper_start: float
    upper_end: float
    lower_start: float
    lower_end: float
    regression_start: float    # the unshifted regression line itself (Pine's
    regression_end: float      # optional "show regression line" overlay)


@dataclass
class MarketProfileResult:
    selected_via: str          # "auto" or "manual"
    detected_period: Optional[int]   # the adaptively-selected period this call
                                       # would choose fresh (ignoring hysteresis) --
                                       # feed back in as `previous_period` next call
                                       # to replicate the Pine script's hysteresis
    requested_period: int      # what was actually used to size the window
                                 # (= detected_period, or the previous_period held
                                 # over by hysteresis, or manual_period)
    effective_period: int      # min(bars available, requested_period)
    pearson: float             # |r| for the effective_period window actually used
    slope: float                # see the module docstring's note on sign convention
    deviation: float
    channel: RegressionChannel
    oldest_index: int          # 0-based row index into the input df where the window starts
    newest_index: int          # = len(df) - 1
    candidate_scores: dict     # {period: pearson}, for every candidate with enough
                                 # bars -- why this period was (or wasn't) picked
    section_count: int
    sections: List[ProfileSection]
    most_active: List[ActiveLevel]   # ordered by activity, descending


def format_number(value: float) -> str:
    """K/M-suffixed formatting, matching the Pine script's formatNumber()."""
    magnitude = abs(value)
    if magnitude >= 1_000_000:
        return f"{value / 1_000_000:.2f}M"
    if magnitude >= 1_000:
        return f"{value / 1_000:.2f}K"
    return f"{value:.2f}"


def _adjust(values: np.ndarray, use_log_scale: bool) -> np.ndarray:
    if not use_log_scale:
        return values
    # math.max(price, syminfo.mintick) in the source guards log(0)/log(negative);
    # syminfo.mintick isn't meaningful outside TradingView, so a tiny fixed
    # floor stands in for it.
    return np.log(np.maximum(values, 1e-12))


def _unadjust(value, use_log_scale: bool):
    return np.exp(value) if use_log_scale else value


def _pearson_abs(y: np.ndarray) -> Optional[float]:
    """Absolute Pearson correlation between `y` (chronological order) and a
    plain ascending index. Correlation is invariant to any affine transform
    of the index (including order-reversal), so this is deliberately NOT the
    same position-numbering the Pine source uses internally for `x` -- it
    doesn't need to be. This one function stands in for the Pine source's
    two separate Pearson computations (calculatePearson, used for the
    candidate-period search, and the second correlation inside
    calculateDeviation, used for the chosen period's reported figure) --
    proven mathematically identical for the same window, since the fitted
    regression line the second one correlates against is itself a linear
    function of position.
    """
    n = len(y)
    if n < 2:
        return None
    x = np.arange(n, dtype=float)
    sum_x, sum_y = x.sum(), y.sum()
    sum_xx, sum_yy, sum_xy = (x * x).sum(), (y * y).sum(), (x * y).sum()
    denom = (n * sum_xx - sum_x * sum_x) * (n * sum_yy - sum_y * sum_y)
    if denom <= 0:
        return 0.0
    numerator = n * sum_xy - sum_x * sum_y
    return float(abs(numerator / np.sqrt(denom)))


def _regression_stats(y_chrono: np.ndarray):
    """y_chrono: adjusted-price window, oldest bar first, newest last.

    Returns (slope, intercept, average, deviation), all in adjusted-price
    space, using the Pine source's own bar-numbering convention (see the
    module docstring): `intercept` is the fitted value at the NEWEST bar,
    and `intercept + slope * (length - 1)` is the fitted value at the
    OLDEST bar -- verified against the source's own startPrice/endPrice and
    regressionAverage formulas, not an independent re-derivation.
    """
    n = len(y_chrono)
    if n < 2:
        return None
    # Pine's `position` (x = offset + 1, offset counting back from the
    # newest bar) translated to chronological (oldest-first) order:
    # position[0] (oldest) = n, position[n-1] (newest) = 1.
    position = np.arange(n, 0, -1, dtype=float)
    sum_x, sum_y = position.sum(), y_chrono.sum()
    sum_xx, sum_xy = (position * position).sum(), (position * y_chrono).sum()
    denom = n * sum_xx - sum_x * sum_x
    slope = (n * sum_xy - sum_x * sum_y) / denom if denom != 0 else 0.0
    average = sum_y / n
    intercept = average - slope * sum_x / n + slope  # = fitted value at position 1 (newest)

    # Fitted value per bar, in the SAME chronological order as y_chrono --
    # offset (Pine's, 0 at newest) = n - 1 - j for chronological index j.
    offsets_chrono = (n - 1) - np.arange(n)
    fitted_chrono = intercept + slope * offsets_chrono

    residual = y_chrono - fitted_chrono
    deviation = float(np.sqrt((residual * residual).sum() / max(n - 1, 1)))

    return slope, intercept, average, deviation


def _select_adaptive_period(close_adj: np.ndarray, candidate_periods: List[int],
                             switch_threshold: float, previous_period: Optional[int]):
    """Mirrors the source's selectionBar block: score every candidate period
    that has enough bars, pick the best by |Pearson|, then only actually
    switch away from `previous_period` if the new best clears it by
    `switch_threshold` (or `previous_period` is None / wasn't itself a
    scoreable candidate this call).
    """
    n = len(close_adj)
    scores = {}
    for period in candidate_periods:
        if n >= period:
            r = _pearson_abs(close_adj[-period:])
            if r is not None:
                scores[period] = r
    if not scores:
        return None, scores

    best_period = max(scores, key=scores.get)
    best_score = scores[best_period]

    if previous_period is None or previous_period not in scores:
        return best_period, scores

    current_score = scores[previous_period]
    should_switch = (best_period == previous_period) or (best_score >= current_score + switch_threshold)
    return (best_period if should_switch else previous_period), scores


def compute_market_profile(
    df: pd.DataFrame,
    config: Optional[MarketProfileConfig] = None,
    previous_period: Optional[int] = None,
) -> Optional[MarketProfileResult]:
    """df: columns 'high', 'low', 'close' (and 'volume' for
    activity_method="distributed_volume"), oldest row first -- same
    convention as every candle list elsewhere in this project.

    previous_period: pass back in a prior call's `detected_period` to
    replicate the source's switch-threshold hysteresis across repeated
    calls (e.g. once per newly-closed candle). Omit for a one-shot reading,
    which always picks the single best-scoring candidate outright.

    Returns None if there's not enough data for even a 2-bar window.
    """
    cfg = config or MarketProfileConfig()
    n = len(df)
    if n < 2:
        return None

    high = df["high"].to_numpy(dtype=float)
    low = df["low"].to_numpy(dtype=float)
    close = df["close"].to_numpy(dtype=float)
    volume = df["volume"].to_numpy(dtype=float) if "volume" in df.columns else np.zeros(n)

    close_adj = _adjust(close, cfg.use_log_scale)
    high_adj = _adjust(high, cfg.use_log_scale)
    low_adj = _adjust(low, cfg.use_log_scale)

    if cfg.use_adaptive:
        detected_period, candidate_scores = _select_adaptive_period(
            close_adj, cfg.candidate_periods, cfg.switch_threshold, previous_period)
        requested_period = detected_period if detected_period is not None else cfg.manual_period
        selected_via = "auto"
    else:
        detected_period, candidate_scores = None, {}
        requested_period = cfg.manual_period
        selected_via = "manual"

    effective_period = min(n, requested_period)
    if effective_period < 2:
        return None

    oldest_index = n - effective_period
    newest_index = n - 1

    window_close_adj = close_adj[oldest_index:]
    window_high_adj = high_adj[oldest_index:]
    window_low_adj = low_adj[oldest_index:]
    window_volume = volume[oldest_index:]

    stats = _regression_stats(window_close_adj)
    if stats is None:
        return None
    slope, intercept, _average, deviation = stats
    pearson = _pearson_abs(window_close_adj) or 0.0

    end_price_adj = intercept                                  # newest bar
    start_price_adj = intercept + slope * (effective_period - 1)  # oldest bar
    dev = cfg.dev_multiplier * deviation

    upper_start_adj, upper_end_adj = start_price_adj + dev, end_price_adj + dev
    lower_start_adj, lower_end_adj = start_price_adj - dev, end_price_adj - dev

    channel = RegressionChannel(
        upper_start=float(_unadjust(upper_start_adj, cfg.use_log_scale)),
        upper_end=float(_unadjust(upper_end_adj, cfg.use_log_scale)),
        lower_start=float(_unadjust(lower_start_adj, cfg.use_log_scale)),
        lower_end=float(_unadjust(lower_end_adj, cfg.use_log_scale)),
        regression_start=float(_unadjust(start_price_adj, cfg.use_log_scale)),
        regression_end=float(_unadjust(end_price_adj, cfg.use_log_scale)),
    )

    # -- Activity / profile sections --
    if cfg.adaptive_sections:
        automatic_section_count = max(2, round(np.sqrt(effective_period)))
        section_count = min(cfg.max_profile_sections, automatic_section_count)
    else:
        section_count = cfg.max_profile_sections
    section_count = max(2, section_count)

    time_steps = max(effective_period - 1, 1)
    t = np.arange(effective_period, dtype=float) / time_steps  # 0 at oldest, 1 at newest
    band_range_start = upper_start_adj - lower_start_adj
    band_range_end = upper_end_adj - lower_end_adj
    touches_mode = cfg.activity_method == "touches"
    candle_range_adj = window_high_adj - window_low_adj
    has_range = candle_range_adj > 0

    raw_sections = []
    for k in range(section_count):
        band_low_start = lower_start_adj + band_range_start * (k / section_count)
        band_high_start = lower_start_adj + band_range_start * ((k + 1) / section_count)
        band_low_end = lower_end_adj + band_range_end * (k / section_count)
        band_high_end = lower_end_adj + band_range_end * ((k + 1) / section_count)

        band_low_t = band_low_start + (band_low_end - band_low_start) * t
        band_high_t = band_high_start + (band_high_end - band_high_start) * t

        overlaps = (window_low_adj <= band_high_t) & (window_high_adj >= band_low_t)

        if touches_mode:
            activity = float(overlaps.sum())
        else:
            overlap_size = np.clip(
                np.minimum(window_high_adj, band_high_t) - np.maximum(window_low_adj, band_low_t),
                0.0, None)
            contribution = np.zeros(effective_period)
            ranged_mask = has_range & overlaps
            contribution[ranged_mask] = (
                window_volume[ranged_mask] * overlap_size[ranged_mask] / candle_range_adj[ranged_mask])
            doji_mask = ~has_range
            is_last_band = k == section_count - 1
            if is_last_band:
                point_inside = (window_low_adj >= band_low_t) & (window_low_adj <= band_high_t)
            else:
                point_inside = (window_low_adj >= band_low_t) & (window_low_adj < band_high_t)
            credit_mask = doji_mask & point_inside
            contribution[credit_mask] = window_volume[credit_mask]
            activity = float(contribution.sum())

        raw_sections.append({
            "index": k, "activity": activity,
            "low_start": band_low_start, "high_start": band_high_start,
            "low_end": band_low_end, "high_end": band_high_end,
        })

    max_activity = max((s["activity"] for s in raw_sections), default=0.0)
    min_activity = max_activity * cfg.min_activity_percent / 100.0

    sections: List[ProfileSection] = []
    ranked = sorted(raw_sections, key=lambda s: s["activity"], reverse=True)
    most_active_indices = {
        s["index"] for s in ranked[:cfg.num_activity_lines] if max_activity > 0 and s["activity"] >= min_activity
    }

    for s in raw_sections:
        pct = (s["activity"] / max_activity) if max_activity > 0 else 0.0
        sections.append(ProfileSection(
            index=s["index"],
            price_low_start=float(_unadjust(s["low_start"], cfg.use_log_scale)),
            price_high_start=float(_unadjust(s["high_start"], cfg.use_log_scale)),
            price_low_end=float(_unadjust(s["low_end"], cfg.use_log_scale)),
            price_high_end=float(_unadjust(s["high_end"], cfg.use_log_scale)),
            activity=s["activity"], activity_pct=pct,
            is_most_active=s["index"] in most_active_indices,
        ))

    most_active: List[ActiveLevel] = []
    for s in ranked[:cfg.num_activity_lines]:
        if max_activity <= 0 or s["activity"] < min_activity:
            break  # ranked is already descending, so nothing further qualifies either
        center_start_adj = (s["low_start"] + s["high_start"]) / 2
        center_end_adj = (s["low_end"] + s["high_end"]) / 2
        pct = float(s["activity"] / max_activity)
        price_start = float(_unadjust(center_start_adj, cfg.use_log_scale))
        price_end = float(_unadjust(center_end_adj, cfg.use_log_scale))
        most_active.append(ActiveLevel(
            section_index=s["index"], activity=float(s["activity"]), activity_pct=pct,
            price_start=price_start, price_end=price_end,
            slope_per_bar=(price_end - price_start) / time_steps,
            slope_per_bar_adjusted=float((center_end_adj - center_start_adj) / time_steps),
        ))

    return MarketProfileResult(
        selected_via=selected_via,
        detected_period=detected_period,
        requested_period=requested_period,
        effective_period=effective_period,
        pearson=pearson,
        slope=float(slope),
        deviation=float(deviation),
        channel=channel,
        oldest_index=int(oldest_index),
        newest_index=int(newest_index),
        candidate_scores=candidate_scores,
        section_count=section_count,
        sections=sections,
        most_active=most_active,
    )
