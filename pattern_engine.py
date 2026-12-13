"""
Chart-pattern engine, extracted VERBATIM from smart_app_2.py (2026-11-26)
so TV2 can show the same live pattern overlays without importing the whole
app. Detection math is byte-for-byte smart_app_2's (find_pivots ..
detect_pattern, lines 13585-14154 there); see that file for the full
rationale comments. Two deliberate differences:

  * pattern_trigger() is bias-aware: smart_app_2 is long-only, so its
    _pattern_trigger() always returns the UPPER line for lines/flag
    patterns. TV2 shows bearish setups too, and a bear pattern breaks out
    DOWN through its lower boundary, so that's its trigger here.
  * PATTERN_RELIABILITY_TIER gains the bear-side names, mirrored onto the
    same tiers as their bull counterparts (smart_app_2 only tiered bull
    names). Display-only, like everything else here.
"""

PATTERN_PIVOT_RADIUS = 2
PATTERN_MIN_PIVOTS = 3

PATTERN_RELIABILITY_TIER = {
    "Double Bottom": 3, "Triple Bottom": 3, "Inverse Head and Shoulders": 3,
    "Bull Flag": 2, "Bull Pennant": 2, "Ascending Triangle": 2,
    "Falling Wedge": 2, "Bullish Rectangle": 2, "Ascending Channel": 2,
    "Cup and Handle": 2,
    "Symmetrical Triangle": 1, "Rounding Bottom (Cup)": 1, "Broadening Bottom": 1,
    # bear-side mirrors (TV2 addition)
    "Double Top": 3, "Triple Top": 3, "Head and Shoulders": 3,
    "Bear Flag": 2, "Bear Pennant": 2, "Descending Triangle": 2,
    "Rising Wedge": 2, "Bearish Rectangle": 2, "Descending Channel": 2,
    "Rounding Top": 1, "Broadening Top": 1,
}


def find_pivots(candles, radius):
    highs, lows = [], []
    for i in range(radius, len(candles) - radius):
        h, l = candles[i]["h"], candles[i]["l"]
        is_high = is_low = True
        for k in range(i - radius, i + radius + 1):
            if k == i:
                continue
            if candles[k]["h"] > h:
                is_high = False
            if candles[k]["l"] < l:
                is_low = False
        if is_high:
            highs.append({"i": i, "v": h})
        if is_low:
            lows.append({"i": i, "v": l})
    if len(highs) < PATTERN_MIN_PIVOTS or len(lows) < PATTERN_MIN_PIVOTS:
        return [], []
    return highs, lows


def linreg(points):
    n = len(points)
    if n < 2:
        return None
    mx = sum(p["i"] for p in points) / n
    my = sum(p["v"] for p in points) / n
    num = sum((p["i"] - mx) * (p["v"] - my) for p in points)
    den = sum((p["i"] - mx) ** 2 for p in points)
    slope = num / den if den else 0
    intercept = my - slope * mx
    ss_tot = sum((p["v"] - my) ** 2 for p in points)
    ss_res = sum((p["v"] - (slope * p["i"] + intercept)) ** 2 for p in points)
    r2 = 1 - ss_res / ss_tot if ss_tot else 1
    return {"slope": slope, "intercept": intercept, "r2": r2, "atIndex": lambda i: slope * i + intercept}


def quad_fit(candles):
    pts = [{"i": i, "v": c["c"]} for i, c in enumerate(candles)]
    n = len(pts)
    if n < 6:
        return None
    sx = sx2 = sx3 = sx4 = sy = sxy = sx2y = 0
    for p in pts:
        x, y = p["i"], p["v"]
        x2 = x * x
        sx += x; sx2 += x2; sx3 += x2 * x; sx4 += x2 * x2
        sy += y; sxy += x * y; sx2y += x2 * y
    A = [[n, sx, sx2], [sx, sx2, sx3], [sx2, sx3, sx4]]
    B = [sy, sxy, sx2y]

    def det3(m):
        return (m[0][0] * (m[1][1] * m[2][2] - m[1][2] * m[2][1])
                - m[0][1] * (m[1][0] * m[2][2] - m[1][2] * m[2][0])
                + m[0][2] * (m[1][0] * m[2][1] - m[1][1] * m[2][0]))

    D = det3(A)
    if not D:
        return None

    def with_col(col, vec):
        return [[vec[ri] if ci == col else val for ci, val in enumerate(row)] for ri, row in enumerate(A)]

    c = det3(with_col(0, B)) / D
    b = det3(with_col(1, B)) / D
    a = det3(with_col(2, B)) / D
    mean = sy / n
    ss_tot = sum((p["v"] - mean) ** 2 for p in pts)
    ss_res = sum((p["v"] - (a * p["i"] ** 2 + b * p["i"] + c)) ** 2 for p in pts)
    r2 = 1 - ss_res / ss_tot if ss_tot else 1
    return {"a": a, "b": b, "c": c, "r2": r2, "at": lambda x: a * x * x + b * x + c}


def _triangle_pattern(name, bias, h_reg, l_reg, n):
    height = abs(h_reg["atIndex"](0) - l_reg["atIndex"](0))
    breakout_price = h_reg["atIndex"](n - 1) if bias == "bull" else l_reg["atIndex"](n - 1)
    return {
        "name": name, "bias": bias, "type": "lines", "upper": h_reg, "lower": l_reg, "fromIndex": 0,
        "target": breakout_price + height if bias == "bull" else breakout_price - height,
    }


def detect_triangle_or_wedge(candles, avg_price):
    n = len(candles)
    highs, lows = find_pivots(candles, PATTERN_PIVOT_RADIUS)
    if len(highs) < 2 or len(lows) < 2:
        return None
    h_reg = linreg([{"i": p["i"], "v": p["v"]} for p in highs])
    l_reg = linreg([{"i": p["i"], "v": p["v"]} for p in lows])
    if not h_reg or not l_reg or h_reg["r2"] < 0.5 or l_reg["r2"] < 0.5:
        return None
    h_drift = (h_reg["slope"] * (n - 1)) / avg_price
    l_drift = (l_reg["slope"] * (n - 1)) / avg_price
    start_width = abs(h_reg["atIndex"](0) - l_reg["atIndex"](0))
    end_width = abs(h_reg["atIndex"](n - 1) - l_reg["atIndex"](n - 1))
    if not (start_width > 0 and end_width < start_width * 0.75):
        return None

    flat = lambda v: abs(v) < 0.003
    rising = lambda v: v > 0.006
    falling = lambda v: v < -0.006

    if flat(h_drift) and rising(l_drift):
        return _triangle_pattern("Ascending Triangle", "bull", h_reg, l_reg, n)
    if flat(l_drift) and falling(h_drift):
        return _triangle_pattern("Descending Triangle", "bear", h_reg, l_reg, n)
    if rising(h_drift) and rising(l_drift):
        return _triangle_pattern("Rising Wedge", "bear", h_reg, l_reg, n)
    if falling(h_drift) and falling(l_drift):
        return _triangle_pattern("Falling Wedge", "bull", h_reg, l_reg, n)
    if falling(h_drift) and rising(l_drift):
        trend = linreg([{"i": i, "v": c["c"]} for i, c in enumerate(candles)])
        bias = "bull" if trend and trend["slope"] >= 0 else "bear"
        return _triangle_pattern("Symmetrical Triangle", bias, h_reg, l_reg, n)
    return None


def detect_rectangle(candles, avg_price):
    n = len(candles)
    highs, lows = find_pivots(candles, PATTERN_PIVOT_RADIUS)
    if len(highs) < 2 or len(lows) < 2:
        return None
    h_reg = linreg([{"i": p["i"], "v": p["v"]} for p in highs])
    l_reg = linreg([{"i": p["i"], "v": p["v"]} for p in lows])
    if not h_reg or not l_reg or h_reg["r2"] < 0.4 or l_reg["r2"] < 0.4:
        return None

    h_drift = (h_reg["slope"] * (n - 1)) / avg_price
    l_drift = (l_reg["slope"] * (n - 1)) / avg_price
    flat = lambda v: abs(v) < 0.003
    if not (flat(h_drift) and flat(l_drift)):
        return None

    start_width = abs(h_reg["atIndex"](0) - l_reg["atIndex"](0))
    end_width = abs(h_reg["atIndex"](n - 1) - l_reg["atIndex"](n - 1))
    if not (start_width > 0 and abs(end_width - start_width) / start_width < 0.35):
        return None

    trend = linreg([{"i": i, "v": c["c"]} for i, c in enumerate(candles)])
    bias = "bull" if trend and trend["slope"] >= 0 else "bear"
    return _triangle_pattern("Bullish Rectangle" if bias == "bull" else "Bearish Rectangle", bias, h_reg, l_reg, n)


def detect_channel(candles, avg_price):
    n = len(candles)
    highs, lows = find_pivots(candles, PATTERN_PIVOT_RADIUS)
    if len(highs) < 2 or len(lows) < 2:
        return None
    h_reg = linreg([{"i": p["i"], "v": p["v"]} for p in highs])
    l_reg = linreg([{"i": p["i"], "v": p["v"]} for p in lows])
    if not h_reg or not l_reg or h_reg["r2"] < 0.5 or l_reg["r2"] < 0.5:
        return None

    h_drift = (h_reg["slope"] * (n - 1)) / avg_price
    l_drift = (l_reg["slope"] * (n - 1)) / avg_price
    start_width = abs(h_reg["atIndex"](0) - l_reg["atIndex"](0))
    end_width = abs(h_reg["atIndex"](n - 1) - l_reg["atIndex"](n - 1))
    if not (start_width > 0 and abs(end_width - start_width) / start_width < 0.35):
        return None
    if abs(h_drift - l_drift) >= 0.01 or abs(h_drift) <= 0.006:
        return None

    bias = "bull" if h_drift > 0 else "bear"
    return _triangle_pattern("Ascending Channel" if bias == "bull" else "Descending Channel", bias, h_reg, l_reg, n)


def detect_broadening(candles, avg_price):
    n = len(candles)
    highs, lows = find_pivots(candles, PATTERN_PIVOT_RADIUS)
    if len(highs) < 2 or len(lows) < 2:
        return None
    h_reg = linreg([{"i": p["i"], "v": p["v"]} for p in highs])
    l_reg = linreg([{"i": p["i"], "v": p["v"]} for p in lows])
    if not h_reg or not l_reg or h_reg["r2"] < 0.5 or l_reg["r2"] < 0.5:
        return None

    h_drift = (h_reg["slope"] * (n - 1)) / avg_price
    l_drift = (l_reg["slope"] * (n - 1)) / avg_price
    start_width = abs(h_reg["atIndex"](0) - l_reg["atIndex"](0))
    end_width = abs(h_reg["atIndex"](n - 1) - l_reg["atIndex"](n - 1))
    if not (start_width > 0 and end_width > start_width * 1.25):
        return None
    if not (h_drift > 0.006 and l_drift < -0.006):
        return None

    trend = linreg([{"i": i, "v": c["c"]} for i, c in enumerate(candles)])
    trend_up = bool(trend and trend["slope"] >= 0)
    bias = "bear" if trend_up else "bull"
    return _triangle_pattern("Broadening Top" if bias == "bear" else "Broadening Bottom", bias, h_reg, l_reg, n)


def detect_double_top_bottom(candles, avg_price):
    highs, lows = find_pivots(candles, PATTERN_PIVOT_RADIUS)
    tol = 0.006
    range_hi = max(c["h"] for c in candles)
    range_lo = min(c["l"] for c in candles)
    rng = (range_hi - range_lo) or avg_price * 0.02 or 1
    NEAR_EXTREME = 0.2
    MIN_DIP_FRAC = 0.25

    for a in range(len(highs) - 1):
        for b in range(a + 1, len(highs)):
            h1, h2 = highs[a], highs[b]
            if h2["i"] - h1["i"] < 3 or abs(h1["v"] - h2["v"]) / avg_price > tol:
                continue
            if (range_hi - h1["v"]) / rng > NEAR_EXTREME or (range_hi - h2["v"]) / rng > NEAR_EXTREME:
                continue
            between = [l for l in lows if h1["i"] < l["i"] < h2["i"]]
            if not between:
                continue
            trough = min(between, key=lambda l: l["v"])
            if (min(h1["v"], h2["v"]) - trough["v"]) / rng < MIN_DIP_FRAC:
                continue
            height = max(h1["v"], h2["v"]) - trough["v"]
            return {"name": "Double Top", "bias": "bear", "type": "neckline", "points": [h1, h2, trough],
                    "necklinePrice": trough["v"], "target": trough["v"] - height}
    for a in range(len(lows) - 1):
        for b in range(a + 1, len(lows)):
            l1, l2 = lows[a], lows[b]
            if l2["i"] - l1["i"] < 3 or abs(l1["v"] - l2["v"]) / avg_price > tol:
                continue
            if (l1["v"] - range_lo) / rng > NEAR_EXTREME or (l2["v"] - range_lo) / rng > NEAR_EXTREME:
                continue
            between = [h for h in highs if l1["i"] < h["i"] < l2["i"]]
            if not between:
                continue
            peak = max(between, key=lambda h: h["v"])
            if (peak["v"] - max(l1["v"], l2["v"])) / rng < MIN_DIP_FRAC:
                continue
            height = peak["v"] - min(l1["v"], l2["v"])
            return {"name": "Double Bottom", "bias": "bull", "type": "neckline", "points": [l1, l2, peak],
                    "necklinePrice": peak["v"], "target": peak["v"] + height}
    return None


def detect_triple_top_bottom(candles, avg_price):
    highs, lows = find_pivots(candles, PATTERN_PIVOT_RADIUS)
    tol = 0.008
    range_hi = max(c["h"] for c in candles)
    range_lo = min(c["l"] for c in candles)
    rng = (range_hi - range_lo) or avg_price * 0.02 or 1
    NEAR_EXTREME = 0.2
    MIN_DIP_FRAC = 0.2

    for a in range(len(highs) - 2):
        for b in range(a + 1, len(highs) - 1):
            for c in range(b + 1, len(highs)):
                h1, h2, h3 = highs[a], highs[b], highs[c]
                vals = [h1["v"], h2["v"], h3["v"]]
                max_v, min_v = max(vals), min(vals)
                if (max_v - min_v) / avg_price > tol:
                    continue
                if (range_hi - max_v) / rng > NEAR_EXTREME:
                    continue
                b1 = [l for l in lows if h1["i"] < l["i"] < h2["i"]]
                b2 = [l for l in lows if h2["i"] < l["i"] < h3["i"]]
                if not b1 or not b2:
                    continue
                t1 = min(b1, key=lambda l: l["v"])
                t2 = min(b2, key=lambda l: l["v"])
                neckline_price = min(t1["v"], t2["v"])
                if (min_v - neckline_price) / rng < MIN_DIP_FRAC:
                    continue
                height = max_v - neckline_price
                return {"name": "Triple Top", "bias": "bear", "type": "neckline", "points": [h1, h2, h3, t1, t2],
                        "necklinePrice": neckline_price, "target": neckline_price - height}
    for a in range(len(lows) - 2):
        for b in range(a + 1, len(lows) - 1):
            for c in range(b + 1, len(lows)):
                l1, l2, l3 = lows[a], lows[b], lows[c]
                vals = [l1["v"], l2["v"], l3["v"]]
                max_v, min_v = max(vals), min(vals)
                if (max_v - min_v) / avg_price > tol:
                    continue
                if (min_v - range_lo) / rng > NEAR_EXTREME:
                    continue
                b1 = [h for h in highs if l1["i"] < h["i"] < l2["i"]]
                b2 = [h for h in highs if l2["i"] < h["i"] < l3["i"]]
                if not b1 or not b2:
                    continue
                p1 = max(b1, key=lambda h: h["v"])
                p2 = max(b2, key=lambda h: h["v"])
                neckline_price = max(p1["v"], p2["v"])
                if (neckline_price - max_v) / rng < MIN_DIP_FRAC:
                    continue
                height = neckline_price - min_v
                return {"name": "Triple Bottom", "bias": "bull", "type": "neckline", "points": [l1, l2, l3, p1, p2],
                        "necklinePrice": neckline_price, "target": neckline_price + height}
    return None


def detect_head_and_shoulders(candles, avg_price):
    highs, lows = find_pivots(candles, PATTERN_PIVOT_RADIUS)
    shoulder_tol = 0.02
    range_hi = max(c["h"] for c in candles)
    range_lo = min(c["l"] for c in candles)
    rng = (range_hi - range_lo) or avg_price * 0.02 or 1
    MIN_HEAD_FRAC = 0.15
    MIN_NECK_FRAC = 0.2

    for a in range(len(highs) - 2):
        for b in range(a + 1, len(highs) - 1):
            for c in range(b + 1, len(highs)):
                left, head, right = highs[a], highs[b], highs[c]
                if head["v"] <= left["v"] or head["v"] <= right["v"]:
                    continue
                if abs(left["v"] - right["v"]) / avg_price > shoulder_tol:
                    continue
                if (head["v"] - max(left["v"], right["v"])) / rng < MIN_HEAD_FRAC:
                    continue
                between1 = [l for l in lows if left["i"] < l["i"] < head["i"]]
                between2 = [l for l in lows if head["i"] < l["i"] < right["i"]]
                if not between1 or not between2:
                    continue
                t1 = min(between1, key=lambda l: l["v"])
                t2 = min(between2, key=lambda l: l["v"])
                neckline_price = (t1["v"] + t2["v"]) / 2
                height = head["v"] - neckline_price
                if height / rng < MIN_NECK_FRAC:
                    continue
                return {"name": "Head and Shoulders", "bias": "bear", "type": "neckline",
                        "points": [left, head, right, t1, t2], "necklinePrice": neckline_price,
                        "target": neckline_price - height}
    for a in range(len(lows) - 2):
        for b in range(a + 1, len(lows) - 1):
            for c in range(b + 1, len(lows)):
                left, head, right = lows[a], lows[b], lows[c]
                if head["v"] >= left["v"] or head["v"] >= right["v"]:
                    continue
                if abs(left["v"] - right["v"]) / avg_price > shoulder_tol:
                    continue
                if (min(left["v"], right["v"]) - head["v"]) / rng < MIN_HEAD_FRAC:
                    continue
                between1 = [h for h in highs if left["i"] < h["i"] < head["i"]]
                between2 = [h for h in highs if head["i"] < h["i"] < right["i"]]
                if not between1 or not between2:
                    continue
                p1 = max(between1, key=lambda h: h["v"])
                p2 = max(between2, key=lambda h: h["v"])
                neckline_price = (p1["v"] + p2["v"]) / 2
                height = neckline_price - head["v"]
                if height / rng < MIN_NECK_FRAC:
                    continue
                return {"name": "Inverse Head and Shoulders", "bias": "bull", "type": "neckline",
                        "points": [left, head, right, p1, p2], "necklinePrice": neckline_price,
                        "target": neckline_price + height}
    return None


def detect_flag(candles, avg_price):
    n = len(candles)
    pole_end = n // 3
    if pole_end < 3:
        return None
    pole_change_pct = (candles[pole_end]["c"] - candles[0]["o"]) / avg_price
    flag_candles = candles[pole_end:]
    if len(flag_candles) < 5:
        return None
    highs, lows = find_pivots(flag_candles, PATTERN_PIVOT_RADIUS)
    if len(highs) < 2 or len(lows) < 2:
        return None
    h_reg = linreg([{"i": p["i"], "v": p["v"]} for p in highs])
    l_reg = linreg([{"i": p["i"], "v": p["v"]} for p in lows])
    if not h_reg or not l_reg:
        return None
    flag_len = len(flag_candles) - 1
    h_drift = (h_reg["slope"] * flag_len) / avg_price
    l_drift = (l_reg["slope"] * flag_len) / avg_price
    parallel = abs(h_drift - l_drift) < 0.01
    start_width = abs(h_reg["atIndex"](0) - l_reg["atIndex"](0))
    end_width = abs(h_reg["atIndex"](flag_len) - l_reg["atIndex"](flag_len))
    converging = start_width > 0 and end_width < start_width * 0.7

    def shift(reg):
        slope = reg["slope"]
        intercept = reg["intercept"] - slope * pole_end
        return {"slope": slope, "intercept": intercept, "atIndex": lambda i, slope=slope, intercept=intercept: slope * i + intercept}

    channel_ok = parallel or converging
    is_pennant = converging and not parallel

    if pole_change_pct > 0.04 and channel_ok and h_drift <= 0.01:
        return {"name": "Bull Pennant" if is_pennant else "Bull Flag", "bias": "bull", "type": "flag",
                "poleStart": 0, "poleEnd": pole_end, "upper": shift(h_reg), "lower": shift(l_reg),
                "target": candles[pole_end]["c"] + abs(candles[pole_end]["c"] - candles[0]["o"])}
    if pole_change_pct < -0.04 and channel_ok and l_drift >= -0.01:
        return {"name": "Bear Pennant" if is_pennant else "Bear Flag", "bias": "bear", "type": "flag",
                "poleStart": 0, "poleEnd": pole_end, "upper": shift(h_reg), "lower": shift(l_reg),
                "target": candles[pole_end]["c"] - abs(candles[pole_end]["c"] - candles[0]["o"])}
    return None


def detect_cup_and_handle(candles, avg_price):
    n = len(candles)
    if n < 12:
        return None
    handle_len = max(3, n // 6)
    cup_candles = candles[:-handle_len]
    handle_candles = candles[-handle_len:]
    if len(cup_candles) < 8:
        return None

    q = quad_fit(cup_candles)
    if not q or q["r2"] < 0.55 or q["a"] <= 0:
        return None
    cup_n = len(cup_candles)
    curvature = abs(q["a"]) * cup_n * cup_n / avg_price
    if curvature < 0.02:
        return None

    rim = max(q["at"](0), q["at"](cup_n - 1))
    bottom = q["at"](-q["b"] / (2 * q["a"]))
    cup_depth = rim - bottom
    if cup_depth <= 0:
        return None

    handle_lo = min(c["l"] for c in handle_candles)
    handle_hi = max(c["h"] for c in handle_candles)
    handle_retrace = (rim - handle_lo) / cup_depth
    if not (0.05 < handle_retrace < 0.5):
        return None
    if (handle_hi - handle_lo) > cup_depth * 0.5:
        return None

    return {"name": "Cup and Handle", "bias": "bull", "type": "curve", "fit": q,
            "rimPrice": rim, "target": rim + cup_depth}


def detect_rounding(candles, avg_price):
    q = quad_fit(candles)
    if not q or q["r2"] < 0.55:
        return None
    n = len(candles)
    curvature = abs(q["a"]) * n * n / avg_price
    if curvature < 0.02:
        return None
    if q["a"] > 0:
        rim = max(q["at"](0), q["at"](n - 1))
        bottom = q["at"](-q["b"] / (2 * q["a"]))
        return {"name": "Rounding Bottom (Cup)", "bias": "bull", "type": "curve", "fit": q,
                "rimPrice": rim, "target": rim + (rim - bottom)}
    rim = min(q["at"](0), q["at"](n - 1))
    top = q["at"](-q["b"] / (2 * q["a"]))
    return {"name": "Rounding Top", "bias": "bear", "type": "curve", "fit": q,
            "rimPrice": rim, "target": rim - (top - rim)}


# Priority order matters, most specific/rare shape first -- see
# smart_app_2.py's detect_pattern() for the full reasoning.
def detect_pattern(candles):
    if len(candles) < 8:
        return None
    avg_price = sum(c["c"] for c in candles) / len(candles)
    return (detect_flag(candles, avg_price)
            or detect_triangle_or_wedge(candles, avg_price)
            or detect_rectangle(candles, avg_price)
            or detect_channel(candles, avg_price)
            or detect_broadening(candles, avg_price)
            or detect_head_and_shoulders(candles, avg_price)
            or detect_triple_top_bottom(candles, avg_price)
            or detect_double_top_bottom(candles, avg_price)
            or detect_cup_and_handle(candles, avg_price)
            or detect_rounding(candles, avg_price))


def pattern_trigger(pattern, n):
    # Bias-aware (TV2 shows bear setups too): a bull pattern breaks out UP
    # through its upper boundary, a bear one DOWN through its lower.
    if pattern["type"] in ("lines", "flag"):
        line = pattern["upper"] if pattern["bias"] == "bull" else pattern["lower"]
        return line["atIndex"](n - 1)
    if pattern["type"] == "neckline":
        return pattern["necklinePrice"]
    if pattern["type"] == "curve":
        return pattern["rimPrice"]
    return None


def serialize_pattern(pattern):
    base = {"name": pattern["name"], "bias": pattern["bias"], "type": pattern["type"], "target": pattern["target"]}
    if pattern["type"] == "lines":
        base["fromIndex"] = pattern["fromIndex"]
        base["upper"] = {"slope": pattern["upper"]["slope"], "intercept": pattern["upper"]["intercept"]}
        base["lower"] = {"slope": pattern["lower"]["slope"], "intercept": pattern["lower"]["intercept"]}
    elif pattern["type"] == "flag":
        base["poleStart"] = pattern["poleStart"]
        base["poleEnd"] = pattern["poleEnd"]
        base["upper"] = {"slope": pattern["upper"]["slope"], "intercept": pattern["upper"]["intercept"]}
        base["lower"] = {"slope": pattern["lower"]["slope"], "intercept": pattern["lower"]["intercept"]}
    elif pattern["type"] == "neckline":
        base["points"] = pattern["points"]
        base["necklinePrice"] = pattern["necklinePrice"]
    elif pattern["type"] == "curve":
        base["rimPrice"] = pattern["rimPrice"]
        base["fit"] = {"a": pattern["fit"]["a"], "b": pattern["fit"]["b"], "c": pattern["fit"]["c"]}
    return base
