"""
TV3 -- STANDALONE since 2026-12-10 (user: "make tv3 standalone, not
depend on tv2 and delete the Tv2"). One file: the server code that was
tv2_app.py, the page with every TV3 change baked in (two hybrid panels,
channel / S/R buttons, no L3, terminal colour theme, candle fixes), and
the hybrid-block code at the end. Port 5558. Display only.

--- TV3 notes (written for the layered version, 2026-12-09: it imported
tv2_app and patched it at run time; that file is gone, the code is all here) ---
TV3 -- TV2's RING view with ONE change (user, 2026-12-09): the 4H panel
draws 30-MINUTE candles, while every indicator on it is still computed
on the 4-HOUR series -- the Adaptive Market Profile channel, NSDT line,
ADX and Impulse MACD strips, SRv2 zones -- and re-plotted on the 30m time
axis. Purpose: see how the 4H channel looks against the finer candles.

Runs on :5558 as a SEPARATE instance (user: "make a new instance on a
separate port"), importing tv2_app and overriding three things at run
time: _get_payload (4h block -> hybrid), PAGE (BAR_SEC['4h'] = 30 min,
header label, denser default scale, forming strip 3 x 10M), PORT.
tv2_app.py itself is untouched; :5557 keeps serving the original.

How the re-plot works (all server side, the page is TV2's):
  * 4h bar k covers 30m bars j..j+7 with j = (t4_k - t30_0) / 1800; its
    regression point is the bar's CENTER, 30m index j + 3.5 (fractional
    -- mpOverlaySvg already accepts fractional oldest/newest_index).
    So the channel keeps the 4H numbers (upper/lower start/end, slope)
    and only its two anchor x-positions move.
  * NSDT: value interpolated linearly between consecutive 4h centers
    (held flat beyond the first/last center), color of the containing
    4h bar.
  * ADX / Impulse MACD: stepped -- every 30m bar takes the value of the
    4h bar that contains it (the forming 4h bar included, as on TV2).
  * SRv2: zones are price levels, used as they are; cross markers mapped
    to the containing 4h bar's center index.
  * live_pattern: dropped on the hybrid panel (its points are 4h bar
    indices into a 20-bar window; redrawing them on 30m bars would lie).
The 30m series is the contract's own 5m history aggregated (up to ~3300
bars = the whole ~67 days One Trading serves), so even a 400-bar 4h
window has 30m candles under it; Binance / Revolut X spot as fallbacks.
Display only, like TV2.

--- server notes (inherited from the former tv2_app.py) ---
TV2 -- Revolut X Futures RING view (single page on :5557).

Every Revolut X Futures market as a node on a ring (24h %, G/S/B tier
from the ADX gates), the selected market's charts around it in two
layers -- L1 = 5M / 15M / 30M, L2 = 1H / 4H / 6H / 12H -- each with the
Adaptive Market Profile channel, NSDT line, SRv2 zones, live chart
pattern, ADX and Impulse MACD strips and a FORMING strip; the economic
calendar as a news panel on the left; a drawing layer. Since 2026-12-09
the RING is the only view: the CASCADE and LONG | SHORT views, the gate
journal and the old per-timeframe cards were removed (user).

Where the futures list comes from (verified live 2026-11-26): Revolut X
Futures has NO endpoint in the Revolut X API (every /api/1.0/futures/*
probe 401s -- the API key is spot-only). The product is operated by One
Trading Exchange B.V. (Revolut's tied-agency disclosure), and One
Trading's PUBLIC, unauthenticated API serves everything needed:
  GET api.onetrading.com/fast/v1/instruments    -> type=DATED_FUTURE,
      state=ACTIVE is exactly the disclosed Revolut X futures list
      (BTC, ETH, XRP, SOL, LTC, SUI, TAO, DOGE, LINK, ADA -- *_USD_P)
  GET /fast/v1/market-ticker                    -> last/24h%/open interest
  GET /fast/v1/candlesticks/<code>              -> the contract's own OHLCV
The market LIST, the sidebar's price/24h%/OI AND the chart candles are
the futures contract's own (One Trading) -- the same series the Revolut X
Futures app draws (user, 2026-11-27: "the candles shown are not the same
as in the Revolut X app"; measured that day: Binance spot USDT sits a
steady +0.14..0.18% above the contract, so every wick differed). Binance
spot, then Revolut X spot, are only fallbacks when One Trading fails or
is stale. (On 2026-11-26 the contract candles were trade-only and gappy
-- TAO ~36% filler -- which is why Binance was the first choice then; by
2026-11-27 One Trading serves a continuous 5m series: half the bars are
zero-volume but carry a real range. Its native 30m/1h/4h bars are still
trade-only, so every timeframe is aggregated from 5m -- see _ot_candles.)

Impulse MACD [LazyBear] (2026-11-28, user's TradingView settings): a
third strip under the ADX strip on EVERY panel, lengthMA 34 /
lengthSignal 9 from indicators/imacd.py (Pine-seeded SMMA / ZLEMA, bar
for bar). Styled exactly like the user's IMACD_LB style sheet: gray
MidLine, ImpulseMACD as a LINE (their plot style) colored Color 0/1 =
green / Color 2/3 = red per bar, ImpulseHisto OFF, yellow ImpulseMACDCDSignal line, labels on the
price scale, values in the status line (hover legend). "Bar Color" was
on for a day and switched OFF 2026-11-29 (user: candles stay green/red
by direction). Computed on the whole
fetched series and cut to the shown window, like the ADX: the two
34-bar recursions need ~150 bars to forget their seed.

Display only -- nothing here feeds trading. Runs on port 5557 next to
smart_app_2 (5556) and A1 (5600).
"""
import gzip
import hashlib
import html
import json
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import datetime, timezone

import pandas as pd
import requests
from flask import Flask, jsonify, request

import revx_client
from indicators.adx import AdxConfig, compute_adx
from indicators.imacd import compute_imacd
from indicators.market_profile import MarketProfileConfig, compute_market_profile
from indicators.nsdt import compute_nsdt_hama
from indicators.srv2 import compute_srv2
from pattern_engine import (PATTERN_RELIABILITY_TIER, detect_pattern,
                            pattern_trigger, serialize_pattern)

app = Flask(__name__)

BINANCE_KLINES_URL = "https://api.binance.com/api/v3/klines"
PORT = 5558

# tf key -> (binance interval, minutes, bars fetched)
TF_DEFS = {
    "5m": ("5m", 5, 1000),     # cascade only (TF_ORDER drives the card payload);
                               # 1000 so the 5m / 10m ADX has ~700 / ~200 warm-up
                               # bars before the 300 shown (Wilder's recursion
                               # needs ~150 bars to forget its seed)
    "15m": ("15m", 15, 500),
    "30m": ("30m", 30, 500),
    "1h": ("1h", 60, 500),
    "4h": ("4h", 240, 400),
}
TF_ORDER = ["15m", "30m", "1h", "4h"]

_MP_CONFIG = MarketProfileConfig()   # same defaults as smart_app_2's overlay

_session = requests.Session()

# Gentle pace for Revolut X candle fallbacks (smart_app_2's Cross scan was
# rate-limited at ~30 req/s; a single asset view here is ~5 requests, but a
# fast click-through of the sidebar shouldn't burst either).
_rl_lock = threading.Lock()
_rl_next = [0.0]


def _revx_throttle():
    with _rl_lock:
        now = time.time()
        slot = max(_rl_next[0], now)
        _rl_next[0] = slot + 1.0 / 8
    wait = slot - now
    if wait > 0:
        time.sleep(wait)


# ---------------------------------------------------------------------------
# Candles
# ---------------------------------------------------------------------------
def _binance_klines(symbol, interval, limit):
    resp = _session.get(BINANCE_KLINES_URL,
                        params={"symbol": symbol, "interval": interval, "limit": limit},
                        timeout=10)
    resp.raise_for_status()
    return [{"t": r[0] // 1000, "o": float(r[1]), "h": float(r[2]), "l": float(r[3]),
             "c": float(r[4]), "v": float(r[5])} for r in resp.json()]


def _revx_candles(currency, minutes, bars):
    _revx_throttle()
    since_ms = int((time.time() - (bars + 2) * minutes * 60) * 1000)
    resp = revx_client._signed_get(f"/api/1.0/candles/{currency}-USD",
                                   query=f"interval={minutes}&since={since_ms}")
    out = [{"t": r["start"] // 1000, "o": float(r["open"]), "h": float(r["high"]),
            "l": float(r["low"]), "c": float(r["close"]), "v": float(r.get("volume") or 0)}
           for r in resp.get("data", [])]
    out.sort(key=lambda c: c["t"])
    return out


def _aggregate_utc(candles, group_size, bar_seconds):
    # UTC-anchored aggregation (smart_app_2's fix of 2026-10-17): drop
    # leading bars up to the first boundary so buckets match Binance's own.
    span = group_size * bar_seconds
    start = next((i for i, c in enumerate(candles) if c["t"] % span == 0), None)
    if start is None:
        return []
    out = []
    rows = candles[start:]
    for i in range(0, len(rows), group_size):
        chunk = rows[i:i + group_size]
        if not chunk:
            continue
        out.append({"t": chunk[0]["t"], "o": chunk[0]["o"], "c": chunk[-1]["c"],
                    "h": max(c["h"] for c in chunk), "l": min(c["l"] for c in chunk),
                    "v": sum(c.get("v") or 0 for c in chunk)})
    return out


# ---------------------------------------------------------------------------
# One Trading (the venue behind Revolut X Futures) -- public, no auth
# ---------------------------------------------------------------------------
OT_BASE = "https://api.onetrading.com/fast/v1"
# (One Trading serves MINUTES 5 / 30 and HOURS 1 / 4 natively -- not 15m --
# but only the 5m series is used, see _ot_candles.)
OT_TF = {"5m": ("MINUTES", 5), "15m": ("MINUTES", 15), "30m": ("MINUTES", 30),
         "1h": ("HOURS", 1), "4h": ("HOURS", 4)}


def _ot_get(path, params=None):
    resp = _session.get(f"{OT_BASE}{path}", params=params or {}, timeout=15)
    resp.raise_for_status()
    return resp.json()


def _iso_utc(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def _fill_gaps(candles, sec):
    # A uniform grid: the pattern / MP math treats neighbours as adjacent
    # in time, so a missing period is filled with a flat zero-volume bar at
    # the previous close (flat bars can't false-trigger any pattern).
    out = []
    for c in candles:
        if out:
            t = out[-1]["t"] + sec
            while t < c["t"] and len(out) < 80000:
                prev = out[-1]["c"]
                out.append({"t": t, "o": prev, "h": prev, "l": prev, "c": prev, "v": 0.0})
                t += sec
        out.append(c)
    return out


# Measured 2026-11-28: One Trading's NATIVE 30m / 1h / 4h candles are
# built from trades only -- in a thin contract a 1h bar can be a single
# print (TAO 1h 05:00 native open 185.22 vs 186.35 on the 5m series; max
# OHLC gap 2.9%, median 0.3%) -- while the 5m series is continuous
# (mark-price style, ~half the bars have v=0 but a real range). 15m is
# not served at all (400). The Revolut X app shows the continuous form,
# and the cascade must be self-consistent (10M = 2 x 5M ...), so EVERY
# timeframe here is aggregated from the 5m series, UTC-anchored.
#   /candlesticks ignores `from` but honours `to`: each call returns the
#   5000 bars ending at `to`, so older history is paged backwards (the 4h
#   card wants 400 bars = 19 200 five-minute bars = 4 pages). The newest
#   page is refreshed every OT_RAW_TTL seconds, older pages are kept for
#   hours (closed bars don't change).
OT_PAGE = 5000
OT_5M_NEED = max(bars * minutes // 5 for _i, minutes, bars in TF_DEFS.values()) + 600
_ot_raw_cache = {}
_ot_raw_lock = threading.Lock()
OT_RAW_TTL = 15
OT_OLD_TTL = 6 * 3600


def _ot_fetch_5m(code, to_ts):
    data = _ot_get(f"/candlesticks/{code}",
                   {"unit": "MINUTES", "period": 5,
                    "from": _iso_utc(to_ts - OT_PAGE * 300), "to": _iso_utc(to_ts)})
    rows = data.get("candlesticks") if isinstance(data, dict) else data
    out = []
    for r in rows or []:
        try:
            t = int(datetime.fromisoformat(r["start_time"].replace("Z", "+00:00")).timestamp())
            out.append({"t": t, "o": float(r["open"]), "h": float(r["high"]),
                        "l": float(r["low"]), "c": float(r["close"]),
                        "v": float(r.get("volume") or 0)})
        except (KeyError, ValueError, TypeError):
            continue
    out.sort(key=lambda c: c["t"])
    return out


def _ot_5m_history(code):
    """The contract's 5m series, long enough for every card (paged), newest
    page fresh. Returns a sorted list without gaps filled."""
    now = time.time()
    with _ot_raw_lock:
        hit = _ot_raw_cache.get((code, "new"))
        if hit and now - hit[0] < OT_RAW_TTL:
            newest = hit[1]
        else:
            newest = None
    if newest is None:
        newest = _ot_fetch_5m(code, now)
        with _ot_raw_lock:
            _ot_raw_cache[(code, "new")] = (now, newest)
    if not newest:
        return []
    with _ot_raw_lock:
        old = _ot_raw_cache.get((code, "old"))
        older = old[1] if old and now - old[0] < OT_OLD_TTL else None
    if older is None:
        older = []
        to_ts = newest[0]["t"] - 1
        for _page in range(5):
            if len(older) + len(newest) >= OT_5M_NEED:
                break
            try:
                page = _ot_fetch_5m(code, to_ts)
            except Exception:
                break
            page = [c for c in page if c["t"] < to_ts + 1]
            if not page:
                break
            older = page + older
            to_ts = page[0]["t"] - 1
        with _ot_raw_lock:
            _ot_raw_cache[(code, "old")] = (now, older)
    cut = newest[0]["t"]
    return [c for c in older if c["t"] < cut] + newest


def _ot_last_price(code):
    """Live price for the forming bar: the MARK price (what the contract's
    zero-volume 5m bars are built from, and what a thin contract's chart
    follows), falling back to the last trade. Measured 2026-11-28 10:39
    UTC on SOL: last trade 70.926 from 10:30, mark 70.733, Revolut X spot
    70.79 -- the last trade was 0.27% stale while the mark was live."""
    return _ot_live_price(code)[0]


def _ot_candles(code, tf, bars, minutes=None):
    """The contract's candles for `tf` (or any `minutes` multiple of 5 --
    the LONG | SHORT board asks for 10/45/120/180), aggregated from its 5m series on
    a uniform UTC grid and ALWAYS ending with the period forming now.
    One Trading opens a 5m bar only once something trades in it (measured
    2026-11-27), so a missing current 5m bar is built from the previous
    close and the live ticker price; the higher timeframes then inherit it
    through the aggregation."""
    minutes = minutes or TF_DEFS[tf][1]
    c5 = _fill_gaps(_ot_5m_history(code), 300)
    if not c5:
        return []
    now = time.time()
    p0 = int(now // 300) * 300
    if c5[-1]["t"] < p0 and c5[-1]["t"] >= p0 - 3 * 300:
        live = None
        with _live_lock:
            for tk, b in _live.items():
                if b["t"] == p0 and _futures_code(tk) == code:
                    live = dict(b)
                    break
            done = {b["t"]: dict(b) for tk, b in _live_prev.items() if _futures_code(tk) == code}
        # the bar(s) BETWEEN the venue's last published bar and the forming
        # one (bug found 2026-12-27): right after a boundary the just-closed
        # bar is often not published yet; appending only the forming bar
        # left a HOLE in the 5m grid, and _aggregate_utc (which groups by
        # count) then cut the 10m candles on the wrong boundary -- measured
        # on XRP: a "10m" candle starting at 12:25. Filled from the live
        # sampler's finished bucket when it has one, else flat at the
        # previous close; the venue's real bar replaces it on the next refresh.
        t = c5[-1]["t"] + 300
        while t < p0:
            prev, b = c5[-1]["c"], done.get(t)
            c5.append({"t": t, "o": prev, "h": max(prev, b["h"]), "l": min(prev, b["l"]), "c": b["c"], "v": 0.0} if b
                      else {"t": t, "o": prev, "h": prev, "l": prev, "c": prev, "v": 0.0})
            t += 300
        prev = c5[-1]["c"]
        if live is not None:
            c5.append({"t": p0, "o": prev, "h": max(prev, live["h"]), "l": min(prev, live["l"]),
                       "c": live["c"], "v": 0.0})
        else:
            last = _ot_last_price(code)
            if last is not None:
                c5.append({"t": p0, "o": prev, "h": max(prev, last), "l": min(prev, last), "c": last, "v": 0.0})
    out = c5 if minutes == 5 else _aggregate_utc(c5, minutes // 5, 300)
    return out[-bars:]


def _futures_code(ticker):
    with _assets_lock:
        data = _assets_cache.get("data")
    if data:
        for a in data["assets"]:
            if a["ticker"] == ticker:
                return a["code"]
    return f"{ticker}_USD_P"


def _candles_for(ticker, tf):
    """The futures contract's own candles first (user, 2026-11-27: the
    chart must show what the Revolut X Futures app shows -- that app draws
    the One Trading contract, and Binance spot USDT runs a steady
    +0.14..0.18% above it). Binance spot is the fallback, Revolut X spot the
    last resort (it has no TAO). The staleness guard applies to every
    source (memory: a halted Binance pair keeps serving frozen klines)."""
    interval, minutes, bars = TF_DEFS[tf]
    fresh = lambda cs: bool(cs) and time.time() - cs[-1]["t"] <= 3 * minutes * 60
    try:
        candles = _ot_candles(_futures_code(ticker), tf, bars)
    except Exception:
        candles = []
    if fresh(candles):
        return candles, "onetrading"
    try:
        candles = _binance_klines(f"{ticker}USDT", interval, bars)
    except Exception:
        candles = []
    if fresh(candles):
        return candles, "binance"
    try:
        candles = _revx_candles(ticker, minutes, bars)
    except Exception:
        candles = []
    if not candles and tf == "30m":
        # Revolut X may not serve a 30-minute interval: build it from 15m.
        try:
            candles = _aggregate_utc(_revx_candles(ticker, 15, bars * 2), 2, 900)
        except Exception:
            candles = []
    return candles, "revx"


# ---------------------------------------------------------------------------
# Adaptive Market Profile overlay (same shape smart_app_2 sends)
# ---------------------------------------------------------------------------
def _mp_overlay(candles):
    if not candles or len(candles) < 2:
        return None
    df = pd.DataFrame({
        "high": [c["h"] for c in candles],
        "low": [c["l"] for c in candles],
        "close": [c["c"] for c in candles],
        "volume": [c.get("v", 0.0) or 0.0 for c in candles],
    })
    result = compute_market_profile(df, _MP_CONFIG)
    if result is None:
        return None
    payload = asdict(result)
    # Timestamps of the window edges, so the 4h channel can be re-plotted on
    # a 15m time axis (the "15m candles inside the 4h channel" card).
    payload["t_oldest"] = candles[result.oldest_index]["t"]
    payload["t_newest"] = candles[result.newest_index]["t"]
    return payload


# ---------------------------------------------------------------------------
# NSDT HAMA trend line (the Parallel tab's indicator), drawn ON the price
# chart: just the gradient-colored WMA line -- the HAMA smoothed candles
# would fight the real candles the user asked for, so they stay out.
# ---------------------------------------------------------------------------
def _nsdt_series(candles):
    if len(candles) < 60:
        return None
    df = pd.DataFrame({
        "open": [c["o"] for c in candles], "high": [c["h"] for c in candles],
        "low": [c["l"] for c in candles], "close": [c["c"] for c in candles],
    })
    r = compute_nsdt_hama(df)
    return {
        "ma": [None if pd.isna(v) else float(v) for v in r["ma1"]],
        "color": [None if col is None else f"rgb({col[0]},{col[1]},{col[2]})"
                  for col in r["gradient_color"]],
    }


# ---------------------------------------------------------------------------
# ADX / DI+ / DI- (smart_app_2's _compute_adx_series, same indicators/adx.py
# Wilder port, same length 14 and 20 level), one lower pane per card.
# ---------------------------------------------------------------------------
ADX_LENGTH = 14
ADX_LEVEL = 20.0


def _adx_series(candles):
    if not candles or len(candles) < ADX_LENGTH + 1:
        return None
    df = pd.DataFrame({
        "high": [c["h"] for c in candles],
        "low": [c["l"] for c in candles],
        "close": [c["c"] for c in candles],
    })
    # Wilder's original ADX (= TradingView's built-in), user 2026-11-28
    result = compute_adx(df, AdxConfig(adx_smoothing="wilder"))

    def col(name):
        return [None if pd.isna(v) else float(v) for v in result[name]]

    return {"di_plus": col("di_plus"), "di_minus": col("di_minus"),
            "adx": col("adx"), "length": ADX_LENGTH}


# ---------------------------------------------------------------------------
# Impulse MACD [LazyBear] -- indicators/imacd.py port, the script's
# defaults (lengthMA 34, lengthSignal 9), one strip under the ADX strip.
# md = the histogram (ImpulseMACD), sb = its 9-SMA signal line, color =
# Pine's mdc per bar (lime/green/red/orange -- the page folds them to the
# user's two-color style). sh (ImpulseHisto) is computed but not sent:
# the user's style sheet has it switched off.
# ---------------------------------------------------------------------------
IMACD_LENGTH_MA = 34
IMACD_LENGTH_SIGNAL = 9


def _imacd_series(candles):
    if not candles or len(candles) < IMACD_LENGTH_MA + IMACD_LENGTH_SIGNAL + 5:
        return None
    df = pd.DataFrame({
        "high": [c["h"] for c in candles],
        "low": [c["l"] for c in candles],
        "close": [c["c"] for c in candles],
    })
    r = compute_imacd(df, IMACD_LENGTH_MA, IMACD_LENGTH_SIGNAL)

    def col(name):
        return [None if pd.isna(v) else float(v) for v in r[name]]

    # warm-up bars carry NaN in the object column (pandas turns None into
    # NaN) -- NaN is not JSON, the browser would reject the whole payload
    return {"md": col("md"), "sb": col("sb"),
            "color": [c if isinstance(c, str) else None for c in r["color"]],
            "length_ma": IMACD_LENGTH_MA, "length_signal": IMACD_LENGTH_SIGNAL}


# ---------------------------------------------------------------------------
# "Support Resistance - Dynamic v2" (LonesomeTheBlue), indicators/srv2.py
# port with the script's defaults (pivot 10, 20 pivots, 10% channel width,
# 5 zones, min strength 2). What the chart needs: the zones in force on
# the NEWEST bar (top/bottom/strength) and the recent bars where the close
# crossed a zone midline.
# ---------------------------------------------------------------------------
def _srv2_series(candles):
    if len(candles) < 40:
        return None
    df = pd.DataFrame({
        "open": [c["o"] for c in candles], "high": [c["h"] for c in candles],
        "low": [c["l"] for c in candles], "close": [c["c"] for c in candles],
    })
    r = compute_srv2(df)
    up = r["sr_up_levels"].iloc[-1] or []
    dn = r["sr_dn_levels"].iloc[-1] or []
    st = r["sr_strength"].iloc[-1] or []
    zones = [{"up": float(u), "dn": float(d), "strength": int(s)} for u, d, s in zip(up, dn, st)]
    over = [i for i, v in enumerate(r["crossed_over"].tolist()) if v]
    under = [i for i, v in enumerate(r["crossed_under"].tolist()) if v]
    return {"zones": zones, "cross_over": over[-80:], "cross_under": under[-80:]}


# ---------------------------------------------------------------------------
# Live chart pattern -- smart_app_2's Bullish-tab engine on the SAME
# 20-bar window its Parallel tab uses, but keeping BOTH biases (TV2 shows
# shorts too). A pattern whose target price has already been reached
# stops being drawn, exactly like there.
# ---------------------------------------------------------------------------
LIVE_PATTERN_LOOKBACK = 20


def _live_pattern(candles):
    if len(candles) < 8:
        return None
    window = candles[-LIVE_PATTERN_LOOKBACK:]
    pattern = detect_pattern(window)
    if not pattern:
        return None
    trigger = pattern_trigger(pattern, len(window))
    if trigger is None:
        return None
    price = window[-1]["c"]
    bull = pattern["bias"] == "bull"
    if (bull and price >= pattern["target"]) or (not bull and price <= pattern["target"]):
        return None   # move already played out -- don't draw a stale shape
    acting = price >= trigger if bull else price <= trigger
    return {
        "pattern": serialize_pattern(pattern),
        "status": "acting" if acting else "coming",
        "trigger": trigger,
        "from_index": len(candles) - len(window),
        "reliability": PATTERN_RELIABILITY_TIER.get(pattern["name"], 0),
    }


# ---------------------------------------------------------------------------
# Payload per asset
# ---------------------------------------------------------------------------
_payload_cache = {}
_payload_lock = threading.Lock()
PAYLOAD_TTL = 60


def _build_payload(ticker):
    blocks = {}
    source = None
    for tf in TF_ORDER:
        candles, src = _candles_for(ticker, tf)
        source = source or (src if candles else None)
        if len(candles) < 30:
            blocks[tf] = None
            continue
        blocks[tf] = {
            "candles": candles,
            "market_profile": _mp_overlay(candles),
            "live_pattern": _live_pattern(candles),
            "nsdt": _nsdt_series(candles),
            "adx": _adx_series(candles),
            "imacd": _imacd_series(candles),
            "srv2": _srv2_series(candles),
        }
    if not any(blocks.values()):
        return None
    return {"ticker": ticker, "timeframes": blocks, "generated_at": time.time(),
            "source": source or "none"}


def _get_payload(ticker):
    ticker = ticker.upper()
    with _payload_lock:
        hit = _payload_cache.get(ticker)
        # ... and only inside the SAME 5-minute bucket (bug found 2026-12-27,
        # user: "are refreshed the 5 min candles and 10 min candles on the
        # 15 min graphs and 30 min graphs"): a payload built in the last
        # minute before a candle boundary was handed to the first cascade
        # request after it, which then cached it for the whole new bucket --
        # the 15M / 30M / 1H / 4H panels missed the new candle for 5 minutes
        # and, having the wrong last bar, ignored the live price too
        now = time.time()
        if hit and now - hit["generated_at"] < PAYLOAD_TTL and int(hit["generated_at"] // 300) == int(now // 300):
            return hit
    data = _build_payload(ticker)
    if data is not None:
        with _payload_lock:
            _payload_cache[ticker] = data
            if len(_payload_cache) > 30:
                del _payload_cache[min(_payload_cache,
                                       key=lambda t: _payload_cache[t]["generated_at"])]
    return data


# ---------------------------------------------------------------------------
# 4h channel direction per asset -- colors the top tabs (blue = rising /
# bullish channel, red = falling / bearish). Cached 5 min on its own:
# the channel moves slowly and this keeps /api/assets fast.
# ---------------------------------------------------------------------------
_channel_cache = {}
_channel_lock = threading.Lock()
CHANNEL_TTL = 300


def _channel_dir(ticker):
    now = time.time()
    with _channel_lock:
        hit = _channel_cache.get(ticker)
        if hit and now - hit[1] < CHANNEL_TTL:
            return hit[0]
    mp = None
    with _payload_lock:
        p = _payload_cache.get(ticker)
    if p and now - p["generated_at"] < CHANNEL_TTL:
        b = p["timeframes"].get("4h")
        mp = b and b.get("market_profile")
    if mp is None:
        try:
            candles, _src = _candles_for(ticker, "4h")
            mp = _mp_overlay(candles) if len(candles) >= 30 else None
        except Exception:
            mp = None
    d = None
    if mp:
        ch = mp["channel"]
        d = "bull" if ch["regression_end"] > ch["regression_start"] else "bear"
    with _channel_lock:
        _channel_cache[ticker] = (d, now)
    return d


# ---------------------------------------------------------------------------
# Account assets
# ---------------------------------------------------------------------------
_assets_cache = {"data": None, "ts": 0, "error": None}
_assets_lock = threading.Lock()


def _build_assets():
    # The Revolut X Futures market list = One Trading's ACTIVE dated
    # futures (matches Revolut's tied-agency disclosure exactly: BTC, ETH,
    # XRP, SOL, LTC, SUI, TAO, DOGE, LINK, ADA -- all *_USD_P). The EUR
    # perps and equity futures One Trading also lists are NOT part of the
    # Revolut X Futures product, so they are left out.
    instruments = _ot_get("/instruments")
    futs = [i for i in instruments
            if i.get("type") == "DATED_FUTURE" and i.get("state") == "ACTIVE"]
    try:
        tickers = {t.get("instrument_code"): t for t in _ot_get("/market-ticker")}
    except Exception:
        tickers = {}
    assets = []
    for inst in futs:
        code = inst["id"]
        tk = tickers.get(code) or {}

        def num(key):
            v = tk.get(key)
            try:
                return float(v)
            except (TypeError, ValueError):
                return None

        assets.append({"ticker": inst["base"]["code"], "code": code,
                       "price": num("last_price"),
                       "change_24h": num("price_change_percentage"),
                       "open_interest_usd": num("open_interest_usd"),
                       "quote_volume": num("quote_volume")})
    assets.sort(key=lambda a: -(a["quote_volume"] or 0))
    with ThreadPoolExecutor(max_workers=5) as pool:
        dirs = list(pool.map(_channel_dir, [a["ticker"] for a in assets]))
    for a, d in zip(assets, dirs):
        a["channel"] = d
    return {"assets": assets, "generated_at": time.time()}


@app.route("/api/assets")
def api_assets():
    with _assets_lock:
        if _assets_cache["data"] and time.time() - _assets_cache["ts"] < 60:
            return jsonify(_assets_cache["data"])
    try:
        data = _build_assets()
    except Exception as exc:
        with _assets_lock:
            if _assets_cache["data"]:
                return jsonify(_assets_cache["data"])   # keep last good list
        return jsonify({"assets": [], "error": str(exc)}), 502
    with _assets_lock:
        _assets_cache.update(data=data, ts=time.time(), error=None)
    return jsonify(data)


def _json_gzip(payload):
    body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    etag = hashlib.md5(body).hexdigest()
    if etag in request.if_none_match:
        resp = app.response_class(status=304)
    else:
        if "gzip" in (request.headers.get("Accept-Encoding") or "") and len(body) > 1024:
            resp = app.response_class(gzip.compress(body, 5), mimetype="application/json")
            resp.headers["Content-Encoding"] = "gzip"
        else:
            resp = app.response_class(body, mimetype="application/json")
    resp.set_etag(etag)
    resp.headers["Cache-Control"] = "no-cache"
    resp.headers["Vary"] = "Accept-Encoding"
    return resp


# ── economic calendar (Myfxbook) ─────────────────────────────────────
# myfxbook.com itself answers 403 to scripts, but its official embeddable
# widget (widget.myfxbook.com) serves the same rows, and the widget's own
# date picker POSTs to /calendar/search.html -- so we ask that endpoint
# for yesterday..+7 days (yesterday keeps this morning's actuals on
# screen), parse the table rows, and keep the last good list if a fetch
# fails. Display only: nothing here feeds trading.
CAL_SEARCH_URL = "https://widget.myfxbook.com/calendar/search.html"
CAL_WIDGET_URL = "https://widget.myfxbook.com/widgets/calendar.html"
CAL_PAGE_URL = "https://www.myfxbook.com/forex-economic-calendar"
CAL_TTL = 600
CAL_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
          "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
_cal_cache = {"data": None, "ts": 0.0}
_cal_lock = threading.Lock()
_CAL_ROW_RE = re.compile(r'<tr (data-calendar-row="\d+"[^>]*)>(.*?)</tr>', re.S)
_CAL_TD_RE = re.compile(r'<td[^>]*>(.*?)</td>', re.S)
_CAL_TD_OPEN_RE = re.compile(r'<td([^>]*)>')
_CAL_TAG_RE = re.compile(r'<[^>]+>')


def _cal_text(frag):
    return " ".join(html.unescape(_CAL_TAG_RE.sub(" ", frag)).split())


def _cal_parse(page):
    """Widget table columns: Date | Time left | Event (flag, currency,
    title) | Impact | Previous | Consensus | Actual | bell."""
    events = []
    for m in _CAL_ROW_RE.finditer(page):
        attrs, body = m.group(1), m.group(2)
        tds = _CAL_TD_RE.findall(body)
        dm = re.search(r'data-event-date="(\d+)"', body)
        if len(tds) < 7 or not dm:
            continue
        im = re.search(r'data-impact="([^"]*)"', attrs)
        impact = im.group(1) if im else "none"
        if impact not in ("high", "med", "low"):
            impact = "none"
        ev_td = tds[2]
        cm = re.search(r"flags-22-([A-Za-z_-]+)", ev_td)
        # plain <div>s inside the event cell: [currency, title] (currency
        # div is empty for country-only events such as OPEC meetings)
        plain = [_cal_text(x) for x in re.findall(r"<div>(.*?)</div>", ev_td, re.S)]
        title = plain[-1] if plain else _cal_text(ev_td)
        ccy = plain[0] if len(plain) >= 2 else ""
        if not title:
            continue
        actual_open = _CAL_TD_OPEN_RE.findall(body)
        actual_cls = actual_open[6] if len(actual_open) > 6 else ""
        tone = ("green" if "transparent-green" in actual_cls
                else "red" if "transparent-red" in actual_cls else None)
        events.append({
            "ts": int(dm.group(1)),
            "title": title,
            "ccy": ccy,
            "country": cm.group(1).replace("-", " ").replace("_", " ") if cm else "",
            "impact": impact,
            "ended": 'data-event-ended="true"' in attrs,
            "holiday": 'data-is-holiday="true"' in attrs,
            "previous": _cal_text(tds[4]),
            "consensus": _cal_text(tds[5]),
            "actual": _cal_text(tds[6]),
            "tone": tone,
        })
    events.sort(key=lambda e: e["ts"])
    return events


def _cal_search(start, end, impacts):
    """One widget search. impacts are the widget's checkbox values:
    3 high, 2 medium, 1 low, 0 none. The endpoint caps a reply at 100
    rows, so callers keep each window small enough to stay under that."""
    fmt = lambda t: datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    resp = _session.post(
        CAL_SEARCH_URL,
        json={"startDate": fmt(start), "endDate": fmt(end), "language": "en",
              "impacts": [str(i) for i in impacts], "currencies": []},
        headers={"User-Agent": CAL_UA, "Referer": CAL_WIDGET_URL},
        timeout=20)
    resp.raise_for_status()
    events = _cal_parse(resp.text)
    if len(events) >= 100 and end - start > 6 * 3600:
        # hit the cap: ask again in two halves so nothing past row 100 is lost
        mid = (start + end) / 2
        return _cal_search(start, mid, impacts) + _cal_search(mid, end, impacts)
    return events


def _cal_fetch():
    now = time.time()
    day = 86400
    # high + medium for the whole week in two halves (a busy week has
    # ~60 of them; one half never reaches the 100-row cap), low only for
    # yesterday..+2 days (there are ~25 a day) -- the panel's "+ LOW"
    # toggle covers today and tomorrow, which is what it's for.
    windows = [(now - day, now + 3 * day, (3, 2)),
               (now + 3 * day, now + 7 * day, (3, 2)),
               (now - day, now + 2 * day, (1,))]
    seen, events = set(), []
    for start, end, impacts in windows:
        for e in _cal_search(start, end, impacts):
            key = (e["ts"], e["ccy"], e["title"])
            if key not in seen:
                seen.add(key)
                events.append(e)
    if not events:
        raise RuntimeError("calendar returned no rows (widget markup changed?)")
    events.sort(key=lambda e: (e["ts"], -{"high": 3, "med": 2, "low": 1}.get(e["impact"], 0)))
    return {"events": events, "generated_at": now, "source": "myfxbook",
            "link": CAL_PAGE_URL, "refresh_seconds": CAL_TTL}


@app.route("/api/tv2calendar")
def api_calendar():
    with _cal_lock:
        hit = _cal_cache["data"]
        if hit and time.time() - _cal_cache["ts"] < CAL_TTL:
            return jsonify(hit)
    try:
        data = _cal_fetch()
    except Exception as exc:
        with _cal_lock:
            if _cal_cache["data"]:               # keep last good week
                stale = dict(_cal_cache["data"])
                stale["error"] = str(exc)
                return jsonify(stale)
        return jsonify({"events": [], "error": str(exc)}), 502
    with _cal_lock:
        _cal_cache.update(data=data, ts=time.time())
    return jsonify(data)


# ---------------------------------------------------------------------------
# Candle cascade (2026-11-26, user's sketch): one strip of five small
# charts -- 5m | 10m | 30m | 1h | 4h -- same indicators (MP channel, NSDT,
# ADX), each panel showing its own forming candle, refreshed every 5 min.
# The point is the candle-building chain: 2 x 5m -> 10m, 2 x 15m -> 30m,
# and so on up to 4h. Binance has no native 10m interval, so 10m is built
# from 5m pairs, UTC-anchored like every other aggregation here. 30m/1h/4h
# reuse the main payload's blocks (same candles the big cards show) so the
# strip and the cards can never disagree.
# ---------------------------------------------------------------------------
CASCADE_TTL = 300
CASCADE_BARS = 300
_cascade_cache = {}
_cascade_lock = threading.Lock()


def _cascade_block(candles):
    full = candles
    candles = candles[-CASCADE_BARS:]
    if len(candles) < 30:
        return None
    # ADX on the whole fetched series, then cut to the shown window: the
    # recursive smoothing is ~45 points off 30 bars after a cold start and
    # only settles after ~150 bars (measured 2026-11-28).
    n = len(candles)
    cut = lambda d: {k: (v[-n:] if isinstance(v, list) else v) for k, v in d.items()} if d else None
    adx = cut(_adx_series(full))
    # same for the Impulse MACD: its 34-bar SMMA / ZLEMA recursions settle
    # only after ~150 bars, so they run on the full fetch too
    imacd = cut(_imacd_series(full))
    return {"candles": candles, "market_profile": _mp_overlay(candles),
            "nsdt": _nsdt_series(candles), "adx": adx, "imacd": imacd,
            "live_pattern": _live_pattern(candles), "srv2": _srv2_series(candles)}


def _cascade_small_blocks(ticker):
    # same source order as _candles_for: contract -> Binance -> Revolut X
    c5, _src = _candles_for(ticker, "5m")
    c10 = _aggregate_utc(c5, 2, 300) if c5 else []
    return _cascade_block(c5), _cascade_block(c10)


def _long_block(ticker, minutes, interval):
    """A higher-timeframe block for the RING view's L2 layer (2026-12-07,
    user: "L2 must be 1h, 4h, 6h and 12h"). The contract's own 5m history
    (~67 days) is aggregated first, like every other panel; Binance spot
    (then Revolut X spot) only as the fallback, marked with `src` so the
    panel header can say so."""
    src = None
    fresh = lambda cs: bool(cs) and time.time() - cs[-1]["t"] <= 3 * minutes * 60
    try:
        c = _ot_candles(_futures_code(ticker), None, 400, minutes=minutes)
    except Exception:
        c = []
    if len(c) < 30 or not fresh(c):
        try:
            c = _binance_klines(f"{ticker}USDT", interval, 400)
            src = "binance"
        except Exception:
            c = []
    if len(c) < 30:
        try:
            c = _revx_candles(ticker, minutes, 400)
            src = "revolutx"
        except Exception:
            c = []
    if len(c) < 30:
        return None
    b = _cascade_block(c)
    if b and src:
        b["src"] = src
    return b


def _slim_block(b):
    if not b:
        return None
    return {"candles": b["candles"], "market_profile": b.get("market_profile"),
            "nsdt": b.get("nsdt"), "adx": b.get("adx"), "imacd": b.get("imacd"),
            "live_pattern": b.get("live_pattern"), "srv2": b.get("srv2")}


@app.route("/api/tv2cascade/<ticker>")
def api_tv2_cascade(ticker):
    ticker = ticker.upper()
    _live_want[ticker] = time.time()
    # Cache is valid within the SAME wall-clock 5-minute bucket, not for
    # 300s from generation: the browser refreshes right after each 5m
    # candle boundary (user's sync spec, 2026-11-27), so a snapshot from
    # the previous bucket must never be served at the boundary.
    now = time.time()
    with _cascade_lock:
        hit = _cascade_cache.get(ticker)
    if hit and int(hit["generated_at"] // CASCADE_TTL) == int(now // CASCADE_TTL):
        return _json_gzip(hit)
    main = _get_payload(ticker) or {"timeframes": {}}
    b5, b10 = _cascade_small_blocks(ticker)
    tfs = {"5m": b5, "10m": b10,
           "15m": _slim_block(main["timeframes"].get("15m")),   # RING view (2026-12-06); additive
           "30m": _slim_block(main["timeframes"].get("30m")),
           "1h": _slim_block(main["timeframes"].get("1h")),
           "4h": _slim_block(main["timeframes"].get("4h"))}
    for tf, minutes in (("6h", 360), ("12h", 720)):     # RING L2 (additive)
        try:
            tfs[tf] = _long_block(ticker, minutes, tf)
        except Exception:
            tfs[tf] = None
    data = {"ticker": ticker, "timeframes": tfs, "generated_at": time.time(),
            "refresh_seconds": CASCADE_TTL, "source": main.get("source")}
    with _cascade_lock:
        _cascade_cache[ticker] = data
        if len(_cascade_cache) > 15:
            del _cascade_cache[min(_cascade_cache,
                                   key=lambda t: _cascade_cache[t]["generated_at"])]
    return _json_gzip(data)


# ---------------------------------------------------------------------------
# Live forming candle (user, 2026-11-28: "make the current candle update
# live"). One Trading publishes a 5m bar only after it closes, so the bar
# forming now is sampled here: a daemon thread polls the MARK price of
# every ticker the browser asked about in the last 10 minutes, every
# LIVE_POLL seconds, and keeps the current 5-minute bucket's o/h/l/c
# (open = price at the boundary; a fresh start opens at the first sample).
# Measured 2026-11-28: the ticker's mark_price changes about once a
# minute and last_price not at all in a thin contract, while the top of
# the order book moves on every 2-second poll -- so the live price is the
# BID/ASK MID from /order-book (level 1), mark only as a fallback. The
# bar One Trading publishes at the close replaces it on the next refresh.
# /api/tv2live/<ticker> hands that bar to the page, which stretches the
# last candle of every panel with it between the 5-minute refreshes;
# _ot_candles also uses it so a reload gets the bucket's real range.
# ---------------------------------------------------------------------------
LIVE_POLL = 2.0
_live = {}
_live_prev = {}
_live_want = {}
_live_lock = threading.Lock()


# ---------------------------------------------------------------------------
# ADX GATES for the RING (tiers, gate chips, alerts) -- built 2026-12-01
# for the LONG | SHORT board (removed 2026-12-09; user then: "use the ADX
# indicator, which lines are above the 20 line", tfs 5m .. 4h).
# For every asset x timeframe, on the LAST CLOSED bar:
#   gate (the user's hint): LONG  = ADX >= 20 and DI+ >= 20 and DI+ > DI-
#                           SHORT = ADX >= 20 and DI- >= 20 and DI- > DI+
#   confirmations (the cascade's other indicators, read the same way the
#   panel headers read them): MP channel regression rising/falling, NSDT
#   line rising/falling, Impulse MACD histogram above/below its signal.
# Candles come from the same place the cascade draws them (the contract's
# 5m series aggregated UTC-anchored), Binance as the fallback. Display
# only: nothing here places orders. Built for all assets at once, cached
# per 5-minute cycle, refreshed in the background while the RING is open.
# ---------------------------------------------------------------------------
BOARD_TFS = [("5m", 5), ("10m", 10), ("15m", 15), ("30m", 30), ("45m", 45),
             ("1h", 60), ("2h", 120), ("3h", 180), ("4h", 240)]
BOARD_BARS = 400          # ADX/IMACD need ~150 bars of warm-up; MP wants a window
BOARD_TTL = 300
_board_cache = {"data": None, "ts": 0.0, "want": 0.0}
_board_lock = threading.Lock()
_board_build = threading.Lock()


def _board_candles(ticker, minutes, bars):
    """(candles, source) -- the contract first, Binance as the fallback."""
    fresh = lambda cs: bool(cs) and time.time() - cs[-1]["t"] <= 3 * minutes * 60
    try:
        candles = _ot_candles(_futures_code(ticker), None, bars, minutes=minutes)
    except Exception:
        candles = []
    if fresh(candles):
        return candles, "onetrading"
    # Binance: its own interval where it has one, else built from the
    # nearest smaller one (10m <- 5m, 45m <- 15m, 3h <- 1h)
    native = {5: "5m", 15: "15m", 30: "30m", 60: "1h", 120: "2h", 240: "4h"}
    base = {10: (5, "5m"), 45: (15, "15m"), 180: (60, "1h")}
    try:
        if minutes in native:
            candles = _binance_klines(f"{ticker}USDT", native[minutes], min(1000, bars))
        else:
            bm, bi = base[minutes]
            candles = _aggregate_utc(_binance_klines(f"{ticker}USDT", bi, 1000), minutes // bm, bm * 60)[-bars:]
    except Exception:
        candles = []
    return (candles, "binance") if fresh(candles) else ([], None)


def _atr(candles, i, n=14):
    trs = []
    for j in range(max(1, i - n + 1), i + 1):
        h, l, pc = candles[j]["h"], candles[j]["l"], candles[j - 1]["c"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    return sum(trs) / len(trs) if trs else None


BOARD_MP_BARS = 300        # the cascade fits its channel on 300 bars; same here
# exhaustion flip (user 2026-12-02 "think if this logic is reversed for long
# and short"; measured on the first journal night, 190 gates): on 5m/10m/15m
# the ADX/DI gate opens AFTER the impulse -- a gate with the close beyond the
# MP channel line in its own direction was right 25% of the time (n=44), one
# with the DI lines >= 25 apart 21% (n=24), the small timeframes overall
# 31-44%; 30m+ gates were right 77%. So a small-timeframe gate that is
# beyond the line or has the DI lines far apart is shown on the OPPOSITE
# side as an exhaustion read (the journal that measured it was removed
# 2026-12-09 with the LONG | SHORT view).
FLIP_MAX_MIN = 15          # timeframes up to this many minutes can flip
FLIP_SPREAD = 25.0         # DI+ vs DI- this far apart = the impulse is spent


def _flip_rule(minutes, side, pos, spread):
    """True when a gate is read as exhaustion (shown on the other side)."""
    if not side or minutes is None or minutes > FLIP_MAX_MIN:
        return False
    beyond = pos is not None and ((side == "long" and pos >= 1.0) or (side == "short" and pos <= 0.0))
    return bool(beyond or (spread is not None and spread >= FLIP_SPREAD))


def _flip_why(side, pos, spread):
    r = []
    if pos is not None and ((side == "long" and pos >= 1.0) or (side == "short" and pos <= 0.0)):
        r.append("beyond the channel line")
    if spread is not None and spread >= FLIP_SPREAD:
        r.append("DI lines %d apart" % round(spread))
    return " + ".join(r)


# LONG/SHORT POP-UP rule (user 2026-12-15, two screenshots of the ADX +
# Impulse MACD strips): fire when this shape STARTS forming on a closed bar.
#   LONG : ADX >= 20 and rising; DI+ >= 20 while DI- < 20; IMACD md above
#          its signal, above zero (green impulse) and rising.
#   SHORT: the mirror (DI- >= 20 while DI+ < 20; md below signal, below
#          zero, falling).
# "Starts" = true on the last closed bar and false on the POP_QUIET bars
# before it -- measured on live data (10 assets, 15m..4h): without the quiet
# window ~40% of fires were the same move flickering off and on again.
# NSDT FILTER (user same day): LONG only with the close ABOVE a GREEN NSDT
# line, SHORT only with the close BELOW a RED one. The line's gradient runs
# yellow -> green (bull) / yellow -> red (bear); pure yellow (the first
# step after a flip) counts as neither, so "green" = R < 255 with G = 255,
# "red" = G < 255 with R = 255 -- what the eye calls green / red.
POP_QUIET = 5


def _nsdt_hue(col):
    if not col:
        return None
    try:
        r, g, _b = (int(v) for v in col[col.index("(") + 1:col.index(")")].split(",")[:3])
    except (ValueError, AttributeError):
        return None
    if g >= 255 and r < 255:
        return "green"
    if r >= 255 and g < 255:
        return "red"
    return None


def _nsdt_state(candles, nd, i):
    """NSDT BAR (user 2026-12-15): on the last closed bar, 'G' = close above
    a GREEN NSDT line, 'R' = close below a RED one, None otherwise (yellow
    line, or price on the other side of it). Measured the same day on 10
    assets: no timeframe's state predicts the next 4 bars (47-51% right)."""
    try:
        ma, hue, c = nd["ma"][i], _nsdt_hue(nd["color"][i]), candles[i]["c"]
    except (IndexError, KeyError, TypeError):
        return None
    if ma is None:
        return None
    if hue == "green" and c > ma:
        return "G"
    if hue == "red" and c < ma:
        return "R"
    return None


def _nsx_state(candles, nd, a, j):
    """NSDT BAR v2 (user 2026-12-15, "two conditions to be green, two to
    be red"): GREEN = close above a green NSDT line AND ADX >= 20; RED =
    close below a red NSDT line AND ADX >= 20; else None."""
    s = _nsdt_state(candles, nd, j)
    try:
        x = a["adx"][j]
    except (IndexError, KeyError, TypeError):
        return None
    return s if (s and x is not None and x >= ADX_LEVEL) else None


def _nsx_onset(candles, nd, a, i):
    """the state just turned on: true now, not the same in the POP_QUIET
    bars before (live data: ~30% of raw changes were the same state
    flickering back after ADX dipped under 20 for a bar or two)"""
    s = _nsx_state(candles, nd, a, i)
    if s and all(_nsx_state(candles, nd, a, k) != s for k in range(i - POP_QUIET, i)):
        return True
    return False


def _pop_side(a, imd, j, candles=None, nd=None):
    if j < 1:
        return None
    try:
        x, x0 = a["adx"][j], a["adx"][j - 1]
        p, m = a["di_plus"][j], a["di_minus"][j]
        md, md0, sb = imd["md"][j], imd["md"][j - 1], imd["sb"][j]
    except (IndexError, KeyError, TypeError):
        return None
    if None in (x, x0, p, m, md, md0, sb) or x < ADX_LEVEL or x <= x0:
        return None
    side = None
    if p >= ADX_LEVEL and m < ADX_LEVEL and md > sb and md > 0 and md > md0:
        side = "long"
    elif m >= ADX_LEVEL and p < ADX_LEVEL and md < sb and md < 0 and md < md0:
        side = "short"
    if side is None or candles is None:
        return side
    return side if _nsdt_state(candles, nd, j) == ("G" if side == "long" else "R") else None


def _pop_onset(a, imd, i, candles=None, nd=None):
    s = _pop_side(a, imd, i, candles, nd)
    if s and all(_pop_side(a, imd, k, candles, nd) != s for k in range(i - POP_QUIET, i)):
        return s
    return None


def _board_cell(candles, minutes=5):
    n = len(candles)
    if n < 60:
        return None
    i = n - 2                                   # last CLOSED bar (the last one is forming)
    a = _adx_series(candles)
    if not a or a["adx"][i] is None or a["di_plus"][i] is None or a["di_minus"][i] is None:
        return None
    adx, dip, dim = a["adx"][i], a["di_plus"][i], a["di_minus"][i]
    prev = a["adx"][i - 3] if i >= 3 and a["adx"][i - 3] is not None else adx
    def gate(j):
        x, pp, mm = a["adx"][j], a["di_plus"][j], a["di_minus"][j]
        if x is None or pp is None or mm is None or x < ADX_LEVEL:
            return None
        if pp >= ADX_LEVEL and pp > mm:
            return "long"
        if mm >= ADX_LEVEL and mm > pp:
            return "short"
        return None

    side = gate(i)
    # how many closed bars the gate has been open without a break, and
    # how far the close has travelled since the bar it opened on (a late
    # signal has already spent part of its move)
    since, start = 0, i
    if side:
        j = i
        while j >= 0 and gate(j) == side:
            j -= 1
        start = j + 1
        since = i - start + 1
    ch = ns = im = pop = None
    mp = nd = None
    try:
        # the channel on the same 300-bar window the cascade panels use
        mp = _mp_overlay(candles[-BOARD_MP_BARS:])
        if mp:
            c = mp["channel"]
            ch = "bull" if c["regression_end"] > c["regression_start"] else "bear"
    except Exception:
        mp = None
    try:
        nd = _nsdt_series(candles)
        if nd and nd["ma"][i] is not None and nd["ma"][i - 1] is not None:
            ns = "bull" if nd["ma"][i] > nd["ma"][i - 1] else "bear"
    except Exception:
        nd = None
    try:
        imd = _imacd_series(candles)
        if imd and imd["md"][i] is not None and imd["sb"][i] is not None:
            im = "bull" if imd["md"][i] > imd["sb"][i] else "bear"
        if imd and nd:
            pop = _pop_onset(a, imd, i, candles, nd)
    except Exception:
        pass
    # red/green FRAME verdict (user spec 2026-12-12) on the UNROUNDED
    # values: the page first judged the rounded adx/dip/dim it is sent and
    # a true 19.96 became "20.0 >= 20" (caught on SOL 15m, 2026-12-13).
    # GREEN = ADX>=20 & DI+>=20 & IMACD md over its signal; RED = ADX>=20
    # & DI->=20 & md under it; both (md==sb) -> None.
    frame = None
    if im is not None and adx >= ADX_LEVEL:
        fg = dip >= ADX_LEVEL and im == "bull"
        fr = dim >= ADX_LEVEL and im == "bear"
        if fg != fr:
            frame = "g" if fg else "r"
    cell = {"adx": round(adx, 1), "dip": round(dip, 1), "dim": round(dim, 1),
            "slope": round(adx - prev, 1), "side": side, "ch": ch, "ns": ns, "im": im,
            "frame": frame, "pop": pop, "nsa": _nsdt_state(candles, nd, i),
            "nsx": _nsx_state(candles, nd, a, i) if nd else None,
            "nsx_on": _nsx_onset(candles, nd, a, i) if nd else False,
            "t": candles[i]["t"], "close": candles[i]["c"], "sec": minutes * 60}
    # where the close sits inside the MP channel (0 = support edge, 1 =
    # resistance edge): a long at 0.9 is buying the resistance line
    if mp:
        try:
            chn = mp["channel"]
            width = chn["upper_end"] - chn["lower_end"]
            if width > 0:
                cell["pos"] = round((candles[i]["c"] - chn["lower_end"]) / width, 3)
        except Exception:
            pass
    # AUTO analyzer inputs (user 2026-12-17, page autoScan): the channel
    # edges, the NSDT value, the pullback's extreme over the last 8 closed
    # bars and whether that pullback reached the NSDT line (a short wants
    # the bounce to have touched the red line from below, a long mirrors)
    try:
        if mp and nd and nd["ma"][i] is not None:
            k0 = max(0, i - 7)
            win = range(k0, i + 1)
            cell["au"] = {
                "up": mp["channel"]["upper_end"], "lo": mp["channel"]["lower_end"],
                "ns": nd["ma"][i],
                "hi8": max(candles[k]["h"] for k in win),
                "lo8": min(candles[k]["l"] for k in win),
                "tch_hi": any(nd["ma"][k] is not None and candles[k]["h"] >= nd["ma"][k] for k in range(k0, i)),
                "tch_lo": any(nd["ma"][k] is not None and candles[k]["l"] <= nd["ma"][k] for k in range(k0, i)),
            }
    except Exception:
        pass
    if side:
        c0 = candles[start]["c"]
        atr = _atr(candles, i)
        cell["since"] = since
        cell["gate_t"] = candles[start]["t"]
        cell["gate_price"] = c0
        cell["move_pct"] = round((candles[i]["c"] - c0) / c0 * 100, 2) if c0 else None
        cell["atr"] = round(atr, 6) if atr else None
        cell["move_atr"] = round(abs(candles[i]["c"] - c0) / atr, 2) if atr else None
        cell["flip"] = _flip_rule(minutes, side, cell.get("pos"), abs(dip - dim))
        cell["show"] = ("short" if side == "long" else "long") if cell["flip"] else side
        if cell["flip"]:
            cell["flip_why"] = _flip_why(side, cell.get("pos"), abs(dip - dim))
    return cell


def _board_bias(cells):
    """the higher-timeframe bias, as the page's WIZARD reads it: the 4H
    when it trends (ADX >= 20, by the leading DI), else the 1H, else none"""
    for tf in ("4h", "1h"):
        c = cells.get(tf)
        if c and c["adx"] >= ADX_LEVEL and c["dip"] != c["dim"]:
            return {"dir": "long" if c["dip"] > c["dim"] else "short", "from": tf}
    return {"dir": None, "from": None}


BOARD_SMALL = ("5m", "10m", "15m")
BOARD_SMALL_TTL = 60          # the small timeframes are rebuilt every minute

# HTF-BOX breakout scan over ALL assets (user 2026-12-13, "add it on the
# other graphs" -> chose "scan all assets"): the same box rule the hybrid
# panels draw -- lower-tf candles grouped into the higher tf (UTC-anchored),
# a CLOSED lower-tf close crossing the last COMPLETED box's edge. Only a
# FRESH event (one of the last 3 closed lower bars) is shipped, as
# cells[hi_tf]["bx"] = {s: "L"/"S", p: entry close, t: bar time}; the page
# turns it into an assets-column chip + toast. Uses the candles the board
# already fetched -- no extra venue requests. The 15m pair refreshes with
# the 1-minute small-tf rebuild; 30m/1h/4h pairs at the 5-minute full one.
BOX_PAIRS = {"15m": ("5m", 900), "30m": ("10m", 1800), "1h": ("15m", 3600), "4h": ("1h", 14400)}


def _box_breakout_fresh(c, hi_sec):
    n = len(c)
    if n < 10:
        return None
    groups = []                                 # [t0, i0, i1, hi, lo]
    for i, k in enumerate(c):
        t0 = k["t"] - (k["t"] % hi_sec)
        if groups and groups[-1][0] == t0:
            g = groups[-1]
            g[2] = i
            g[3] = max(g[3], k["h"])
            g[4] = min(g[4], k["l"])
        else:
            groups.append([t0, i, i, k["h"], k["l"]])
    if len(groups) < 3:
        return None
    ev = None                                   # the LATEST event, either side
    for gk in range(2, len(groups)):            # groups[0] may be partial: never a level
        lvl = groups[gk - 1]
        last = min(groups[gk][2], n - 2)        # closed bars only
        for i in range(max(1, groups[gk][1]), last + 1):
            pc, cc = c[i - 1]["c"], c[i]["c"]
            if pc <= lvl[3] < cc:
                ev = ("L", i, cc)
            elif pc >= lvl[4] > cc:
                ev = ("S", i, cc)
    if ev and ev[1] >= n - 4:                   # one of the last 3 CLOSED bars
        return {"s": ev[0], "p": ev[2], "t": c[ev[1]]["t"]}
    return None


def _build_board(tfs=None, bias_hint=None):
    """All assets x `tfs` (default: every board timeframe). A partial build
    (the small timeframes, every minute) gets the assets' bias from the
    last full build through `bias_hint`."""
    with _assets_lock:
        data = _assets_cache.get("data")
    if not data:
        data = _build_assets()
        with _assets_lock:
            _assets_cache.update(data=data, ts=time.time(), error=None)
    want = [(tf, m) for tf, m in BOARD_TFS if tfs is None or tf in tfs]

    def one(tk):
        cells = {}
        raw = {}
        for tf, minutes in want:
            try:
                cs, src = _board_candles(tk, minutes, BOARD_BARS)
                raw[tf] = cs
                cell = _board_cell(cs, minutes)
                if cell:
                    cell["src"] = src
                cells[tf] = cell
            except Exception:
                cells[tf] = None
        for hi, (lo, hi_sec) in BOX_PAIRS.items():
            cell = cells.get(hi)
            if cell and raw.get(lo):
                try:
                    bx = _box_breakout_fresh(raw[lo], hi_sec)
                    if bx:
                        cell["bx"] = bx
                except Exception:
                    pass
        bias = _board_bias(cells) if tfs is None else (bias_hint or {}).get(tk) or {"dir": None, "from": None}
        for tf, cell in cells.items():
            if cell and cell.get("side"):
                cell["align"] = "with" if bias["dir"] == cell["side"] else ("against" if bias["dir"] else "none")
                shown = cell.get("show") or cell["side"]
                cell["show_align"] = "with" if bias["dir"] == shown else ("against" if bias["dir"] else "none")
        return cells, bias

    tickers = [a["ticker"] for a in data["assets"]]
    with ThreadPoolExecutor(max_workers=4) as pool:
        rows = list(pool.map(one, tickers))
    assets = [{"ticker": a["ticker"], "price": a["price"], "change_24h": a["change_24h"],
               "channel": a.get("channel"), "bias": bias, "tfs": cells}
              for a, (cells, bias) in zip(data["assets"], rows)]
    return {"assets": assets, "tfs": [tf for tf, _m in BOARD_TFS], "level": ADX_LEVEL,
            "generated_at": time.time(), "small_at": time.time(), "refresh_seconds": BOARD_SMALL_TTL}


def _board_get(force=False):
    now = time.time()
    with _board_lock:
        hit = _board_cache["data"]
        if hit and not force and int(_board_cache["ts"] // BOARD_TTL) == int(now // BOARD_TTL):
            return hit
    if not _board_build.acquire(blocking=hit is None):
        return hit                               # someone is rebuilding; serve the last one
    try:
        data = _build_board()
        with _board_lock:
            _board_cache.update(data=data, ts=time.time())
        return data
    finally:
        _board_build.release()


def _board_refresh_small():
    """rebuild 5m/10m/15m only and swap them into a COPY of the cached
    board (readers may be serialising the old one)"""
    with _board_lock:
        base = _board_cache["data"]
    if not base or not _board_build.acquire(blocking=False):
        return
    try:
        hint = {a["ticker"]: a.get("bias") for a in base["assets"]}
        part = _build_board(tfs=BOARD_SMALL, bias_hint=hint)
        by = {a["ticker"]: a for a in part["assets"]}
        assets = []
        for a in base["assets"]:
            na = dict(a); na["tfs"] = dict(a["tfs"])
            pa = by.get(a["ticker"])
            if pa:
                for tf in BOARD_SMALL:
                    na["tfs"][tf] = pa["tfs"].get(tf)
            assets.append(na)
        data = dict(base); data["assets"] = assets
        data["small_at"] = time.time()
        with _board_lock:
            _board_cache["data"] = data
    finally:
        _board_build.release()


def _board_refresher():
    # a full rebuild right after each 5-minute boundary, the small
    # timeframes every minute in between -- while the RING page asked for
    # the gates in the last 15 minutes
    while True:
        time.sleep(10)
        try:
            with _board_lock:
                want, ts, data = _board_cache["want"], _board_cache["ts"], _board_cache["data"]
            now = time.time()
            if now - want >= 900:
                continue
            if data is None:
                _board_get()
                continue
            if int(ts // BOARD_TTL) != int(now // BOARD_TTL) and now % BOARD_TTL > 8:
                _board_get()
            elif data and now - data.get("small_at", 0) >= BOARD_SMALL_TTL and now % 60 > 5:
                _board_refresh_small()
        except Exception:
            pass


threading.Thread(target=_board_refresher, daemon=True).start()


@app.route("/api/tv2board")
def api_tv2_board():
    with _board_lock:
        _board_cache["want"] = time.time()
    data = _board_get()
    if data is None:
        return jsonify({"assets": [], "tfs": [tf for tf, _m in BOARD_TFS], "error": "no data"})
    return _json_gzip(data)


def _ot_live_price(code):
    """bid/ask mid from the order book, else the ticker's mark, else last."""
    try:
        ob = _ot_get(f"/order-book/{code}", {"level": 1})
        bid, ask = float(ob["bids"][0]["price"]), float(ob["asks"][0]["price"])
        if ask >= bid > 0:
            return (bid + ask) / 2, bid, ask
    except Exception:
        pass
    try:
        tkr = _ot_get(f"/market-ticker/{code}")
        px = float(tkr.get("mark_price") or tkr.get("last_price"))
        return px, None, None
    except Exception:
        return None, None, None


def _live_bar(ticker):
    with _live_lock:
        cur = _live.get(ticker)
        return dict(cur) if cur else None


def _live_sampler():
    while True:
        now = time.time()
        for tk, asked in list(_live_want.items()):
            if now - asked > 600:
                _live_want.pop(tk, None)
                continue
            mark, bid, ask = _ot_live_price(_futures_code(tk))
            if mark is None:
                continue
            p0 = int(now // 300) * 300
            with _live_lock:
                cur = _live.get(tk)
                if not cur or cur["t"] != p0:
                    if cur:
                        _live_prev[tk] = cur        # the bucket that just closed (see _ot_candles)
                    o = cur["c"] if cur else mark
                    cur = {"t": p0, "o": o, "h": max(o, mark), "l": min(o, mark), "c": mark}
                else:
                    cur["h"] = max(cur["h"], mark)
                    cur["l"] = min(cur["l"], mark)
                    cur["c"] = mark
                cur["ts"] = now
                cur["px"] = mark
                if bid is not None:
                    cur["bid"], cur["ask"] = bid, ask
                _live[tk] = cur
        time.sleep(LIVE_POLL)


threading.Thread(target=_live_sampler, name="tv2-live", daemon=True).start()


@app.route("/api/tv2live/<ticker>")
def api_tv2_live(ticker):
    ticker = ticker.upper()
    _live_want[ticker] = time.time()
    cur = _live_bar(ticker)
    if not cur:
        return jsonify({"ticker": ticker, "ready": False})
    cur.update(ticker=ticker, ready=True, now=time.time())
    return jsonify(cur)


# ---------------------------------------------------------------------------
# Page
# ---------------------------------------------------------------------------
PAGE = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>TV3 · 4H/1H panels on finer candles</title>
<link id="favi" rel="icon" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Crect x='1' y='1' width='14' height='14' rx='3' fill='%232962ff'/%3E%3C/svg%3E">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap" rel="stylesheet">
<style>
  :root {
    color-scheme: dark;
    --bg: #949494; --panel: #9c9c9d; --panel-2: #8b8c8e;
    --border: #7b7c7f; --border-2: #989a9f;
    --text: #14161a; --muted: #2c2f36; --dim: #3a3d44;
    --accent: #3a46b8; --accent-soft: #2a3594;
    --up: #3a46b8; --down: #14161c;
  }
  * { box-sizing: border-box; }
  html { scrollbar-color: #7b7c7f #949494; }
  html, body { height: 100%; }
  body { margin: 0; color: var(--text);
         background: radial-gradient(1100px 420px at 75% -120px, #949494 0%, var(--bg) 60%) fixed;
         font: 13px/1.5 Inter, system-ui, "Segoe UI", sans-serif;
         font-variant-numeric: tabular-nums;
         /* one continuous terminal screen: top bar / instrument strip /
            cascade filling the rest / status line -- no page scroll */
         display: flex; flex-direction: column; height: 100vh; overflow: hidden; }
  ::selection { background: rgba(58,70,184,.35); }
  ::-webkit-scrollbar { width: 10px; height: 10px; }
  ::-webkit-scrollbar-thumb { background: #7b7c7f; border-radius: 6px; border: 2px solid #949494; }
  ::-webkit-scrollbar-track { background: transparent; }
  #top { position: sticky; top: 0; z-index: 10;
         background: rgba(158,158,160,.88); backdrop-filter: blur(10px);
         border-bottom: 1px solid var(--border); display: flex; align-items: center;
         gap: 14px; padding: 9px 18px; flex-wrap: wrap; }
  #top h1 { font-size: 17px; margin: 0; color: #0b0c0f; font-weight: 800;
            letter-spacing: 1.5px; display: flex; align-items: center; gap: 8px; }
  #top h1::before { content: ""; width: 9px; height: 9px; border-radius: 2px;
                    background: linear-gradient(135deg, var(--accent), #0a41c1);
                    box-shadow: 0 0 10px rgba(58,70,184,.8); }
  #top h1 span { color: var(--accent-soft); }
  #themebtn { margin-left: auto; font: inherit; font-size: 10px; font-weight: 800; letter-spacing: 1.2px; cursor: pointer;
              color: var(--text); background: var(--panel-2); border: 1px solid var(--border-2); border-radius: 7px; padding: 3px 10px; }
  #themebtn:hover { border-color: var(--accent); color: var(--accent-soft); }
  /* layout redesign (2026-12-06, user's sketch): asset list = collapsible
     LEFT sidebar, calendar line = fixed BOTTOM bar, 4H chart on top with
     the lower timeframes in a row under it */
  #shell { flex: 1; min-height: 0; min-width: 0; display: flex; }

  /* view switch (2026-12-01): CASCADE (the cone) | LONG | SHORT (the board) */

  /* LONG | SHORT board: two halves, assets x timeframes, ADX-gated cells */

  /* the QUEUE under each table (2026-12-01, user: "display the graphs,
     each other in a queue for long and short, starting with the one that
     will come earlier"): one card per passing asset x timeframe, ordered
     by how soon that timeframe's forming candle closes */

  /* accuracy pass (2026-12-02): 4H alignment, channel edge, late/weak, source, measured hit rate */

  /* JOURNAL panel (2026-12-02): every gate the board recorded, with its
     outcome at the next close / 3 bars / 10 bars -- the morning-after review */

  /* exhaustion flip (2026-12-02): the tag on a card shown on the opposite half */

  /* BIG SCREEN (user 2026-12-02 "if we select an asset show it on the big
     screen"): one card's chart over the whole board */

  .casc-tools button.bell { padding: 0 7px; } .casc-tools button.bell.on { border-color: rgba(168,128,10,.55); background: rgba(168,128,10,.12); }

  #toasts { position: fixed; top: 58px; right: 18px; z-index: 200; display: flex; flex-direction: column; gap: 8px; pointer-events: none; }
  .toast { pointer-events: auto; background: #9c9c9d; border: 1px solid rgba(168,128,10,.6); border-left: 4px solid #2a3594; border-radius: 8px;
           padding: 8px 12px; font-size: 12px; box-shadow: 0 10px 30px rgba(0,0,0,0.18); min-width: 260px; cursor: pointer; animation: toastin .25s ease; }
  .toast.chd { border-left-color: #a23be0; border-color: rgba(162,59,224,.7); border-left-width: 5px; }
  #chsum { flex: none; display: flex; align-items: center; flex-wrap: wrap; gap: 6px; padding: 3px 14px; font-size: 10px; }
  #chsum:empty { display: none; }
  #chsum .cs.am { cursor: pointer; } #chsum .sep { width: 1px; height: 14px; background: rgba(0,0,0,.3); margin: 0 6px; }
  .toast.chd { max-width: 400px; } .toast.chd small { white-space: normal; line-height: 1.45; }
  #chsum .lbl { font-size: 9px; font-weight: 800; letter-spacing: 1.1px; color: var(--dim); margin-right: 2px; }
  #chsum .cs { display: inline-flex; align-items: center; gap: 5px; padding: 2px 8px; border-radius: 6px; font-weight: 800; border: 1px solid rgba(0,0,0,.22); color: var(--dim); }
  #chsum .cs.hit { color: #a23be0; border-color: rgba(162,59,224,.8); background: rgba(162,59,224,.14); }
  #chsum .cs i { width: 7px; height: 7px; border-radius: 50%; background: #a23be0; display: inline-block; }
  .toast.long { border-left-color: var(--up); } .toast.short { border-left-color: var(--down); }
  .toast b { font-weight: 800; } .toast small { color: var(--dim); display: block; margin-top: 2px; }
  .toast .tl { display: inline-block; font-size: 9px; font-weight: 900; letter-spacing: 1.2px; padding: 1px 6px; margin-right: 7px;
               border-radius: 4px; background: #7d5a00; color: #ffffff; vertical-align: 1px; }
  .toast.labeled small { white-space: normal; line-height: 1.45; }
  #nsbar .auto-st { margin-left: auto; padding-left: 12px; font-size: 10px; color: var(--dim); white-space: nowrap; }
  #nsbar .auto-st b { color: #ffffff; background: #7d5a00; border-radius: 4px; padding: 0 5px; margin-right: 5px; font-size: 9px; letter-spacing: 1px; }
  @keyframes toastin { from { transform: translateX(20px); opacity: 0; } to { transform: none; opacity: 1; } }

  /* LANES (2026-12-01, v3 -- the user kept the idea, dropped the stacked
     deck): each half is a row of columns ordered by WHEN the candles
     close -- NEXT (closest close, yellow, live charts) then the later
     waves. Inside a column the charts sit one under another, same size,
     freshest gate on top; nothing is hidden behind anything. */

  .cash { font-size: 11px; color: var(--muted); white-space: nowrap; }
  #timer b { color: var(--accent-soft); font-weight: 700; }
  .up { color: var(--up); } .down { color: var(--down); }
  #top { flex: none; }
  #main { flex: 1; min-height: 0; min-width: 0; display: flex; flex-direction: column; padding: 0; position: relative; }
  /* Instrument strip -- fused into the screen (no card): the header bar a
     real platform puts under the symbol: big price + 24h + OI + volume +
     channel + feed. */
  /* #head IS the economic-calendar LINE (2026-12-01, user: "replace the
     div id=head and put the calendar there, as line"): compact ticker +
     price at the left, then every release group of the week as a chip
     in time order, coloured by severity, scrolling sideways; the
     instrument stats (24h, OI, volume, channel, feed) are gone. */
  #head { flex: none; display: flex; align-items: center; gap: 10px; margin: 0;
          background: rgba(158,158,160,.55); border-bottom: 1px solid var(--border);
          padding: 5px 14px; overflow: hidden; }
  /* the calendar LINE lives in a bar at the very bottom (2026-12-06) */

  #head:empty { display: none; }
  #head { position: relative; z-index: 6; overflow: visible; }
  #head .casc-tools button { font-size: 11px; padding: 4px 10px; box-shadow: none; }
  #head .wiz-head { box-shadow: none; }
  #head .sym { display: flex; align-items: baseline; gap: 9px; padding-right: 14px; flex: none;
               border-right: 1px solid var(--border); }
  #head .tk { font-size: 16px; font-weight: 800; color: #0b0c0f; letter-spacing: .4px; }
  #head .px { font-size: 14px; font-weight: 800; font-variant-numeric: tabular-nums; }
  #head .px small { font-size: 11px; font-weight: 700; margin-left: 5px; }

  /* NSDT BAR (2026-12-15): every asset as a chip -- green = close above a
     green NSDT line, red = below a red one, grey = neither; tf switch at
     the left, four small dots per chip = 15M / 30M / 1H / 4H at once */
  #nsbar { flex: none; display: flex; align-items: center; gap: 6px; padding: 4px 14px;
           background: rgba(158,158,160,.45); border-bottom: 1px solid var(--border);
           overflow-x: auto; white-space: nowrap; font-size: 11px; scrollbar-width: thin; }
  #nsbar .lbl { font-size: 9px; font-weight: 800; letter-spacing: 1.1px; color: var(--dim); margin-right: 2px; }
  #nsbar .tfb { display: inline-flex; gap: 2px; margin-right: 6px; }
  #nsbar .tfb button { font-size: 10px; font-weight: 800; padding: 2px 7px; border-radius: 5px; cursor: pointer;
                       background: transparent; color: var(--muted); border: 1px solid var(--border-2); box-shadow: none; }
  #nsbar .tfb button.on { color: var(--text); border-color: var(--accent); background: rgba(58,70,184,.12); }
  #nsbar .cnt { font-weight: 800; margin-right: 6px; }
  #nsbar .nsc { display: inline-flex; align-items: center; gap: 5px; padding: 2px 7px; border-radius: 6px; cursor: pointer;
                font-weight: 800; letter-spacing: .3px; border: 1px solid var(--border-2); color: var(--dim); }
  #nsbar .nsc.G { color: #16925a; border-color: rgba(22,146,90,.7); background: rgba(22,146,90,.1); }
  #nsbar .nsc.R { color: #cf3a35; border-color: rgba(207,58,53,.7); background: rgba(207,58,53,.1); }
  #nsbar .nsc.sel { box-shadow: 0 0 0 1px var(--text); }
  #nsbar .nsc .dd { display: inline-flex; gap: 2px; }
  #nsbar .nsc .dd i { width: 5px; height: 5px; border-radius: 50%; background: #727275; }
  #nsbar .nsc .dd i.G { background: #16925a; } #nsbar .nsc .dd i.R { background: #cf3a35; }
  #nsbar .nsc .dd i.cur { outline: 1px solid rgba(0,0,0,0.44); }

  /* ── RING view (2026-12-06, user's sketch): news panel at the left, the
     assets on a ring in the centre, the selected asset's 1H / 30M / 15M /
     4H / 5M panels around it (clockwise from the top-left, 4H biggest) ── */
  #ring { flex: 1; min-height: 0; min-width: 0; display: flex; overflow: hidden; }
  #ring[hidden] { display: none; }

  #news { flex: none; width: 250px; min-height: 0; display: flex; flex-direction: column;
          border-right: 1px solid var(--border-2); background: rgba(158,158,160,.92); }
  #news.closed { width: 58px; }
  .nw-head { flex: none; display: flex; align-items: center; gap: 8px; padding: 7px 10px; border-bottom: 1px solid var(--border); }
  .nw-head b { font-size: 10px; font-weight: 800; letter-spacing: 1.4px; color: #22252d; }
  .nw-tg { flex: none; width: 22px; height: 22px; display: flex; align-items: center; justify-content: center; border-radius: 5px;
           border: 1px solid var(--border-2); color: var(--muted); cursor: pointer; font-size: 11px; }
  .nw-tg:hover { color: var(--text); border-color: rgba(0,0,0,0.28); }
  .nw-low { margin-left: auto; font-size: 9px; font-weight: 800; letter-spacing: .8px; padding: 2px 6px; border-radius: 5px; cursor: pointer; user-select: none;
            color: var(--dim); border: 1px solid var(--border-2); }
  .nw-low:hover { color: var(--text); border-color: rgba(0,0,0,0.28); } .nw-low.on { color: #fff; background: var(--accent); border-color: var(--accent); }
  .nw-lowhint { flex: none; margin: 0 10px 6px; padding: 5px 8px; border-radius: 7px; border: 1px dashed rgba(58,70,184,.5); display: flex; align-items: center; gap: 6px; cursor: pointer; font-size: 10px; color: var(--muted); }
  .nw-lowhint:hover { background: rgba(58,70,184,.08); }
  .nw-lowhint .dot { width: 7px; height: 7px; border-radius: 50%; background: #3a46b8; flex: none; }
  .nw-lowhint .cd { font-weight: 800; color: #3a46b8; font-variant-numeric: tabular-nums; flex: none; }
  .nw-lowhint .ev { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  #news.closed .nw-low, #news.closed .nw-lowhint .ev { display: none; } #news.closed .nw-lowhint { margin: 0 5px 6px; padding: 4px; justify-content: center; }
  .nw-next { flex: none; margin: 8px 10px; padding: 8px 10px; border-radius: 8px; border: 1px solid var(--border-2);
             background: var(--panel-2); display: flex; flex-direction: column; gap: 3px; }
  .nw-next .lbl { font-size: 9px; font-weight: 800; letter-spacing: 1.3px; color: var(--dim); }
  .nw-next .cd { font-size: 20px; font-weight: 800; color: #2a3594; font-variant-numeric: tabular-nums; line-height: 1.1; }
  .nw-next .ev { font-size: 11px; color: var(--text); font-weight: 600; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .nw-next.red { border-color: rgba(20,22,28,.6); box-shadow: inset 3px 0 0 #14161c; }
  .nw-next.yellow { border-color: rgba(58,70,184,.6); box-shadow: inset 3px 0 0 #4a57c9; }
  .nw-next.green { border-color: rgba(58,70,184,.6); box-shadow: inset 3px 0 0 #3a46b8; }
  .nw-next.soon .cd { color: #b3261e; animation: livepulse 1.4s ease-in-out infinite; }
  #news.closed .nw-next { margin: 8px 5px; padding: 6px 4px; align-items: center; text-align: center; }
  #news.closed .nw-next .cd { font-size: 12px; }
  #news.closed .nw-next .ev { font-size: 9px; max-width: 46px; }
  #news.closed .nw-head b, #news.closed .nw-list, #news.closed .nw-note { display: none; }
  .nw-list { flex: 1; min-height: 0; overflow-y: auto; scrollbar-width: thin; padding: 0 6px 8px; }
  .nw-day { font-size: 9px; font-weight: 800; letter-spacing: 1.2px; color: var(--dim); padding: 8px 4px 3px; }
  .nw-row { display: grid; grid-template-columns: 38px 34px 1fr; gap: 6px; align-items: center; padding: 3px 6px; border-radius: 5px;
            font-size: 10.5px; line-height: 1.25; border-left: 3px solid transparent; }
  .nw-row .t { color: var(--muted); font-variant-numeric: tabular-nums; font-weight: 700; }
  .nw-row .c { font-weight: 800; color: #0a40c1; font-size: 10px; }
  .nw-row .n { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; color: var(--text); }
  .nw-row .n i { font-style: normal; font-size: 9px; font-weight: 800; padding: 0 4px; border-radius: 6px; border: 1px solid currentColor; margin-left: 4px; }
  .nw-row.red { border-left-color: #14161c; } .nw-row.yellow { border-left-color: #4a57c9; } .nw-row.green { border-left-color: #3a46b8; }
  .nw-row.red .t { color: #b3261e; } .nw-row.yellow .t { color: #2a3594; } .nw-row.green .t { color: var(--up); }
  .nw-row.past { opacity: .4; }
  .nw-row.cur { background: rgba(20,22,28,.14); outline: 1px solid rgba(20,22,28,.5); opacity: 1; }
  .nw-row.next { background: rgba(58,70,184,.16); outline: 1px solid rgba(58,70,184,.65); }
  .nw-note { color: var(--dim); font-size: 10.5px; padding: 10px; }
  #rg-grid { flex: 1; min-width: 0; min-height: 0; display: grid; gap: 8px; padding: 8px;
             grid-template-columns: repeat(6, 1fr); grid-template-rows: minmax(0, 1.15fr) minmax(0, 1fr); }
  .rg-slot { min-width: 0; min-height: 0; display: flex; }
  .rg-slot > .casc-cell { flex: 1 1 0; min-width: 0; }
  /* reading order (user 2026-12-06: "much more intuitive"): small to big --
     5M · 15M · 30M across the top, 1H beside the ring, 4H full width at the bottom */
  /* user's sketch 2026-12-06: left · ring · right on top, one wide panel
     below; the three panels show the current LAYER's timeframes */
  .rg-slot[data-slot="a"] { grid-column: 1 / 3; grid-row: 1; }
  .rg-slot[data-slot="b"] { grid-column: 5 / 7; grid-row: 1; }
  .rg-slot[data-slot="c"] { grid-column: 1 / 7; grid-row: 2; }
  .rg-slot[data-slot="d"] { display: none; }
  /* a four-panel layer (L2): the bottom row is two halves */
  #rg-grid.four .rg-slot[data-slot="c"] { grid-column: 1 / 4; }
  #rg-grid.four .rg-slot[data-slot="d"] { display: flex; grid-column: 4 / 7; grid-row: 2; }
  .rg-top { flex: none; padding: 8px 10px 6px; border-bottom: 1px solid var(--border); display: flex; flex-direction: column; gap: 6px; font-size: 10.5px; color: var(--muted); }
  .rg-layers { display: flex; gap: 4px; }
  .rg-layers .ly { flex: 1; display: flex; flex-direction: column; align-items: center; gap: 1px; padding: 5px 6px; border-radius: 7px; cursor: pointer;
                   border: 1px solid var(--border-2); background: var(--panel-2); color: var(--muted); font-size: 11px; font-weight: 800; letter-spacing: 1px; user-select: none; }
  .rg-layers .ly small { font-size: 9px; font-weight: 700; letter-spacing: .6px; color: var(--dim); }
  .rg-layers .ly:hover { color: var(--text); border-color: rgba(0,0,0,0.24); }
  .rg-layers .ly.on { color: #14161a; background: #85868a; border-color: #3a46b8; box-shadow: inset 0 -2px 0 #3a46b8; } .rg-layers .ly.on small { color: #4a8177; }
  .rg-top .hint { font-size: 10px; color: var(--dim); line-height: 1.4; }
  .rg-top b.ttl { display: block; font-size: 10px; letter-spacing: 1.4px; color: #22252d; margin-bottom: 6px; }
  .rg-top .chips { display: flex; flex-wrap: wrap; gap: 4px; margin: 6px 0; }
  .rg-chip { font-size: 9.5px; font-weight: 800; padding: 2px 6px; border-radius: 5px; border: 1px solid var(--border-2); color: var(--dim); white-space: nowrap; }
  .rg-chip.long { color: var(--up); border-color: rgba(58,70,184,.6); background: rgba(58,70,184,.1); }
  .rg-chip.short { color: var(--down); border-color: rgba(20,22,28,.6); background: rgba(20,22,28,.1); }
  .rg-chip.with { box-shadow: inset 0 0 0 1px rgba(0,0,0,0.144); }
  .rg-top .leg { margin-top: 6px; line-height: 1.5; color: var(--dim); }
  .rg-top .leg i { font-style: normal; font-weight: 800; padding: 0 5px; border-radius: 7px; color: #000; margin-right: 2px; }
  .rg-centre { grid-column: 3 / 5; grid-row: 1; position: relative; min-width: 0; min-height: 0; border-radius: 10px;
               border: 1px solid var(--border); background: radial-gradient(circle at 50% 50%, rgba(58,70,184,.08), transparent 65%); overflow: hidden; }
  .rg-centre svg { display: block; width: 100%; height: 100%; }
  .rg-centre { display: flex; flex-direction: column; align-items: stretch; grid-column: 3 / 5; grid-row: 1; }
  #rg-svgbox { flex: 1 1 0; min-height: 180px; position: relative; }
  #rg-svgbox svg { display: block; width: 100%; height: 100%; }
  /* the leaderboard as a chip cloud under the ring: tier · ticker · 24h,
     the gates per timeframe as a square row inside each chip */
  .rg-board { flex: 0 1 auto; max-height: 112px; overflow: auto; scrollbar-width: thin; border-top: 1px solid var(--border); padding: 6px 8px 6px; }
  @media (max-height: 820px) { .rg-chips { flex-wrap: nowrap; overflow-x: auto; padding-bottom: 3px; } .rg-board { max-height: 64px; }
                               .rg-board .leg, .rg-top .hint, .rg-top .bias { display: none; } }
  /* L1 (user's sketch 2026-12-08): 5M over 15M, a huge 30M, the assets in the rightmost column */
  #rg-grid.l1 { grid-template-columns: minmax(0, .88fr) minmax(0, 1fr) clamp(216px, 15%, 260px); grid-template-rows: minmax(0, 1fr) minmax(0, 1fr); }
  #rg-grid.l1 .rg-slot[data-slot="a"] { grid-column: 1; grid-row: 1; }
  #rg-grid.l1 .rg-slot[data-slot="b"] { grid-column: 1; grid-row: 2; }
  #rg-grid.l1 .rg-slot[data-slot="c"] { grid-column: 2; grid-row: 1 / 3; }
  #rg-grid.l1 .rg-centre { grid-column: 3; grid-row: 1 / 3; }
  #rg-grid.l1 #rg-svgbox { flex: 1 1 180px; max-height: 300px; min-height: 170px; }
  #rg-grid.l1 .rg-board { flex: 1 1 auto; max-height: none; min-height: 0; }
  #rg-grid.l1 .rg-chips { flex-direction: column; flex-wrap: nowrap; overflow: visible; gap: 5px; }
  #rg-grid.l1 .rg-row { display: flex; gap: 7px; padding: 6px 8px; font-size: 12px; flex: none; } #rg-grid.l1 .rg-row .ch { margin-left: auto; font-size: 11.5px; }
  /* L3 LADDER (2026-12-09): one big 5M chart with aligned 15M · 30M · 1H · 4H
     rungs + the releases on the time axis; the assets column stays right */
  #rg-grid.l3 { grid-template-columns: minmax(0, 1fr) clamp(216px, 15%, 260px); grid-template-rows: minmax(0, 1fr); }
  #rg-grid.l3 .rg-slot[data-slot="a"] { grid-column: 1; grid-row: 1; }
  #rg-grid.l3 .rg-slot[data-slot="b"], #rg-grid.l3 .rg-slot[data-slot="c"], #rg-grid.l3 .rg-slot[data-slot="d"] { display: none; }
  #rg-grid.l3 .rg-centre { grid-column: 2; grid-row: 1; }
  /* TV3 two-panel layer: 1H/15M left, 4H/1H right, assets column right */
  #rg-grid.two { grid-template-columns: minmax(0, 1fr) minmax(0, 1fr) clamp(216px, 15%, 260px); grid-template-rows: minmax(0, 1fr); }
  #rg-grid.two .rg-slot[data-slot="a"] { grid-column: 1; grid-row: 1; }
  #rg-grid.two .rg-slot[data-slot="b"] { grid-column: 2; grid-row: 1; }
  #rg-grid.two .rg-slot[data-slot="c"], #rg-grid.two .rg-slot[data-slot="d"] { display: none; }
  #rg-grid.two .rg-centre { grid-column: 3; grid-row: 1; }
  #rg-grid.two #rg-svgbox { flex: 1 1 180px; max-height: 300px; min-height: 170px; }
  #rg-grid.two .rg-board { flex: 1 1 auto; max-height: none; min-height: 0; }
  #rg-grid.two .rg-chips { flex-direction: column; flex-wrap: nowrap; overflow: visible; gap: 5px; }
  #rg-grid.two .rg-row { display: flex; gap: 7px; padding: 6px 8px; font-size: 12px; flex: none; } #rg-grid.two .rg-row .ch { margin-left: auto; font-size: 11.5px; }
  #rg-grid.l3 #rg-svgbox { flex: 1 1 180px; max-height: 300px; min-height: 170px; }
  #rg-grid.l3 .rg-board { flex: 1 1 auto; max-height: none; min-height: 0; }
  #rg-grid.l3 .rg-chips { flex-direction: column; flex-wrap: nowrap; overflow: visible; gap: 5px; }
  #rg-grid.l3 .rg-row { display: flex; gap: 7px; padding: 6px 8px; font-size: 12px; flex: none; } #rg-grid.l3 .rg-row .ch { margin-left: auto; font-size: 11.5px; }
  /* ASSETS PANEL HIDE (2026-12-17, user: "ability to hide the right panel
     with assets"): » in the panel folds it to a 46px strip that keeps the
     layer buttons + « to open it again; key A toggles; localStorage tv3AssetsPanel */
  .rg-hide { flex: none; width: 24px; display: flex; align-items: center; justify-content: center; border-radius: 7px; cursor: pointer; user-select: none;
             border: 1px solid var(--border-2); color: var(--muted); font-size: 13px; font-weight: 800; }
  .rg-hide:hover { color: var(--text); border-color: rgba(0,0,0,0.28); }
  #rg-grid.two.noassets { grid-template-columns: minmax(0, 1fr) minmax(0, 1fr) 46px; }
  #rg-grid.l1.noassets { grid-template-columns: minmax(0, .88fr) minmax(0, 1fr) 46px; }
  #rg-grid.l3.noassets { grid-template-columns: minmax(0, 1fr) 46px; }
  #rg-grid.noassets .rg-top { padding: 6px 4px; border-bottom: none; }
  #rg-grid.noassets .rg-top > :not(.rg-layers), #rg-grid.noassets #rg-svgbox, #rg-grid.noassets .rg-board, #rg-grid.noassets #rg-tip { display: none !important; }
  #rg-grid.noassets .rg-layers { flex-direction: column; }
  #rg-grid.noassets .rg-layers .ly { padding: 7px 0; } #rg-grid.noassets .rg-layers .ly small { display: none; }
  #rg-grid.noassets .rg-hide { order: -1; width: auto; height: 28px; margin-bottom: 4px; }
  /* LAPTOP SCREENS (2026-12-17): 1280-1536 wide / 600-860 high viewports */
  @media (max-width: 1600px) {
    #news:not(.closed) { width: 210px; }
    .nw-head { gap: 6px; padding-left: 8px; padding-right: 8px; } .nw-head b { letter-spacing: .6px; white-space: nowrap; } .nw-low { white-space: nowrap; }
    #rg-grid { gap: 6px; padding: 6px; }
    #rg-grid.two:not(.noassets) { grid-template-columns: minmax(0, 1fr) minmax(0, 1fr) 204px; }
    #rg-grid.l3:not(.noassets) { grid-template-columns: minmax(0, 1fr) 204px; }
    #head { gap: 7px; padding: 4px 10px; } #head .sym { padding-right: 9px; }
    #head .casc-tools button { padding: 3px 7px; }
    #nsbar { padding: 3px 10px; gap: 5px; }
    .l1chb button { padding: 4px 6px; font-size: 10px; }
  }
  @media (max-height: 820px) {
    #top { padding: 5px 14px; } #top h1 { font-size: 15px; }
    #head { padding-top: 3px; padding-bottom: 3px; }
    #nsbar { padding-top: 2px; padding-bottom: 2px; }
    .nw-head { padding: 5px 10px; }
  }
  .ladder-btns { flex: none; height: 26px; box-sizing: border-box; display: flex; align-items: center; gap: 4px 12px; padding: 0 10px; overflow: hidden; white-space: nowrap;
                 border-bottom: 1px solid var(--border); background: rgba(0,0,0,0.012); font-size: 9px; font-weight: 800; letter-spacing: 1px; color: var(--dim); }
  .ladder-btns .grp { display: inline-flex; align-items: center; gap: 4px; flex: none; }
  .ladder-btns .grp b { margin-right: 2px; color: var(--dim); cursor: help; }
  .ladder-btns button { font-family: inherit; font-weight: 800; font-size: 9.5px; line-height: 1; letter-spacing: .3px; padding: 3px 6px; border-radius: 5px; cursor: pointer;
                        white-space: nowrap; color: var(--c); background: transparent; border: 1px solid color-mix(in srgb, var(--c) 50%, transparent); }
  .ladder-btns button:hover { background: color-mix(in srgb, var(--c) 18%, transparent); }
  .ladder-btns button.on { background: var(--c); border-color: var(--c); color: #ffffff; }
  .casc-cell svg.news, .casc-cell svg.rungs { flex: none; }
  .casc-cell text.nwc.soon { animation: livepulse 1.4s ease-in-out infinite; }
  .casc-cell [data-ld="news"] { cursor: pointer; }
  .rg-board b.ttl { display: block; font-size: 9.5px; letter-spacing: 1.4px; color: #22252d; margin: 0 2px 5px; }
  .rg-chips { display: flex; flex-wrap: wrap; gap: 4px; }
  .rg-row { display: inline-flex; align-items: center; gap: 5px; padding: 3px 7px 3px 4px; border-radius: 7px; cursor: pointer; font-size: 10.5px;
            border: 1px solid var(--border-2); background: rgba(0,0,0,0.016); }
  .rg-row:hover { background: rgba(0,0,0,0.04); border-color: rgba(0,0,0,0.24); }
  .rg-row.sel { background: rgba(58,70,184,.18); border-color: rgba(58,70,184,.7); }
  .rg-row .tb { width: 14px; height: 14px; border-radius: 50%; display: flex; align-items: center; justify-content: center; font-size: 8px; font-weight: 800; color: #000; }
  .rg-row .tk { font-weight: 800; color: #0b0c0f; letter-spacing: .3px; }
  .rg-row .ch { font-weight: 700; font-variant-numeric: tabular-nums; font-size: 10px; }
  .rg-row .dots { display: flex; gap: 1.5px; }
  .rg-row .dots i { width: 6px; height: 6px; border-radius: 1.5px; background: #7b7c7f; }
  .rg-row .dots i.long { background: #3a46b8; } .rg-row .dots i.short { background: #14161c; }
  .rg-row .dots i.with { outline: 1px solid rgba(0,0,0,0.4); }
  .rg-row .dots i.flip { background: #2a3594; }
  .rg-board .leg { font-size: 9px; color: var(--dim); margin: 6px 2px 0; line-height: 1.4; }
  .casc-head .src { font-size: 9px; font-weight: 800; letter-spacing: .5px; padding: 0 6px; border-radius: 7px; color: #c26a12; border: 1px solid rgba(194,106,18,.55); }
  .rg-empty { flex: 1; display: flex; align-items: center; justify-content: center; color: var(--dim); font-size: 11px; letter-spacing: .5px;
              border: 1px dashed var(--border-2); border-radius: 10px; }
  .rg-node { cursor: pointer; }
  .rg-node .nd { transition: transform .18s ease; transform-box: fill-box; transform-origin: center; }
  .rg-node:hover .nd { transform: scale(1.1); }
  .rg-node .halo { fill: none; stroke: #3a46b8; stroke-width: 0; opacity: 0; transform-box: fill-box; transform-origin: center; }
  .rg-node.sel .halo { stroke-width: 3; opacity: .7; }
  .rg-node.sel circle.body { filter: url(#rgGlow); }
  .rg-node.pulse .halo { stroke: #7d5a00; stroke-width: 4; animation: rgpulse .9s ease-out 4; }
  @keyframes rgpulse { 0% { opacity: .95; transform: scale(.9); } 100% { opacity: 0; transform: scale(2); } }
  .rg-node .pill { fill: rgba(158,158,160,.85); stroke: rgba(0,0,0,0.064); }
  .rg-spoke { stroke: #3a46b8; stroke-width: 1.2; stroke-dasharray: 2,4; opacity: .6; }
  .rg-centre { background: radial-gradient(circle at 50% 50%, rgba(58,70,184,.14), rgba(58,70,184,.03) 45%, transparent 70%),
               linear-gradient(180deg, #99999a 0%, #919192 100%); border: 1px solid var(--border-2); box-shadow: inset 0 0 60px rgba(0,0,0,0.105); }
  .rg-top { padding: 10px 12px 8px; display: flex; flex-direction: column; gap: 6px; }
  .rg-top .ah { display: flex; align-items: baseline; gap: 8px; flex-wrap: wrap; }
  .rg-top .ah .tk { font-size: 18px; font-weight: 800; color: #0b0c0f; letter-spacing: .4px; }
  .rg-top .ah .px { font-size: 13px; font-weight: 800; font-variant-numeric: tabular-nums; }
  .rg-top .ah .px small { font-size: 10.5px; margin-left: 4px; }
  .rg-top .ah .tier { font-size: 10px; font-weight: 800; padding: 1px 7px; border-radius: 8px; color: #000; }
  .rg-top .ah .chn { font-size: 10px; font-weight: 700; color: var(--muted); }
  .rg-top .bias { font-size: 10.5px; color: var(--muted); }
  /* ORDER BOOK pressure bar (Revolut X spot book, 2026-12-12) */
  .rg-top .book { margin-top: 4px; }
  .rg-top .book .bt { display: flex; align-items: baseline; justify-content: space-between; gap: 6px; font-size: 10px; font-weight: 800; letter-spacing: .5px; margin-bottom: 3px; }
  .rg-top .book .bt .vd { font-size: 9px; letter-spacing: 1.2px; border: 1px solid currentColor; border-radius: 6px; padding: 1px 6px; }
  .rg-top .book .bar { height: 7px; border-radius: 4px; overflow: hidden; background: #14161c; }
  .rg-top .book .bar i { display: block; height: 100%; background: #3a46b8; border-right: 2px solid #949494; }
  .rg-top .book small.dim { color: var(--dim); font-size: 9.5px; }
  .rg-top .book .bts { margin-top: 3px; font-size: 9px; color: var(--dim); letter-spacing: .3px; }
  /* red / green FRAME markers (2026-12-12; same day the chips moved to
     their OWN second line -- inline they squeezed the % and cut the dots) */
  #rg-grid.two .rg-row, #rg-grid.l1 .rg-row { flex-wrap: wrap; }
  .rg-row .frmk { display: inline-flex; gap: 3px; flex-basis: 100%; order: 10; margin: 1px 0 0 26px; }
  .rg-row .frmk i { font-style: normal; font-size: 8px; font-weight: 800; letter-spacing: .3px;
                    border: 1px solid; border-radius: 4px; padding: 0 3px; line-height: 1.3; }
  .rg-row .bxk { display: inline-flex; gap: 3px; flex-basis: 100%; order: 11; margin: 1px 0 0 26px; }
  .rg-row .bxk i { font-style: normal; font-size: 8px; font-weight: 800; letter-spacing: .3px;
                   border: 1px solid; border-radius: 4px; padding: 0 3px; line-height: 1.3; }
  .rg-top .bias b { color: var(--text); }
  .rg-top .tfgrid { display: grid; grid-template-columns: repeat(auto-fill, minmax(62px, 1fr)); gap: 4px; }
  .rg-tf { display: flex; flex-direction: column; align-items: center; gap: 1px; padding: 4px 3px; border-radius: 7px; border: 1px solid var(--border-2);
           background: rgba(0,0,0,0.016); font-size: 9.5px; color: var(--dim); line-height: 1.15; }
  .rg-tf b { font-size: 9px; letter-spacing: .8px; color: var(--muted); }
  .rg-tf i { font-style: normal; font-size: 12px; font-weight: 800; }
  .rg-tf small { font-size: 8.5px; font-weight: 700; color: var(--dim); }
  .rg-tf.long { border-color: rgba(58,70,184,.55); background: rgba(58,70,184,.1); } .rg-tf.long i { color: var(--up); }
  .rg-tf.short { border-color: rgba(20,22,28,.55); background: rgba(20,22,28,.1); } .rg-tf.short i { color: var(--down); }
  .rg-tf.with { box-shadow: 0 0 0 1px rgba(0,0,0,0.176) inset; } .rg-tf.with small { color: #2a3594; }
  .rg-tf.flip i::after { content: '⇄'; font-size: 9px; margin-left: 2px; color: #2a3594; }
  .rg-top .leg { margin-top: auto; font-size: 9.5px; line-height: 1.45; border-top: 1px solid var(--border); padding-top: 5px; }
  .rg-top .hint { font-size: 11px; color: var(--muted); line-height: 1.5; }
  #rg-tip .ah { display: flex; align-items: baseline; gap: 7px; flex-wrap: wrap; margin-bottom: 4px; }
  #rg-tip .ah .tk { font-size: 13px; font-weight: 800; color: #0b0c0f; }
  #rg-tip .tfgrid { display: grid; grid-template-columns: repeat(3, 1fr); gap: 3px; margin: 4px 0; }
  #rg-tip .hint { color: #5a5d64; margin-top: 4px; font-size: 10px; }
  .nw-head { background: rgba(0,0,0,0.016); }
  .nw-next { background: linear-gradient(180deg, rgba(0,0,0,0.032), rgba(0,0,0,0.008)); position: relative; overflow: hidden; }
  .nw-next .bar { position: absolute; left: 0; right: 0; bottom: 0; height: 2px; background: rgba(0,0,0,0.056); }
  .nw-next .bar i { display: block; height: 100%; background: #2a3594; }
  .nw-next.red .bar i { background: #14161c; } .nw-next.green .bar i { background: #3a46b8; }
  .nw-day { position: sticky; top: 0; z-index: 1; background: rgba(158,158,160,.96); padding: 7px 4px 4px; }
  .nw-row { transition: background .12s ease; }
  .nw-row:hover { background: rgba(0,0,0,0.032); }
  .nw-row .dot { width: 6px; height: 6px; border-radius: 50%; background: currentColor; justify-self: center; }
  .nw-row.red .dot { color: #14161c; } .nw-row.yellow .dot { color: #4a57c9; } .nw-row.green .dot { color: #3a46b8; }
  .nw-row { grid-template-columns: 38px 10px 32px 1fr; }
  .nw-row.cur { background: linear-gradient(90deg, rgba(20,22,28,.22), rgba(20,22,28,.06)); }
  .nw-row.next { background: linear-gradient(90deg, rgba(58,70,184,.26), rgba(58,70,184,.06)); }
  .rg-slot > .casc-cell { transition: border-color .15s ease, box-shadow .15s ease; }
  .rg-slot > .casc-cell:hover { border-color: rgba(58,70,184,.45); }
  .rg-empty { background: repeating-linear-gradient(135deg, rgba(0,0,0,0.01) 0 8px, transparent 8px 16px); }
  #rg-tip { position: absolute; z-index: 5; pointer-events: none; min-width: 190px; max-width: 300px; padding: 8px 10px; border-radius: 8px;
            background: rgba(158,158,160,.97); border: 1px solid var(--border-2); box-shadow: 0 10px 30px rgba(0,0,0,0.15); font-size: 10.5px; color: var(--muted); }
  #rg-tip[hidden] { display: none; }
  #rg-tip b.t { color: #0b0c0f; font-size: 12px; }
  .casc-head .flip { font-size: 9px; font-weight: 800; letter-spacing: .5px; padding: 0 7px; border-radius: 8px;
                     color: #2a3594; border: 1px solid rgba(168,128,10,.6); background: rgba(168,128,10,.1); white-space: nowrap; }

     /* the long legend yields the height to the charts */

  /* release groups (2026-12-01, user: "group the news that come at the
     same time, colored by severity"): events at the same minute get a
     header row + one colour stripe -- red = has a HIGH, yellow = MED
     (no HIGH), green = LOW only */

  .live { width: 7px; height: 7px; border-radius: 50%; background: var(--up);
          display: inline-block; margin-right: 7px; vertical-align: 1px;
          box-shadow: 0 0 8px rgba(58,70,184,.9); animation: livepulse 2s ease-in-out infinite; }
  @keyframes livepulse { 50% { opacity: .35; } }

  /* candle cascade: 5m | 10m | 30m | 1h | 4h, bottom-aligned cone that
     fills the whole area between the instrument strip and the status line */
  /* two rows (2026-12-06): the 4H reference frame on top, full width;
     5M / 10M / 30M / 1H under it, each its own card */

  /* each panel is its own framed card: header strip + price pane + ADX */
  .casc-cell { min-width: 0; position: relative; cursor: crosshair; user-select: none;
               touch-action: none; display: flex; flex-direction: column;
               background: linear-gradient(180deg, #99999a 0%, #969697 100%);
               border: 1px solid var(--border-2);
               border-radius: 10px; overflow: hidden;
               box-shadow: 0 8px 26px rgba(0,0,0,0.12); }
  .casc-cell svg { display: block; width: 100%; }
  .casc-cell.fresh svg { animation: cascfade .35s ease; }
  .casc-head { flex: none; display: flex; align-items: center; gap: 9px; padding: 6px 10px;
               border-bottom: 1px solid var(--border); background: rgba(0,0,0,0.016);
               font-size: 12.5px; white-space: nowrap; overflow: hidden; position: relative;
               flex-wrap: wrap; row-gap: 5px; }   /* 2026-12-17: a narrow (laptop) panel wraps its buttons / reads to a 2nd row instead of cutting them; cascHeadExtra gives the pane less height */
  /* time left until this panel's candle closes + how far it has formed */
  .casc-head .cd { font-weight: 800; font-size: 12.5px; color: #2a3594; letter-spacing: .3px;
                   background: rgba(58,70,184,.1); border: 1px solid rgba(58,70,184,.4);
                   padding: 1px 9px; border-radius: 5px; }
  .casc-head .prog { position: absolute; left: 0; bottom: 0; height: 2px; width: 0;
                     background: linear-gradient(90deg, #4a57c9, #2a3594); transition: width 1s linear; }
  .casc-head .tf { font-weight: 800; font-size: 11.5px; color: #22252d; letter-spacing: 1.3px;
                   background: rgba(58,70,184,.14); border: 1px solid rgba(58,70,184,.4);
                   padding: 2px 9px; border-radius: 6px; }
  .casc-head .px { font-weight: 800; font-size: 14px; }
  .casc-head .pat { font-size: 11px; font-weight: 700; padding: 2px 9px; border-radius: 20px;
                    border: 1px solid rgba(58,70,184,.55); color: #4a57c9; background: rgba(58,70,184,.08);
                    overflow: hidden; text-overflow: ellipsis; min-width: 0; }
  .casc-head .pat.acting.bull { border-color: rgba(58,70,184,.6); color: var(--up); background: rgba(58,70,184,.1); }
  .casc-head .pat.acting.bear { border-color: rgba(20,22,28,.6); color: var(--down); background: rgba(20,22,28,.1); }
  .casc-head .rd { margin-left: auto; display: flex; gap: 8px; font-size: 10.5px; color: var(--dim);
                   font-weight: 700; letter-spacing: .3px; flex: none; }
  .casc-head .rd i { font-style: normal; color: var(--text); }
  /* narrow panel (5m/10m end of the cone): tighter header, short reads */
  .casc-tools .dpal { display: inline-flex; align-items: center; gap: 5px; flex: none; margin-left: 4px; }
  .casc-tools .dpal button { all: unset; box-sizing: border-box; width: 18px; height: 18px; border-radius: 50%; cursor: pointer; flex: none; padding: 0 !important;
                             font-size: 10px; font-weight: 800; line-height: 18px; text-align: center; color: #3d3d40; background: #7b7c7f; }
  .casc-tools .dpal button:hover { transform: scale(1.15); }
  .casc-tools .dpal button:focus-visible, .casc-tools .dpal button.on { box-shadow: 0 0 0 2px #949494, 0 0 0 4px #415d8a !important; }
  @media (max-width: 1700px) { .casc-tools > span:not(.tsep) { display: none; } }   /* the hint gives way to the palette */
  .l1chb { display: flex; flex-wrap: wrap; gap: 5px; flex: 0 1 auto; min-width: 0; }   /* wraps: 12 buttons since the ADX ZONE / candles options */
  .l1chb button { font-family: inherit; font-weight: 800; font-size: 10.5px; line-height: 1; letter-spacing: .4px; padding: 5px 8px; border-radius: 6px; cursor: pointer;
                  white-space: nowrap; color: var(--c); background: transparent; border: 1px solid color-mix(in srgb, var(--c) 50%, transparent); }
  .l1chb button:hover { background: color-mix(in srgb, var(--c) 18%, transparent); }
  .l1chb button.on { background: color-mix(in srgb, var(--c) 26%, transparent); border-color: var(--c); color: #0e0e11; }
  .casc-head.narrow { gap: 6px; padding: 6px 8px; }
  .casc-head.narrow .cd { padding: 1px 6px; font-size: 12px; }
  .casc-head.narrow .rd { gap: 6px; font-size: 10px; }
  .casc-head .rd i.up { color: var(--up); } .casc-head .rd i.down { color: var(--down); }
  /* per-panel hover: legend chip, vertical hairline, price tag */
  .cl { position: absolute; top: 40px; left: 8px; font-size: 11.5px; color: var(--muted);
        pointer-events: none; background: rgba(0,0,0,.035); backdrop-filter: blur(3px);
        padding: 3px 9px; border-radius: 6px; border: 1px solid rgba(158,158,160,.8);
        white-space: nowrap; display: none; max-width: calc(100% - 16px); overflow: hidden;
        text-overflow: ellipsis; z-index: 2; }
  .cl b { color: var(--text); }
  .cx { position: absolute; top: 0; bottom: 0; width: 0; border-left: 1px dashed #6a6a6d;
        opacity: .6; pointer-events: none; display: none; }
  .cpx { position: absolute; right: 0; transform: translateY(-50%); background: #7d7d80;
         border: 1px solid #2c3850; color: #425c89; font-size: 11px; font-weight: 700;
         padding: 2px 6px; border-radius: 4px; pointer-events: none; display: none; z-index: 2; }
  /* user-drawn rectangles (2026-11-29): tool chips in the empty space
     above the 5m panel (the cone leaves the top-left corner free); moved
     up from the row's bottom padding and enlarged the same day (user:
     "more easy to use"). Draw mode turns the panel cursor into a cell
     cursor */
  .casc-tools { position: static; margin-left: 6px; z-index: 4; display: flex; gap: 6px;
                align-items: center; font-size: 11.5px; color: var(--dim); flex-wrap: wrap; }
  .casc-tools button { font: inherit; font-size: 13px; font-weight: 800; letter-spacing: .5px; cursor: pointer;
                       color: #22252d; background: rgba(58,70,184,.12); border: 1px solid rgba(58,70,184,.5);
                       padding: 6px 14px; border-radius: 8px; box-shadow: 0 4px 14px rgba(0,0,0,0.105); }
  .casc-tools button:hover { background: rgba(58,70,184,.25); }
  .casc-tools button.on { color: #fff; background: #3a46b8; border-color: #3a46b8; box-shadow: 0 0 0 3px rgba(58,70,184,.25); }
  .casc-tools button.clr { color: var(--muted); background: transparent; border-color: var(--border-2); }
  .casc-tools button.clr:hover { color: var(--down); border-color: rgba(20,22,28,.6); }
  .casc-tools button.clr i { font-style: normal; color: var(--text); }
  #ring.rmode .casc-cell { cursor: crosshair; }
  .casc-cell svg .yaxis { cursor: ns-resize; }
  /* resizable sections (2026-12-06): a handle between the rows and between the lower panels */

  .casc-zoom { position: absolute; left: 6px; bottom: 5px; z-index: 4; display: flex; gap: 3px; opacity: .55; }
  .casc-cell:hover .casc-zoom { opacity: 1; }
  .casc-zoom b { width: 20px; height: 18px; display: flex; align-items: center; justify-content: center; border-radius: 5px; cursor: pointer;
                 font-size: 13px; color: #22252d; background: rgba(158,158,160,.92); border: 1px solid var(--border-2); }
  .casc-zoom b:hover { background: rgba(58,70,184,.3); color: #fff; }

  /* drawing toolbar (2026-12-06) */
  .casc-tools button.tool { padding: 4px 8px; min-width: 30px; font-size: 12px; }
  .casc-tools button.tool.on { color: #fff; background: #3a46b8; border-color: #3a46b8; }
  .casc-tools button.undo { color: var(--muted); background: transparent; border-color: var(--border-2); padding: 4px 8px; }
  .casc-tools button.undo:disabled { opacity: .35; cursor: default; }
  .casc-tools .tsep { width: 1px; height: 18px; background: var(--border-2); margin: 0 2px; }
  /* ADX WIZARD (2026-11-29): a headline chip under the RECT tools, click
     opens the full read -- what ADX says on 4H/1H and how that should
     look on 30M/10M/5M. Display only. */
  .casc-wiz { position: relative; z-index: 5; min-width: 0; flex: 1; display: flex; }
  .casc-wiz .wiz-body { position: absolute; left: 0; top: calc(100% + 6px); width: min(470px, calc(100vw - 40px)); }
  .wiz-head { display: inline-flex; align-items: center; gap: 8px; cursor: pointer; font-size: 11.5px; font-weight: 700;
              color: var(--text); background: rgba(158,158,160,.94); border: 1px solid var(--border-2); border-radius: 8px;
              padding: 5px 11px; box-shadow: 0 4px 14px rgba(0,0,0,0.105); max-width: 100%; white-space: nowrap;
              overflow: hidden; text-overflow: ellipsis; user-select: none; }
  .wiz-head b { font-size: 10px; letter-spacing: 1.3px; color: #2a3594; font-weight: 800; }
  .wiz-head:hover { border-color: rgba(168,128,10,.6); }
  .wiz-head .dim { color: var(--dim); font-weight: 600; }
  .wiz-body { margin-top: 6px; background: #9c9c9d; border: 1px solid var(--border-2); border-radius: 10px;
              box-shadow: 0 14px 40px rgba(0,0,0,0.18); font-size: 12px; padding: 10px 13px 11px; max-height: 62vh; overflow: auto; }
  .wiz-body[hidden] { display: none; }
  .wiz-sec { font-size: 9.5px; letter-spacing: 1.3px; font-weight: 800; color: var(--dim); margin: 9px 0 4px; }
  .wiz-sec:first-child { margin-top: 0; }
  .wiz-row { display: grid; grid-template-columns: 36px 1fr auto; gap: 8px; align-items: center;
             padding: 4px 0; border-top: 1px solid rgba(158,158,160,.7); }
  .wiz-row .tf { font-weight: 800; color: #22252d; }
  .wiz-row .adx { font-weight: 800; white-space: nowrap; }
  .wiz-row .dir { font-weight: 700; white-space: nowrap; }
  .wiz-row .why { color: var(--muted); font-size: 11.5px; }
  .wiz-tag { font-size: 10px; font-weight: 800; padding: 1px 7px; border-radius: 10px; border: 1px solid var(--border-2);
             color: var(--muted); display: inline-block; white-space: nowrap; }
  .wiz-tag.with { color: var(--up); border-color: rgba(58,70,184,.6); background: rgba(58,70,184,.1); }
  .wiz-tag.against { color: var(--down); border-color: rgba(20,22,28,.6); background: rgba(20,22,28,.1); }
  .wiz-tag.none { color: #7d5a00; border-color: rgba(58,70,184,.5); background: rgba(58,70,184,.08); }
  .wiz-text { color: var(--muted); line-height: 1.55; }
  .wiz-text b { color: var(--text); }
  .wiz-text p { margin: 0 0 6px; }
  .wiz-note { color: var(--dim); font-size: 10.5px; margin-top: 8px; border-top: 1px solid rgba(158,158,160,.7); padding-top: 6px; }
  .bull { color: var(--up); } .bear { color: var(--down); }
  @keyframes cascfade { from { opacity: .35; } to { opacity: 1; } }
  @media (max-width: 1100px) {  .casc-cell { flex-basis: 50%; } }

  /* TradingView-style crosshair */

  .hint { color: #5a5d64; font-size: 10.5px; margin: -4px 2px 12px; letter-spacing: .2px; }
</style>
</head>
<body>
<div id="top">
  <h1>TV<span>3</span></h1>
  <div class="cash" id="timer"></div>
  <div class="cash" id="cash">loading markets…</div>
  <button id="themebtn" title="switch between the gray theme and the dark theme (remembered)" onclick="document.cookie='tv3theme='+(document.cookie.indexOf('tv3theme=gray')>=0?'dark':'gray')+';path=/;max-age=31536000';location.reload()">◐ THEME</button>
</div>
<div id="shell">
<div id="main">
  <div id="head"></div>
  <div id="nsbar"></div>
  <div id="chsum"></div>
  <div id="err" hidden></div>
  <div id="ring">
    <div id="news" class="open"></div>
    <div id="rg-grid">
      <div class="rg-slot" data-slot="a"></div>
      <div class="rg-centre" id="rg-centre"><div class="rg-top"></div><div id="rg-svgbox"><svg></svg></div><div class="rg-board"></div><div id="rg-tip" hidden></div></div>
      <div class="rg-slot" data-slot="b"></div>
      <div class="rg-slot" data-slot="c"></div>
      <div class="rg-slot" data-slot="d"></div>
    </div>
  </div>
  <div id="toasts"></div>
</div>
</div>
<script>
'use strict';
const BAR_SEC = { '5m':300, '10m':600, '15m':300, '30m':600, '1h':900, '4h':3600, '6h':21600, '12h':43200 };   // hybrid blocks hold the LOWER tf's candles: 15m = 5m bars, 30m = 10m, 1h = 15m, 4h = 1h
const ADX_LOWER_H = 120, ADX_LEVEL_JS = 20;   // smart_app_2's PAR_LOWER_H / ADX_LEVEL
/* Impulse MACD [LazyBear] style, copied from the user's IMACD_LB style
   sheet (2026-11-28): Pine's mdc has four states (lime / green / red /
   orange); the user set Color 0 = Color 1 = green and Color 2 = Color 3
   = red, so both bull states draw green and both bear states red. The
   same colors paint the price candles ("Bar Color" on). MidLine gray,
   signal line yellow (TradingView's color.yellow), ImpulseHisto off. */
const IMACD_COL = { lime: '#418a44', green: '#418a44', red: '#b61522', orange: '#b61522' };
// Measured from the user's style-sheet screenshot (2026-11-29): MidLine
// #6f7177, signal #7a6300, histogram swatches = the same green/red at
// ~60% opacity over the dark panel (#347538 / #a12631 on #949497).
const IMACD_MID = '#6f7177', IMACD_SIG = '#7a6300';
const imacdColor = (im, i) => (im && im.color && im.color[i] && IMACD_COL[im.color[i]]) || null;
const SRC_LABEL = { onetrading: 'Revolut X Futures contract (One Trading)', binance: 'Binance spot (fallback)', revx: 'Revolut X spot (fallback)' };
let assets = [], curTicker = null;
const $ = s => document.querySelector(s);
const esc = s => String(s).replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const fmtPrice = v => v == null ? '—'
  : v >= 1000 ? v.toLocaleString(undefined,{maximumFractionDigits:1})
  : v >= 100 ? v.toFixed(2) : v >= 1 ? v.toFixed(4) : v.toPrecision(4);
const fmtUsd = v => v == null ? '—' : '$' + v.toLocaleString(undefined,{maximumFractionDigits:2});

async function getJson(url) {
  const r = await fetch(url);
  if (!r.ok) throw new Error(url + ' -> ' + r.status);
  return r.json();
}

/* ── the markets (ring nodes) ── */
async function loadAssets() {
  try {
    const d = await getJson('/api/assets');
    assets = d.assets || [];
    $('#cash').textContent = d.error ? ('markets error: ' + d.error)
      : `Revolut X Futures · ${assets.length} markets`;
    renderRingSvg(); renderRingInfo(); renderRingBoard();
    // ?t=SOL opens on that market (deep link / screenshots); ?t=- opens with none selected
    const want = (new URLSearchParams(location.search).get('t') || '').toUpperCase();
    if (!curTicker && assets.length && want !== '-') selectAsset(assets.some(a => a.ticker === want) ? want : assets[0].ticker);
  } catch (e) { $('#cash').textContent = 'markets error: ' + e.message; }
}
/* ── data ── */
/* RING ONLY since 2026-12-09 (user): the CASCADE and LONG | SHORT views,
   the gate journal, the big screen and the old card charts were removed;
   the panels are still drawn by the casc* code, the gates still come from
   /api/tv2board (tiers, chips, alerts). */
async function selectAsset(t) {
  curTicker = t;
  cascadePayload = null; cascView = {}; cascYView = {}; drawSel = null; drawDraft = null; drawMove = null; drawHist = [];
  renderHead(); renderCascade();
  try { renderNsBar(); } catch (e) {}          // may run before the NSDT bar's state is declared
  loadCascade();
}

const fmtCompact = v => v == null ? '—'
  : '$' + (v >= 1e9 ? (v/1e9).toFixed(2) + 'B' : v >= 1e6 ? (v/1e6).toFixed(2) + 'M'
         : v >= 1e3 ? (v/1e3).toFixed(1) + 'K' : v.toFixed(0));

function renderHead() {
  if (!curTicker) { $('#head').innerHTML = rectToolsHtml() + `<div class="casc-wiz">${wizHtml()}</div>`; return; }
  const a = assets.find(x => x.ticker === curTicker);
  const b5 = cascadePayload && cascadePayload.ticker === curTicker
    ? cascadePayload.timeframes['5m'] : null;
  const last = b5 && b5.candles ? b5.candles[b5.candles.length - 1].c : (a && a.price);
  const ch = a && a.change_24h;
  const cls = (ch || 0) >= 0 ? 'up' : 'down';
  const chTxt = ch == null ? '—' : (ch >= 0 ? '+' : '') + ch.toFixed(2) + '%';
  // the strip is the calendar line now; the instrument keeps only a
  // compact name + price at the left (stats moved out 2026-12-01)
  $('#head').innerHTML =
    `<div class="sym" title="${a ? esc(a.code) : ''} · Revolut X Futures · ${cascadePayload && cascadePayload.source ? esc(SRC_LABEL[cascadePayload.source] || cascadePayload.source) : 'loading…'}">` +
      `<span class="tk">${esc(curTicker)}</span><span class="px ${cls}">${fmtPrice(last)}<small>${chTxt}</small></span></div>` +
    rectToolsHtml() + `<div class="casc-wiz">${wizHtml()}</div>`;
}

/* ── economic calendar (Myfxbook) ── the RING's news panel ── */
let calData = null, calShowLow = false;
try { calShowLow = localStorage.getItem('tv2CalLow') === '1'; } catch (e) {}
function calLowToggle() {
  calShowLow = !calShowLow;
  try { localStorage.setItem('tv2CalLow', calShowLow ? '1' : '0'); } catch (e) {}
  renderNews();
}
const CAL_RANK = { high: 3, med: 2, low: 1, none: 0 };
const CAL_SOON_MS = 30 * 60000;
async function loadCalendar() {
  try { calData = await getJson('/api/tv2calendar'); }
  catch (e) { calData = calData || { events: [], error: e.message }; }
  renderNews();
}
// the next not-yet-released high/med event; several at the same minute
// -> the highest impact one, with a "+N" count for the rest
// severity of a release GROUP (events at the same minute): red when a
// HIGH is in it, yellow when the heaviest is MED, green when LOW only
const calSev = evs => evs.some(e => e.impact === 'high') ? 'red' : evs.some(e => e.impact === 'med') ? 'yellow' : 'green';
const calLeft = ms => {
  const s = Math.max(0, Math.round(ms / 1000));
  const d = Math.floor(s / 86400), h = Math.floor(s % 86400 / 3600), m = Math.floor(s % 3600 / 60);
  return d ? `${d}d ${h}h` : h ? `${h}h ${String(m).padStart(2, '0')}m` : `${m}m`;
};
// currency, else country -- blank when the title already starts with it
// ("OPEC and non-OPEC Ministerial Meeting" must not read "OPEC OPEC ...")
const calWho = e => { const w = e.ccy || e.country || '';
  return w && e.title.toLowerCase().startsWith(w.toLowerCase()) ? '' : w; };
// countdowns tick between fetches; the server re-asks Myfxbook every 10 min
setInterval(renderNews, 30000);
loadCalendar();
setInterval(loadCalendar, 300000);

function niceTicks(lo, hi, count) {
  const rough = (hi - lo) / count;
  if (!(rough > 0)) return [lo];
  const mag = Math.pow(10, Math.floor(Math.log10(rough)));
  const step = [1,2,2.5,5,10].map(m => m*mag).find(s => s >= rough);
  const out = [];
  for (let v = Math.ceil(lo/step)*step; v <= hi; v += step) out.push(v);
  return out;
}
function timeText(t, withDate) {
  const d = new Date(t*1000);
  const hm = `${String(d.getHours()).padStart(2,'0')}:${String(d.getMinutes()).padStart(2,'0')}`;
  return withDate ? `${d.getMonth()+1}/${d.getDate()} ${hm}` : hm;
}
/* Adaptive Market Profile channel -- compact, high-contrast edition
   (user, 2026-11-26: "smaller, clearer, visible on every timeframe").
   The pane's price scale now ALWAYS includes the channel (cascPanelSvg
   fits the visible part of both edges), so the channel is on screen on
   every panel instead of being cut off above/below the candles. Edges
   are crisp 1.3px lines -- brick for the upper (resistance) edge,
   sea-green for the lower (support) edge -- over a faint tint carrying
   the channel's direction (green rising / red falling), with a dashed
   slate midline and thin dashed steel-blue most-active levels. The old
   in-chart RESISTANCE/SUPPORT words are gone: mpAxisTagsSvg puts a small
   R/S price tag on the axis strip instead. The activity profile (bars at
   the window start) stays but slim -- at most 7% of the pane / 48px --
   so it never eats into the candles. oi/ni may be fractional. */
const MP_RES = '#26282e', MP_SUP = '#26282e', MP_MID = '#5e6168', MP_ACT = '#5a68aa';
function mpOverlaySvg(mp, oi, ni, slopeScale, g, y, lvl) {
  const big = lvl === 2, bold = !!lvl;
  const x0 = g.x(oi), x1 = g.x(ni);
  if (!(x1 > x0)) return '';
  const xR = g.xEnd;
  const at = (a, b, x) => a + (b - a) * (x - x0) / (x1 - x0);
  const ch = mp.channel;
  const rising = ch.regression_end > ch.regression_start;
  const tint = rising ? '58,70,184' : '20,22,28';
  let out = `<polygon points="${x0},${y(ch.upper_start)} ${xR},${y(at(ch.upper_start, ch.upper_end, xR))} ` +
            `${xR},${y(at(ch.lower_start, ch.lower_end, xR))} ${x0},${y(ch.lower_start)}" ` +
            `fill="rgba(${tint},${rising ? 0.06 : 0.035})"/>`;
  const line = (a, b, col, w, dash, op) =>
    `<line x1="${x0}" y1="${y(a)}" x2="${xR}" y2="${y(at(a, b, xR))}" stroke="${col}"` +
    ` stroke-width="${w}"${dash ? ` stroke-dasharray="${dash}"` : ''} opacity="${op}" stroke-linecap="round"/>`;
  out += line(ch.upper_start, ch.upper_end, MP_RES, big ? 3.2 : bold ? 1.8 : 1.3, null, 0.95);
  out += line(ch.lower_start, ch.lower_end, MP_SUP, big ? 3.2 : bold ? 1.8 : 1.3, null, 0.95);
  // (the dashed regression midline, the dotted most-active levels and the
  // window-start marker were REMOVED 2026-12-06 -- user: "remove all
  // unnecessary lines"; the channel edges, NSDT, S/R and candles stay)
  const secs = mp.sections || [];
  if (secs.length) {
    const maxW = Math.max(16, Math.min(g.W * 0.07, (x1 - x0) * 0.15, 48));
    secs.forEach(s => {
      const yT = y(s.price_high_start), yB = y(s.price_low_start);
      const h = Math.max(1, yB - yT - 1);
      const w = maxW * (s.activity_pct || 0);
      if (w < 0.5) return;
      const dim = big ? 0.55 : bold ? 0.7 : 1;      // the boxes sit behind bigger candles
      const fill = s.is_most_active ? `rgba(111,143,192,${(0.8 * dim).toFixed(2)})`
                 : `rgba(111,143,192,${((0.12 + 0.35 * (s.activity_pct || 0)) * dim).toFixed(2)})`;
      out += `<rect x="${x0}" y="${yT.toFixed(1)}" width="${w.toFixed(1)}" height="${h.toFixed(1)}" fill="${fill}"/>`;
    });
  }
  return out;
}

/* Channel edge values over a bar-index range (for the price fit): the
   edges run linearly from the window's first bar to its last and are
   extended at the same slope, so any index maps to a price. */
function mpEdgeRange(mp, iA, iB) {
  const ch = mp && mp.channel, oi = mp && mp.oldest_index, ni = mp && mp.newest_index;
  if (!ch || !(ni > oi)) return null;
  const at = (a, b, i) => a + (b - a) * (i - oi) / (ni - oi);
  const vals = [at(ch.upper_start, ch.upper_end, iA), at(ch.upper_start, ch.upper_end, iB),
                at(ch.lower_start, ch.lower_end, iA), at(ch.lower_start, ch.lower_end, iB)];
  return { lo: Math.min(...vals), hi: Math.max(...vals) };
}

/* R / S price tags for the channel's two edges at the right edge, on the
   price-axis strip (drawn OUTSIDE the plot clip), in the edge colors;
   pushed apart when the channel is thin so they never overlap. */
function mpAxisTagsSvg(mp, g, y, fs, padR, PH, padT, padB) {
  if (!mp || !mp.channel) return '';
  const oi = mp.oldest_index, ni = mp.newest_index;
  const x0 = g.x(oi), x1 = g.x(ni);
  if (!(x1 > x0)) return '';
  const ch = mp.channel, xR = g.xEnd;
  const at = (a, b) => a + (b - a) * (xR - x0) / (x1 - x0);
  const th = Math.round(12 * fs);
  const fmtTag = v => v >= 1000 ? v.toLocaleString(undefined, { maximumFractionDigits: 0 }) : fmtPrice(v);
  const tags = [
    { v: at(ch.upper_start, ch.upper_end), col: MP_RES, k: 'R' },
    { v: at(ch.lower_start, ch.lower_end), col: MP_SUP, k: 'S' },
  ].map(t => Object.assign(t, { yy: Math.min(Math.max(y(t.v), padT + th / 2), PH - padB - th / 2) }));
  if (tags[1].yy - tags[0].yy < th + 1) {
    const m = (tags[0].yy + tags[1].yy) / 2;
    tags[0].yy = m - th / 2 - 0.5; tags[1].yy = m + th / 2 + 0.5;
  }
  return tags.map(t =>
    `<rect x="${g.xEnd + 1}" y="${(t.yy - th / 2).toFixed(1)}" width="${padR - 2}" height="${th}" rx="2" fill="${t.col}" opacity="0.92"/>` +
    `<text x="${g.xEnd + 4}" y="${(t.yy + 3.2 * fs).toFixed(1)}" font-size="${(8.5 * fs).toFixed(1)}" font-weight="800" fill="#ffffff">${t.k} ${fmtTag(t.v)}</text>`
  ).join('');
}

/* NSDT HAMA trend line, exactly as the Parallel tab draws it: each
   segment in its own gradient color (green/red family by bull/bear side). */
/* The indicator's raw gradient is pure neon rgb() -- blended 45% toward
   slate here so the line keeps its bull/bear/transition meaning but reads
   like a terminal, not a toy (user, 2026-11-26). */
const _muteCache = {};
function muteCol(col) {
  if (!col) return '#2c2f36';
  if (_muteCache[col]) return _muteCache[col];
  const m = col.match(/rgb\((\d+),(\d+),(\d+)\)/);
  if (!m) return col;
  const t = 0.45;
  const r = Math.round(+m[1] * 0.62 * (1 - t) + 70 * t);
  const g2 = Math.round(+m[2] * 0.62 * (1 - t) + 60 * t);
  const b2 = Math.round(+m[3] * 0.62 * (1 - t) + 95 * t);
  return (_muteCache[col] = `rgb(${r},${g2},${b2})`);
}

function nsdtLineSvg(ns, g, y, n, w) {
  if (!ns || !ns.ma) return '';
  let out = '';
  const sw = w || 1.2;
  const i0 = Math.max(1, g.first - 1), i1 = Math.min(n - 1, g.last + 1);
  for (let i = i0; i <= i1; i++) {
    if (ns.ma[i - 1] == null || ns.ma[i] == null) continue;
    out += `<line x1="${g.x(i - 1)}" y1="${y(ns.ma[i - 1])}" x2="${g.x(i)}" y2="${y(ns.ma[i])}" ` +
           `stroke="${muteCol(ns.color[i])}" stroke-width="${sw}"/>`;
  }
  return out;
}

function candlesSvg(candles, g, y, bw, barCol, ww, glowId) {
  // barCol(i) -> color or null: the Impulse MACD "Bar Color" (Pine's
  // barcolor paints wick AND body with mdc); default up/down otherwise;
  // ww = wick width (the 4H draws 1.5)
  // LAMP candles (user, 2026-12-12: "every candle has its footprint
  // behind the scenes ... brighten the candles that are going strong
  // like a light lamp"): no per-trade footprint exists for these feeds,
  // so the stand-in is the bar's own tape -- volume >= 3x the average of
  // the previous 20 bars AND a conviction body (>= 60% of the range).
  // Calibrated 2026-12-12 on ETH/BTC/DOGE, all tfs: ~4-7% of bars. Such
  // a bar is drawn brighter with a radial LIGHT HALO behind it (the
  // first version blurred the candle itself -- user asked for another
  // way the same day). LIVE lamp (user 2026-12-13, "light up faster"):
  // the FORMING bar glows early -- with a PULSING halo -- once its volume
  // has ALREADY reached 3x the average of a full bar (so the volume half
  // of the rule is guaranteed to hold at the close) and the body is >=
  // 70% of the range so far. Calibrated on 10 assets x 15m/30m/1h built
  // from 5m sub-bars: 53-70% of live lamps confirm at the close, firing
  // at ~55-68% of the bar's life; volume-pace projection (v/frac) was
  // tried and REJECTED (20-40% precision). A lamp marks unusual activity
  // NOW -- measured: it does NOT predict the next bar's direction
  // (47.0% continuation vs 48.3% base rate).
  let out = '';
  const wick = ww || 1;
  const i0 = Math.max(0, g.first-1), i1 = Math.min(candles.length-1, g.last+1);
  let pref = null;
  if (glowId) {
    pref = new Float64Array(candles.length + 1);
    for (let i = 0; i < candles.length; i++) pref[i + 1] = pref[i] + (candles[i].v || 0);
  }
  for (let i = i0; i <= i1; i++) {
    const k = candles[i], xx = g.x(i);
    const up = k.c >= k.o, painted = barCol && barCol(i);
    let strong = false, live = false;
    if (pref && i >= 20 && (k.v || 0) > 0) {
      const avg = (pref[i] - pref[i - 20]) / 20, rng = k.h - k.l;
      if (avg > 0 && rng > 0) {
        if (i < candles.length - 1) strong = k.v / avg >= 3 && Math.abs(k.c - k.o) / rng >= 0.6;
        else live = k.v / avg >= 3 && Math.abs(k.c - k.o) / rng >= 0.7;
      }
    }
    const lit = strong || live;
    const col = painted || (lit ? (up ? '#2438ff' : '#000000') : up ? '#3a46b8' : '#14161c');
    const rim = col;
    const top = y(Math.max(k.o,k.c)), bot = y(Math.min(k.o,k.c));
    const bwI = Math.max(1, Math.round(bw)), xL = Math.round(xx - bwI / 2), xW = xL + Math.max(1, bwI) / 2;
    const yT = Math.round(top), h = Math.max(1, Math.round(bot) - yT);
    // zoomed out (narrow slots): plain bar, no rim -- a rim on a 1-3 px body turns neighbours into mush
    const piece = `<line x1="${xW}" y1="${Math.round(y(k.h))}" x2="${xW}" y2="${Math.round(y(k.l))}" stroke="${col}" stroke-width="${bwI >= 5 ? wick : 1}" shape-rendering="crispEdges"/>` +
           (bwI >= 5 ? `<rect x="${xL + 0.5}" y="${yT + 0.5}" width="${bwI - 1}" height="${Math.max(1, h - 1)}" fill="${col}" stroke="${rim}" stroke-width="1" shape-rendering="crispEdges"/>`
                     : `<rect x="${xL}" y="${yT}" width="${bwI}" height="${h}" fill="${col}" shape-rendering="crispEdges"/>`);
    if (lit) {
      const yH = y(k.h), yL = y(k.l);
      const pulse = live ? `<animate attributeName="opacity" values="1;.35;1" dur="1.4s" repeatCount="indefinite"/>` : '';
      out += `<ellipse cx="${xx.toFixed(1)}" cy="${((yH + yL) / 2).toFixed(1)}" rx="${Math.max(bwI * 2.6, 12).toFixed(1)}" ry="${((yL - yH) / 2 + bwI * 2.2).toFixed(1)}" fill="url(#${glowId}${up ? 'U' : 'D'})">${pulse}</ellipse>`;
    }
    out += piece;
  }
  return out;
}

/* ── live chart pattern (smart_app_2's Bullish-tab engine, both biases) ── */
function hydratePattern(p) {
  if (!p) return null;
  const out = Object.assign({}, p);
  if (p.type === 'lines' || p.type === 'flag') {
    out.upper = { atIndex: i => p.upper.slope * i + p.upper.intercept };
    out.lower = { atIndex: i => p.lower.slope * i + p.lower.intercept };
  } else if (p.type === 'curve') {
    out.fit = { at: x => p.fit.a * x * x + p.fit.b * x + p.fit.c };
  }
  return out;
}

/* smart_app_2's drawPatternOverlay, unchanged: dashed boundary lines /
   neckline+pivot circles / fitted curve, plus the measured-move TARGET
   arrow off the right edge. */
function drawPatternOverlay(x, y, candles, pattern) {
  if (!pattern) return '';
  const n = candles.length;
  const color = pattern.bias === 'bull' ? '#3a46b8' : '#14161c';
  let s = `<g class="pattern-overlay">`;
  if (pattern.type === 'lines' || pattern.type === 'flag') {
    const i0 = pattern.type === 'flag' ? pattern.poleEnd : pattern.fromIndex;
    const i1 = n - 1;
    s += `<line x1="${x(i0)}" y1="${y(pattern.upper.atIndex(i0))}" x2="${x(i1)}" y2="${y(pattern.upper.atIndex(i1))}" stroke="${color}" stroke-width="1.5" stroke-dasharray="3,2"/>`;
    s += `<line x1="${x(i0)}" y1="${y(pattern.lower.atIndex(i0))}" x2="${x(i1)}" y2="${y(pattern.lower.atIndex(i1))}" stroke="${color}" stroke-width="1.5" stroke-dasharray="3,2"/>`;
    if (pattern.type === 'flag') {
      s += `<line x1="${x(pattern.poleStart)}" y1="${y(candles[pattern.poleStart].o)}" x2="${x(pattern.poleEnd)}" y2="${y(candles[pattern.poleEnd].c)}" stroke="${color}" stroke-width="2"/>`;
    }
  } else if (pattern.type === 'neckline') {
    const firstI = pattern.points.reduce((m, p) => Math.min(m, p.i), n - 1);
    s += `<line x1="${x(firstI)}" y1="${y(pattern.necklinePrice)}" x2="${x(n - 1)}" y2="${y(pattern.necklinePrice)}" stroke="${color}" stroke-width="1.5" stroke-dasharray="3,2"/>`;
    pattern.points.forEach(p => {
      s += `<circle cx="${x(p.i)}" cy="${y(p.v)}" r="3" fill="none" stroke="${color}" stroke-width="1.5"/>`;
    });
  } else if (pattern.type === 'curve') {
    let dd = '';
    for (let i = 0; i < n; i++) dd += (i === 0 ? 'M' : 'L') + x(i) + ' ' + y(pattern.fit.at(i)) + ' ';
    s += `<path d="${dd}" fill="none" stroke="${color}" stroke-width="1.5" stroke-dasharray="3,2"/>`;
    s += `<line x1="${x(0)}" y1="${y(pattern.rimPrice)}" x2="${x(n - 1)}" y2="${y(pattern.rimPrice)}" stroke="${color}" stroke-width="1" stroke-dasharray="2,2" opacity="0.6"/>`;
  }
  const lastX = x(n - 1) + 10;
  const fromY = y(candles[n - 1].c);
  const toY = y(pattern.target);
  const dir = toY >= fromY ? 1 : -1;
  s += `<line x1="${lastX}" y1="${fromY}" x2="${lastX}" y2="${toY - dir * 5}" stroke="${color}" stroke-width="1.25"/>`;
  s += `<polygon points="${lastX - 3},${toY - dir * 5} ${lastX + 3},${toY - dir * 5} ${lastX},${toY}" fill="${color}"/>`;
  s += `<text x="${lastX + 5}" y="${(fromY + toY) / 2}" font-size="8" fill="${color}">TARGET</text>`;
  return s + `</g>`;
}

/* Shaded detection window + name + overlay + trigger line, like the
   Parallel tab's mp chart. `xOf` maps a window-bar index to screen x
   (scale=16 when a 4h pattern is drawn on the 15m axis). */
function livePatternSvg(lp, win, g, y, xOf, scale, H, pT, pB) {
  if (!lp || !lp.pattern || win.length < 2) return '';
  const acting = lp.status === 'acting';
  const bull = lp.pattern.bias === 'bull';
  const col = acting ? (bull ? '#3a46b8' : '#14161c') : '#4a57c9';
  const bx = xOf(0) - g.barW * scale / 2;
  const bw = Math.max(2, xOf(win.length - 1) + g.barW * scale / 2 - bx);
  const top = pT || 0, ph = H - top - (pB || 0);
  const fsz = Math.max(10.5, Math.min(16, H / 38));
  let s = `<rect x="${bx}" y="${top}" width="${bw}" height="${ph}" fill="${col}" fill-opacity="0.06"/>` +
    `<line x1="${bx}" y1="${top}" x2="${bx}" y2="${top + ph}" stroke="${col}" stroke-dasharray="2,3" opacity="0.6"/>` +
    `<text x="${bx + 4}" y="${top + ph - 5}" font-size="${fsz.toFixed(1)}" font-weight="700" fill="${col}" ` +
    `stroke="#949494" stroke-width="2.5" paint-order="stroke">${esc(lp.pattern.name)} ${bull ? '▲' : '▼'}</text>`;
  s += drawPatternOverlay(xOf, y, win, hydratePattern(lp.pattern));
  s += `<line x1="${bx}" y1="${y(lp.trigger)}" x2="${g.xEnd}" y2="${y(lp.trigger)}" stroke="${col}" ` +
       `stroke-width="1" stroke-dasharray="5,3" opacity="0.7"/>`;
  return s;
}

window.addEventListener('resize', () => { if (cascadePayload) CASC_TFS.forEach(cascSchedule); });

/* ── candle cascade strip: 5m → 10m → 30m → 1h → 4h ──
   One row of five small charts (user's sketch), same indicators (MP
   channel, NSDT, ADX), each with its own forming-candle highlight and
   close countdown (FORMING strip under the header); panels widen toward
   the higher timeframes. Refreshes
   every 5 minutes (its own self-scheduling loop); countdown labels tick
   locally every 30s between refreshes. */
const CASC_TFS = ['5m','10m','15m','30m','1h','4h','6h','12h'];   // every block the payload carries (15m / 6h / 12h = RING view only)
// the RING view's two LAYERS (user's sketch 2026-12-06): three panels --
// left, right, bottom (wide) -- showing L1 = 5M · 15M · 30M or L2 = 1H · 4H · 1D
// (2026-12-07: L2 = 1H · 4H · 6H · 12H -- four panels, the bottom row splits in two)
// (2026-12-09: L3 = LADDER -- one 5M chart with 15M · 30M · 1H · 4H rungs, key 3)
const RING_LAYERS = { L1: ['15m', '30m'], L2: ['1h', '4h'] };   // L1 mirrors L2 since 2026-12-12 (user: "make it as the L2 logic"); the 5M-sketch layout is retired
let ringLayer = 'L2';
try { const rl = localStorage.getItem('tv2RingLayer'); ringLayer = RING_LAYERS[rl] ? rl : 'L2'; } catch (e) {}
const ringTfs = () => RING_LAYERS[ringLayer];
/* L3 LADDER (2026-12-09): the 5M pane is the one time axis; every other
   timeframe is a lane of aligned blocks above it (15M = 3 candles, 30M = 6,
   1H = 12, 4H = 48 -- UTC-aligned, so block edges meet candle edges), the
   economic releases are vertical lines through everything. Display only.
   View state (zoom / pan) lives under its own key 'L3:5m' so the L1 5M
   panel and the ladder never tangle. Settings in localStorage tv2Ladder. */
const l3On = () => ringLayer === 'L3';
const l2On = () => ringLayer === 'L2';
/* TV3 hybrid panels (user, 2026-12-09 night: "the 1h and 4h channels must
   not move, just add buttons for the 15 min channel ... and the 1h channel
   on the 4h"): the panel always draws the HIGHER tf's indicators on the
   finer candles; one header button overlays the finer tf's OWN channel
   (computed on the candles shown) in that tf's LINK_COL colour -- 15M CH on
   the 1H panel, 1H CH on the 4H panel. State in localStorage tv3Hyb. */
const HYB = { '4h': { hi: '4H', lo: '1H', loKey: '1h', col: '#496382' }, '1h': { hi: '1H', lo: '15M', loKey: '15m', col: '#3d7a8e' },
              '30m': { hi: '30M', lo: '10M', loKey: '10m', col: '#335b98' }, '15m': { hi: '15M', lo: '5M', loKey: '5m', col: '#4a6481' } };   // L1 pair (2026-12-12)
const SR_LO_COL = '#405e8b';
/* GOLD S/R (user, 2026-12-12: "coloured in gold if between the different
   graphs they are equal"): a level that BOTH panels of the current layer
   show -- its zone overlaps a zone drawn on the other panel (15M<->30M on
   L1, 1H<->4H on L2). Only levels whose set is switched ON over there
   count, so the gold always means "you can see it on both charts". */
const SR_GOLD = '#7d5a00';
function srOtherZones(tf) {
  const pair = ringTfs().filter(t => HYB[t]), other = pair.find(t => t !== tf);
  if (!other || !cascadePayload) return null;
  const b = cascadePayload.timeframes[other];
  if (!b) return null;
  // only the other panel's PRIMARY (higher-tf) S/R counts: its finer set
  // is by construction the same series as this panel's primary one (the
  // 4H panel's 1h-S/R == the 1H panel's own S/R), which made EVERY line
  // gold on the first try (measured 2026-12-12) and said nothing
  const st = hybSt(other);
  if (!st.srHi || !b.srv2 || !b.srv2.zones || !b.srv2.zones.length) return null;
  return b.srv2.zones;
}
const srMatch = zs => z => {
  // zones must overlap AND the drawn MIDLINES must sit within 0.25% of
  // each other (user 2026-12-12: a 23-USD-wide 30m zone turned a 15m line
  // gold 7.5 USD away from its own line -- price below one, above the
  // other; gold must mean "the same price on both charts")
  if (!zs) return false;
  const m = (z.up + z.dn) / 2;
  return zs.some(o => z.up >= o.dn && o.up >= z.dn && Math.abs((o.up + o.dn) / 2 - m) / m <= 0.0025);
};      // the finer tf's S/R (was bright purple #650ebd)
/* CHANNEL PICKER + ORDER BLOCKS (user, 2026-12-22: "the channels on 15 min,
   30 min, 1 h and 4 h to be placed as buttons options to choose if i want
   to be shown" + "some order block ... apply automatically").
   CH buttons: every hybrid panel carries 15M / 30M / 1H / 4H CH. The panel's
   OWN timeframe is the main channel (profile, R/S tags, fitted to the price
   scale) and starts ON; any other one is that timeframe's own channel from
   the payload, re-plotted on this panel's time axis in its LINK colour. A
   SMALLER timeframe's channel is fitted to the scale, a BIGGER one is
   clipped (edge tags "4H R ▴ / S ▾") so it never squeezes the candles.
   ORDER BLOCKS (obZones): computed here on the candles the panel shows,
   closed bars only. Swings = 5-bar pivots. A close above the last swing
   high is a bullish break: the block is the lowest-low candle between that
   swing and the break (bearish = mirror, highest-high candle). The box is
   OB_LEN candles long and is removed once price trades through its far
   edge; the 4 newest live blocks per side are drawn. Display only, never an order. */
/* The auto-period often picks the SAME stretch of time on neighbouring
   timeframes (measured 2026-12-27 on TAO: 15m = 370 bars, 30m = 180, 1h =
   90 -- all ~90 hours), so their channels land on top of each other and a
   freshly switched-on channel was invisible under the main one (user: "on
   1 h time frame neither button for channel is working"). Extra channels
   are therefore DASHED, each timeframe with its own rhythm, so every colour
   shows through, and their labels sit side by side. */
const CH_DASH = { '15m': '3,5', '30m': '9,6', '1h': '16,6', '4h': '24,7' };
const CH_TFS = ['15m', '30m', '1h', '4h'], CH_SEC = { '15m': 900, '30m': 1800, '1h': 3600, '4h': 14400 };
const OB_PIVOT = 5, OB_KEEP = 4, OB_LOOKBACK = 800, OB_LEN = 60, OB_BULL = '#5563e6', OB_BEAR = '#2c2f36';   // flat blue / gray boxes, as on the user's reference chart
function hybChLines(tf, c, g) {
  if (!HYB[tf] || !cascadePayload) return [];
  const st = hybSt(tf), X = t => g.x(rectIdxAt(c, t, BAR_SEC[tf])) - g.barW / 2;
  return CH_TFS.filter(x => x !== tf && st.ch[x]).map(x => {
    const b = cascadePayload.timeframes[x], mp = b && b.market_profile, ch = mp && mp.channel;
    if (!ch || mp.t_oldest == null || mp.t_newest == null) return null;
    const half = CH_SEC[x] / 2, xa = X(mp.t_oldest + half), xb = X(mp.t_newest + half);
    if (!(xb > xa)) return null;
    const at = (p, q, px) => p + (q - p) * (px - xa) / (xb - xa);
    const x0 = Math.max(4, xa), x1 = g.xEnd;
    if (x1 <= x0) return null;
    return { tf: x, x0, x1, nofit: CH_SEC[x] > CH_SEC[tf], dash: CH_DASH[x], u0: at(ch.upper_start, ch.upper_end, x0), u1: at(ch.upper_start, ch.upper_end, x1),
             d0: at(ch.lower_start, ch.lower_end, x0), d1: at(ch.lower_start, ch.lower_end, x1) };
  }).filter(Boolean).map((L, k) => (L.lx = k * 34 * (g.fs || 1), L));      // labels side by side, never stacked on one spot
}
/* ADX ZONES (user, 2026-12-27: "a rectangle area when the adx yellow line
   is just crossing or above the 20 line and if impulse macd green line is
   above the yellow line make the rectangle a light green ... red line of
   impulse macd is below the yellow line ... a light red", on every panel
   "to see the comparison between different time zones").
   Per bar, on the panel's OWN indicators (the 15M panel = 15m ADX / IMACD):
     green = ADX >= 20 and the Impulse MACD line is GREEN and above its signal
             and DI- (the red ADX-strip line) is NOT above the ADX line
     red   = ADX >= 20 and the Impulse MACD line is RED and below its signal
             and DI+ (the green ADX-strip line) is NOT above the ADX line
   Consecutive bars in one state form one rectangle, from the first bar to
   the last, as tall as the price range traded inside it. Display only.
   BIG CANDLES (same request: "on 15 min time frame to see 30 min candles
   and on 30 min time frame ... 1 h candles"): an optional overlay of the
   next timeframe's candles, built from the candles the panel shows (UTC
   buckets) and drawn INSTEAD of them as normal solid candles (user, same
   day: "i want to see only them, not the candles behind"); the time axis
   and the indicators stay exactly where they are. */
const ZONE_G = '#16925a', ZONE_R = '#cf3a35';
const BIG_CANDLES = { '15m': { sec: 1800, lbl: '30M' }, '30m': { sec: 3600, lbl: '1H' } };
function adxZoneSvg(b, c, g, y) {
  const a = b.adx, im = b.imacd;
  if (!a || !a.adx || !im || !im.md || !im.sb) return '';
  const n = c.length, st = i => {
    const v = a.adx[i], md = im.md[i], sb = im.sb[i], col = im.color && im.color[i];
    if (v == null || md == null || sb == null || v < ADX_LEVEL_JS) return 0;
    // the ADX strip must agree (user, 2026-12-27, with a 15M screenshot: a green
    // zone was drawn while "the red line of the adx indicator is above the
    // yellow one" -> "there must be no zone at all"): no green zone while DI-
    // (red) is above the ADX line, and, mirrored, no red zone while DI+ (green) is
    const dm = a.di_minus && a.di_minus[i], dp = a.di_plus && a.di_plus[i];
    if (md > sb && (col === 'lime' || col === 'green')) return dm != null && dm > v ? 0 : 1;
    if (md < sb && (col === 'red' || col === 'orange')) return dp != null && dp > v ? 0 : -1;
    return 0;
  };
  let out = '', i = 0;
  while (i < n) {
    const s0 = st(i);
    if (!s0) { i++; continue; }
    let j = i, hi = c[i].h, lo = c[i].l;
    while (j + 1 < n && st(j + 1) === s0) { j++; if (c[j].h > hi) hi = c[j].h; if (c[j].l < lo) lo = c[j].l; }
    if (j >= g.first && i <= g.last) {
      const x0 = Math.max(4, g.x(i) - g.barW / 2), x1 = Math.min(g.xEnd, g.x(j) + g.barW / 2), col = s0 > 0 ? ZONE_G : ZONE_R;
      if (x1 - x0 >= 1) out += `<rect x="${x0.toFixed(1)}" y="${y(hi).toFixed(1)}" width="${(x1 - x0).toFixed(1)}" height="${Math.max(2, y(lo) - y(hi)).toFixed(1)}" fill="${col}" fill-opacity=".2" stroke="${col}" stroke-opacity=".55" stroke-width="1"/>`;
    }
    i = j + 1;
  }
  return out ? `<g pointer-events="none">${out}</g>` : '';
}
function bigCandleSvg(tf, c, g, y) {
  const spec = BIG_CANDLES[tf]; if (!spec || c.length < 3) return '';
  const per = spec.sec / BAR_SEC[tf];
  let out = '';
  htfGroups(c, spec.sec).forEach((q, k) => {
    if (k === 0 && c[0].t % spec.sec) return;                 // the first bucket is cut off by the window
    if (q.i0 + per - 1 < g.first || q.i0 > g.last) return;
    const o = c[q.i0].o, cl = c[q.i1].c, up = cl >= o, col = up ? '#3a46b8' : '#14161c';
    const x0 = g.x(q.i0) - g.barW / 2 + 1, x1 = g.x(q.i0 + per - 1) + g.barW / 2 - 1, xm = ((x0 + x1) / 2).toFixed(1);
    const yt = y(Math.max(o, cl)), yb = y(Math.min(o, cl));
    const w = Math.max(1, (x1 - x0) * 0.8), xb = (x0 + x1) / 2 - w / 2;     // same body-to-slot ratio as the normal candles
    out += `<line x1="${xm}" y1="${y(q.hi).toFixed(1)}" x2="${xm}" y2="${y(q.lo).toFixed(1)}" stroke="${col}" stroke-width="${w >= 8 ? 2 : 1}"/>` +
           `<rect x="${xb.toFixed(1)}" y="${yt.toFixed(1)}" width="${w.toFixed(1)}" height="${Math.max(1.5, yb - yt).toFixed(1)}" fill="${col}"/>`;
  });
  return out ? `<g pointer-events="none">${out}</g>` : '';
}
/* CHANNEL DOTS (user, 2027-01-02: "when the candles is at the bottom or on
   the top of the channel we have from the adaptive market profile, make a
   purple dot to know it"). A candle gets a purple dot ABOVE it when its high
   reaches the channel's upper edge, and BELOW it when its low reaches the
   lower edge -- "reaches" = within CH_DOT_TOL of the channel's width of the
   edge, or beyond it. Checked against every channel the panel is showing
   (its own and the extra CH buttons), from where that channel starts.
   Display only. */
const CH_DOT = '#a23be0', CH_DOT_TOL = 0.03;
function chDotSvg(mp, chLines, c, g, y, fs) {
  const eds = [];
  if (mp && mp.channel && mp.newest_index > mp.oldest_index) {
    const ch = mp.channel, oi = mp.oldest_index, ni = mp.newest_index;
    eds.push(i => { if (i < oi) return null; const k = (i - oi) / (ni - oi);
      return [ch.upper_start + (ch.upper_end - ch.upper_start) * k, ch.lower_start + (ch.lower_end - ch.lower_start) * k]; });
  }
  (chLines || []).forEach(L => { if (!(L.x1 > L.x0)) return;
    eds.push(i => { const px = g.x(i); if (px < L.x0) return null; const k = (px - L.x0) / (L.x1 - L.x0);
      return [L.u0 + (L.u1 - L.u0) * k, L.d0 + (L.d1 - L.d0) * k]; }); });
  if (!eds.length) return '';
  const r = Math.max(2.4, Math.min(g.barW * 0.5, 4.6 * (fs || 1)));
  let out = '';
  for (let i = g.first; i <= g.last && i < c.length; i++) {
    let top = false, bot = false;
    for (const e of eds) {
      const v = e(i); if (!v || !(v[0] > v[1])) continue;
      const tol = (v[0] - v[1]) * CH_DOT_TOL;
      if (c[i].h >= v[0] - tol) top = true;
      if (c[i].l <= v[1] + tol) bot = true;
    }
    const dot = yy => `<circle cx="${g.x(i).toFixed(1)}" cy="${yy.toFixed(1)}" r="${r.toFixed(1)}" fill="${CH_DOT}" stroke="#ffffff" stroke-width=".8"/>`;
    if (top) out += dot(y(c[i].h) - r - 3);
    if (bot) out += dot(y(c[i].l) + r + 3);
  }
  return out ? `<g class="chdot" pointer-events="none">${out}</g>` : '';
}
/* CHANNEL SUMMARY + POP-UP (user, 2027-01-02: "make it summarized, to have
   and pop up message"). For the selected asset, every timeframe's NEWEST
   candle is checked against that timeframe's channel with the same rule as
   the purple dots: TOP / BOTTOM / inside (with the close's position in the
   channel, 0% = bottom edge, 100% = top). Shown as the CHANNEL row under
   the NSDT bar. One pop-up per refresh when a timeframe NEWLY reaches an
   edge (or, on first load of an asset, is already at one); it lists every
   timeframe at an edge right now. Display only. */
const chSumPrev = {};
function chSumState(x) {
  const b = cascadePayload && cascadePayload.timeframes && cascadePayload.timeframes[x], mp = b && b.market_profile, ch = mp && mp.channel;
  const c = b && b.candles, n = c ? c.length : 0;
  if (!ch || !n || !(mp.newest_index > mp.oldest_index)) return null;
  const k = (n - 1 - mp.oldest_index) / (mp.newest_index - mp.oldest_index);
  const u = ch.upper_start + (ch.upper_end - ch.upper_start) * k, d = ch.lower_start + (ch.lower_end - ch.lower_start) * k;
  if (!(u > d)) return null;
  const q = c[n - 1];
  let top = false, bot = false;
  [n - 1, n - 2].forEach(i => { if (i < 0) return; const kk = (i - mp.oldest_index) / (mp.newest_index - mp.oldest_index);
    const uu = ch.upper_start + (ch.upper_end - ch.upper_start) * kk, dd = ch.lower_start + (ch.lower_end - ch.lower_start) * kk, tol = (uu - dd) * CH_DOT_TOL;
    if (uu > dd) { if (c[i].h >= uu - tol) top = true; if (c[i].l <= dd + tol) bot = true; } });
  return { s: top && bot ? 'B' : top ? 'T' : bot ? 'D' : '', pos: Math.round((q.c - d) / (u - d) * 100), px: q.c };
}
function chSummary() {
  const el = document.getElementById('chsum');
  if (!el) return;
  if (!cascadePayload || !curTicker) { el.innerHTML = ''; return; }
  const W = { T: '▲ TOP', D: '▼ BOTTOM', B: '▲▼ TOP + BOTTOM' }, rows = CH_TFS.map(x => ({ x, r: chSumState(x) })).filter(o => o.r);
  el.innerHTML = `<span class="lbl">CHANNEL · ${esc(curTicker)}</span>` + rows.map(({ x, r }) =>
    `<span class="cs${r.s ? ' hit' : ''}" title="${x.toUpperCase()} channel: the newest candle ${r.s ? 'is at the ' + W[r.s].replace(/^\S+ /, '') + ' edge' : 'is inside'}; the price sits at ${r.pos}% of the channel (0% = bottom edge, 100% = top)">` +
    `${r.s ? '<i></i>' : ''}${x.toUpperCase()} ${r.s ? W[r.s] : 'inside'} · ${r.pos}%</span>`).join('');
  // ALL MARKETS (board data): every asset with a timeframe at an edge
  const chA = chAssets();
  if (chA.length) {
    const am = chA.map(a => ({ a, o: chBoardSt(a) })).filter(q => Object.keys(q.o).length);
    el.innerHTML += `<span class="sep"></span><span class="lbl">ALL ${chA.length} MARKETS AT AN EDGE</span>` +
      (am.length ? am.map(q => `<span class="cs hit am" data-cht="${esc(q.a.ticker)}" onclick="selectAsset(this.dataset.cht)" title="${esc(q.a.ticker)}: newest candle at a channel edge on ${esc(chBoardTxt(q.o))} (▲ = top, ▼ = bottom) · click = load the charts"><i></i>${esc(q.a.ticker)} ${esc(chBoardTxt(q.o))}</span>`).join('')
                 : `<span class="cs">none</span>`);
  }
}
/* ALL TEN MARKETS + SOUND (user, 2027-01-02: "make it for all ten markets
   and add sound"). The board cell carries cht ("T" / "D" / "TD" / "") per
   timeframe for every asset (server _board_cell, the newest bar against that
   timeframe's own channel). First board of the session: ONE pop-up listing
   every market at an edge. Afterwards: one pop-up per asset whenever one of
   its timeframes NEWLY reaches an edge. A two-note sound with each batch
   (the browser only plays it after the first click on the page). */
let chEdges = null, chEdgesTimer = null;
const chAssets = () => chEdges && chEdges.assets ? Object.keys(chEdges.assets).map(t => ({ ticker: t, tfs: chEdges.assets[t] || {} })) : [];
async function loadChEdges() {
  clearTimeout(chEdgesTimer);
  let wait = 30000;
  try {
    const d = await getJson('/api/chedges');
    if (d && d.assets && Object.keys(d.assets).length && (!chEdges || d.generated_at !== chEdges.generated_at)) { chEdges = d; chSummary(); scanChPops(); }
    if (!d || d.pending) wait = 8000;                 // the server is still building this 5-minute snapshot
  } catch (e) {}
  chEdgesTimer = setTimeout(loadChEdges, wait);
}
setTimeout(loadChEdges, 1500);
const chBoardSt = a => { const o = {}; CH_TFS.forEach(x => { const c = a.tfs && a.tfs[x]; if (c && c.cht) o[x] = c.cht; }); return o; };
const chBoardTxt = o => CH_TFS.filter(x => o[x]).map(x => x.toUpperCase() + (o[x].includes('T') ? '▲' : '') + (o[x].includes('D') ? '▼' : '')).join(' ');
function chBeep() {
  try {
    audioCtx = audioCtx || new (window.AudioContext || window.webkitAudioContext)();
    [[660, 0], [990, 0.17]].forEach(([f, at]) => {
      const o = audioCtx.createOscillator(), g = audioCtx.createGain();
      o.type = 'sine'; o.frequency.value = f; g.gain.value = 0.09;
      o.connect(g); g.connect(audioCtx.destination);
      o.start(audioCtx.currentTime + at); o.stop(audioCtx.currentTime + at + 0.15);
    });
  } catch (e) {}
}
let chPopInit = false;
function scanChPops() {
  const list = chAssets();
  if (!list.length) return;
  const fresh = [], all = [];
  for (const a of list) {
    const cur = chBoardSt(a), prev = chSumPrev[a.ticker];
    chSumPrev[a.ticker] = cur;
    if (Object.keys(cur).length) all.push(a);
    if (prev && CH_TFS.some(x => cur[x] && cur[x] !== prev[x])) fresh.push(a);
  }
  if (!chPopInit) {
    chPopInit = true;
    if (all.length) {
      toast('chd', `Channel edges · ${all.length} of ${list.length} markets`,
        all.map(a => `${a.ticker} ${chBoardTxt(chBoardSt(a))}`).join(' · ') + ' (▲ top, ▼ bottom)', all[0].ticker);
      chBeep();
    }
    return;
  }
  fresh.forEach(a => {
    const o = chBoardSt(a), on = k => CH_TFS.filter(x => o[x] && o[x].includes(k)).map(x => x.toUpperCase()).join(', ');
    const bt = on('D'), tp = on('T'), c0 = CH_TFS.map(x => a.tfs[x]).find(c => c && c.chpx != null);
    toast('chd', `${a.ticker} · channel ${[bt && 'BOTTOM on ' + bt, tp && 'TOP on ' + tp].filter(Boolean).join(' · ')}`,
      (c0 ? `price ${fmtPrice(c0.chpx)} · ` : '') + CH_TFS.filter(x => a.tfs[x] && a.tfs[x].chp != null).map(x => `${x.toUpperCase()} ${a.tfs[x].chp}%`).join(' · ') + ' of the channel', a.ticker);
  });
  if (fresh.length) chBeep();
}
const obCache = {};
function obZones(tf, c) {
  const n = c.length - 1;                       // closed bars only: the forming bar never makes or breaks a block
  if (n < OB_PIVOT * 4) return [];
  const key = c[0].t + ':' + c[n].t + ':' + n, hit = obCache[tf];
  if (hit && hit.key === key) return hit.z;
  const L = OB_PIVOT, zs = [];
  let sh = null, sl = null;
  for (let i = Math.max(2 * L, n - OB_LOOKBACK); i < n; i++) {
    const p = i - L;
    let isH = true, isL = true;
    for (let k = p - L; k <= p + L && (isH || isL); k++) {
      if (k === p) continue;
      if (c[k].h >= c[p].h) isH = false;
      if (c[k].l <= c[p].l) isL = false;
    }
    if (isH) sh = { i: p, p: c[p].h };
    if (isL) sl = { i: p, p: c[p].l };
    const k = c[i];
    for (const z of zs) if (!z.dead && (z.bull ? k.l < z.lo : k.h > z.hi)) z.dead = true;
    if (sh && k.c > sh.p) {
      let m = sh.i; for (let j = sh.i + 1; j < i; j++) if (c[j].l < c[m].l) m = j;
      zs.push({ bull: true, i: m, hi: c[m].h, lo: c[m].l }); sh = null;
    }
    if (sl && k.c < sl.p) {
      let m = sl.i; for (let j = sl.i + 1; j < i; j++) if (c[j].h > c[m].h) m = j;
      zs.push({ bull: false, i: m, hi: c[m].h, lo: c[m].l }); sl = null;
    }
  }
  const live = zs.filter(z => !z.dead);
  const z = live.filter(q => q.bull).slice(-OB_KEEP).concat(live.filter(q => !q.bull).slice(-OB_KEEP));
  obCache[tf] = { key, z };
  return z;
}
function obSvg(tf, c, g, y, fs) {
  let out = '';
  obZones(tf, c).forEach(z => {
    // a box is OB_LEN candles long (user, 2026-12-22: "make the boxes stop after a set number of candles")
    const x0 = Math.max(4, g.x(z.i) - g.barW / 2), x1 = Math.min(g.xEnd, g.x(z.i + OB_LEN) + g.barW / 2);
    if (x1 - x0 < 2) return;
    const col = z.bull ? OB_BULL : OB_BEAR, yt = y(z.hi), h = Math.max(2, y(z.lo) - yt);
    out += `<rect x="${x0.toFixed(1)}" y="${yt.toFixed(1)}" width="${(x1 - x0).toFixed(1)}" height="${h.toFixed(1)}" fill="${col}" fill-opacity="${z.bull ? '.34' : '.24'}"/>`;
  });
  return out ? `<g pointer-events="none">${out}</g>` : '';
}
const hyb = {};
try { Object.assign(hyb, JSON.parse(localStorage.getItem('tv3Hyb') || '{}')); } catch (e) {}
const hybSt = tf => { const st = hyb[tf] || (hyb[tf] = { lo: false });
  if (st.srHi == null) st.srHi = true; if (st.srLo == null) st.srLo = true; if (st.prsi == null) st.prsi = true; if (st.box == null) st.box = true; if (st.ob == null) st.ob = true; if (st.zone == null) st.zone = true; if (st.dot == null) st.dot = true;
  if (!st.ch) { st.ch = {}; st.ch[tf] = true; if (st.lo && HYB[tf] && CH_TFS.includes(HYB[tf].loKey)) st.ch[HYB[tf].loKey] = true; }
  return st; };
const hybLabel = tf => HYB[tf] ? `${HYB[tf].hi} INDICATORS · ${HYB[tf].lo} CANDLES` : tf.toUpperCase();
function hybBlock(tf, b) {
  if (!b || !HYB[tf] || !b.own || !hybSt(tf).lo || CH_TFS.includes(HYB[tf].loKey)) return b;
  return Object.assign({}, b, { hyb_overlay: b.own.market_profile });
}
const hybBtns = tf => { if (!HYB[tf]) return ''; const h = HYB[tf], st = hybSt(tf);
  const btn = (k, col, txt, tip) => `<button type="button" data-hyb="${k}" class="${st[k] ? 'on' : ''}" style="--c:${col}" title="${tip}">${txt}</button>`;
  return `<span class="l1chb">` +
    (CH_TFS.includes(h.loKey) ? '' : btn('lo', h.col, `${h.lo} CH`, `show / hide the ${h.lo} channel (computed on these ${h.lo} candles) over the ${h.hi} channel`)) +
    CH_TFS.map(x => `<button type="button" data-hyb="ch:${x}" class="${st.ch[x] ? 'on' : ''}" style="--c:${x === tf ? '#58585b' : LINK_COL[x]}" title="show / hide the ${x.toUpperCase()} channel on this chart${x === tf ? ' (this panel\'s main channel)' : ''}">${x.toUpperCase()} CH</button>`).join('') +
    btn('srHi', '#58585b', `${h.hi} S/R`, `show / hide the ${h.hi} support / resistance lines (red above price, green below)`) +
    btn('srLo', SR_LO_COL, `${h.lo} S/R`, `show / hide the ${h.lo} support / resistance lines (computed on these ${h.lo} candles)`) +
    btn('prsi', PRSI_UP, `P-RSI`, `Parabolic RSI [ChartPrime]: diamond = the SAR-on-RSI(14) flipped side (under a bar = up, over a bar = down); the bigger outlined diamond = the flip happened beyond the 30/70 band (the script's strong signal)`) +
    btn('box', BOX_COL, `BOX`, `${h.hi} range boxes: the last ${BOX_KEEP} ${h.hi} high-low ranges over these ${h.lo} candles (the forming one dashed); a closed ${h.lo} bar crossing the last COMPLETED box's edge draws breakout entry / SL -${BOX_SL}% / TP +${BOX_TP}% lines. Display only, never an order`) +
    btn('ob', OB_BULL, `OB`, `order blocks, found automatically on these ${h.lo} candles: blue = bullish (demand), dark = bearish (supply). The candle a structure break started from; the box is ${OB_LEN} candles long and disappears once price trades through it. Display only, never an order`) +
    btn('zone', ZONE_G, `ADX ZONE`, `rectangles over the stretches where the ${h.hi} ADX (yellow) is at or above ${ADX_LEVEL_JS}: light green = the Impulse MACD line is green and above its yellow signal (and the red DI- line is not above the ADX line), light red = it is red and below the signal (and the green DI+ line is not above the ADX line). Display only`) +
    btn('dot', CH_DOT, `CH DOTS`, `purple dot on every candle that reaches a channel edge: above the candle = its high is at the top of the channel, below = its low is at the bottom (within ${CH_DOT_TOL * 100}% of the channel's width, or beyond). Checked against every channel shown on this chart. Display only`) +
    (BIG_CANDLES[tf] ? btn('big', '#58585b', `${BIG_CANDLES[tf].lbl} CANDLES`, `show ${BIG_CANDLES[tf].lbl} candles instead of the ${h.lo} candles (click again to go back)`) : '') + `</span>`; };
function hybChSvg(mp, g, y, fs, col, lbl) {
  const ch = mp && mp.channel; if (!ch) return '';
  const x0 = g.x(mp.oldest_index), x1 = g.x(mp.newest_index), xR = g.xEnd; if (!(x1 > x0)) return '';
  const at = (p, q, x) => p + (q - p) * (x - x0) / (x1 - x0);
  const xa = Math.max(4, x0), u0 = at(ch.upper_start, ch.upper_end, xa), u1 = at(ch.upper_start, ch.upper_end, xR);
  const d0 = at(ch.lower_start, ch.lower_end, xa), d1 = at(ch.lower_start, ch.lower_end, xR);
  const f = v => y(v).toFixed(1), xs = xa.toFixed(1);
  const ln = (p, q) => `<line x1="${xs}" y1="${f(p)}" x2="${xR}" y2="${f(q)}" stroke="${col}" stroke-width="2.6"/>`;
  const tx = (v, dy) => `<text x="${xR - 5}" y="${(y(v) + dy).toFixed(1)}" text-anchor="end" font-size="${(9 * fs).toFixed(1)}" font-weight="800" fill="${col}" stroke="#949494" stroke-width="3" paint-order="stroke">${lbl}</text>`;
  return `<g pointer-events="none"><polygon points="${xs},${f(u0)} ${xR},${f(u1)} ${xR},${f(d1)} ${xs},${f(d0)}" fill="${col}" fill-opacity=".07"/>${ln(u0, u1)}${ln(d0, d1)}${tx(u1, -5)}${tx(d1, 10 * fs)}</g>`;
}
/* Parabolic RSI [ChartPrime] (user, 2026-12-12: "apply directly on the
   channel"): only the script's CHART shapes (its force_overlay diamonds)
   are drawn, on the candles the panel shows -- a diamond under the bar =
   the SAR flipped under the RSI (up), over the bar = flipped above (down);
   the bigger outlined diamond is the script's strong signal (the flip
   happened beyond the 30/70 band). Server-side port in _prsi_series. */
const PRSI_UP = '#ac4e1f';                 // the script's own colours;
const PRSI_DN = '#2c5c9f';                 // its dn #00539c is unreadable on this bg
function prsiSvg(pr, c, g, y, fs, big) {
  if (!pr) return '';
  let out = '';
  const dia = (i, up, strong) => {
    if (i < g.first || i > g.last || !c[i]) return;
    const x = g.x(i), r = (strong ? 5.6 : 3.4) * (big ? fs : Math.max(1, fs * 0.9));
    const yy = up ? y(c[i].l) + r + 4 : y(c[i].h) - r - 4;
    const col = up ? PRSI_UP : PRSI_DN, xs = x.toFixed(1), ys = yy.toFixed(1);
    out += `<polygon points="${xs},${(yy - r).toFixed(1)} ${(x + r).toFixed(1)},${ys} ${xs},${(yy + r).toFixed(1)} ${(x - r).toFixed(1)},${ys}" fill="${col}"` +
      (strong ? ` stroke="#2d9e89" stroke-width="1.3"` : ` fill-opacity=".85"`) + `/>`;
  };
  (pr.up || []).forEach(i => dia(i, true, false));
  (pr.dn || []).forEach(i => dia(i, false, false));
  (pr.s_up || []).forEach(i => dia(i, true, true));
  (pr.s_dn || []).forEach(i => dia(i, false, true));
  return `<g pointer-events="none">${out}</g>`;
}
/* ── HTF RANGE BOXES + breakout levels (the user's Pine spec, placed in
   TV3 2026-12-13, "run automatically"): each hybrid panel groups its
   lower-tf candles into the panel's HIGHER tf (UTC-anchored, the same
   rule as the server's _aggregate_utc) and draws the last BOX_KEEP
   completed high-low ranges as boxes; the forming one is dashed and
   grows live. Breakout: a CLOSED lower-tf bar whose close crosses the
   last COMPLETED box's high (long) or low (short) -- entry line at that
   close, SL at -BOX_SL%, TP at +BOX_TP% (mirrored for short); the lines
   stop where a later closed bar hit TP or SL (SL checked first when one
   bar spans both). No toast / beep (removed 2026-12-15 by user).
   DISPLAY ONLY. ── */
const BOX_COL = '#7b7d84', BOX_SL = 0.5, BOX_TP = 2.0, BOX_KEEP = 20;
const HYB_HI_SEC = { '15m': 900, '30m': 1800, '1h': 3600, '4h': 14400 };
function htfGroups(c, hiSec) {
  const gs = [];
  for (let i = 0; i < c.length; i++) {
    const t0 = c[i].t - (c[i].t % hiSec);
    const g = gs[gs.length - 1];
    if (g && g.t0 === t0) { g.i1 = i; g.hi = Math.max(g.hi, c[i].h); g.lo = Math.min(g.lo, c[i].l); }
    else gs.push({ t0, i0: i, i1: i, hi: c[i].h, lo: c[i].l });
  }
  return gs;
}
function htfBreakout(c, gs) {
  // the level in force inside group k is group k-1's completed range;
  // gs[0] is skipped as a level source (may be a partial group at the
  // data's left edge); only CLOSED bars (i <= length-2) can break out.
  // Returns BOTH sides (2026-12-13, user "make and the logic for short"):
  // the latest LONG and the latest SHORT breakout, each with its own
  // SL/TP and hit scan -- before, only the single latest event was kept
  // and a long streak hid the short side entirely.
  let evL = null, evS = null;
  for (let k = 2; k < gs.length; k++) {
    const lvl = gs[k - 1], last = Math.min(gs[k].i1, c.length - 2);
    for (let i = gs[k].i0; i <= last; i++) {
      const pc = c[i - 1].c, cc = c[i].c;
      if (pc <= lvl.hi && cc > lvl.hi) evL = { dir: 1, i, entry: cc };
      else if (pc >= lvl.lo && cc < lvl.lo) evS = { dir: -1, i, entry: cc };
    }
  }
  const fin = ev => {
    if (!ev) return null;
    ev.sl = ev.dir > 0 ? ev.entry * (1 - BOX_SL / 100) : ev.entry * (1 + BOX_SL / 100);
    ev.tp = ev.dir > 0 ? ev.entry * (1 + BOX_TP / 100) : ev.entry * (1 - BOX_TP / 100);
    ev.hit = null; ev.hitI = null;
    for (let j = ev.i + 1; j <= c.length - 2; j++) {
      const k = c[j];
      if (ev.dir > 0 ? k.l <= ev.sl : k.h >= ev.sl) { ev.hit = 'sl'; ev.hitI = j; break; }
      if (ev.dir > 0 ? k.h >= ev.tp : k.l <= ev.tp) { ev.hit = 'tp'; ev.hitI = j; break; }
    }
    return ev;
  };
  return [fin(evL), fin(evS)].filter(Boolean);
}
const boxSeen = {};
function htfBoxSvg(tf, c, g, y, fs, barW) {
  const hiSec = HYB_HI_SEC[tf]; if (!hiSec || c.length < 3) return '';
  const gs = htfGroups(c, hiSec); if (gs.length < 3) return '';
  let out = '';
  // "even more fix it" (user 2026-12-13): boxes FADE with age -- only the
  // forming one and the last two completed stay visible, older ones are a
  // whisper (the history was pure noise); the ACTIVE LEVEL (the last
  // completed box's edges -- THE lines whose cross means long/short) runs
  // dotted to the right edge with a small arrow+price tag at its start.
  const from = Math.max(1, gs.length - 1 - BOX_KEEP);
  for (let k = from; k < gs.length; k++) {
    const gg = gs[k], form = k === gs.length - 1, age = gs.length - 1 - k;
    if (gg.i1 < g.first || gg.i0 > g.last) continue;
    const xa = Math.max(0, g.x(gg.i0) - barW / 2), xb = Math.min(g.xEnd, g.x(gg.i1) + barW / 2);
    if (!(xb > xa)) continue;
    const so = form ? '.9' : age === 1 ? '.6' : age === 2 ? '.3' : '.1';
    const fo = form ? '.05' : age <= 2 ? '.03' : '0';
    const ya = y(gg.hi), hh = Math.max(1, y(gg.lo) - ya);
    out += `<rect x="${xa.toFixed(1)}" y="${ya.toFixed(1)}" width="${(xb - xa).toFixed(1)}" height="${hh.toFixed(1)}" fill="${BOX_COL}" fill-opacity="${fo}" stroke="${BOX_COL}" stroke-opacity="${so}" stroke-width="1"${form ? ' stroke-dasharray="4,3"' : ''}/>`;
  }
  // the active breakout level: last COMPLETED box's hi/lo to the right edge
  {
    const lvl = gs[gs.length - 2];
    const xs = Math.max(0, g.x(lvl.i0) - barW / 2);
    const lv = (p, col, up) =>
      `<line x1="${xs.toFixed(1)}" y1="${y(p).toFixed(1)}" x2="${g.xEnd}" y2="${y(p).toFixed(1)}" stroke="${col}" stroke-opacity=".75" stroke-width="1.3" stroke-dasharray="2,3"/>` +
      `<text x="${(xs + 4).toFixed(1)}" y="${(y(p) + (up ? -4 : 9.5 * fs)).toFixed(1)}" font-size="${(8.4 * fs).toFixed(1)}" font-weight="800" fill="${col}" stroke="#949494" stroke-width="3" paint-order="stroke">${up ? '▲' : '▼'} ${fmtPrice(p)}</text>`;
    out += lv(lvl.hi, '#3a46b8', true) + lv(lvl.lo, '#14161c', false);
  }
  // READABILITY redo (user screenshot 2026-12-13, "look how badly is seen
  // what is happening": a finished long's SL HIT ran into the short's
  // labels at almost the same price): a FINISHED event collapses to a
  // dimmed entry line + one small hit pill at the hit bar; an ACTIVE
  // event keeps its three lines and gets PILL labels (dark background)
  // stacked at the RIGHT edge with collision dodging, TV-style.
  const pill = (xRight, yv, s, col) => {
    const w = s.length * 5.4 * fs + 8, h = 11 * fs, px = xRight - w;
    return `<rect x="${px.toFixed(1)}" y="${(yv - h / 2).toFixed(1)}" width="${w.toFixed(1)}" height="${h.toFixed(1)}" rx="3" fill="#949494" fill-opacity=".92" stroke="${col}" stroke-width="1"/>` +
           `<text x="${(px + w / 2).toFixed(1)}" y="${(yv + 3 * fs).toFixed(1)}" text-anchor="middle" font-size="${(8.4 * fs).toFixed(1)}" font-weight="800" fill="${col}">${s}</text>`;
  };
  const pills = [];
  for (const ev of htfBreakout(c, gs)) {
    const act = ev.hitI == null;
    // a trade finished >60 bars ago is history, not signal: not drawn, but
    // it still feeds boxSeen below so a NEW event after it toasts properly
    const hidden = !act && ev.hitI < c.length - 60;
    const xa = Math.max(0, g.x(ev.i)), xb = act ? g.xEnd : g.x(ev.hitI);
    if (!hidden && xb > xa) {
      const eCol = ev.dir > 0 ? '#3a46b8' : '#14161c';
      const ln = (p, col, dash, op) => `<line x1="${xa.toFixed(1)}" y1="${y(p).toFixed(1)}" x2="${xb.toFixed(1)}" y2="${y(p).toFixed(1)}" stroke="${col}" stroke-width="1.6"${dash ? ' stroke-dasharray="5,3"' : ''}${op ? ` stroke-opacity="${op}"` : ''}/>`;
      if (act) {
        out += ln(ev.entry, eCol) + ln(ev.sl, FR_R, true) + ln(ev.tp, FR_G, true);
        pills.push({ p: ev.entry, col: eCol, s: `${ev.dir > 0 ? 'LONG' : 'SHORT'} ${fmtPrice(ev.entry)}` });
        pills.push({ p: ev.sl, col: FR_R, s: `SL ${fmtPrice(ev.sl)}` });
        pills.push({ p: ev.tp, col: FR_G, s: `TP ${fmtPrice(ev.tp)}` });
      } else {
        out += ln(ev.entry, eCol, false, '.4');
        // the hit pill joins the same dodge stack (its own x): near the
        // right edge it collided with the stacked SL/TP pills
        pills.push({ p: ev.hit === 'tp' ? ev.tp : ev.sl, col: ev.hit === 'tp' ? FR_G : FR_R,
                     s: `${ev.hit === 'tp' ? '✓ TP' : '✕ SL'} ${ev.dir > 0 ? 'LONG' : 'SHORT'}`, x: xb });
      }
    }
    const key = `${curTicker}|${tf}|${ev.dir > 0 ? 'L' : 'S'}`, tEv = c[ev.i].t;
    if (boxSeen[key] == null) boxSeen[key] = tEv;        // first draw of this asset+tf+side: record history silently
    else if (tEv > boxSeen[key]) boxSeen[key] = tEv;
  }
  if (pills.length) {
    // stack at the right edge, dodge collisions downward then clamp back
    // up from the pane's bottom so every pill stays readable
    pills.forEach(q => { q.y = y(q.p); });
    pills.sort((a, b) => a.y - b.y);
    const gap = 12.5 * fs;
    for (let i = 1; i < pills.length; i++) if (pills[i].y < pills[i - 1].y + gap) pills[i].y = pills[i - 1].y + gap;
    const bot = (g.sc ? g.sc.PH - g.sc.padB : 1e9) - 7 * fs;
    for (let i = pills.length - 1; i >= 0; i--) {
      const lim = i === pills.length - 1 ? bot : pills[i + 1].y - gap;
      if (pills[i].y > lim) pills[i].y = lim;
    }
    out += pills.map(q => pill(q.x != null ? q.x : g.xEnd - 3, q.y, q.s, q.col)).join('');
  }
  return `<g pointer-events="none">${out}</g>`;
}
const viewKey = tf => l3On() ? 'L3:' + tf : tf;
const LADDER_TFS = ['4h', '1h', '30m', '15m'];             // lanes top -> bottom (the biggest furthest from the candles)
const LADDER_CH = { '5m': ['15m', '30m', '1h', '4h'] };    // channels the 5M pane can show on L3
const LADDER_NEWS_H = 20, LADDER_BTNS_H = 26;
const ladder = { driver: '5m', grid: '1h', rungs: { '15m': 1, '30m': 1, '1h': 1, '4h': 1 }, strips: null };
try {
  const v = JSON.parse(localStorage.getItem('tv2Ladder') || 'null');
  if (v && typeof v === 'object') {
    if (BAR_SEC[v.grid]) ladder.grid = v.grid;
    if (v.rungs && typeof v.rungs === 'object') LADDER_TFS.forEach(t => { if (v.rungs[t] != null) ladder.rungs[t] = v.rungs[t] ? 1 : 0; });
    if (v.strips === 0 || v.strips === 1) ladder.strips = v.strips;
  }
} catch (e) {}
function ladderSave() { try { localStorage.setItem('tv2Ladder', JSON.stringify(ladder)); } catch (e) {} }
const ladderRungsOn = () => LADDER_TFS.filter(t => ladder.rungs[t]);
// strips null = auto: hidden when the slot is small (laptop), so the pane keeps ~420 px
const ladderStripsOn = () => ladder.strips == null ? cascArea('5m') >= 700 : !!ladder.strips;   // (1366×768 slot = 667 px → hidden)
const ladderLaneH = () => cascArea('5m') >= 760 ? 34 : 30;
const ladderExtraH = () => l3On() ? LADDER_BTNS_H + LADDER_NEWS_H + ladderRungsOn().length * ladderLaneH() : 0;
/* L1 uses L2's layout and panels (2026-12-08, user: "the same in L1"; a
   stacked shared-scale version and a one-big-chart version were tried the
   same day; background candles and dashed "5M view" boxes were removed at
   the user's request, and so was a hover lens that replaced them). */
const l1On = () => ringLayer === 'L1';
/* L1: buttons in the 30M header draw the 5M / 15M market-profile channel on
   the 30M chart, and one on 15M draws the 5M channel (2026-12-08, user), each in its own colour; the price scale
   stretches to fit what is switched on. Remembered in tv2L1Ch. */
const L1_CH = {};      // retired 2026-12-12: L1's hybrid panels carry their own CH / S/R / P-RSI buttons (hybBtns); the mechanism stays for the record
// (L3 reuses the mechanism the other way round -- a bigger timeframe's
// channel on the 5M pane -- under its own keys 'L3:5m:<tf>')
const l1ChTable = () => l3On() ? LADDER_CH : L1_CH;
const l1ChKey = (tf, x) => l3On() ? 'L3:' + tf + ':' + x : tf === '30m' ? x : tf + ':' + x;
const l1Ch = {};
try { Object.assign(l1Ch, JSON.parse(localStorage.getItem('tv2L1Ch') || '{}')); } catch (e) {}
// the design seeds CH 4H on (a user who clicked it off stays off); on L3 the
// 4H channel is drawn CLIPPED to the pane and kept out of the y-fit -- first
// run 2026-12-09 it was 14k wide over a 1.5k 5m range and would squeeze the
// candles into a sliver; off-pane edges show as "4H R ▴" / "4H S ▾" tags
if (l1Ch['L3:5m:4h'] === undefined) l1Ch['L3:5m:4h'] = 1;
function l1ChLines(tf, c, g) {
  const T = l1ChTable();
  if (!T[tf] || !(l1On() || l3On())) return [];
  const X = t => g.x(rectIdxAt(c, t, BAR_SEC[tf])) - g.barW / 2;
  return T[tf].slice().reverse().filter(x => l1Ch[l1ChKey(tf, x)]).map(x => {
    const b = cascadePayload && cascadePayload.timeframes[x], mp = b && b.market_profile;
    if (!mp || !mp.channel || !b.candles[mp.oldest_index] || !b.candles[mp.newest_index]) return null;
    const half = BAR_SEC[x] / 2, ch = mp.channel;
    const xa = X(b.candles[mp.oldest_index].t + half), xb = X(b.candles[mp.newest_index].t + half);
    if (!(xb > xa)) return null;
    const at = (p, q, px) => p + (q - p) * (px - xa) / (xb - xa);
    const x0 = Math.max(4, xa), x1 = g.xEnd;
    if (x1 <= x0) return null;
    return { tf: x, x0, x1, u0: at(ch.upper_start, ch.upper_end, x0), u1: at(ch.upper_start, ch.upper_end, x1),
             d0: at(ch.lower_start, ch.lower_end, x0), d1: at(ch.lower_start, ch.lower_end, x1) };
  }).filter(Boolean);
}
// sc (optional) = the pane's scale: a channel edge above / below the pane
// (L3's clipped 4H channel) gets an edge tag "4H R ▴" / "4H S ▾" instead of
// a label that would be clipped away with the line
function l1ChSvg(lines, y, fs, sc) {
  return lines.map(L => {
    const col = LINK_COL[L.tf], f = v => ldf(y(v)), xa = L.x0.toFixed(1), xb = L.x1.toFixed(1), T = L.tf.toUpperCase();
    const ln = (a, b) => `<line x1="${xa}" y1="${f(a)}" x2="${xb}" y2="${f(b)}" stroke="${col}" stroke-width="${L.dash ? 2.8 : 2.2}"${L.dash ? ` stroke-dasharray="${L.dash}"` : ''}/>`;
    const tx = (txt, yy) => `<text x="${(L.x1 - 5 - (L.lx || 0)).toFixed(1)}" y="${ldf(yy)}" text-anchor="end" font-size="${(9 * fs).toFixed(1)}" font-weight="800" fill="${col}" stroke="#949494" stroke-width="3" paint-order="stroke">${txt}</text>`;
    const top = sc ? sc.padT : -Infinity, bot = sc ? sc.PH - sc.padB : Infinity, yu = y(L.u1), yd = y(L.d1);
    const tu = yu < top ? tx(T + ' R ▴', top + 10 * fs) : tx(T, yu - 5);
    const td = yd > bot ? tx(T + ' S ▾', bot - 4) : tx(T, yd + 10 * fs);
    return `<g class="l1ch" data-x="${L.tf}" pointer-events="none"><polygon points="${xa},${f(L.u0)} ${xb},${f(L.u1)} ${xb},${f(L.d1)} ${xa},${f(L.d0)}" fill="${col}" fill-opacity=".07"/>` +
      ln(L.u0, L.u1) + ln(L.d0, L.d1) + tu + td + `</g>`;
  }).join('');
}
const l1ChBtns = tf => !L1_CH[tf] || !l1On() ? '' : `<span class="l1chb">` + L1_CH[tf].map(x =>
  `<button type="button" data-l1ch="${x}" class="${l1Ch[l1ChKey(tf, x)] ? 'on' : ''}" style="--c:${LINK_COL[x]}" title="show / hide the ${x.toUpperCase()} channel on this chart">${x.toUpperCase()} CH</button>`).join('') + `</span>`;
const cascBig = tf => tf === '4h' || tf === '1h' || BAR_SEC[tf] >= 14400 || (l1On() && (tf === '15m' || tf === '30m')) || (l3On() && tf === '5m');   // (L1 mirrors L2: first panel light, the rest bold)
// a panel's height = its RING slot (ADX / Impulse MACD / FORMING strips
// take their share, the price pane the rest), so nothing scrolls
const cascArea = tf => {
  const cell = document.querySelector(`.casc-cell[data-ctf="${tf}"]`), slot = cell && cell.closest('.rg-slot');
  return slot && slot.clientHeight ? slot.clientHeight : 400;
};
const CASC_HEAD_H = 34;   // per-panel header strip + row top padding
// the 4H (user 2026-12-06: "make it more clear and visible"): slimmer
// strips, so the price pane gets the height
// (the RING view's slots are small: slimmer minimums there, 2026-12-06)
const cascMinAH = () => 24, cascMinFH = () => 20, cascMinPH = () => 60;
// (L3: the ADX / Impulse MACD strips are collapsible -- 24 px each or none;
// no FORMING strip, the forming blocks in the rungs carry that information)
const cascStripsOff = tf => l3On() && tf === '5m' && !ladderStripsOn();
const cascAH = tf => cascStripsOff(tf) ? 0 : l3On() ? cascMinAH() : Math.max(cascMinAH(), Math.min(150, Math.round(cascArea(tf) * (cascBig(tf) ? 0.10 : 0.14))));   // ADX strip
const cascIH = tf => cascStripsOff(tf) ? 0 : l3On() ? cascMinAH() : Math.max(cascMinAH(), Math.min(150, Math.round(cascArea(tf) * (cascBig(tf) ? 0.10 : 0.14))));   // Impulse MACD strip
const cascFH = tf => l3On() ? 0 : Math.max(cascMinFH(), Math.min(64, Math.round(cascArea(tf) * (cascBig(tf) ? 0.05 : 0.065))));  // FORMING strip
const CASC_ROW_PAD = 8 + 4 + 2;   // .casc-row padding + card borders
// a header that wrapped to a 2nd row (laptop width, 2026-12-17): its extra
// height, measured after each draw, comes off the price pane
const cascHeadExtra = {}, CASC_HEAD_ROW = 34 - 8;
const cascPH = tf => Math.max(cascMinPH(), cascArea(tf) - cascAH(tf) - cascIH(tf) - CASC_HEAD_H - (cascHeadExtra[tf] || 0) - cascFH(tf) - CASC_ROW_PAD - ladderExtraH());
let cascadePayload = null, cascadeAt = null, cascadeTimer = null;

// Refreshes are anchored to the WALL CLOCK, not to page load: the next
// one fires a few seconds after the next 5-minute candle boundary
// (:00, :05, :10 ...), so the countdown always shows the real time left
// until the new 5m candle -- reload the page at 12:04 and it says 1:04,
// not 5:00 (user's sync bug report, 2026-11-27).
const CASC_SYNC_GRACE_MS = 4000;   // let Binance publish the new bar first
function msToNextBoundary() {
  const now = Date.now();
  const next = (Math.floor(now / 300000) + 1) * 300000 + CASC_SYNC_GRACE_MS;
  return Math.max(1000, next - now);
}
async function loadCascade() {
  clearTimeout(cascadeTimer);
  if (curTicker) {
    const el = $('#timer');
    if (el) el.innerHTML = '<b>refreshing…</b>';
    try {
      const d = await getJson('/api/tv2cascade/' + encodeURIComponent(curTicker));
      if (d.ticker === curTicker) {
        cascadePayload = d; cascadeAt = Date.now();
        lastRefreshAt = cascadeAt;               // the top-bar timer now
        renderCascade(); renderHead();           // tracks the 5-min cycle
        try { chSummary(); } catch (e) { console.error(e); }
      }
    } catch (e) {}
  }
  const wait = msToNextBoundary();
  nextRefreshAt = Date.now() + wait;
  cascadeTimer = setTimeout(loadCascade, wait);
}

let cascView = {};        // tf -> {back, span}: wheel zoom / drag pan state
/* PRICE SCALE like TradingView (2026-12-06, user pointing at the axis:
   "wider … make it as from the TradingView platform, just to regulate
   it"): the price axis strip is a handle -- drag it up/down to compress
   / expand the price range, wheel over it to zoom the price, double-click
   it to go back to AUTO (the channel-fits rule). With a manual scale a
   vertical drag on the pane shifts the prices (TradingView's chart drag). */
let cascYView = {};       // tf -> {lo, hi} manual price range; absent = auto
const cascGeo = {};       // tf -> last drawn geometry

/* SRv2 zones (LonesomeTheBlue's Support Resistance - Dynamic v2): the
   zones in force on the newest bar as full-width bands -- sea-green when
   the zone sits BELOW price (support), brick-red when ABOVE (resistance),
   denser with strength -- plus a small "S 4"/"R 3" tag at the left edge
   and tiny triangles on bars where the close crossed a zone midline. */
function srv2Svg(sr, g, y, lastClose, H, padL, padT, padB, big, fixedCol, goldOf) {
  // Drawn exactly like the original Pine script (user's TradingView
  // screenshot, 2026-11-27): ONE dashed horizontal line per zone at its
  // midpoint, extended across the whole pane, red when the level is above
  // the close (resistance), green when below (support). No bands, no
  // strength tags -- the hover legend still reports the zone's range and
  // strength.
  if (!sr || !sr.zones || !sr.zones.length) return '';
  let out = '';
  sr.zones.forEach(z => {
    const mid = (z.up + z.dn) / 2;
    const gold = goldOf && goldOf(z);      // the other panel shows this level too
    const col = gold ? SR_GOLD : fixedCol || (mid > lastClose ? '#14161c' : '#3a46b8');
    const yy = y(mid).toFixed(1);
    out += `<line x1="${padL}" y1="${yy}" x2="${g.xEnd}" y2="${yy}" stroke="${col}" ` +
           `stroke-width="${gold ? 2.3 : 1.8}" stroke-dasharray="${big ? '8,6' : '6,4'}" opacity="${gold ? 1 : big ? 0.85 : 0.95}"/>`;
    if (gold) out += `<text x="${g.xEnd - 5}" y="${(y(mid) - 4).toFixed(1)}" text-anchor="end" font-size="8.5" font-weight="800" fill="${SR_GOLD}" stroke="#949494" stroke-width="3" paint-order="stroke">BOTH</text>`;
  });
  const yUp = H - padB - 2, yDn = padT + 2;
  (sr.cross_over || []).forEach(i => {
    if (i < g.first || i > g.last) return;
    const x = g.x(i);
    out += `<path d="M ${x - 3} ${yUp} L ${x + 3} ${yUp} L ${x} ${yUp - 6} Z" fill="#3a46b8" opacity="0.9"/>`;
  });
  (sr.cross_under || []).forEach(i => {
    if (i < g.first || i > g.last) return;
    const x = g.x(i);
    out += `<path d="M ${x - 3} ${yDn} L ${x + 3} ${yDn} L ${x} ${yDn + 6} Z" fill="#14161c" opacity="0.9"/>`;
  });
  return out;
}

/* time grid (2026-12-06): a faint vertical line at each round time step
   and its label under the pane -- the step (1h … 1 week) is the first
   one whose spacing fits the label width, so nothing ever collides;
   a day start shows the date, anything finer the clock time */
// (L3 LADDER: `forceStep` = the GRID button's step; the lines then continue
// into the future zone right of the forming bar and the labels are thinned
// to one per `every` lines when the step is denser than a label)
function timeGridSvg(c, g, sec, fs, PH, padB, forceStep) {
  const n = c.length;
  if (n < 2) return '';
  const minPx = 46 * fs, barW = g.barW;
  const STEPS = [900, 1800, 3600, 7200, 14400, 21600, 43200, 86400, 172800, 604800];
  const step = forceStep || STEPS.find(st => st > sec && (st / sec) * barW >= minPx) || 604800;
  const every = Math.max(1, Math.ceil(minPx / Math.max(1e-6, (step / sec) * barW)));
  const tz = new Date().getTimezoneOffset() * 60;                     // local wall clock
  const z = v => String(v).padStart(2, '0');
  const iEnd = forceStep ? Math.min(n + 2000, Math.ceil(g.from + g.span)) : g.last;
  // L3: the lanes continue left of the first candle, so the grid must too
  const iStart = forceStep ? Math.max(-2000, Math.floor(g.from) - 1) : Math.max(0, g.first - 1);
  let out = '', prevKey = null;
  for (let i = iStart; i <= iEnd; i++) {
    const t = i < 0 ? c[0].t + i * sec : i < n ? c[i].t : c[n - 1].t + (i - (n - 1)) * sec, lt = t - tz;
    const key = Math.floor(lt / step);
    if (prevKey != null && key !== prevKey) {
      const d = new Date(t * 1000), dayStart = (lt % 86400) === 0;
      const xx = (g.x(i) - barW / 2).toFixed(1);
      const lab = step >= 86400 || dayStart ? `${d.getMonth() + 1}/${d.getDate()}` : `${z(d.getHours())}:${z(d.getMinutes())}`;
      out += `<line x1="${xx}" y1="0" x2="${xx}" y2="${PH - padB}" stroke="${dayStart ? '#7d7e82' : '#8c8c8e'}"/>`;
      if ((dayStart || key % every === 0) && !(forceStep && +xx > g.xEnd - 6 * 8.8 * fs))
        out += `<text x="${xx}" y="${PH - 4}" dx="3" font-size="${(8.8 * fs).toFixed(1)}" font-weight="${dayStart ? 800 : 600}" fill="${dayStart ? '#2c2f36' : '#383b41'}">${lab}</text>`;
    }
    prevKey = key;
  }
  return out;
}

let yDrag = null;
// the transparent handle over a strip's value axis (+ an "M" when the
// scale is manual) -- drawn last so it sits on top
function yAxisHandle(g, W, H, fs, manual) {
  return (manual ? `<text x="${W - 3}" y="${(H - 4).toFixed(1)}" text-anchor="end" font-size="${(8 * fs).toFixed(1)}" font-weight="800" fill="#2a3594" opacity="0.85">M</text>` : '') +
    `<rect class="yaxis" x="${g.xEnd}" y="0" width="${W - g.xEnd}" height="${H}" fill="transparent"><title>scale: drag = compress / expand · wheel = zoom · double-click = auto</title></rect>`;
}
// which SCALE of a panel is under the pointer: price pane, ADX strip or
// Impulse MACD strip (by geometry -- the svg under the pointer may have
// been re-rendered since the event began); axis = over its value axis
const Y_KEYS = { price: 'svg.price', adx: 'svg.adx', imacd: 'svg.imacd' };
function scaleAt(ev, cell) {
  const tf = cell.dataset.ctf, g = cascGeo[tf];
  if (!g) return null;
  for (const key of Object.keys(Y_KEYS)) {
    const svg = cell.querySelector(Y_KEYS[key]);
    const sc = key === 'price' ? g.sc : g.st && g.st[key];
    if (!svg || !sc) continue;
    const r = svg.getBoundingClientRect();
    if (!r.width || ev.clientY < r.top || ev.clientY > r.bottom) continue;
    const k = sc.PH / r.height, my = (ev.clientY - r.top) * k;
    const value = sc.lo + (sc.PH - sc.padB - my) / (sc.PH - sc.padT - sc.padB) * (sc.hi - sc.lo);
    return { key: key === 'price' ? tf : tf + '|' + key, kind: key, tf, sc, value, axis: (ev.clientX - r.left) * g.W / r.width >= g.xEnd, pxPer: (sc.hi - sc.lo) / (sc.PH - sc.padT - sc.padB) * k };
  }
  return null;
}
function onAxis(ev, cell) { const a = scaleAt(ev, cell); return !!(a && a.axis); }
// a manual range stays sane: never inverted, never thinner / wider than
// makes sense for that scale
function yLim(kind, b) {
  if (kind === 'adx') return { min: 2, max: 400 };
  let lo = Infinity, hi = -Infinity;
  if (kind === 'imacd') { const im = b && b.imacd; if (im && im.md) [im.md, im.sb].forEach(arr => (arr || []).forEach(v => { if (v != null) { if (v < lo) lo = v; if (v > hi) hi = v; } })); }
  else (b && b.candles || []).forEach(k => { if (k.l < lo) lo = k.l; if (k.h > hi) hi = k.h; });
  const ref = isFinite(hi) && hi > lo ? hi - lo : 1, px = isFinite(hi) ? Math.abs(hi + lo) / 2 : 1;
  const min = kind === 'imacd' ? Math.max(ref * 0.02, 1e-9) : Math.max(px * 0.002, 1e-9);
  return { min, max: Math.max(ref * 20, min * 2) };
}
function yClamp(v, lim) {
  let span = v.hi - v.lo; const mid = (v.hi + v.lo) / 2;
  span = Math.min(lim.max, Math.max(lim.min, span));
  return { lo: mid - span / 2, hi: mid + span / 2 };
}
function cascClamp(v, n) {
  const span = Math.min(Math.max(v.span, 20), Math.max(n + 30, 50));
  const back = Math.min(Math.max(v.back, span * 0.2), n + span * 0.5);
  return { back, span };
}

function cascPanelSvg(tf, b, W) {
  const c = b.candles, n = c.length;
  const CASC_PH = cascPH(tf), CASC_AH = cascAH(tf);
  // typography scales with the panel so a 4K screen gets readable axes;
  // the 4H reference frame (big) is drawn bolder throughout: larger type,
  // wider candles (fewer bars by default), day grid with dates, thicker
  // channel / NSDT, quieter S/R lines and profile boxes
  // (the lower panels got the same treatment the same day, user: "now
  // for the others" -- one notch lighter than the 4H)
  const big = cascBig(tf), l3 = l3On() && tf === '5m', vk = viewKey(tf);
  const fs = Math.max(big ? 1.25 : 1.1, Math.min(1.7, CASC_PH / 400));
  // (L3: a wider axis column for the RATIO reads of the rungs, a second
  // axis row for the ▴ close ticks, 8 px per candle with a quarter of the
  // width left of the future -- the forming blocks and the next releases
  // close on screen)
  const padL = 4, padR = l3 ? Math.max(96, Math.round(64 * fs)) : Math.round(54 * fs), padT = Math.round(14 * fs), padB = Math.round(17 * fs) + (l3 ? Math.min(12, Math.max(9.5, 8 * fs)) + 5 : 0);
  let v = cascView[vk];
  if (!v) {
    const saved = layoutGet().span[vk];
    const defSpan = saved ? Math.max(20, Math.round(saved)) : Math.max(30, Math.round((W - padL - padR) / (HYB[tf] ? 7 : l3 ? 8 : big ? 13 : 9)));
    v = { span: defSpan, back: l3 ? Math.round(defSpan * 0.75) : Math.min(n, defSpan - Math.max(3, Math.round(defSpan * 0.1))) };
  }
  v = cascClamp(v, n);
  const span = v.span, from = n - v.back;
  const barW = (W - padL - padR) / span;
  const g = { W, xEnd: W - padR, barW, x: i => padL + (i - from + 0.5) * barW, from, span,
              first: Math.max(0, Math.floor(from)), last: Math.min(n - 1, Math.ceil(from + span) - 1), n };
  g.fs = fs;
  cascGeo[tf] = g;
  let lo = Infinity, hi = -Infinity;
  for (let i = g.first; i <= g.last; i++) { if (c[i].l < lo) lo = c[i].l; if (c[i].h > hi) hi = c[i].h; }
  if (!isFinite(lo)) { lo = c[n-1].l; hi = c[n-1].h; }
  // The channel ALWAYS fits (user, 2026-11-26): the price scale covers
  // both channel edges over the visible bar range (from the later of the
  // window start / left edge, to the right edge), so no panel ever shows
  // a channel cut off above or below the candles -- the candles get
  // smaller instead, which is the point.
  const mp = HYB[tf] && !hybSt(tf).ch[tf] ? null : b.market_profile;      // the panel's own CH button
  const er = mp ? mpEdgeRange(mp, Math.max(mp.oldest_index, from), from + span - 0.5) : null;
  if (er && !l3On() && isFinite(er.lo) && isFinite(er.hi)) { lo = Math.min(lo, er.lo); hi = Math.max(hi, er.hi); }   // L1 fits too since it went hybrid (2026-12-12)
  const erH = b.hyb_overlay ? mpEdgeRange(b.hyb_overlay, Math.max(b.hyb_overlay.oldest_index, from), from + span - 0.5) : null;
  if (erH && isFinite(erH.lo) && isFinite(erH.hi)) { lo = Math.min(lo, erH.lo); hi = Math.max(hi, erH.hi); }
  const chLines = l1ChLines(tf, c, g).concat(hybChLines(tf, c, g));
  chLines.forEach(L => { if ((l3 && L.tf === '4h') || L.nofit) return; lo = Math.min(lo, L.d0, L.d1); hi = Math.max(hi, L.u0, L.u1); });   // L3: 4H is clipped, not fitted
  const pad = (hi - lo) * 0.07 || hi * 0.01; lo -= pad; hi += pad;
  const yv = cascYView[tf], manual = !!(yv && yv.hi > yv.lo);
  if (manual) { lo = yv.lo; hi = yv.hi; }
  const plotH = CASC_PH - padT - padB;
  const y = v => padT + plotH - (v - lo) / (hi - lo) * plotH;
  g.sc = { lo, hi, PH: CASC_PH, padT, padB, manual };     // for the hover price tag + the axis drag
  const clip = `cascClip-${tf}`;
  let svg = `<svg class="price" viewBox="0 0 ${W} ${CASC_PH}" width="${W}" height="${CASC_PH}">` +
    `<defs><clipPath id="${clip}"><rect x="0" y="0" width="${g.xEnd}" height="${CASC_PH}"/></clipPath>` +
    `<radialGradient id="lamp-${tf}U"><stop offset="0" stop-color="#2438ff" stop-opacity=".6"/><stop offset=".5" stop-color="#2438ff" stop-opacity=".22"/><stop offset="1" stop-color="#2438ff" stop-opacity="0"/></radialGradient>` +
    `<radialGradient id="lamp-${tf}D"><stop offset="0" stop-color="#000000" stop-opacity=".6"/><stop offset=".5" stop-color="#000000" stop-opacity=".22"/><stop offset="1" stop-color="#000000" stop-opacity="0"/></radialGradient></defs>`;
  // own strip for the price axis, so its labels never collide with the
  // neighbouring panel
  svg += `<rect x="${g.xEnd}" y="0" width="${W - g.xEnd}" height="${CASC_PH}" fill="rgba(0,0,0,.035)"/>` +
         `<line x1="${g.xEnd}" y1="0" x2="${g.xEnd}" y2="${CASC_PH}" stroke="#7b7c7f"/>`;
  niceTicks(lo, hi, Math.round((big ? 6 : 5) * fs)).forEach(v => {
    svg += `<line x1="${padL}" y1="${y(v)}" x2="${g.xEnd}" y2="${y(v)}" stroke="#8c8c8e"/>` +
           `<text x="${g.xEnd + 5}" y="${y(v) + 3.5 * fs}" font-size="${(9.5 * fs).toFixed(1)}" fill="#2c2f36">${fmtPrice(v)}</text>`;
  });
  svg += `<g clip-path="url(#${clip})">`;
  svg += timeGridSvg(c, g, BAR_SEC[tf], fs, CASC_PH, padB, l3 ? BAR_SEC[ladder.grid] : 0);
  if (l3) svg += newsMarksSvg(g, c, CASC_PH - padB, 'pane');          // the releases through the pane (NEXT hatched)
  if (mp) svg += mpOverlaySvg(mp, mp.oldest_index, mp.newest_index, 1, g, y, big ? 2 : 1);
  svg += l1ChSvg(chLines, y, fs, g.sc);
  if (b.hyb_overlay) svg += hybChSvg(b.hyb_overlay, g, y, fs, HYB[tf].col, HYB[tf].lo);
  if (HYB[tf] && hybSt(tf).box) svg += htfBoxSvg(tf, c, g, y, fs, barW);
  if (HYB[tf] && hybSt(tf).ob) svg += obSvg(tf, c, g, y, fs);
  if (HYB[tf] && hybSt(tf).zone) svg += adxZoneSvg(b, c, g, y);
  const srGold = HYB[tf] ? srMatch(srOtherZones(tf)) : null;
  if (!HYB[tf] || hybSt(tf).srHi) svg += srv2Svg(b.srv2, g, y, c[n - 1].c, CASC_PH, padL, padT, padB, true, null, srGold);
  if (b.srv2_30m && (!HYB[tf] || hybSt(tf).srLo)) svg += srv2Svg(b.srv2_30m, g, y, c[n - 1].c, CASC_PH, padL, padT, padB, false, SR_LO_COL);   // finer set never golds: see srOtherZones
  // live bullish / bearish chart pattern (smart_app_2's engine, last 20
  // bars of THIS timeframe): shaded window, dashed shape, trigger, TARGET
  const lp = b.live_pattern;
  if (lp && lp.pattern) {
    const from = lp.from_index || 0;
    svg += livePatternSvg(lp, c.slice(from), g, y, i => g.x(i + from), 1, CASC_PH, padT, padB);
  }
  // candles keep their own up/down colors -- the Impulse MACD "Bar Color"
  // was tried 2026-11-28 and switched off the next day (user: candles must
  // be green/red by direction); the strip below carries the indicator
  if (c[n - 1]) svg += `<rect x="${(g.x(n - 1) - barW / 2).toFixed(1)}" y="0" width="${barW.toFixed(1)}" height="${CASC_PH}" fill="rgba(58,70,184,.1)"/>`;
  if (HYB[tf] && BIG_CANDLES[tf] && hybSt(tf).big) svg += bigCandleSvg(tf, c, g, y);      // the bigger candles INSTEAD of the panel's own
  else svg += candlesSvg(c, g, y, Math.max(1, barW * (barW >= 6 ? 0.78 : barW >= 3 ? 0.7 : 0.6)), null, barW >= 6 ? (big ? 2 : 1.5) : 1, `lamp-${tf}`);
  svg += nsdtLineSvg(b.nsdt, g, y, n, big ? 3.2 : 2.4);
  if (b.prsi && (!HYB[tf] || hybSt(tf).prsi)) svg += prsiSvg(b.prsi, c, g, y, fs, big);
  if (!HYB[tf] || hybSt(tf).dot) svg += chDotSvg(mp, chLines, c, g, y, fs);
  if (HYB[tf]) svg += bookSvg(padT, fs);          // Revolut X order-book pressure (2026-12-12)
  // forming candle + countdown (the strip's whole point: watch each
  // timeframe's new candle being built from the smaller ones left of it)
  const kf = c[n - 1];
  if (kf) {
    // the forming bar's slot is lit as a full-height column, the candle
    // itself outlined; the countdown lives in the header + FORMING inset
    const xx = g.x(n - 1), halfw = Math.max(1.5, barW * 0.5);
    const colf = kf.c >= kf.o ? '#3a46b8' : '#14161c';
    // (TV3: column drawn behind the candles above; no dashed outline)
    // (the close countdown lives in the FORMING inset's title row and the
    // header chip -- user removed the label at the candle, 2026-11-26)
  }
  // the drawing layer (levels / boxes mirrored, lines / pen / text own
  // panel) sits above everything else so the pointer tool can grab it
  svg += drawingsSvg(tf, c, g, y, CASC_PH, fs, curTicker);
  if (l3) svg += ladderCloseTicksSvg(g, c, CASC_PH, padB);           // ▴ next close of every rung, on the time axis
  svg += `</g>`;
  if (l3) {                                                            // wall clock in the axis column, under the price axis
    const d = new Date(), z = v => String(v).padStart(2, '0');
    svg += `<text x="${g.xEnd + 5}" y="${CASC_PH - 4}" font-size="${(8.8 * fs).toFixed(1)}" font-weight="700" fill="#383b41">${z(d.getHours())}:${z(d.getMinutes())} now</text>`;
  }
  // channel edge tags on the axis strip (under the last-price tag)
  svg += mpAxisTagsSvg(mp, g, y, fs, padR, CASC_PH, padT, padB);
  // last price: dotted line + tag on the axis strip
  const last = c[n - 1].c, lc = c[n - 1].c >= c[n - 1].o ? '#3a46b8' : '#14161c';
  const ly = Math.min(Math.max(y(last), padT), CASC_PH - padB);
  const th = Math.round(15 * fs);
  svg += `<line x1="${padL}" y1="${ly}" x2="${g.xEnd}" y2="${ly}" stroke="${lc}" stroke-dasharray="1,3" opacity="0.7"/>` +
         `<rect x="${g.xEnd + 1}" y="${(ly - th / 2).toFixed(1)}" width="${padR - 2}" height="${th}" rx="3" fill="${lc}"/>` +
         `<text x="${g.xEnd + 5}" y="${(ly + 3.5 * fs).toFixed(1)}" font-size="${(9.5 * fs).toFixed(1)}" font-weight="800" fill="#fff">${fmtPrice(last)}</text>`;
  svg += yAxisHandle(g, W, CASC_PH, fs, manual);
  svg += `</svg>`;
  // thin ADX strip (L3: 24 px strips, so their type does not scale with the pane)
  const a = b.adx, sfs = l3 ? 1.05 : fs;
  let s2 = `<svg class="adx" viewBox="0 0 ${W} ${CASC_AH}" width="${W}" height="${CASC_AH}">` +
    `<line x1="0" y1="0.5" x2="${W}" y2="0.5" stroke="#7b7c7f"/>` +
    `<rect x="${g.xEnd}" y="0" width="${W - g.xEnd}" height="${CASC_AH}" fill="rgba(0,0,0,.035)"/>` +
    `<text x="${padL + 4}" y="${(10 * sfs).toFixed(1)}" font-size="${(8.5 * sfs).toFixed(1)}" font-weight="800" fill="#3a3d44" letter-spacing="1">ADX 14 · DI±</text>`;
  if (l3) s2 += newsMarksSvg(g, c, CASC_AH, 'strip');
  if (a && a.adx) {
    let lo2 = ADX_LEVEL_JS, hi2 = ADX_LEVEL_JS;
    for (let i = g.first; i <= g.last; i++) [a.adx[i], a.di_plus[i], a.di_minus[i]].forEach(v => {
      if (v != null) { if (v < lo2) lo2 = v; if (v > hi2) hi2 = v; }
    });
    const sp2 = (hi2 - lo2) || 10; lo2 = Math.max(0, lo2 - sp2 * 0.1); hi2 += sp2 * 0.1;
    const m2 = cascYView[tf + '|adx'];                 // manual strip scale (axis drag / wheel)
    if (m2 && m2.hi > m2.lo) { lo2 = m2.lo; hi2 = m2.hi; }
    g.st = g.st || {}; g.st.adx = { lo: lo2, hi: hi2, PH: CASC_AH, padT: 4, padB: 6, manual: !!m2 };
    const y2 = v => 4 + (CASC_AH - 10) - (v - lo2) / (hi2 - lo2) * (CASC_AH - 10);
    s2 += `<line x1="${padL}" y1="${y2(ADX_LEVEL_JS)}" x2="${g.xEnd}" y2="${y2(ADX_LEVEL_JS)}" stroke="#3c3f46" stroke-dasharray="4,3" opacity="0.4"/>`;
    const poly = (arr, col, w) => {
      let dd = '';
      for (let i = g.first; i <= g.last; i++) if (arr[i] != null) dd += (dd ? ' L ' : 'M ') + g.x(i).toFixed(1) + ' ' + y2(arr[i]).toFixed(1);
      return dd ? `<path d="${dd}" fill="none" stroke="${col}" stroke-width="${w}"/>` : '';
    };
    s2 += poly(a.di_minus, '#e0312c', big ? 1.5 : 1.3) + poly(a.di_plus, '#12a150', big ? 1.5 : 1.3) + poly(a.adx, '#ffd500', big ? 2 : 1.7);   // green DI+ / red DI- / yellow ADX (user, 2026-12-22)
    const la = a.adx[n - 1];
    if (la != null) s2 += `<text x="${g.xEnd + 5}" y="${Math.min(Math.max(y2(la), 9 * sfs), CASC_AH - 3)}" font-size="${(9.5 * sfs).toFixed(1)}" font-weight="800" fill="#ffd500">${la.toFixed(1)}</text>`;
    s2 += yAxisHandle(g, W, CASC_AH, sfs, !!m2);
  }
  s2 += `</svg>`;
  if (cascStripsOff(tf)) return svg;                                  // L3 with STRIPS off: the pane alone
  return svg + s2 + imacdStripSvg(tf, b, g, W, cascIH(tf), sfs, padL, padR);
}

/* Impulse MACD [LazyBear] strip (user's TradingView style sheet):
   gray MidLine at 0, the ImpulseMACD (md) as a LINE colored per bar by
   mdc (their plot style is "line", not histogram), the yellow 9-SMA
   signal (sb) beside it,
   ImpulseHisto hidden; last values tagged on the axis strip in their own
   colors ("Labels on price scale"). The scale fits md and sb in view and
   always keeps the midline on screen. */
function imacdStripSvg(tf, b, g, W, IH, fs, padL, padR) {
  const im = b.imacd, n = b.candles.length;
  let s3 = `<svg class="imacd" viewBox="0 0 ${W} ${IH}" width="${W}" height="${IH}">` +
    `<line x1="0" y1="0.5" x2="${W}" y2="0.5" stroke="#7b7c7f"/>` +
    `<rect x="${g.xEnd}" y="0" width="${W - g.xEnd}" height="${IH}" fill="rgba(0,0,0,.035)"/>` +
    `<text x="${padL + 4}" y="${(10 * fs).toFixed(1)}" font-size="${(8.5 * fs).toFixed(1)}" font-weight="800" fill="#3a3d44" letter-spacing="1">IMPULSE MACD 34 · 9</text>`;
  if (l3On() && tf === '5m') s3 += newsMarksSvg(g, b.candles, IH, 'strip');
  if (!im || !im.md) return s3 + `</svg>`;
  let lo = 0, hi = 0;
  for (let i = g.first; i <= g.last; i++) [im.md[i], im.sb[i]].forEach(v => {
    if (v != null) { if (v < lo) lo = v; if (v > hi) hi = v; }
  });
  const sp = (hi - lo) || 1; lo -= sp * 0.1; hi += sp * 0.1;
  const m3 = cascYView[tf + '|imacd'];                 // manual strip scale (axis drag / wheel)
  if (m3 && m3.hi > m3.lo) { lo = m3.lo; hi = m3.hi; }
  g.st = g.st || {}; g.st.imacd = { lo, hi, PH: IH, padT: 4, padB: 6, manual: !!m3 };
  const top = 4, bot = IH - 6, ph = bot - top;
  const yy = v => top + ph - (v - lo) / (hi - lo) * ph;
  const y0 = yy(0);
  const clip = `imacdClip-${tf}`;
  s3 += `<defs><clipPath id="${clip}"><rect x="0" y="0" width="${g.xEnd}" height="${IH}"/></clipPath></defs>` +
        `<g clip-path="url(#${clip})">`;
  // MidLine (gray)
  s3 += `<line x1="${padL}" y1="${y0.toFixed(1)}" x2="${g.xEnd}" y2="${y0.toFixed(1)}" stroke="${IMACD_MID}" stroke-width="1"/>`;
  // ImpulseMACD as a LINE (user's TradingView pane, 2026-11-29: the plot
  // style was switched from histogram to line in their style sheet) --
  // one segment per bar, colored by that bar's mdc, Pine linewidth 2
  for (let i = Math.max(g.first, 1); i <= g.last; i++) {
    const a = im.md[i - 1], v = im.md[i];
    if (a == null || v == null) continue;
    const col = imacdColor(im, i) || IMACD_MID;
    s3 += `<line x1="${g.x(i - 1).toFixed(1)}" y1="${yy(a).toFixed(1)}" x2="${g.x(i).toFixed(1)}" y2="${yy(v).toFixed(1)}" ` +
          `stroke="${col}" stroke-width="1.8" stroke-linecap="round"/>`;
  }
  // ImpulseMACDCDSignal (yellow line)
  let dd = '';
  for (let i = g.first; i <= g.last; i++) if (im.sb[i] != null) dd += (dd ? ' L ' : 'M ') + g.x(i).toFixed(1) + ' ' + yy(im.sb[i]).toFixed(1);
  if (dd) s3 += `<path d="${dd}" fill="none" stroke="${IMACD_SIG}" stroke-width="1.2"/>`;   // Pine linewidth 1
  s3 += `</g>`;
  // labels on the price scale: md in its bar color, sb in yellow, pushed apart
  const fmtV = v => (v < 0 ? '-' : '') + fmtPrice(Math.abs(v));
  const th = Math.min(Math.round(13 * fs), Math.floor((IH - 2) / 2));   // two tags must fit the strip (L3: 24 px -> 11 px tags)
  const tfs = Math.min(fs, th / 13);                                      // type scale that matches the capped tag
  const tags = [[im.md[n - 1], imacdColor(im, n - 1) || IMACD_MID, '#fff'], [im.sb[n - 1], IMACD_SIG, '#000']]
    .filter(t => t[0] != null)
    .map(t => ({ v: t[0], col: t[1], txt: t[2], y: Math.min(Math.max(yy(t[0]), th / 2), IH - th / 2) }))
    .sort((p, q) => p.y - q.y);
  for (let k = 1; k < tags.length; k++) tags[k].y = Math.max(tags[k].y, tags[k - 1].y + th + 1);
  const over = tags.length ? tags[tags.length - 1].y - (IH - th / 2) : 0;
  if (over > 0) tags.forEach(t => { t.y -= over; });
  const under = tags.length ? th / 2 - tags[0].y : 0;                      // ... and never above the strip either
  if (under > 0) tags.forEach(t => { t.y += under; });
  tags.forEach(t => {
    s3 += `<rect x="${g.xEnd + 1}" y="${(t.y - th / 2).toFixed(1)}" width="${padR - 2}" height="${th}" rx="3" fill="${t.col}"/>` +
          `<text x="${g.xEnd + 5}" y="${(t.y + 3.2 * tfs).toFixed(1)}" font-size="${Math.max(8, 8.8 * tfs).toFixed(1)}" font-weight="800" fill="${t.txt}">${fmtV(t.v)}</text>`;
  });
  s3 += yAxisHandle(g, W, IH, fs, !!m3);
  return s3 + `</svg>`;
}

/* LIVE forming candle (user, 2026-11-28): every LIVE_MS the page asks
   the server for the sampled 5-minute bucket and stretches the LAST
   candle of every panel with it (same period => same forming bar: the
   10m/30m/1h/4h bars just take the new high / low / close). Only when
   something changed are the panels redrawn; never mid-drag, never in a
   hidden tab. A period boundary is NOT handled here -- the 5-minute
   refresh right after it brings the new bar with all indicators. */
const LIVE_MS = 3000;
let liveBusy = false;
async function pollLive() {
  if (liveBusy || !curTicker || !cascadePayload || cascadePayload.ticker !== curTicker) return;
  if (document.visibilityState !== 'visible' || cascDrag) return;
  liveBusy = true;
  let d = null;
  try { d = await getJson('/api/tv2live/' + encodeURIComponent(curTicker)); } catch (e) { d = null; }
  liveBusy = false;
  if (!d || !d.ready || !cascadePayload || cascadePayload.ticker !== d.ticker) return;
  let changed = false;
  CASC_TFS.forEach(tf => {
    const b = cascadePayload.timeframes[tf];
    if (!b || !b.candles || !b.candles.length) return;
    const k = b.candles[b.candles.length - 1], sec = BAR_SEC[tf];
    if (k.t !== Math.floor(d.t / sec) * sec) return;     // boundary passed: wait for the refresh
    const nh = Math.max(k.h, d.h), nl = Math.min(k.l, d.l);
    if (k.c !== d.c || k.h !== nh || k.l !== nl) { k.c = d.c; k.h = nh; k.l = nl; changed = true; }
  });
  if (changed) { CASC_TFS.forEach(cascSchedule); renderHead(); rectWatch(); }
}
setInterval(pollLive, LIVE_MS);

/* ORDER BOOK pressure (user, 2026-12-12 + a Revolut X app screenshot: "to
   know whether this asset is buy or selling"): the account's signed
   Revolut X API serves the same 50-level spot book the app's Order book
   panel shows; the bar splits total bid vs ask QUANTITY like the app's
   own "Bid 51.37% | Ask 48.63%" footer. Without API keys the server
   reads Binance's public depth instead (d.src says which). Display
   only -- it never feeds an order. */
let bookData = null, bookBusy = false;
async function pollBook() {
  if (bookBusy || !curTicker || document.visibilityState !== 'visible') return;
  bookBusy = true;
  try {
    const d = await getJson('/api/tv2book/' + encodeURIComponent(curTicker));
    if (d && d.ticker === curTicker) { bookData = d; renderBook(); }
  } catch (e) {}
  bookBusy = false;
}
setInterval(pollBook, 12000);
const fmtClock = ts => { const t = new Date(ts * 1000); return [t.getHours(), t.getMinutes(), t.getSeconds()].map(x => String(x).padStart(2, '0')).join(':'); };
const bookOk = () => bookData && bookData.ticker === curTicker && bookData.ok ? bookData : null;
// the compact chip for the two big panels' headers (user, 2026-12-12:
// "show this order book summary also on the two big graphs and at what
// time the data is refreshed")
function bookSvg(padT, fs) {
  const d = bookOk();
  if (!d) return '';
  const b = d.bid_pct, f = Math.max(1, fs * 0.8);
  const fsz = 10 * f, barW = 58 * f, barH = 6 * f, gap = 8 * f;
  const t1 = `B ${b.toFixed(1)}%`, t2 = `A ${(100 - b).toFixed(1)}%`, t3 = `⟳ ${fmtClock(d.at)}`;
  const w1 = t1.length * fsz * 0.64, w2 = t2.length * fsz * 0.64, w3 = t3.length * fsz * 0.62;
  const X = 8, H = Math.max(fsz, barH) + 9, W = 20 + w1 + gap + barW + gap + w2 + gap + w3;
  const Y = padT + 6, yMid = Y + H / 2;
  const edge = b >= 55 ? '#3a46b8' : b <= 45 ? '#14161c' : '#7b7c7f';   // verdict = the border colour
  const txt = (x, t, col, wgt) => `<text x="${x.toFixed(1)}" y="${(yMid + fsz * 0.36).toFixed(1)}" font-size="${fsz.toFixed(1)}" font-weight="${wgt || 800}" fill="${col}">${t}</text>`;
  let x = X + 10;
  let s = `<g pointer-events="none"><rect x="${X}" y="${Y.toFixed(1)}" width="${W.toFixed(1)}" height="${H.toFixed(1)}" rx="7" fill="rgba(158,158,160,.75)" stroke="${edge}"/>`;
  s += txt(x, t1, '#3a46b8'); x += w1 + gap;
  s += `<rect x="${x.toFixed(1)}" y="${(yMid - barH / 2).toFixed(1)}" width="${barW.toFixed(1)}" height="${barH.toFixed(1)}" rx="3" fill="#14161c"/>` +
       `<rect x="${x.toFixed(1)}" y="${(yMid - barH / 2).toFixed(1)}" width="${(barW * b / 100).toFixed(1)}" height="${barH.toFixed(1)}" rx="3" fill="#3a46b8"/>`;
  x += barW + gap;
  s += txt(x, t2, '#14161c'); x += w2 + gap;
  s += txt(x, t3, '#2c2f36', 700);
  return s + `</g>`;
}
// which venue's book the server read: Revolut X with API keys configured,
// Binance's public depth without (keyless fallback, 2026-12-13)
const bookSrcName = d => d && d.src === 'binance' ? 'Binance spot order book (no Revolut X keys)' : 'Revolut X spot order book';
function bookTitle() {
  const d = bookOk();
  if (!d) return 'order book · loading…';
  return `${bookSrcName(d)} · ${d.levels} levels · spread ${d.spread_pct}% · within ±0.5% of mid: bid ${d.near_bid_pct == null ? '—' : d.near_bid_pct.toFixed(1) + '%'} · refreshed ${fmtClock(d.at)} (the server re-reads the book every 10 s, the page asks every 12 s)`;
}
function renderBook() {
  // the right column's block
  const el = document.querySelector('#ring .rg-top .book');
  if (el) {
    const d = bookData && bookData.ticker === curTicker ? bookData : null;
    if (!d) { el.innerHTML = `<small class="dim">order book…</small>`; pollBook(); }
    else if (!d.ok) el.innerHTML = `<small class="dim">order book: ${esc(d.error || 'n/a')}</small>`;
    else {
      const b = d.bid_pct, a = +(100 - b).toFixed(2);
      const v = b >= 55 ? ['BUYING', '#3a46b8'] : b <= 45 ? ['SELLING', '#14161c'] : ['BALANCED', '#2c2f36'];
      el.innerHTML = `<div class="bt"><span style="color:#3a46b8">Bid ${b.toFixed(1)}%</span>` +
        `<span class="vd" style="color:${v[1]}">${v[0]}</span>` +
        `<span style="color:#14161c">Ask ${a.toFixed(1)}%</span></div>` +
        `<div class="bar" title="${bookTitle()}"><i style="width:${b}%"></i></div>` +
        `<div class="bts">${d.src === 'binance' ? 'Binance book (no keys)' : 'Revolut X book'} · ${d.levels} levels · refreshed ⟳ ${fmtClock(d.at)}</div>`;
    }
  }
  // the on-chart summary of the two big panels redraws with fresh data
  ringTfs().forEach(tf => { if (HYB[tf]) cascSchedule(tf); });
}

function renderCascade() { ringCharts(); }
const CASC_OVERLAY = '<div class="cl"></div><div class="cx"></div><div class="cpx"></div>' +
  '<div class="casc-zoom" title="fewer / more candles on this panel only (wheel does the same)"><b data-z="out">−</b><b data-z="in">+</b></div>';

function fmtLeft(left) {
  return left >= 3600
    ? Math.floor(left / 3600) + ':' + String(Math.floor((left % 3600) / 60)).padStart(2, '0') + ':' + String(Math.floor(left % 60)).padStart(2, '0')
    : Math.floor(left / 60) + ':' + String(Math.floor(left % 60)).padStart(2, '0');
}
// every second: countdown in each panel header AND at the forming candle
// on the chart, plus the header's formation progress bar (pure
// text/width updates, no chart redraw)
setInterval(() => {
  const now = Date.now() / 1000;
  document.querySelectorAll('.casc-head .cd, .casc-cell .cdl').forEach(cd => {
    const closeT = +cd.dataset.close, sec = +cd.dataset.sec;
    const left = Math.max(0, closeT - now);
    cd.textContent = '⏱ ' + fmtLeft(left);
    const prog = cd.parentElement && cd.parentElement.querySelector('.prog');
    if (prog) prog.style.width = (100 * Math.min(1, Math.max(0, 1 - left / sec))).toFixed(1) + '%';
  });
  newsTick();
}, 1000);

/* The FORMING strip (user, 2026-11-26: the inset "covers the charts" --
   so it is no longer drawn over the price pane but as its own slim band
   between the panel header and the chart): how this panel's live candle
   is being BUILT from the previous cascade timeframe's candles -- 10M =
   2 x 5M, 30M = 3 x 10M, 1H = 2 x 30M, 4H = 4 x 1H. Left: the label with
   the count so far; middle: filled slots = components that already
   exist, dashed slots = still to come, arrow, the resulting candle in a
   dashed gold box; right: the close countdown (class cdl, ticked by the
   1s interval). Height cascFH() comes out of the price pane's budget so
   the cone still ends on the status line. */
const CASC_PREV = { '10m': '5m', '30m': '5m', '1h': '5m', '4h': '10m', '6h': '1h', '12h': '6h' };
// (2026-12-12: keyed by PANEL, components of the DISPLAYED forming candle --
// the 15m panel shows 5m candles, nothing sits below 5m, so no strip slots;
// the 4h panel's forming 1h candle reads 6 x 10M now: the 30m block carries
// 10m bars since L1 went hybrid and can no longer feed this)
function cascFormSvg(tf, b, W) {
  const c = b.candles, kf = c[c.length - 1], sec = BAR_SEC[tf];
  const prevTf = CASC_PREV[tf];
  const prevB = prevTf && cascadePayload && cascadePayload.timeframes[prevTf];
  const subs = prevB ? prevB.candles.filter(k => k.t >= kf.t && k.t < kf.t + sec) : [];
  const expected = prevTf ? Math.round(sec / BAR_SEC[prevTf]) : 0;
  const FH = cascFH(tf);
  const f = Math.min(1.3, Math.max(1, cascPH(tf) / 400));
  const title = `FORMING ${tf.toUpperCase()}` + (prevTf ? ` = ${subs.length}/${expected} × ${prevTf.toUpperCase()}` : '');
  const cdTxt = '⏱ ' + fmtLeft(Math.max(0, kf.t + sec - Date.now() / 1000));
  const titleW = title.length * (0.62 * 8.5 * f + 1) + 10;
  const cdW = cdTxt.length * 0.66 * 9 * f + 10;
  const ty = (FH / 2 + 3.5 * f).toFixed(1);
  let s = `<svg class="form" viewBox="0 0 ${W} ${FH}" width="${W}" height="${FH}">` +
    `<rect x="0" y="0" width="${W}" height="${FH}" fill="rgba(0,0,0,0.012)"/>` +
    `<line x1="0" y1="${FH - 0.5}" x2="${W}" y2="${FH - 0.5}" stroke="#7b7c7f"/>` +
    `<text x="8" y="${ty}" font-size="${(8.5 * f).toFixed(1)}" font-weight="800" fill="#2c2f36" letter-spacing="1">${title}</text>` +
    `<text class="cdl" data-close="${kf.t + sec}" data-sec="${sec}" x="${W - 8}" y="${ty}" text-anchor="end" ` +
    `font-size="${(9 * f).toFixed(1)}" font-weight="800" fill="#2a3594">${cdTxt}</text>`;
  const ax = 8 + titleW, bx = W - 8 - cdW, inner = bx - ax;
  if (inner < 60) return s + `</svg>`;        // too narrow for the picture: label + countdown only
  let lo = kf.l, hi = kf.h;
  subs.forEach(k => { lo = Math.min(lo, k.l); hi = Math.max(hi, k.h); });
  const pad = (hi - lo) * 0.1 || hi * 0.001; lo -= pad; hi += pad;
  const pT = 5, pB = 6, plotH = FH - pT - pB;
  const yy = v => pT + plotH - (v - lo) / (hi - lo) * plotH;
  const drawC = (k, cx, bw, op) => {
    const col = k.c >= k.o ? '#3a46b8' : '#14161c';
    const top = yy(Math.max(k.o, k.c)), bot = yy(Math.min(k.o, k.c));
    return `<line x1="${cx.toFixed(1)}" y1="${yy(k.h).toFixed(1)}" x2="${cx.toFixed(1)}" y2="${yy(k.l).toFixed(1)}" stroke="${col}" stroke-width="1" opacity="${op}"/>` +
           `<rect x="${(cx - bw / 2).toFixed(1)}" y="${top.toFixed(1)}" width="${bw.toFixed(1)}" height="${Math.max(1.2, bot - top).toFixed(1)}" fill="${col}" opacity="${op}"/>`;
  };
  const leftW = prevTf ? inner * 0.6 : 0;
  if (prevTf) {
    const slotW = leftW / expected, bw = Math.max(3, Math.min(10, slotW * 0.5));
    for (let j = 0; j < expected; j++) {
      const cx = ax + slotW * (j + 0.5);
      if (subs[j]) s += drawC(subs[j], cx, bw, j === subs.length - 1 ? 1 : 0.8);
      else s += `<rect x="${(cx - bw / 2).toFixed(1)}" y="${pT}" width="${bw.toFixed(1)}" height="${plotH.toFixed(1)}" rx="1.5" fill="none" stroke="#747477" stroke-dasharray="2,2"/>`;
    }
    s += `<text x="${(ax + leftW + 4).toFixed(1)}" y="${(FH / 2 + 4 * f).toFixed(1)}" font-size="${(11 * f).toFixed(1)}" fill="#3a3d44">→</text>`;
  }
  const rx = prevTf ? ax + leftW + 18 + (inner - leftW - 22) / 2 : ax + inner / 2;
  const rbw = Math.max(6, Math.min(14, inner * 0.08));
  s += `<rect x="${(rx - rbw / 2 - 5).toFixed(1)}" y="${pT - 2}" width="${(rbw + 10).toFixed(1)}" height="${(plotH + 4).toFixed(1)}" rx="2.5" fill="rgba(58,70,184,.07)" stroke="#4a57c9" stroke-dasharray="3,2" opacity=".85"/>`;
  s += drawC(kf, rx, rbw, 1);
  return s + `</svg>`;
}

/* Per-panel header strip: TF badge, last price, live pattern chip, and
   the three one-glance reads (MP channel direction, NSDT direction, ADX). */
function cascHeadHtml(tf, b, w) {
  const c = b.candles, k = c[c.length - 1];
  const lp = b.live_pattern;
  // Narrow panel (the 5m/10m end of the cone, or a laptop screen): the
  // reads must stay whole, never cut mid-glyph. Three tiers by width:
  //   < 440px: no big price (the axis tag shows it), pattern chip keeps
  //            only its first word + arrow, reads in short form;
  //   < 330px: additionally no pattern chip (the name is drawn on the
  //            chart) and only the channel read (direction + position).
  const ww = w || 400;
  const chb = l1ChBtns(tf) + hybBtns(tf), tight = !!chb && ww < 640;      // the buttons need the room
  const narrow = ww < 440 || tight, tiny = ww < 330;
  const patTitle = lp && lp.pattern
    ? `${esc(lp.pattern.name)} · ${lp.status === 'acting' ? 'breaking out' : 'forming'} · trigger ${fmtPrice(lp.trigger)} → target ${fmtPrice(lp.pattern.target)}` : '';
  const pat = lp && lp.pattern && !tiny && !tight
    ? `<span class="pat ${lp.pattern.bias} ${lp.status}" title="${patTitle}">` +
      `${narrow ? esc(lp.pattern.name.split(/[\s(]/)[0]) : esc(lp.pattern.name)} ${lp.pattern.bias === 'bull' ? '▲' : '▼'}</span>` : '';
  const a = b.adx, ai = a && a.adx ? a.adx[a.adx.length - 1] : null;
  const im = b.imacd, imN = im && im.md ? im.md.length - 1 : -1;
  const imMd = imN >= 0 ? im.md[imN] : null, imSb = imN >= 0 ? im.sb[imN] : null;
  const imBull = imN >= 0 && im.color[imN] ? (im.color[imN] === 'lime' || im.color[imN] === 'green') : null;
  const m = b.nsdt && b.nsdt.ma;
  const nsUp = m && m[m.length - 1] != null && m[m.length - 2] != null ? m[m.length - 1] > m[m.length - 2] : null;
  const mp = b.market_profile;
  const chUp = mp ? mp.channel.regression_end > mp.channel.regression_start : null;
  const chPos = mp && mp.channel.upper_end > mp.channel.lower_end
    ? Math.round((k.c - mp.channel.lower_end) / (mp.channel.upper_end - mp.channel.lower_end) * 100) : null;
  const sec = BAR_SEC[tf], closeT = k.t + sec;
  const left0 = Math.max(0, closeT - Date.now() / 1000);
  const srcChip = b.src ? `<span class="src" title="${tf.toUpperCase()} candles from ${b.src === 'binance' ? 'Binance spot (runs ~0.15% above the contract)' : 'Revolut X spot'} -- the contract has only a few days of history">${b.src === 'binance' ? 'BIN' : 'RX'}</span>` : '';
  const frm = frameFor(curTicker), frk = frm && frm[tf];       // red/green FRAME marker (2026-12-12)
  return `<div class="casc-head${narrow ? ' narrow' : ''}"><span class="tf"${frk ? ` style="border:1.5px solid ${frameCol(frk)};border-radius:6px;padding:1px 7px;" title="${tf.toUpperCase()} ${frk === 'g' ? 'GREEN frame: ADX & DI+ \u2265 20, IMACD over its signal' : 'RED frame: ADX & DI\u2212 \u2265 20, IMACD under its signal'} (last closed bar)"` : ''}>${narrow && HYB[tf] ? `<span title="${hybLabel(tf)}">${HYB[tf].hi} · ${HYB[tf].lo}</span>` : hybLabel(tf)}${l3On() && tf === '5m' ? ' · LADDER' : ''}</span>${srcChip}${ringFlipHtml(tf)}` +
    (narrow ? '' : `<span class="px ${k.c >= k.o ? 'up' : 'down'}">${fmtPrice(k.c)}</span>`) +
    `<span class="cd" data-close="${closeT}" data-sec="${sec}" title="time left until this ${tf} candle closes">⏱ ${fmtLeft(left0)}</span>${chb}${pat}` +
    `<i class="prog" style="width:${(100 * Math.min(1, Math.max(0, 1 - left0 / sec))).toFixed(1)}%"></i>` +
    `<span class="rd">` +
      (chUp != null ? `<span title="Adaptive MP channel: direction · where the last close sits between the S edge (0%) and the R edge (100%)">` +
                      `CH${narrow ? '' : ' '}<i class="${chUp ? 'up' : 'down'}">${chUp ? '▲' : '▼'}</i>${chPos != null ? `${narrow ? '' : ' '}<i>${chPos}%</i>` : ''}</span>` : '') +
      (nsUp != null && !tiny ? `<span title="NSDT trend line">${narrow ? 'NS' : 'NSDT '}<i class="${nsUp ? 'up' : 'down'}">${nsUp ? '▲' : '▼'}</i></span>` : '') +
      (ai != null && !tiny ? `<span title="ADX (14)">ADX${narrow ? '' : ' '}<i class="${ai >= 20 ? 'up' : ''}">${ai.toFixed(0)}</i></span>` : '') +
      (imBull != null && !tiny ? `<span title="Impulse MACD [LazyBear] 34/9: bar color (bull/bear) · histogram above (+) / below (−) its signal line">` +
                                 `${narrow ? 'IM' : 'IMACD '}<i class="${imBull ? 'up' : 'down'}">${imBull ? '▲' : '▼'}</i>` +
                                 (imMd != null && imSb != null ? `<i class="${imMd >= imSb ? 'up' : 'down'}">${imMd >= imSb ? '+' : '−'}</i>` : '') +
                                 `</span>` : '') +
    `</span></div>`;
}
// countdown labels tick between refreshes: per-cell redraw, no fade
setInterval(() => { if (cascadePayload) CASC_TFS.forEach(cascCellDraw); }, 30000);


/* ── L3 LADDER (2026-12-09): the rungs, the releases on the time axis, the
   ▴ close ticks and the button row. Everything projects TIME onto the 5M
   pane's geometry g = cascGeo['5m'] (rectIdxAt extrapolates the 5m grid
   before the first and after the last candle, so the future is simply
   indices > n-1) -- block edges meet candle edges by construction (UTC-
   aligned aggregation of the same series). Descriptive reads only: nothing
   here is measured, nothing is a signal, nothing touches an order. ── */
const ladderX = (g, c5) => t => g.x(rectIdxAt(c5, t, 300)) - g.barW / 2;
const ladderRange = (g, c5) => ({ t0: rectTimeAt(c5, g.from, 300), t1: rectTimeAt(c5, g.from + g.span, 300) });
const LD_SEV = { red: '#14161c', yellow: '#4a57c9', green: '#3a46b8' }, LD_SEVW = { red: 1.5, yellow: 1.2, green: 1 };
const LD_TXT = 'stroke="#949494" stroke-width="3" paint-order="stroke"';
const ldf = v => (isFinite(v) ? v : 0).toFixed(1);           // every svg number finite (the NaN-in-SVG lesson)
// measured text width (canvas) for the axis labels -- the per-char estimate
// let a merged tick run into its neighbour; falls back to 0.78 em per char
let ldMeasCtx = null;
function ldTextW(s, fsz, w) {
  try {
    ldMeasCtx = ldMeasCtx || document.createElement('canvas').getContext('2d');
    ldMeasCtx.font = `${w || 800} ${fsz}px ${getComputedStyle(document.body).fontFamily}`;
    const m = ldMeasCtx.measureText(s).width;
    if (isFinite(m) && m > 0) return m + 2;                     // (+2: the rendered bbox carries the glyph side bearings)
  } catch (e) {}
  return s.length * fsz * 0.78;
}
// mean range of the 20 closed bars before index idx (the forming bar excluded)
function ladderRef(c, idx) {
  let sum = 0, m = 0;
  for (let j = Math.max(0, idx - 20); j < idx; j++) { const r = c[j].h - c[j].l; if (isFinite(r) && r > 0) { sum += r; m++; } }
  return m ? sum / m : 0;
}
// the forming bar of a rung: direction, close-in-range, range vs the 20-bar mean, 5m bars inside so far
function ladderRatio(tf) {
  const b = cascadePayload && cascadePayload.timeframes[tf], b5 = cascadePayload && cascadePayload.timeframes['5m'];
  if (!b || !b.candles || b.candles.length < 2) return null;
  const c = b.candles, n = c.length, kf = c[n - 1], sec = BAR_SEC[tf], rng = kf.h - kf.l, ref = ladderRef(c, n - 1);
  const k = b5 && b5.candles ? b5.candles.filter(x => x.t >= kf.t && x.t < kf.t + sec).length : 0;
  return { kf, sec, ref, up: kf.c >= kf.o, cir: rng > 0 ? (kf.c - kf.l) / rng : 0.5, rangeX: ref > 0 ? rng / ref : 0, k, N: Math.round(sec / 300), closeT: kf.t + sec };
}
// one lane per switched-on timeframe (4H on top, 15M nearest the candles):
// a block per bar over its 5m candles -- height = range vs the 20-bar mean,
// body = open→close inside it (top of the block = closed near the high);
// the forming block is a dashed gold frame to its real close with the body
// drawn only as far as now; the RATIO column reads the forming bar
function ladderRungsSvg(g, c5, W, LH) {
  const on = ladderRungsOn();
  if (!on.length) return '';
  const H = on.length * LH, X = ladderX(g, c5), { t0, t1 } = ladderRange(g, c5), now = Date.now() / 1000, padL = 4;
  const bhMax = LH - 6, fsz = LH >= 34 ? 9.5 : 9, cw = fsz * 0.62;
  let s = `<svg class="rungs" viewBox="0 0 ${W} ${H}" width="${W}" height="${H}">` +
    `<defs><clipPath id="ldRungClip"><rect x="0" y="0" width="${g.xEnd}" height="${H}"/></clipPath></defs>` +
    `<rect x="${g.xEnd}" y="0" width="${W - g.xEnd}" height="${H}" fill="rgba(0,0,0,.035)"/>` +
    `<line x1="${g.xEnd}" y1="0" x2="${g.xEnd}" y2="${H}" stroke="#7b7c7f"/>` +
    `<g clip-path="url(#ldRungClip)">` + newsMarksSvg(g, c5, H, 'rung');
  let ratio = '';
  on.forEach((tf, row) => {
    const y0 = row * LH, cy = y0 + LH / 2, col = LINK_COL[tf], sec = BAR_SEC[tf];
    s += `<line x1="0" y1="${ldf(y0 + LH - 0.5)}" x2="${g.xEnd}" y2="${ldf(y0 + LH - 0.5)}" stroke="#7b7c7f"/>`;   // (the RATIO column names the lane)
    const b = cascadePayload.timeframes[tf], r = ladderRatio(tf);
    if (!b || !b.candles || b.candles.length < 2 || !r) {
      ratio += `<text x="${g.xEnd + 5}" y="${ldf(cy + 3.5)}" font-size="${fsz}" font-weight="800" fill="${col}">${tf.toUpperCase()} · no data</text>`;
      return;
    }
    const c = b.candles, n = c.length, ref = r.ref;
    for (let j = 0; j < n; j++) {
      const k = c[j];
      if (k.t + sec <= t0 || k.t >= t1) continue;
      const forming = j === n - 1, xa = X(k.t), xb = X(k.t + sec);
      if (!isFinite(xa) || !isFinite(xb)) continue;
      const x0 = Math.max(padL, xa), x1 = Math.min(g.xEnd, xb), w = x1 - x0;
      if (w <= 0) continue;
      const rng = k.h - k.l, hRel = ref > 0 && rng > 0 ? Math.min(1, Math.max(0.15, rng / ref)) : 0.15;
      const bh = hRel * bhMax, top = cy - bh / 2, up = k.c >= k.o, fill = up ? '#3a46b8' : '#14161c';
      const tip = `<title>${tf.toUpperCase()} ${timeText(k.t, true)} – ${timeText(k.t + sec)}${forming ? ' · forming' : ''}\nO ${fmtPrice(k.o)} H ${fmtPrice(k.h)} L ${fmtPrice(k.l)} C ${fmtPrice(k.c)}\nrange ${ref > 0 ? (rng / ref).toFixed(2) + '× the 20-bar mean' : '—'}</title>`;
      if (xa >= padL) s += `<line x1="${ldf(xa)}" y1="${y0}" x2="${ldf(xa)}" y2="${y0 + LH}" stroke="${col}" opacity=".35"/>`;
      if (w < 6) {                                             // zoomed far out: a 2 px direction bar, no body
        s += `<rect x="${ldf(x0)}" y="${ldf(top)}" width="${ldf(Math.max(1, Math.min(2, w)))}" height="${ldf(bh)}" fill="${fill}" opacity=".85">${tip}</rect>`;
        continue;
      }
      const bt = rng > 0 ? (k.h - Math.max(k.o, k.c)) / rng : 0, bb = rng > 0 ? (k.h - Math.min(k.o, k.c)) / rng : 1;
      const by0 = top + bt * bh, by1 = Math.max(by0 + 1.5, top + bb * bh);
      if (!forming) {
        s += `<rect x="${ldf(x0 + 1)}" y="${ldf(by0)}" width="${ldf(Math.max(1, w - 2))}" height="${ldf(by1 - by0)}" fill="${fill}" opacity=".85">${tip}</rect>`;
        continue;
      }
      const xn = Math.min(x1, Math.max(x0, X(now)));
      s += `<g>${tip}<rect x="${ldf(x0)}" y="${ldf(top)}" width="${ldf(w)}" height="${ldf(bh)}" fill="none" stroke="#4a57c9" stroke-width="1.2" stroke-dasharray="3,2" opacity=".9"/>` +
           `<rect x="${ldf(x0 + 1)}" y="${ldf(by0)}" width="${ldf(Math.max(0, xn - x0 - 1))}" height="${ldf(by1 - by0)}" fill="${fill}" opacity=".85"/></g>`;
      if (w >= 90) {
        // ⏱ countdown (class cdl: the 1 s ticker rewrites that whole text) + the k/N count as its OWN text;
        // a block running off the right edge pins both left of the edge
        const ty = ldf(cy + 3.5), kn = `${r.k}/${r.N}`, cdTxt = '⏱ ' + fmtLeft(Math.max(0, k.t + sec - now));
        const cdl = (x, anc) => `<text class="cdl" data-close="${k.t + sec}" data-sec="${sec}" x="${ldf(x)}" y="${ty}" text-anchor="${anc}" font-size="${fsz}" font-weight="800" fill="#2a3594" ${LD_TXT}>${cdTxt}</text>`;
        const knt = (x, anc) => `<text x="${ldf(x)}" y="${ty}" text-anchor="${anc}" font-size="${fsz}" font-weight="800" fill="#2a3594" ${LD_TXT}>${kn}</text>`;
        // the text starts in the still-empty future part of the frame (the body ends at xn), so the body stays visible
        const cdW = cdTxt.length * cw, knW = kn.length * cw, xr = Math.min(x1, g.xEnd), tx = Math.max(x0 + 4, xn + 3);
        if (tx + cdW + 4 + knW + 6 <= xr) s += cdl(tx, 'start') + knt(xr - 4, 'end');
        else if (tx + cdW + 4 <= xr) s += cdl(tx, 'start');                       // k/N is in the RATIO column anyway
        else if (xb > g.xEnd) s += knt(g.xEnd - 4, 'end') + cdl(g.xEnd - 4 - (kn.length + 1) * cw, 'end');
        else s += cdl(x0 + 4, 'start') + knt(x1 - 4, 'end');                     // late in the bar: the body is wide, the overlap small
      }
    }
    // the RATIO column: direction · close-in-range · k/N, then range× + the close countdown
    const ax = g.xEnd + 5, cir = Math.round(r.cir * 100);
    ratio += `<g><title>${tf.toUpperCase()} forming bar: ${r.up ? 'up' : 'down'} · closes at ${cir}% of its own range (0 = at the low, 100 = at the high) · ${r.k} of ${r.N} five-minute bars inside so far\nR = its range so far vs the mean of the previous 20 closed ${tf.toUpperCase()} bars · then the time to its close</title>` +
      `<text x="${ax}" y="${ldf(y0 + LH / 2 - 2)}" font-size="${fsz}" font-weight="800" fill="${col}">${tf.toUpperCase()} <tspan fill="${r.up ? '#3a46b8' : '#14161c'}">${r.up ? '▲' : '▼'}</tspan>${cir}% ${r.k}/${r.N}</text>` +
      `<text x="${ax}" y="${ldf(y0 + LH / 2 + 9)}" font-size="${fsz}" font-weight="700" fill="${col}" opacity=".85">R ${r.rangeX.toFixed(1)}×</text>` +
      `<text class="cdl" data-close="${r.closeT}" data-sec="${sec}" x="${ldf(ax + (3 + r.rangeX.toFixed(1).length) * cw + 4)}" y="${ldf(y0 + LH / 2 + 9)}" font-size="${fsz}" font-weight="700" fill="#2a3594">⏱ ${fmtLeft(Math.max(0, r.closeT - now))}</text></g>`;
  });
  return s + `</g>` + ratio + `</svg>`;
}
// the news panel's groups WITHOUT its "now − 3 h" cut: a past release stays
// on the chart as history when panning back
function ladderNewsGroups() {
  if (!calData || !calData.events) return [];
  const evs = calData.events.filter(e => !e.holiday && (calShowLow ? e.impact !== 'none' : CAL_RANK[e.impact] >= 2));
  const groups = [];
  evs.forEach(e => { const gr = groups[groups.length - 1]; if (gr && gr.ts === e.ts) gr.evs.push(e); else groups.push({ ts: e.ts, evs: [e] }); });
  return groups;
}
let ldPatId = 0;
// vertical release lines through a lane / the pane / a strip at the real
// release time on the 5m grid (dashed = still ahead, solid = out; width by
// severity); the NEXT group alone gets its −60 / +15 min window hatched
// (more hatch would be wallpaper)
function newsMarksSvg(g, c5, H, kind) {
  const groups = ladderNewsGroups();
  if (!groups.length || !(H > 0)) return '';
  const X = ladderX(g, c5), { t0, t1 } = ladderRange(g, c5), now = Date.now(), padL = 4;
  let s = '';
  const nxt = nwNext && groups.find(gr => gr.ts === nwNext.ts);
  if (nxt && (kind === 'pane' || kind === 'rung')) {
    const a = (nxt.ts <= now ? nxt.ts : nxt.ts - NEWS_BEFORE_MS) / 1000, b = (nxt.ts + NEWS_AFTER_MS) / 1000;
    let xa = X(a), xb = X(b);
    if (isFinite(xa) && isFinite(xb) && xb > padL && xa < g.xEnd) {
      xa = Math.max(padL, xa); xb = Math.min(g.xEnd, xb);
      const col = LD_SEV[calSev(nxt.evs)], pid = 'ldHatch' + (++ldPatId);
      s += `<defs><pattern id="${pid}" width="7" height="7" patternUnits="userSpaceOnUse" patternTransform="rotate(45)"><line x1="0" y1="0" x2="0" y2="7" stroke="${col}" stroke-width="1.6" opacity=".18"/></pattern></defs>` +
           `<rect x="${ldf(xa)}" y="0" width="${ldf(xb - xa)}" height="${ldf(H)}" fill="url(#${pid})"/>`;
    }
  }
  groups.forEach(gr => {
    const ts = gr.ts / 1000;
    if (ts < t0 || ts > t1) return;
    const x = X(ts);
    if (!isFinite(x) || x < padL || x > g.xEnd) return;
    const sev = calSev(gr.evs), past = gr.ts <= now;
    s += `<line x1="${ldf(x)}" y1="0" x2="${ldf(x)}" y2="${ldf(H)}" stroke="${LD_SEV[sev]}" stroke-width="${LD_SEVW[sev]}"${past ? ' opacity=".5"' : ' stroke-dasharray="4,3" opacity=".85"'}/>`;
  });
  return s;
}
// the NEWS lane over the rungs: a flag per release group at its line
// (HH:MM CCY title ×n in the severity colour, on the roomier side, shorter
// when cramped, a dot only when there is no room), NEXT bold with a live
// countdown, past ones faded with actual vs consensus; a chip at the right
// end when NEXT is off screen (click = pan to it); NEXT + countdown in the axis column
function ladderNewsSvg(g, c5, W, H) {
  const X = ladderX(g, c5), { t0, t1 } = ladderRange(g, c5), now = Date.now(), padL = 4, fsz = 9.5, cw = fsz * 0.62;
  const z = v => String(v).padStart(2, '0'), hm = ts => { const d = new Date(ts); return `${z(d.getHours())}:${z(d.getMinutes())}`; };
  const groups = ladderNewsGroups(), ty = ldf(H / 2 + 3.5);
  const soon = nwNext && nwNext.sev === 'red' && nwNext.ts - now < CAL_SOON_MS ? ' soon' : '';
  let s = `<svg class="news" viewBox="0 0 ${W} ${H}" width="${W}" height="${H}">` +
    `<defs><clipPath id="ldNewsClip"><rect x="0" y="0" width="${g.xEnd}" height="${H}"/></clipPath></defs>` +
    `<rect x="${g.xEnd}" y="0" width="${W - g.xEnd}" height="${H}" fill="rgba(0,0,0,.035)"/>` +
    `<line x1="${g.xEnd}" y1="0" x2="${g.xEnd}" y2="${H}" stroke="#7b7c7f"/>` +
    `<line x1="0" y1="${H - 0.5}" x2="${g.xEnd}" y2="${H - 0.5}" stroke="#7b7c7f"/>` +
    `<g clip-path="url(#ldNewsClip)">` + newsMarksSvg(g, c5, H, 'news') +
    `<text x="${padL + 3}" y="${ty}" font-size="8" font-weight="800" letter-spacing="1" fill="#3a3d44">NEWS</text>`;
  const vis = groups.map(gr => ({ gr, x: X(gr.ts / 1000) }))
    .filter(o => isFinite(o.x) && o.x >= padL && o.x <= g.xEnd && o.gr.ts / 1000 >= t0 && o.gr.ts / 1000 <= t1).sort((a, b) => a.x - b.x);
  const who = e => esc(e.ccy || (e.country || '').slice(0, 3).toUpperCase());
  // flags: NEXT first (it owns its gap), then the rest left to right; every
  // mark's line and every placed flag occupy their span, a flag goes to
  // the roomier free side and is shortened to what is free
  const occ = [[0, padL + 30]];                              // the NEWS label
  vis.forEach(o => occ.push([o.x - 3, o.x + 3]));
  const freeR = x => Math.min(g.xEnd, ...occ.filter(q => q[0] > x + 3).map(q => q[0])) - x - 8;
  const freeL = x => x - Math.max(0, ...occ.filter(q => q[1] < x - 3).map(q => q[1])) - 8;
  const order = vis.slice().sort((a, b) => (nwNext && b.gr.ts === nwNext.ts) - (nwNext && a.gr.ts === nwNext.ts) || a.x - b.x);
  order.forEach(o => {
    const { gr, x } = o, sev = calSev(gr.evs), col = LD_SEV[sev], past = gr.ts <= now, isNext = !!(nwNext && gr.ts === nwNext.ts);
    const top = gr.evs.slice().sort((a, b) => CAL_RANK[b.impact] - CAL_RANK[a.impact])[0];
    const list = gr.evs.map(e => e.impact.toUpperCase() + ' ' + (calWho(e) ? calWho(e) + ' ' : '') + e.title +
      (e.actual ? ' = ' + e.actual + (e.consensus ? ' (cons. ' + e.consensus + ')' : '') : e.consensus ? ' (cons. ' + e.consensus + ')' : '')).join('\n');
    const title = `<title>${esc(hm(gr.ts) + (past ? ' · released' : isNext ? ' · NEXT' : '') + '\n' + list)}</title>`;
    s += `<circle cx="${ldf(x)}" cy="${H / 2}" r="2.5" fill="${col}" opacity="${past ? .45 : 1}">${title}</circle>`;
    const roomR = freeR(x), roomL = freeL(x);
    const right = roomR >= roomL, room = Math.max(roomR, roomL);
    let cd = isNext && !past ? newsLeft(gr.ts - now) : '';
    const extra = past && top.actual ? ` ${top.actual}${top.consensus ? ' vs ' + top.consensus : ''}` : '';
    let lab = room >= 90 ? `${hm(gr.ts)} ${who(top)} ${esc(top.title)}${gr.evs.length > 1 ? ' ×' + gr.evs.length : ''}${esc(extra)}` : room >= 40 ? `${hm(gr.ts)} ${who(top)}` : '';
    if (cd && (cd.length + 1) * cw > room - 30) { lab = ''; if (cd.length * cw > room) cd = ''; }   // cramped NEXT: the countdown alone
    if (!lab && !cd) return;
    const maxCh = Math.floor((room - (cd ? (cd.length + 1) * cw : 0)) / cw);
    if (lab.length > maxCh) lab = maxCh > 6 ? lab.slice(0, maxCh - 1) + '…' : '';
    if (!lab && !cd) return;
    const wpx = (lab.length + (cd ? cd.length + 1 : 0)) * cw;
    occ.push(right ? [x + 3, x + 5 + wpx] : [x - 5 - wpx, x - 3]);
    const tx = right ? x + 5 : x - 5, anc = right ? 'start' : 'end';
    const txt = (x, t, cls) => `<text${cls ? ` class="${cls}" data-ts="${gr.ts}"` : ''} x="${ldf(x)}" y="${ty}" text-anchor="${anc}" font-size="${fsz}" font-weight="${isNext ? 800 : 600}" fill="${col}" opacity="${past ? .35 : 1}" ${LD_TXT}>${title}${t}</text>`;
    if (!cd) s += txt(tx, lab);
    else if (!lab) s += txt(tx, cd, 'nwc' + soon);
    else if (right) s += txt(tx, lab) + txt(tx + (lab.length + 1) * cw, cd, 'nwc' + soon);
    else s += txt(tx, cd, 'nwc' + soon) + txt(tx - (cd.length + 1) * cw, lab);
  });
  // NEXT beyond the right edge: a chip at the end of the lane, click = pan the chart to it
  if (nwNext && nwNext.ts > now) {
    const xn = X(nwNext.ts / 1000);
    if (isFinite(xn) && xn > g.xEnd) {
      const gr = groups.find(q => q.ts === nwNext.ts), top = gr && gr.evs.slice().sort((a, b) => CAL_RANK[b.impact] - CAL_RANK[a.impact])[0];
      const col = LD_SEV[nwNext.sev], lab = `→ ${hm(nwNext.ts)} ${top ? who(top) : ''} ▸`, bw = lab.length * cw + 12;
      s += `<g data-ld="news" data-v="${nwNext.ts}"><title>${esc((top ? top.title : 'next release') + '\nin ' + newsLeft(nwNext.ts - now) + '\nclick = pan the chart to it')}</title>` +
        `<rect x="${ldf(g.xEnd - bw - 2)}" y="2" width="${ldf(bw)}" height="${H - 4}" rx="3" fill="rgba(158,158,160,.8)" stroke="${col}" stroke-opacity=".6"/>` +
        `<text x="${ldf(g.xEnd - 8)}" y="${ty}" text-anchor="end" font-size="${fsz}" font-weight="800" fill="${col}">${lab}</text></g>`;
    }
  }
  s += `</g><text x="${g.xEnd + 5}" y="${ty}" font-size="8.5" font-weight="800" letter-spacing=".5" fill="#2c2f36">NEXT</text>`;
  if (nwNext) s += `<text class="nwc${soon}" data-ts="${nwNext.ts}" x="${g.xEnd + 34}" y="${ty}" font-size="${fsz}" font-weight="800" fill="${LD_SEV[nwNext.sev]}">${newsLeft(nwNext.ts - now)}</text>`;
  else s += `<text x="${g.xEnd + 34}" y="${ty}" font-size="${fsz}" font-weight="700" fill="#3a3d44">—</text>`;
  return s + `</svg>`;
}
// ▴ ticks on the pane's time axis where each switched-on rung's forming bar
// closes (15M · 30M merge every half hour), with a countdown when there is
// room; a close beyond the right edge becomes a pinned "▸ 4H ⏱ 3:12" chip
function ladderCloseTicksSvg(g, c5, PH, padB) {
  const on = ladderRungsOn();
  if (!on.length) return '';
  const fsz = Math.min(11, Math.max(9.5, 7.5 * (cascGeo['5m'] && cascGeo['5m'].fs || 1.2)));
  const X = ladderX(g, c5), now = Date.now() / 1000, y = PH - padB + fsz + 2, cw = fsz * 0.66, padL = 4;
  const items = [];
  on.forEach(tf => { const r = ladderRatio(tf); if (!r) return; const xc = X(r.closeT); if (isFinite(xc)) items.push({ tf, xc, closeT: r.closeT, sec: r.sec }); });
  items.sort((a, b) => a.xc - b.xc || BAR_SEC[a.tf] - BAR_SEC[b.tf]);       // coinciding closes read small→big: "15M·30M"
  // a tick whose ▴ would touch the previous one merges into it: "▴15M·30M"
  // (coinciding every half hour, or 15 min apart when zoomed far out), and
  // so do the closes beyond the right edge (one pinned chip); otherwise each
  // close keeps its own tick -- the name goes left of the ▴ when the right
  // side is taken; the countdown is the nearer close, the tooltip names each
  const merged = [], pinX = g.xEnd - 30;
  const up = m => m.tfs.map(t => t.toUpperCase()).join('·');
  items.forEach(it => { const m = merged[merged.length - 1]; if (m && ((m.xc > pinX && it.xc > pinX) || it.xc - m.xc < fsz * 1.2)) { m.tfs.push(it.tf); m.all.push(it); } else merged.push({ xc: it.xc, closeT: it.closeT, sec: it.sec, tfs: [it.tf], all: [it] }); });
  const tip = (m, more) => `<title>${m.all.map(it => it.tf.toUpperCase() + ' close at ' + timeText(it.closeT)).join(' · ')}${more || ''}</title>`;
  const cdTxt = m => '⏱ ' + fmtLeft(Math.max(0, m.closeT - now));
  const cdl = (m, x, anc, w) => `<text class="cdl" data-close="${m.closeT}" data-sec="${m.sec}" x="${ldf(x)}" y="${ldf(y)}" text-anchor="${anc}" font-size="${fsz}" font-weight="${w}" fill="#2a3594" ${LD_TXT}>${cdTxt(m)}</text>`;
  const shown = merged.filter(m => m.xc >= padL && m.xc <= pinX), pinned = merged.filter(m => m.xc > pinX).reverse();
  // pinned chips at the right end of the axis, with their countdown when the
  // on-screen ticks leave the room, "▸ 4H" alone otherwise (the RATIO column
  // carries that countdown anyway)
  const lastLab = shown.length ? shown[shown.length - 1] : null;
  const pin = withCd => {
    let out = '', xr = g.xEnd - 4;
    pinned.forEach(m => {
      const col = LINK_COL[m.tfs[0]], lab = '▸ ' + up(m);
      if (withCd) { out += cdl(m, xr, 'end', 700); xr -= ldTextW(cdTxt(m), fsz, 700) + 6; }   // (+6: the ⏱ glyph renders a little wider than the canvas measures)
      out += `<text x="${ldf(xr)}" y="${ldf(y)}" text-anchor="end" font-size="${fsz}" font-weight="800" fill="${col}" ${LD_TXT}>${tip(m, ' · beyond the right edge')}${lab}</text>`;
      xr -= ldTextW(lab, fsz) + 12;
    });
    return { out, xr };
  };
  let p = pin(true);
  if (lastLab && pinned.length && lastLab.xc - 3 + ldTextW('▴' + up(lastLab), fsz) > p.xr) p = pin(false);
  let s = p.out;
  const xr = p.xr;
  // each tick tries three placements: name to the RIGHT of the ▴ (the
  // usual), name to the LEFT of it (the ▴ stays on the close; the axis row
  // before a NEXT close is always free), then the bare ▴ with its tooltip;
  // the countdown comes only when it still fits before the next tick
  let prevRight = padL;                                           // right edge of the last text drawn on this axis row
  shown.forEach((m, i) => {
    const col = LINK_COL[m.tfs[0]], name = up(m), next = shown[i + 1];
    const roomR = Math.min(next ? next.xc : Infinity, xr) - m.xc;   // free px right of the ▴
    const roomL = m.xc - prevRight;                                   // free px left of it
    let lab, anc, x, right;
    if (roomR >= ldTextW('▴' + name, fsz) + 4)      { lab = '▴' + name; anc = 'start'; x = m.xc - 3; right = x + ldTextW(lab, fsz); }
    else if (roomL >= ldTextW(name + '▴', fsz) + 4) { lab = name + '▴'; anc = 'end';   x = m.xc + 3; right = x; }
    else                                            { lab = '▴';        anc = 'start'; x = m.xc - 3; right = x + ldTextW(lab, fsz); }
    s += `<text x="${ldf(x)}" y="${ldf(y)}" text-anchor="${anc}" font-size="${fsz}" font-weight="800" fill="${col}" ${LD_TXT}>${tip(m)}${lab}</text>`;
    const cdW = ldTextW(cdTxt(m), fsz, 700);
    if (m.xc + roomR - right >= cdW + 12) { s += cdl(m, right + 6, 'start', 700); right += 6 + cdW; }
    prevRight = right + 6;
  });
  return s;
}
// the button row under the header: RUNGS (lanes on/off) · CH (a bigger
// timeframe's channel on the 5M pane -- the L1 mechanism the other way
// round) · GRID (time grid step) · STRIPS (ADX + Impulse MACD)
function ladderBtnsHtml() {
  const tfs = ['15m', '30m', '1h', '4h'];
  const bt = (k, v, lab, col, isOn, title) => `<button type="button" data-ld="${k}" data-v="${v}" class="${isOn ? 'on' : ''}" style="--c:${col}" title="${title}">${lab}</button>`;
  return `<div class="ladder-btns">` +
    `<span class="grp"><b title="block height = range vs the 20-bar mean · body = open→close · dashed gold = forming, to its close · ▴ = next close · lines = releases (NEXT hatched −60/+15 min)">RUNGS</b>${tfs.map(t => bt('rung', t, t.toUpperCase(), LINK_COL[t], ladder.rungs[t], `show / hide the ${t.toUpperCase()} lane (${BAR_SEC[t] / 300} five-minute candles per block)`)).join('')}</span>` +
    `<span class="grp"><b>CH</b>${tfs.map(t => `<button type="button" data-l1ch="${t}" class="${l1Ch[l1ChKey('5m', t)] ? 'on' : ''}" style="--c:${LINK_COL[t]}" title="show / hide the ${t.toUpperCase()} market-profile channel on the 5M pane (${t === '4h' ? '4H is clipped to the pane; off-pane edges show as R ▴ / S ▾ tags' : 'the price scale stretches to fit it'})">${t.toUpperCase()}</button>`).join('')}</span>` +
    `<span class="grp"><b>GRID</b>${tfs.map(t => bt('grid', t, t.toUpperCase(), '#2c2f36', ladder.grid === t, `a time-grid line every ${t.toUpperCase()}`)).join('')}</span>` +
    `<span class="grp">${bt('strips', '', 'STRIPS', '#2c2f36', ladderStripsOn(), 'ADX + Impulse MACD strips under the pane (auto: hidden when the slot is small, so the pane keeps its height)')}</span></div>`;
}

/* cascade interactions: wheel = zoom around the cursor, drag = pan,
   double-click = back to the default view -- same mechanics as before,
   per panel. */
function cascCellDraw(tf) {
  const cell = document.querySelector(`.casc-cell[data-ctf="${tf}"]`);
  const b = hybBlock(tf, cascadePayload && cascadePayload.timeframes[tf]);
  if (!cell || !b || !b.candles || b.candles.length < 30) return;
  cell.classList.remove('fresh');       // zoom/pan redraws must not flash
  const w = cell.clientWidth || 280;
  if (l3On() && tf === '5m') {
    // LADDER: the pane first (it sets cascGeo['5m'], the one time axis), then
    // head → buttons → NEWS lane → rungs → pane (+ strips) top to bottom; no FORMING strip
    const pane = cascPanelSvg(tf, b, w), g = cascGeo[tf];
    cell.innerHTML = cascHeadHtml(tf, b, w) + ladderBtnsHtml() + ladderNewsSvg(g, b.candles, w, LADDER_NEWS_H) + ladderRungsSvg(g, b.candles, w, ladderLaneH()) + pane + CASC_OVERLAY;
    cascHeadFit(tf, cell);
    return;
  }
  cell.innerHTML = cascHeadHtml(tf, b, w) + cascFormSvg(tf, b, w) + cascPanelSvg(tf, b, w) + CASC_OVERLAY;
  cascHeadFit(tf, cell);
}
function cascHeadFit(tf, cell) {
  const hd = cell.querySelector('.casc-head');
  if (!hd) return;
  const ex = Math.max(0, hd.offsetHeight - CASC_HEAD_ROW - 2);
  if (Math.abs(ex - (cascHeadExtra[tf] || 0)) > 1) { cascHeadExtra[tf] = ex; cascSchedule(tf); }   // converges: the header's width doesn't depend on the pane
}
const cascPending = {};
function cascSchedule(tf) {
  if (cascPending[tf]) return;
  cascPending[tf] = true;
  requestAnimationFrame(() => { cascPending[tf] = false; cascCellDraw(tf); });
}
const LINK_COL = { '5m': '#0a41c1', '10m': '#4e0ac1', '15m': '#9e2d95', '30m': '#c26a12', '1h': '#309b82', '4h': '#c10a59' };
function cascLinkChanged(tf) {
  if (l1On() || l3On()) return;
  if (tf !== '4h') cascSchedule('4h');
}
// (the pin itself is handled in the pointerdown handler: its preventDefault
// means no click event ever reaches here)
let cascDrag = null;
document.addEventListener('wheel', ev => {
  const cell = ev.target.closest('.casc-cell');
  if (!cell) return;
  const tf = cell.dataset.ctf, g = cascGeo[tf];
  const b = cascadePayload && cascadePayload.timeframes[tf];
  if (!g || !b) return;
  ev.preventDefault();
  const ax = scaleAt(ev, cell);
  if (ax && ax.axis) {                               // over a value axis: zoom THAT scale around the cursor's value
    const sc = ax.sc, f = Math.pow(1.0015, ev.deltaY), at = ax.value;
    cascYView[ax.key] = yClamp({ lo: at - (at - sc.lo) * f, hi: at + (sc.hi - at) * f }, yLim(ax.kind, b));
    cascSchedule(tf);
    return;
  }
  const r = cell.getBoundingClientRect();
  const mx = ev.clientX - r.left;
  const frac = Math.min(1, Math.max(0, (mx - 4) / (g.xEnd - 4)));
  const anchor = g.from + frac * g.span;
  const f = Math.pow(1.0015, ev.deltaY);
  const span = g.span * f;
  const vk = viewKey(tf);
  cascView[vk] = cascClamp({ span, back: g.n - (anchor - frac * span) }, g.n);
  cascSchedule(tf); cascLinkChanged(tf); layoutSpanSave(vk, cascView[vk].span);
}, { passive: false });

/* ── LAYOUT: each panel's candle count lives in localStorage tv2Layout;
   RESET LAYOUT in the sidebar footer forgets it ── */
let layoutData = null;
function layoutGet() {
  if (layoutData) return layoutData;
  let v = null;
  try { v = JSON.parse(localStorage.getItem('tv2Layout') || 'null'); } catch (e) {}
  layoutData = { span: {} };
  if (v && typeof v === 'object') {
    if (v.span) Object.keys(v.span).forEach(tf => { if (v.span[tf] >= 20) layoutData.span[tf] = v.span[tf]; });
  }
  return layoutData;
}
function layoutSave() { try { localStorage.setItem('tv2Layout', JSON.stringify(layoutGet())); } catch (e) {} }
function layoutSpanSave(tf, span) {
  const L = layoutGet();
  if (span == null) delete L.span[tf]; else L.span[tf] = Math.round(span);
  layoutSave();
}
// ± on a panel: a quarter fewer / more candles, the right edge kept
function cascZoom(tf, dir) {
  const g = cascGeo[tf];
  if (!g) return;
  const span = g.span * (dir === 'in' ? 1 / 1.25 : 1.25);
  const right = g.from + g.span, vk = viewKey(tf);
  cascView[vk] = cascClamp({ span, back: g.n - (right - span) }, g.n);
  cascSchedule(tf); cascLinkChanged(tf); layoutSpanSave(vk, cascView[vk].span);
}
/* ── DRAWINGS (2026-12-06, user's spec point 5) ── a drawing layer on
   every chart: trend line, horizontal level, ray, rectangle (the 2026-11-29
   RECT tool), freehand pen, text label. Everything is stored in chart
   coordinates (unix time × price) per asset in localStorage tv2Drawings
   (the old tv2Rects boxes are migrated in), so it stays put through
   resizes, zooms and new candles. Levels and rectangles are mirrored on
   every panel of the asset; lines, rays, pen and text stay on the panel
   they were drawn on. Pointer tool: click = select, drag = move, Del or
   right-click = delete, Ctrl+Z = undo, ✕ CLEAR = the whole asset. Purely
   visual -- nothing here reaches a gate, the journal, a toast (the RECT
   watch reads boxes only) or any order code. */
const DRAW_TOOLS = [['pointer', '↖', 'pointer: click = select · drag = move / pan · Del = delete (Esc)'],
                    ['trend', '╱', 'trend line: drag between two points (this panel only)'],
                    ['hline', '─', 'horizontal level: click at a price (mirrored on every panel)'],
                    ['ray', '↗', 'ray: drag, extended to the right edge (this panel only)'],
                    ['rect', '▭', 'rectangle: drag (mirrored on every panel; Shift+drag does it from the pointer too)'],
                    ['pen', '✎', 'freehand pen: drag (drawn on 5M, 15M and 30M together)'],
                    ['text', 'T', 'text label: click, then type (this panel only)']];
const DRAW_MIRROR = { rect: true, hline: true };
// drawing colours (2026-12-08, user): null = each tool's own colour. With a
// drawing selected by the pointer a swatch recolours it, otherwise it sets
// the colour of the next drawings
const DRAW_PAL = [['#f48fb1', 'pink'], ['#a763f0', 'red'], ['#ff9f43', 'orange'], ['#ffd54f', 'yellow'], ['#4cd964', 'green'], ['#29d3e6', 'cyan'], ['#5b8cff', 'blue'], ['#b78cff', 'purple'], ['#ffffff', 'white']];
let drawColor = null;
try { const v = localStorage.getItem('tv2DrawColor'); if (DRAW_PAL.some(x => x[0] === v)) drawColor = v; } catch (e) {}
const drawSelObj = () => drawTool === 'pointer' && drawSel && curTicker ? drawFor(curTicker).find(d => d.id === drawSel) : null;
function setDrawColor(c) {
  const d = drawSelObj();
  if (d) {
    drawSnap();
    if (c) d.col = c; else delete d.col;
    drawSave(); rectRedraw();
    return;
  }
  drawColor = c;
  try { if (c) localStorage.setItem('tv2DrawColor', c); else localStorage.removeItem('tv2DrawColor'); } catch (e) {}
  rectToolsSync();
}
function drawPalHtml() {
  const d = drawSelObj(), cur = d ? d.col || null : drawColor;
  return `<div class="dpal" title="${d ? 'colour of the selected drawing' : 'colour of the next drawings'}">` +
    `<button data-col=""${cur ? '' : ' class="on"'} title="automatic: each tool's own colour">A</button>` +
    DRAW_PAL.map(([c, n]) => `<button data-col="${c}"${cur === c ? ' class="on"' : ''} style="background:${c}" title="${n}"></button>`).join('') + `</div>`;
}
// a pen stroke made on 5M / 15M / 30M belongs to all three (2026-12-08, user)
const PEN_TFS = ['5m', '15m', '30m'];
const penShared = (kind, a, b) => kind === 'pen' && PEN_TFS.includes(a) && (b == null || PEN_TFS.includes(b));
const DRAW_COL = { trend: '#2a3594', hline: '#2a3594', ray: '#2d9e82', pen: '#c10a4d', text: '#14161a' };
const RECT_SRC = ['5m', '10m', '30m', '1h', '4h'];
const RECT_COL = { '5m': '#0a41c1', '10m': '#4e0ac1', '15m': '#9e2d95', '30m': '#c26a12', '1h': '#309b82', '4h': '#c10a59', '6h': '#b59216', '12h': '#0a6cc1' };
let drawTool = 'pointer', rectMode = false, drawSel = null, drawDraft = null, drawMove = null, drawStore = null, drawHist = [];
function drawLoad() {
  if (drawStore) return drawStore;
  let v = null;
  try { v = JSON.parse(localStorage.getItem('tv2Drawings') || 'null'); } catch (e) {}
  if (v && typeof v === 'object' && !Array.isArray(v)) { drawStore = v; return v; }
  // first run on this browser: bring the old rectangles along
  drawStore = {};
  try {
    const old = JSON.parse(localStorage.getItem('tv2Rects') || '{}') || {};
    Object.keys(old).forEach(t => (old[t] || []).forEach(r => {
      if (r && r.pHi > r.pLo && r.t1 > r.t0) (drawStore[t] = drawStore[t] || []).push(Object.assign({ kind: 'rect' }, r));
    }));
  } catch (e) {}
  drawSave();
  return drawStore;
}
function drawFor(t) { const st = drawLoad(); if (!Array.isArray(st[t])) st[t] = []; return st[t]; }
function drawSave() { try { localStorage.setItem('tv2Drawings', JSON.stringify(drawLoad())); } catch (e) {} }
// compatibility names (the tab-title watch and the tests read boxes)
const rectLoad = drawLoad, rectSave = drawSave;
function rectsFor(t) { return drawFor(t).filter(d => d.kind === 'rect'); }
function drawSnap() { if (!curTicker) return; drawHist.push(JSON.stringify(drawFor(curTicker))); if (drawHist.length > 60) drawHist.shift(); }
function drawUndo() {
  if (!curTicker || !drawHist.length) return;
  drawLoad()[curTicker] = JSON.parse(drawHist.pop());
  drawSel = null; drawSave(); rectRedraw();
}
function drawDelete(id) {
  if (!curTicker || !id) return;
  const list = drawFor(curTicker), i = list.findIndex(d => d.id === id);
  if (i < 0) return;
  drawSnap(); list.splice(i, 1);
  if (drawSel === id) drawSel = null;
  drawSave(); rectRedraw();
}
function drawClear() {
  if (!curTicker) return;
  const n = drawFor(curTicker).length;
  if (!n || !confirm(`Remove all ${n} drawing${n > 1 ? 's' : ''} on ${curTicker}?`)) return;
  drawSnap(); drawLoad()[curTicker] = [];
  drawSel = null; drawSave(); rectRedraw();
}
function setTool(k) {
  drawTool = DRAW_TOOLS.some(x => x[0] === k) ? k : 'pointer';
  rectMode = drawTool === 'rect';
  const el = $('#ring');
  if (el) el.classList.toggle('rmode', drawTool !== 'pointer');
  rectToolsSync();
}
function rectRedraw() {
  CASC_TFS.forEach(cascSchedule);     // a drawing shows on every panel it belongs to
  rectToolsSync();
  if (typeof rectWatch === 'function') rectWatch();
}
const newId = () => 'd' + Date.now().toString(36) + Math.random().toString(36).slice(2, 6);
// fractional bar index <-> unix seconds on a candle series: bar i covers
// [c[i].t, c[i].t + sec); outside the series the bar grid is extended
function rectTimeAt(c, fidx, sec) {
  const i = Math.min(c.length - 1, Math.max(0, Math.floor(fidx)));
  return c[i].t + (fidx - i) * sec;
}
function rectIdxAt(c, t, sec) {
  if (t < c[0].t) return (t - c[0].t) / sec;
  let lo = 0, hi = c.length - 1;
  while (lo < hi) { const m = (lo + hi + 1) >> 1; if (c[m].t <= t) lo = m; else hi = m - 1; }
  return lo + (t - c[lo].t) / sec;
}
// pixel box of rect r on a panel, clipped to the pane; null when the box
// lies entirely outside the visible window
function rectBox(r, tf, c, g, y, PH) {
  const sec = BAR_SEC[tf], padL = 4;
  const xa = g.x(rectIdxAt(c, r.t0, sec)) - g.barW / 2, xb = g.x(rectIdxAt(c, r.t1, sec)) - g.barW / 2;
  const xl = Math.min(xa, xb), xr = Math.max(xa, xb), yt = y(r.pHi), yb = y(r.pLo);
  if (!isFinite(xl) || !isFinite(yt) || xr < padL || xl > g.xEnd || yb < 0 || yt > PH) return null;
  const x0 = Math.max(padL, xl), x1 = Math.min(g.xEnd, xr), y0 = Math.max(0, yt), y1 = Math.min(PH, yb);
  return { x0, y0, w: Math.max(1.5, x1 - x0), h: Math.max(1.5, y1 - y0) };
}
// every drawing of `ticker` that belongs on panel `tf`, with an invisible
// wide "hit" copy (data-did) the pointer tool grabs
function drawingsSvg(tf, c, g, y, PH, fs, ticker, secIn) {
  const t = ticker || curTicker;
  if (!t || !c || !c.length) return '';
  const list = drawFor(t).slice();
  if (drawDraft && drawDraft.d && drawDraft.ticker === t) list.push(drawDraft.d);
  const sec = secIn || BAR_SEC[tf] || 300, padL = 4;
  const X = tt => g.x(rectIdxAt(c, tt, sec)) - g.barW / 2;
  let out = '';
  list.forEach(d => {
    const own = !d.tf || d.tf === tf || penShared(d.kind, d.tf, tf), sel = d.id === drawSel;
    if (!own && !DRAW_MIRROR[d.kind]) return;
    const hit = (shape) => own ? shape.replace(/\/>$/, ` class="uhit" data-did="${d.id}" stroke="#000" stroke-opacity="0" stroke-width="12" fill="none" pointer-events="stroke"/>`) : '';
    if (d.kind === 'rect') {
      const bx = rectBox(d, tf, c, g, y, PH);
      if (!bx) return;
      const col = d.col || RECT_COL[d.tf] || '#0a41c1';
      out += `<rect class="${own ? 'urect' : 'prect'}" ${own ? `data-did="${d.id}"` : ''} x="${bx.x0.toFixed(1)}" y="${bx.y0.toFixed(1)}" ` +
             `width="${bx.w.toFixed(1)}" height="${bx.h.toFixed(1)}" rx="2" fill="${col}" fill-opacity="${own ? 0.16 : 0.12}" ` +
             `stroke="${col}" stroke-width="${sel ? 2 : 1.2}" stroke-opacity="${sel ? 1 : 0.85}"${own ? '' : ' stroke-dasharray="4,3"'}/>`;
      if (!own) {
        const tiny = bx.h < 13 * fs;
        out += `<text x="${(bx.x0 + 3).toFixed(1)}" y="${(tiny ? bx.y0 - 2 : bx.y0 + 9 * fs).toFixed(1)}" ` +
               `font-size="${(8.5 * fs).toFixed(1)}" font-weight="800" fill="${col}">${d.tf.toUpperCase()}</text>`;
      }
    } else if (d.kind === 'hline') {
      const yy = y(d.p);
      if (!(yy > -2 && yy < PH + 2)) return;
      const col = d.col || DRAW_COL.hline;
      out += `<line x1="${padL}" y1="${yy.toFixed(1)}" x2="${g.xEnd}" y2="${yy.toFixed(1)}" stroke="${col}" stroke-width="${sel ? 2.2 : 1.3}" stroke-opacity="${sel ? 1 : 0.85}"/>` +
             `<rect x="${padL}" y="${(yy - 7 * fs).toFixed(1)}" width="${(46 * fs).toFixed(1)}" height="${(13 * fs).toFixed(1)}" rx="2" fill="${col}" fill-opacity="0.9"/>` +
             `<text x="${padL + 3}" y="${(yy + 3.3 * fs).toFixed(1)}" font-size="${(8.5 * fs).toFixed(1)}" font-weight="800" fill="#1b1400">${fmtPrice(d.p)}</text>` +
             `<line class="uhit" data-did="${d.id}" x1="${padL}" y1="${yy.toFixed(1)}" x2="${g.xEnd}" y2="${yy.toFixed(1)}" stroke="#000" stroke-opacity="0" stroke-width="12" pointer-events="stroke"/>`;
    } else if (d.kind === 'trend' || d.kind === 'ray') {
      let x0 = X(d.t0), y0 = y(d.p0), x1 = X(d.t1), y1 = y(d.p1);
      if (![x0, y0, x1, y1].every(isFinite)) return;
      if (d.kind === 'ray' && x1 !== x0) {         // extend through the second point to the pane's edge
        const xe = x1 > x0 ? g.xEnd : padL, k = (y1 - y0) / (x1 - x0);
        y1 = y0 + k * (xe - x0); x1 = xe;
      }
      const col = d.col || DRAW_COL[d.kind];
      out += `<line x1="${x0.toFixed(1)}" y1="${y0.toFixed(1)}" x2="${x1.toFixed(1)}" y2="${y1.toFixed(1)}" stroke="${col}" stroke-width="${sel ? 2.4 : 1.6}" stroke-linecap="round" stroke-opacity="${sel ? 1 : 0.9}"/>` +
             (d.kind === 'ray' ? `<circle cx="${x0.toFixed(1)}" cy="${y0.toFixed(1)}" r="${2.5 * fs}" fill="${col}"/>` : '') +
             hit(`<line x1="${x0.toFixed(1)}" y1="${y0.toFixed(1)}" x2="${x1.toFixed(1)}" y2="${y1.toFixed(1)}"/>`);
      if (sel && own) out += `<circle cx="${X(d.t0).toFixed(1)}" cy="${y(d.p0).toFixed(1)}" r="${3.5 * fs}" fill="#949494" stroke="${col}" stroke-width="1.5"/>` +
                             `<circle cx="${X(d.t1).toFixed(1)}" cy="${y(d.p1).toFixed(1)}" r="${3.5 * fs}" fill="#949494" stroke="${col}" stroke-width="1.5"/>`;
    } else if (d.kind === 'pen') {
      if (!d.pts || d.pts.length < 2) return;
      const path = d.pts.map((p, i) => `${i ? 'L' : 'M'}${X(p[0]).toFixed(1)},${y(p[1]).toFixed(1)}`).join(' ');
      out += `<path d="${path}" fill="none" stroke="${d.col || DRAW_COL.pen}" stroke-width="${sel ? 2.6 : 1.8}" stroke-linecap="round" stroke-linejoin="round" stroke-opacity="${sel ? 1 : 0.9}"/>` +
             hit(`<path d="${path}"/>`);
    } else if (d.kind === 'text') {
      const x = X(d.t), yy = y(d.p);
      if (!isFinite(x) || !isFinite(yy)) return;
      const col = d.col || DRAW_COL.text, w = Math.max(20, (d.text || '').length * 6.2 * fs + 10);
      out += `<circle cx="${x.toFixed(1)}" cy="${yy.toFixed(1)}" r="${2.5 * fs}" fill="${col}"/>` +
             `<text x="${(x + 6).toFixed(1)}" y="${(yy + 4 * fs).toFixed(1)}" font-size="${(11 * fs).toFixed(1)}" font-weight="700" fill="${col}"${sel ? ' text-decoration="underline"' : ''}>${esc(d.text || '')}</text>` +
             `<rect class="uhit" data-did="${d.id}" x="${(x - 5).toFixed(1)}" y="${(yy - 8 * fs).toFixed(1)}" width="${w.toFixed(1)}" height="${(16 * fs).toFixed(1)}" fill="#000" fill-opacity="0" pointer-events="all"/>`;
    }
  });
  return out;
}
// a drawing SURFACE: a panel's price pane
function cascSurf(cell) {
  const tf = cell.dataset.ctf, g = cascGeo[tf], b = cascadePayload && cascadePayload.timeframes[tf];
  if (!g || !g.sc || !b || !b.candles || !curTicker) return null;
  // the svg is re-queried on every use: a redraw replaces the cell's markup mid-drag
  return { svg: () => document.querySelector(`.casc-cell[data-ctf="${tf}"] svg.price`), g, sc: g.sc, padL: 4, c: b.candles, sec: BAR_SEC[tf], tf, ticker: curTicker, big: false };
}
function surfAt(ev) {
  const cell = ev.target.closest && ev.target.closest('.casc-cell');
  return cell ? cascSurf(cell) : null;
}
// pointer -> (fractional bar index, time, price) on the surface's price
// pane; null when the pointer is not over the pane
function surfPoint(ev, sf) {
  const svg = sf && sf.svg();
  if (!svg) return null;
  const sr = svg.getBoundingClientRect();
  if (!sr.width || ev.clientY < sr.top || ev.clientY > sr.bottom) return null;
  const k = sf.g.W / sr.width;
  const mx = (ev.clientX - sr.left) * k, my = (ev.clientY - sr.top) * k, sc = sf.sc;
  const fidx = (mx - sf.padL) / sf.g.barW + sf.g.from;
  const price = sc.lo + (sc.PH - sc.padB - my) / (sc.PH - sc.padT - sc.padB) * (sc.hi - sc.lo);
  return { fidx, price, t: rectTimeAt(sf.c, fidx, sf.sec), mx, my };
}
const rectPoint = (ev, cell, g) => surfPoint(ev, cascSurf(cell));
function drawBegin(ev, sf, tool) {
  const pt = surfPoint(ev, sf);
  if (!pt) return false;
  const dc = drawColor ? { col: drawColor } : {};
  const base = { pid: ev.pointerId, sf, dc, ticker: sf.ticker, tf: sf.tf, d: null };
  if (tool === 'hline') {
    drawSnap(); const d = { id: newId(), kind: 'hline', p: pt.price, ...dc };
    drawFor(sf.ticker).push(d); drawSel = d.id; drawSave(); rectRedraw();
    return true;
  }
  if (tool === 'text') {
    const txt = prompt('Text label');
    if (txt && txt.trim()) { drawSnap(); const d = { id: newId(), kind: 'text', tf: sf.tf, t: pt.t, p: pt.price, text: txt.trim().slice(0, 60), ...dc }; drawFor(sf.ticker).push(d); drawSel = d.id; drawSave(); rectRedraw(); }
    return true;
  }
  if (tool === 'rect') {
    // UNCLAMPED 2026-12-12 (user: "the border stops at the forming candle,
    // I want to draw everywhere"): rectTimeAt/rectIdxAt extrapolate the bar
    // grid past both ends, so a rect may start/end in the future zone
    const i0 = Math.round(pt.fidx);
    drawDraft = Object.assign(base, { kind: 'rect', i0, p0: pt.price });
  } else if (tool === 'trend' || tool === 'ray') {
    drawDraft = Object.assign(base, { kind: tool, t0: pt.t, p0: pt.price });
  } else if (tool === 'pen') {
    drawDraft = Object.assign(base, { kind: 'pen', d: { id: newId(), kind: 'pen', tf: sf.tf, pts: [[pt.t, pt.price]], ...dc } });
  } else return false;
  drawSel = null;
  return true;
}
function drawMoveTo(ev) {
  const dd = drawDraft, pt = surfPoint(ev, dd.sf);
  if (!pt) return;
  if (dd.kind === 'rect') {
    let ia = dd.i0, ib = Math.round(pt.fidx);          // unclamped, see drawBegin
    if (ib === ia) ib = ia + 1;                       // at least one bar wide
    const lo = Math.min(ia, ib), hi = Math.max(ia, ib);
    dd.d = { id: dd.d ? dd.d.id : newId(), kind: 'rect', tf: dd.tf, t0: rectTimeAt(dd.sf.c, lo, dd.sf.sec), t1: rectTimeAt(dd.sf.c, hi, dd.sf.sec),
             pLo: Math.min(dd.p0, pt.price), pHi: Math.max(dd.p0, pt.price), ...dd.dc };
  } else if (dd.kind === 'trend' || dd.kind === 'ray') {
    dd.d = { id: dd.d ? dd.d.id : newId(), kind: dd.kind, tf: dd.tf, t0: dd.t0, p0: dd.p0, t1: pt.t, p1: pt.price, ...dd.dc };
  } else if (dd.kind === 'pen') {
    const last = dd.d.pts[dd.d.pts.length - 1];
    if (Math.abs(last[0] - pt.t) > dd.sf.sec / 20 || Math.abs(last[1] - pt.price) > (dd.sf.sc.hi - dd.sf.sc.lo) / 400) dd.d.pts.push([pt.t, pt.price]);
  }
  if (DRAW_MIRROR[dd.kind] || penShared(dd.kind, dd.tf)) CASC_TFS.forEach(cascSchedule); else cascSchedule(dd.tf);
}
function drawFinish(ev) {
  const dd = drawDraft;
  if (!dd || ev.pointerId !== dd.pid) return;
  drawDraft = null;
  const d = dd.d, ok = d && (dd.kind === 'rect' ? d.pHi > d.pLo && d.t1 > d.t0
                            : dd.kind === 'pen' ? d.pts.length > 1
                            : (d.t1 !== d.t0 || d.p1 !== d.p0));
  if (ok) { drawSnap(); drawFor(dd.ticker).push(d); drawSel = d.id; drawSave(); }
  rectRedraw();
}
function drawShift(d, o, dt, dp) {
  if (d.kind === 'rect') { d.t0 = o.t0 + dt; d.t1 = o.t1 + dt; d.pLo = o.pLo + dp; d.pHi = o.pHi + dp; }
  else if (d.kind === 'hline') d.p = o.p + dp;
  else if (d.kind === 'trend' || d.kind === 'ray') { d.t0 = o.t0 + dt; d.t1 = o.t1 + dt; d.p0 = o.p0 + dp; d.p1 = o.p1 + dp; }
  else if (d.kind === 'pen') d.pts = o.pts.map(p => [p[0] + dt, p[1] + dp]);
  else if (d.kind === 'text') { d.t = o.t + dt; d.p = o.p + dp; }
}
document.addEventListener('pointerdown', ev => {
  const z = ev.target.closest && ev.target.closest('.casc-zoom b');
  const hb = ev.target.closest && ev.target.closest('[data-hyb]');
  if (hb && ev.button === 0) {
    const ctf = hb.closest('.casc-cell').dataset.ctf, st = hybSt(ctf);
    const hk = hb.dataset.hyb;
    if (hk.startsWith('ch:')) st.ch[hk.slice(3)] = !st.ch[hk.slice(3)]; else st[hk] = !st[hk];
    try { localStorage.setItem('tv3Hyb', JSON.stringify(hyb)); } catch (e) {}
    // BOTH panels redraw: the sibling's GOLD S/R depends on this panel's
    // S/R toggle (stale gold measured 2026-12-12)
    ringTfs().forEach(t => { if (HYB[t]) cascSchedule(t); });
    ev.preventDefault();
    return;
  }
  const cb = ev.target.closest && ev.target.closest('[data-l1ch]');
  if (cb && ev.button === 0) {
    const ctf = cb.closest('.casc-cell').dataset.ctf, x = l1ChKey(ctf, cb.dataset.l1ch);
    l1Ch[x] = !l1Ch[x];
    try { localStorage.setItem('tv2L1Ch', JSON.stringify(l1Ch)); } catch (e) {}
    cascSchedule(ctf); ev.preventDefault();
    return;
  }
  const lb = ev.target.closest && ev.target.closest('[data-ld]');
  if (lb && ev.button === 0) {                        // LADDER buttons: lanes / grid / strips, the off-screen NEXT chip
    const k = lb.dataset.ld, v = lb.dataset.v;
    if (k === 'rung' && ladder.rungs[v] != null) ladder.rungs[v] = ladder.rungs[v] ? 0 : 1;
    else if (k === 'grid' && BAR_SEC[v]) ladder.grid = v;
    else if (k === 'strips') ladder.strips = ladderStripsOn() ? 0 : 1;
    else if (k === 'news') {                          // pan so the release sits at 80 % of the pane
      const g = cascGeo['5m'], b5 = cascadePayload && cascadePayload.timeframes['5m'];
      if (g && b5 && isFinite(+v)) { const idx = rectIdxAt(b5.candles, +v / 1000, 300); cascView[viewKey('5m')] = cascClamp({ span: g.span, back: g.n - idx + 0.8 * g.span }, g.n); }
    }
    if (k !== 'news') ladderSave();
    cascSchedule('5m'); ev.preventDefault();
    return;
  }
  if (z) { const cell = z.closest('.casc-cell'); if (cell) cascZoom(cell.dataset.ctf, z.dataset.z); ev.preventDefault(); return; }
  if (ev.button !== 0) return;
  const cell = ev.target.closest && ev.target.closest('.casc-cell');
  const sf = surfAt(ev);
  if (!sf) return;
  const capEl = cell;
  const ax = cell ? scaleAt(ev, cell) : null;
  if (ax && ax.axis) {
    const sc = ax.sc;
    yDrag = { tf: sf.tf, key: ax.key, y0: ev.clientY, lo: sc.lo, hi: sc.hi, plotH: sc.PH - sc.padT - sc.padB, lim: yLim(ax.kind, cascadePayload.timeframes[sf.tf]), id: ev.pointerId };
    cell.setPointerCapture(ev.pointerId); ev.preventDefault();
    return;
  }
  // a drawing tool (Shift+drag from the pointer = rectangle, as since 2026-11-29)
  const tool = drawTool !== 'pointer' ? drawTool : (ev.shiftKey ? 'rect' : null);
  if (tool && drawBegin(ev, sf, tool)) {
    if (drawDraft) capEl.setPointerCapture(ev.pointerId);
    ev.preventDefault();
    return;
  }
  // pointer tool: a press on a drawing selects it and starts a move
  const hitEl = ev.target.closest && ev.target.closest('[data-did]');
  if (hitEl) {
    const id = hitEl.dataset.did, d = drawFor(sf.ticker).find(x => x.id === id), pt = surfPoint(ev, sf);
    if (d && pt) {
      drawSel = id;
      drawSnap();                                    // popped again if nothing moves
      drawMove = { id, sf, pt0: pt, orig: JSON.parse(JSON.stringify(d)), moved: false, pid: ev.pointerId };
      capEl.setPointerCapture(ev.pointerId); ev.preventDefault();
      cascSchedule(sf.tf);
      return;
    }
  } else if (drawSel) { drawSel = null; CASC_TFS.forEach(cascSchedule); }
  const g = sf.g;
  cascDrag = { tf: sf.tf, vk: viewKey(sf.tf), x0: ev.clientX, y0: ev.clientY, back0: g.n - g.from, span: g.span, barW: g.barW, n: g.n, id: ev.pointerId,
               vs: ax && ax.sc.manual ? { key: ax.key, sc: Object.assign({}, ax.sc), pxPer: ax.pxPer, lim: yLim(ax.kind, cascadePayload.timeframes[sf.tf]) } : null };
  cell.setPointerCapture(ev.pointerId);
  ev.preventDefault();
});
document.addEventListener('pointermove', ev => {
  if (drawDraft && ev.pointerId === drawDraft.pid) { drawMoveTo(ev); return; }
  if (drawMove && ev.pointerId === drawMove.pid) {
    const pt = surfPoint(ev, drawMove.sf);
    if (!pt) return;
    const d = drawFor(drawMove.sf.ticker).find(x => x.id === drawMove.id);
    if (!d) return;
    drawShift(d, drawMove.orig, pt.t - drawMove.pt0.t, pt.price - drawMove.pt0.price);
    drawMove.moved = true;
    CASC_TFS.forEach(cascSchedule);
    return;
  }
  if (yDrag && ev.pointerId === yDrag.id) {
    // drag DOWN = wider range (zoom out), UP = tighter, around the centre
    const f = Math.exp((ev.clientY - yDrag.y0) / Math.max(80, yDrag.plotH * 0.6));
    const mid = (yDrag.lo + yDrag.hi) / 2, half = (yDrag.hi - yDrag.lo) / 2 * f;
    cascYView[yDrag.key] = yClamp({ lo: mid - half, hi: mid + half }, yDrag.lim);
    cascSchedule(yDrag.tf);
    return;
  }
  if (!cascDrag || ev.pointerId !== cascDrag.id) return;
  const dx = ev.clientX - cascDrag.x0;
  cascView[cascDrag.vk] = cascClamp({ span: cascDrag.span, back: cascDrag.back0 + dx / cascDrag.barW }, cascDrag.n);
  if (cascDrag.vs) {                                  // manual scale: the pane / strip also pans vertically
    const v = cascDrag.vs, dp = (ev.clientY - cascDrag.y0) * v.pxPer;
    cascYView[v.key] = yClamp({ lo: v.sc.lo + dp, hi: v.sc.hi + dp }, v.lim);
  }
  cascSchedule(cascDrag.tf); cascLinkChanged(cascDrag.tf);
});
document.addEventListener('pointerup', ev => {
  cascDrag = null; yDrag = null;
  if (drawDraft) drawFinish(ev);
  if (drawMove && ev.pointerId === drawMove.pid) {
    if (drawMove.moved) drawSave(); else drawHist.pop();
    drawMove = null; rectRedraw();
  }
});
document.addEventListener('pointercancel', () => { cascDrag = null; yDrag = null; drawDraft = null; if (drawMove) { drawHist.pop(); drawMove = null; } rectRedraw(); });
// right-click on a drawing deletes it
document.addEventListener('contextmenu', ev => {
  const el = ev.target.closest && ev.target.closest('[data-did]');
  if (!el) return;
  ev.preventDefault();
  drawDelete(el.dataset.did);
});
function rectToolsHtml() {
  const n = curTicker ? drawFor(curTicker).length : 0;
  const hint = drawTool === 'pointer' ? 'click = select · drag = move · Del / right-click = delete · Ctrl+Z = undo'
             : (DRAW_TOOLS.find(x => x[0] === drawTool) || [])[2] + ' · Esc = pointer';
  return `<div class="casc-tools">` +
    DRAW_TOOLS.map(([k, ic, tip]) => `<button class="tool${drawTool === k ? ' on' : ''}" data-tool="${k}" title="${tip}">${ic}</button>`).join('') +
    drawPalHtml() +
    `<span class="tsep"></span>` +
    `<button class="undo" title="undo the last drawing action (Ctrl+Z)"${drawHist.length ? '' : ' disabled'}>↶</button>` +
    `<button class="clr" title="Remove every drawing on this ticker"${n ? '' : ' hidden'}>✕ CLEAR <i>${n}</i></button>` +
    `<button class="bell${boardBell ? ' on' : ''}" title="beep when the price enters / leaves a box and when a box nears its end (the tab title and icon always show it)">${boardBell ? '🔔' : '🔕'}</button>` +
    `<span>${hint}</span></div>`;
}
function rectToolsSync() {
  const old = document.querySelector('.casc-tools');
  if (!old) return;
  old.outerHTML = rectToolsHtml();
}
document.addEventListener('click', ev => {
  const t = ev.target.closest && ev.target.closest('.casc-tools button');
  if (!t) return;
  if (t.dataset.col != null) setDrawColor(t.dataset.col || null);
  else if (t.dataset.tool) setTool(t.dataset.tool === drawTool && drawTool !== 'pointer' ? 'pointer' : t.dataset.tool);
  else if (t.classList.contains('undo')) drawUndo();
  else if (t.classList.contains('clr')) drawClear();
  else if (t.classList.contains('bell')) { boardBell = !boardBell; try { localStorage.setItem('tv2BoardBell', boardBell ? '1' : '0'); } catch (e) {} if (boardBell) beep(); rectToolsSync(); }
});
/* ── RECT WATCH (user 2026-12-03, pointing at the browser tab: "add when
   we enter the rectangle we draw and when we are near its end"): the tab
   TITLE and ICON report every drawn box -- ▣ IN while the live price is
   inside it (with the distance to its top and bottom edge), ⏳ while the
   box is in the last stretch of its time span, red icon for both at
   once; a toast (+ beep with the bell on) on each change. Boxes of the
   other markets are watched too, on the 2-minute asset prices. Only
   RECTANGLES are watched; the other drawings are silent. ── */
const RW_END_FRAC = 0.2;                 // "near the end" = the last 20% of the span, at least 2 bars
let rwState = {}, faviCur = '';
function faviSet(col) {
  if (col === faviCur) return;
  faviCur = col;
  const el = document.getElementById('favi');
  if (el) el.href = 'data:image/svg+xml,' + encodeURIComponent(`<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 16 16"><rect x="1" y="1" width="14" height="14" rx="3" fill="${col || '#3a46b8'}"/></svg>`);
}
function rwPrice(t) {
  if (t === curTicker && cascadePayload && cascadePayload.ticker === t) {
    const b = cascadePayload.timeframes['5m'];
    if (b && b.candles && b.candles.length) return b.candles[b.candles.length - 1].c;   // live (3 s)
  }
  const a = assets.find(x => x.ticker === t);
  return a && a.price || null;
}
function rectWatch() {
  const store = drawLoad(), now = Date.now() / 1000, notes = [], fired = [];
  Object.keys(store).forEach(t => (store[t] || []).forEach(r => {
    if (r.kind !== 'rect') return;
    const px = rwPrice(t);
    if (!px || !(r.pHi > r.pLo)) return;
    const sec = BAR_SEC[r.tf] || 300, endWin = Math.max(2 * sec, (r.t1 - r.t0) * RW_END_FRAC);
    const inside = px >= r.pLo && px <= r.pHi, ended = now >= r.t1, nearEnd = !ended && now >= r.t1 - endWin;
    const fresh = !rwState[r.id], st = rwState[r.id] || (rwState[r.id] = { inside, nearEnd, ended });
    if (!fresh) {                        // changes only -- nothing fires for the state a box is found in
      if (inside !== st.inside) fired.push({ t, r, kind: inside ? 'enter' : 'exit', px });
      if (nearEnd && !st.nearEnd) fired.push({ t, r, kind: 'near', px, left: r.t1 - now });
      if (ended && !st.ended) fired.push({ t, r, kind: 'end', px, inside });
    }
    st.inside = inside; st.nearEnd = nearEnd; st.ended = ended;
    if (ended) return;
    if (inside || nearEnd) notes.push({ t, r, inside, nearEnd, px, left: r.t1 - now, up: (r.pHi / px - 1) * 100, dn: (1 - r.pLo / px) * 100 });
  }));
  Object.keys(rwState).forEach(id => { if (!Object.values(store).some(l => (l || []).some(r => r.id === id))) delete rwState[id]; });
  // the most pressing box first: inside AND ending, then inside, then ending
  notes.sort((a, b) => (b.inside * 2 + b.nearEnd) - (a.inside * 2 + a.nearEnd) || a.left - b.left);
  const n = notes[0];
  document.title = n
    ? `${n.inside ? '▣ IN' : '⏳'} ${n.t} ${n.r.tf.toUpperCase()}` + (n.inside ? ` · ↑${n.up.toFixed(1)}% ↓${n.dn.toFixed(1)}%` : '') +
      (n.nearEnd ? ` · ends in ${fmtLeft(n.left)}` : '') + (notes.length > 1 ? ` (+${notes.length - 1})` : '') + ' · TV2'
    : 'TV2';
  faviSet(!n ? '' : n.inside && n.nearEnd ? '#14161c' : n.inside ? '#3a46b8' : '#2a3594');
  fired.forEach(f => {
    const tf = f.r.tf.toUpperCase(), box = `box ${fmtPrice(f.r.pLo)} – ${fmtPrice(f.r.pHi)}`;
    if (f.kind === 'enter') toast('long', `${f.t} ${tf} · price ENTERED the box`, `${fmtPrice(f.px)} · ${box}`, f.t);
    else if (f.kind === 'exit') toast('short', `${f.t} ${tf} · price LEFT the box`, `${fmtPrice(f.px)} ${f.px > f.r.pHi ? 'above the top' : 'below the bottom'} · ${box}`, f.t);
    else if (f.kind === 'near') toast('long', `${f.t} ${tf} · box ends in ${fmtLeft(f.left)}`, `${fmtPrice(f.px)} · ${box}`, f.t);
    else toast('short', `${f.t} ${tf} · box ENDED`, `${fmtPrice(f.px)} ${f.inside ? 'inside' : 'outside'} · ${box}`, f.t);
  });
  if (fired.length && boardBell && fired.some(f => f.kind !== 'end')) beep();
}
setInterval(rectWatch, 3000);
document.addEventListener('keydown', ev => {
  const tag = (ev.target && ev.target.tagName || '').toLowerCase();
  if (tag === 'input' || tag === 'textarea' || tag === 'select') return;
  if (ev.key === 'Escape') {
    if (drawDraft) { drawDraft = null; rectRedraw(); }
    else if (drawTool !== 'pointer') { drawSel = null; setTool('pointer'); rectRedraw(); }
    else if (drawSel) { drawSel = null; rectRedraw(); }
    else if (wizOpen) wizToggle(false);
  } else if ((ev.key === 'Delete' || ev.key === 'Backspace') && drawSel) {
    ev.preventDefault();
    drawDelete(drawSel);
  } else if ((ev.ctrlKey || ev.metaKey) && (ev.key === 'z' || ev.key === 'Z')) {
    ev.preventDefault();
    drawUndo();
  }
});
// hover: legend (OHLC, change, ADX/DI, S/R zone under the cursor),
// vertical hairline snapped to the bar, price tag on the right axis
function cascHideHover(cell) {
  ['.cl', '.cx', '.cpx'].forEach(s => { const e = cell.querySelector(s); if (e) e.style.display = 'none'; });
}
document.addEventListener('pointermove', ev => {
  if (cascDrag || drawDraft || drawMove) return;
  const cell = ev.target.closest('.casc-cell');
  if (!cell) return;
  const tf = cell.dataset.ctf, g = cascGeo[tf];
  const b = cascadePayload && cascadePayload.timeframes[tf];
  const cl = cell.querySelector('.cl'), cx = cell.querySelector('.cx'), cpx = cell.querySelector('.cpx');
  if (!g || !g.sc || !b || !cl) return;
  const r = cell.getBoundingClientRect();
  const pr = cell.querySelector('svg.price');
  const headH = pr ? pr.getBoundingClientRect().top - r.top : 0;        // whatever sits above the pane (head, FORMING, L3 lanes)
  const mx = ev.clientX - r.left - 1, my = ev.clientY - r.top - headH;   // -1: cell border
  const i = Math.round((mx - 4) / g.barW - 0.5 + g.from);
  const c = b.candles, l3 = l3On() && tf === '5m';
  if (i < 0 || (!l3 && (i >= c.length || my < 0)) || (l3 && (mx < 4 || mx > g.xEnd))) { cascHideHover(cell); return; }
  if (l3 && i >= c.length) {                                              // LADDER future zone: the time of that 5m slot
    cl.innerHTML = `<b>${timeText(rectTimeAt(c, i, 300), true)}</b> · ahead`; cl.style.display = 'block'; cl.style.top = (headH + 6) + 'px';
    cx.style.left = (g.x(i) + 1).toFixed(1) + 'px'; cx.style.display = 'block'; cpx.style.display = 'none';
    return;
  }
  const k = c[i], chg = k.o ? (k.c - k.o) / k.o * 100 : 0, cls = chg >= 0 ? 'up' : 'down';
  let html = `<b>${timeText(k.t, true)}</b> O ${fmtPrice(k.o)} H ${fmtPrice(k.h)} L ${fmtPrice(k.l)} ` +
             `C <span class="${cls}">${fmtPrice(k.c)}</span> <span class="${cls}">${chg >= 0 ? '+' : ''}${chg.toFixed(2)}%</span>`;
  const a = b.adx;
  if (a && a.adx && a.adx[i] != null) {
    html += ` · <span style="color:#7d5a00">ADX ${a.adx[i].toFixed(1)}</span>` +
            ` <span class="up">DI+ ${a.di_plus[i].toFixed(1)}</span> <span class="down">DI- ${a.di_minus[i].toFixed(1)}</span>`;
  }
  // Impulse MACD values in the status line (user's style: "Values in status line")
  const im = b.imacd;
  if (im && im.md && im.md[i] != null) {
    const fv = v => v == null ? '—' : (v < 0 ? '-' : '') + fmtPrice(Math.abs(v));
    html += ` · <span style="color:${imacdColor(im, i) || IMACD_MID}">IMACD ${fv(im.md[i])}</span>` +
            ` <span style="color:${IMACD_SIG}">sig ${fv(im.sb[i])}</span>`;
  }
  const sc = g.sc;
  const inPrice = my >= sc.padT && my <= sc.PH - sc.padB;
  const price = sc.lo + (sc.PH - sc.padB - my) / (sc.PH - sc.padT - sc.padB) * (sc.hi - sc.lo);
  if (inPrice && b.srv2 && b.srv2.zones) {
    const z = b.srv2.zones.find(z => price >= z.dn && price <= z.up);
    if (z) html += ` · <b>${(z.up + z.dn) / 2 > c[c.length - 1].c ? 'resistance' : 'support'}</b> ${fmtPrice((z.up + z.dn) / 2)} (zone ${fmtPrice(z.dn)}–${fmtPrice(z.up)}, strength ${z.strength})`;
  }
  cl.innerHTML = html; cl.style.display = 'block'; cl.style.top = (headH + 6) + 'px';
  cx.style.left = (g.x(i) + 1).toFixed(1) + 'px'; cx.style.display = 'block';
  if (inPrice) { cpx.style.top = (my + headH) + 'px'; cpx.textContent = fmtPrice(price); cpx.style.display = 'block'; }
  else cpx.style.display = 'none';
  cascMirrorHover(tf, k.t + BAR_SEC[tf] / 2, inPrice ? price : null);
});
/* synced crosshair (user, 2026-12-12: "when I move the cursor, show it
   simultaneously on both graphs"): hovering one panel drops the hairline
   on the SAME MOMENT of every other panel (the bar holding that time)
   and the price tag at the SAME PRICE on its scale. */
function cascMirrorHover(srcTf, tMid, price) {
  document.querySelectorAll('.casc-cell').forEach(cell2 => {
    const tf2 = cell2.dataset.ctf;
    if (tf2 === srcTf) return;
    const cx2 = cell2.querySelector('.cx'), cpx2 = cell2.querySelector('.cpx');
    const g2 = cascGeo[tf2], b2 = cascadePayload && cascadePayload.timeframes[tf2];
    if (!cx2 || !g2 || !g2.sc || !b2 || !b2.candles || !b2.candles.length) return;
    const c2 = b2.candles;
    const i2 = Math.floor(rectIdxAt(c2, tMid, BAR_SEC[tf2]));
    if (i2 < g2.first || i2 > Math.min(g2.last, c2.length - 1)) cx2.style.display = 'none';
    else { cx2.style.left = (g2.x(i2) + 1).toFixed(1) + 'px'; cx2.style.display = 'block'; }
    const sc2 = g2.sc, r2 = cell2.getBoundingClientRect();
    const pr2 = cell2.querySelector('svg.price');
    const headH2 = pr2 ? pr2.getBoundingClientRect().top - r2.top : 0;
    if (price != null && price > sc2.lo && price < sc2.hi) {
      const my2 = sc2.padT + (1 - (price - sc2.lo) / (sc2.hi - sc2.lo)) * (sc2.PH - sc2.padT - sc2.padB);
      cpx2.style.top = (my2 + headH2).toFixed(1) + 'px'; cpx2.textContent = fmtPrice(price); cpx2.style.display = 'block';
    } else cpx2.style.display = 'none';
  });
}
document.addEventListener('mouseout', ev => {
  const cell = ev.target.closest && ev.target.closest('.casc-cell');
  if (cell && !cell.contains(ev.relatedTarget)) {
    cascHideHover(cell);
    const into = ev.relatedTarget && ev.relatedTarget.closest && ev.relatedTarget.closest('.casc-cell');
    if (!into) document.querySelectorAll('.casc-cell').forEach(cascHideHover);   // the mirrors live in the OTHER cells
  }
});
document.addEventListener('dblclick', ev => {
  const cell = ev.target.closest('.casc-cell');
  if (!cell || ev.target.closest('[data-l1ch],[data-ld],[data-hyb]')) return;
  const ax = scaleAt(ev, cell);
  if (ax && ax.axis) { delete cascYView[ax.key]; cascSchedule(cell.dataset.ctf); return; }
  const vk = viewKey(cell.dataset.ctf);
  delete cascView[vk];
  layoutSpanSave(vk, null);
  cascSchedule(cell.dataset.ctf); cascLinkChanged(cell.dataset.ctf);
});

/* ── ADX WIZARD (2026-11-29, user: "a wizard that summarizes what the
   ADX shows on the big time frames and how this reflects on the small
   ones"). Reads ADX(14) / DI+ / DI- on the LAST CLOSED bar of every
   cascade panel (the forming bar flickers), classifies 4H and 1H by
   strength (<20 no trend, 20-25 emerging, 25-40 trending, >40 strong),
   direction (which DI leads), slope (ADX now vs 3 closed bars ago) and
   age (bars since the DI lines crossed), derives the higher-timeframe
   BIAS (4H when it trends, else 1H, else none) and tags 30M / 10M / 5M
   as WITH / AGAINST / NO TREND relative to it, with a plain-English
   read of what that usually looks like on the small panels. Text only:
   nothing here feeds trading. The earlier WIZARD (purple BUY/SELL
   crosses, removed 2026-11-28) was a signal; this one is a reader. ── */
let wizOpen = false;
try { wizOpen = localStorage.getItem('tv2WizOpen') === '1'; } catch (e) {}
const WIZ_BIG = ['4h', '1h'], WIZ_SMALL = ['30m', '10m', '5m'];
function wizRead(tf) {
  const b = cascadePayload && cascadePayload.timeframes[tf], a = b && b.adx;
  if (!a || !a.adx || !a.di_plus || !a.di_minus) return null;
  const ok = k => k >= 0 && a.adx[k] != null && a.di_plus[k] != null && a.di_minus[k] != null;
  let i = a.adx.length - 2;                        // last CLOSED bar
  while (i >= 0 && !ok(i)) i--;
  if (i < 0) return null;
  const adx = a.adx[i], dip = a.di_plus[i], dim = a.di_minus[i];
  const prev = ok(i - 3) ? a.adx[i - 3] : adx, d = adx - prev;
  const dirAt = k => a.di_plus[k] > a.di_minus[k] ? 'bull' : a.di_plus[k] < a.di_minus[k] ? 'bear' : 'flat';
  const dir = dirAt(i);
  let since = 1;                                   // bars the leading DI has led
  for (let k = i - 1; k >= 0 && since < 99 && ok(k) && dirAt(k) === dir; k--) since++;
  return { tf, adx, dip, dim, d, dir, since, trend: adx >= 20,
           slope: d > 1 ? 'rising' : d < -1 ? 'falling' : 'flat',
           strength: adx < 20 ? 'no trend' : adx < 25 ? 'emerging' : adx < 40 ? 'trending' : 'strong' };
}
function wizBias(r4, r1) {
  if (r4 && r4.trend && r4.dir !== 'flat')
    return { dir: r4.dir, from: '4H', src: r4, agree: !!(r1 && r1.trend && r1.dir === r4.dir),
             conflict: !!(r1 && r1.trend && r1.dir !== r4.dir && r1.dir !== 'flat') };
  if (r1 && r1.trend && r1.dir !== 'flat') return { dir: r1.dir, from: '1H', src: r1, agree: false, conflict: false, only1h: true };
  return { dir: 'none', from: null, src: null };
}
const wizArrow = r => r.dir === 'bull' ? '▲' : r.dir === 'bear' ? '▼' : '◆';
const wizSlope = r => r.slope === 'rising' ? '↑' : r.slope === 'falling' ? '↓' : '→';
const wizWord = dir => dir === 'bull' ? 'bullish' : dir === 'bear' ? 'bearish' : 'flat';
function wizRel(r, bias) {
  if (!r) return 'none';
  if (!r.trend || r.dir === 'flat' || bias.dir === 'none') return 'none';
  return r.dir === bias.dir ? 'with' : 'against';
}
function wizModel() {
  const reads = {};
  CASC_TFS.forEach(tf => { reads[tf] = wizRead(tf); });
  const r4 = reads['4h'], r1 = reads['1h'];
  const bias = wizBias(r4, r1);
  const small = WIZ_SMALL.map(tf => ({ tf, r: reads[tf], rel: wizRel(reads[tf], bias),
    // against the 4H but with the 1H counter-swing: say so on the row
    with1h: !!(bias.conflict && reads[tf] && reads[tf].trend && reads[tf].dir === r1.dir) }));
  const withN = small.filter(x => x.rel === 'with').length, againstN = small.filter(x => x.rel === 'against').length;
  return { reads, r4, r1, bias, small, withN, againstN };
}
function wizExpect(m) {
  // simplified 2026-11-29 (user: "make it simpler"): two or three short
  // sentences, no numbers -- the rows carry the detail as tooltips
  const { bias, r4, r1, withN, againstN } = m;
  if (bias.dir === 'none')
    return `<p><b>No trend on 4H or 1H.</b> Small-timeframe moves are range swings: expect them to turn at the 1H edges, not to carry on.</p>`;
  const dirW = wizWord(bias.dir), up = bias.dir === 'bull';
  const withW = up ? 'up' : 'down', agW = up ? 'down' : 'up';
  const out = [];
  if (bias.src.slope === 'rising') out.push(`<b>${bias.from} ${dirW}, getting stronger.</b> Moves ${withW} on the small timeframes carry; moves ${agW} are short pullbacks.`);
  else if (bias.src.slope === 'falling') out.push(`<b>${bias.from} ${dirW}, but fading.</b> Small timeframes can run ${agW} for a while; pullbacks go deeper.`);
  else out.push(`<b>${bias.from} ${dirW}, steady.</b> Small timeframes push ${withW}, then pause; no reversal yet.`);
  if (bias.conflict) out.push(`<b>1H is against the 4H</b>: a counter-swing. Small timeframes follow the 1H until its DI lines cross back.`);
  else if (bias.agree) out.push(`<b>1H agrees.</b> One direction to lean on.`);
  else if (bias.only1h) out.push(`<b>4H has no trend</b>, the 1H sets the tone for now.`);
  else if (r1 && !r1.trend) out.push(`<b>1H is quiet</b>: a pause inside the 4H move.`);
  const now = withN === 3 ? 'all three small timeframes are with it.' :
              againstN >= 2 ? (bias.conflict ? 'the small timeframes ride the 1H counter-swing: a pullback inside the 4H trend, not a reversal.' : 'the small timeframes are in a pullback against it.') :
              withN === 0 && againstN === 0 ? 'the small timeframes are resting.' : 'the small timeframes are mixed.';
  out.push(`<b>Now:</b> ${now}`);
  return `<p>${out.join('</p><p>')}</p>`;
}
function wizRowHtml(x, bias) {
  const r = x.r;
  if (!r) return `<div class="wiz-row"><span class="tf">${x.tf.toUpperCase()}</span><span class="why">no data</span></div>`;
  const cls = r.dir === 'bull' ? 'bull' : r.dir === 'bear' ? 'bear' : '';
  const tip = `ADX ${r.adx.toFixed(0)} (${r.slope}, ${r.d >= 0 ? '+' : ''}${r.d.toFixed(1)} over 3 closed bars) · DI+ ${r.dip.toFixed(0)} / DI− ${r.dim.toFixed(0)} · leading ${r.since} bar${r.since === 1 ? '' : 's'}`;
  const move = r.slope === 'rising' ? 'getting stronger' : r.slope === 'falling' ? 'fading' : 'steady';
  const what = !r.trend ? 'no trend' : `${wizWord(r.dir)} · ${r.strength} · ${move}`;
  const tag = x.rel == null ? '' : `<span class="wiz-tag ${x.rel}">${x.rel === 'with' ? 'WITH ' + bias.from : x.rel === 'against' ? 'AGAINST ' + bias.from + (x.with1h ? ' · with 1H' : '') : 'NO TREND'}</span>`;
  return `<div class="wiz-row" title="${tip}"><span class="tf">${x.tf.toUpperCase()}</span>` +
    `<span class="dir ${cls}">${wizArrow(r)} ${what}</span><span class="why">${tag}</span></div>`;
}
function wizHtml() {
  if (!cascadePayload || cascadePayload.ticker !== curTicker) return '';
  const m = wizModel();
  const chip = r => r ? `<span class="${r.dir}">${r.tf.toUpperCase()} ${wizArrow(r)}</span>` : '';
  const biasTxt = m.bias.dir === 'none' ? '<span class="dim">no trend</span>' :
    `<span class="${m.bias.dir}">${wizWord(m.bias.dir).toUpperCase()}</span>${m.bias.conflict ? ' <span class="dim">· 1H against</span>' : ''}`;
  const smallTxt = m.bias.dir === 'none' ? '' :
    ` <span class="dim">· small: ${m.withN === 3 ? 'with' : m.againstN >= 2 ? 'pullback' : m.withN + m.againstN === 0 ? 'resting' : 'mixed'}</span>`;
  const head = `<div class="wiz-head" title="ADX wizard: what the big timeframes say and how it should look on the small ones (click to ${wizOpen ? 'close' : 'open'})">` +
    `<b>✦ WIZARD</b> ${chip(m.r4)} ${chip(m.r1)} <span class="dim">→</span> ${biasTxt}${smallTxt} <span class="dim">${wizOpen ? '▴' : '▾'}</span></div>`;
  if (!wizOpen) return head;
  const body = `<div class="wiz-body">` +
    `<div class="wiz-sec">BIG PICTURE</div>` +
    WIZ_BIG.map(tf => wizRowHtml({ tf, r: m.reads[tf], rel: null }, m.bias)).join('') +
    `<div class="wiz-sec">SMALL TIMEFRAMES</div>` +
    m.small.map(x => wizRowHtml(x, m.bias)).join('') +
    `<div class="wiz-sec">BOTTOM LINE</div>` +
    `<div class="wiz-text">${wizExpect(m)}</div>` +
    `<div class="wiz-note">ADX 14, last closed bar · hover a row for the numbers · a reading, not a signal</div>` +
    `</div>`;
  return head + body;
}
function renderWizard() {
  const el = document.querySelector('.casc-wiz');
  if (el) el.innerHTML = wizHtml();
}
function wizToggle(open) {
  wizOpen = open == null ? !wizOpen : !!open;
  try { localStorage.setItem('tv2WizOpen', wizOpen ? '1' : '0'); } catch (e) {}
  renderWizard();
}
document.addEventListener('click', ev => {
  if (ev.target.closest && ev.target.closest('.wiz-head')) wizToggle();
});

const NEWS_BEFORE_MS = 60 * 60000, NEWS_AFTER_MS = 15 * 60000;
let boardData = null, boardTimer = null, boardBusy = false;
async function loadBoard() {
  clearTimeout(boardTimer);
  if (!boardBusy) {
    boardBusy = true;
    try { const d = await getJson('/api/tv2board'); if (d && d.assets) { boardData = d; scanBoardBoxes(); scanBoardPops(); renderNsBar(); scanNsPops(); autoTick(); } }
    catch (e) { boardData = boardData || { assets: [], tfs: [], error: e.message }; }
    boardBusy = false;
    ringUpdate();
  }
  // every minute, right after the server's small-timeframe rebuild
  // (5m/10m/15m each minute, everything at the 5-minute boundary)
  const now = Date.now();
  const next = (Math.floor(now / 60000) + 1) * 60000 + 8000;
  boardTimer = setTimeout(loadBoard, Math.max(5000, next - now));
}
let boardBell = false;
try {
  boardBell = localStorage.getItem('tv2BoardBell') === '1';
} catch (e) {}
// what makes a gate not worth a card (accuracy pass, 2026-12-02):
//   weak = the two DI lines within 5 points (24 vs 23 is a coin toss)
//   late = open for 20+ closed bars, or the close already 2 ATR past the gate bar
//   edge (user, 2026-12-02: "when we hit the upper line of the channel the
//   trend may change its direction"): the close within 15% of a channel
//   line is a REVERSAL zone -- a warning for the side that would be
//   pushing through the line (long at the top, short at the bottom) and
//   a favourable zone for the side the line turns price towards (short
//   at the top, long at the bottom)
const WEAK_SPREAD = 5, LATE_BARS = 20, LATE_ATR = 2, EDGE_POS = 0.15;
function cardFlags(c) {
  const spread = Math.abs(c.dip - c.dim), s = c.show || c.side;     // flags read for the side the card is SHOWN on
  const weak = spread < WEAK_SPREAD;
  // a flipped card is an exhaustion read: the gate's age and travel are
  // its evidence, not a reason to call it late
  const late = !c.flip && ((c.since || 0) >= LATE_BARS || (c.move_atr != null && c.move_atr >= LATE_ATR));
  let edge = null, where = null;                       // 'warn' | 'rev', 'top' | 'bottom'
  if (c.pos != null && c.pos >= 1 - EDGE_POS) { where = 'top'; edge = s === 'long' ? 'warn' : 'rev'; }
  else if (c.pos != null && c.pos <= EDGE_POS) { where = 'bottom'; edge = s === 'short' ? 'warn' : 'rev'; }
  return { weak, late, edge, where, spread, flip: !!c.flip };
}
const flipTag = c => c.flip ? `<span class="flip" title="exhaustion read: the ${c.side.toUpperCase()} gate opened with the close ${c.flip_why || 'beyond the line / DI lines far apart'} -- on 5M/10M/15M such a gate was right ~25% of the time (first journal night), so the board shows it as a ${(c.show || '').toUpperCase()}">⇄ EXHAUSTED ${c.side.toUpperCase()}</span>` : '';
// every gate shown on `side`, with the close of its timeframe's forming
// bar (the gate was read on the last CLOSED bar c.t; the board is up to a
// minute old, so a close already passed rolls to the next one)
function gateCards(side) {
  const now = Date.now() / 1000, cards = [];
  (boardData.assets || []).forEach(a => (boardData.tfs || []).forEach(tf => {
    const c = a.tfs && a.tfs[tf];
    if (!c || (c.show || c.side) !== side || !c.t || !c.sec) return;
    let closeAt = c.t + 2 * c.sec;
    while (closeAt <= now) closeAt += c.sec;
    cards.push({ a, tf, c, closeAt, left: Math.max(0, closeAt - now), key: a.ticker + '|' + tf, f: cardFlags(c) });
  }));
  return cards.sort((p, q) => p.closeAt - q.closeAt);
}
// ring pulse for a NEW gate with the 4H bias, not late / weak / at the
// channel edge, in the NEXT column; each gate (ticker|tf|gate bar) fires
// once. LONG/SHORT toasts + beep removed 2026-12-15 by user.
let alerted = [];
try { alerted = JSON.parse(localStorage.getItem('tv2Alerted') || '[]'); } catch (e) { alerted = []; }
function boardAlerts() {
  if (!boardData) return;
  let fired = false;
  ['long', 'short'].forEach(side => {
    const cards = gateCards(side);
    if (!cards.length) return;
    const first = cards[0].closeAt;
    cards.filter(k => k.closeAt === first && (k.c.since || 0) <= 2 && (k.c.show_align || k.c.align) === 'with' && k.f && !k.f.late && !k.f.weak && k.f.edge !== 'warn').forEach(k => {
      const id = `${k.key}|${k.c.gate_t}`;
      if (alerted.includes(id)) return;
      alerted.push(id); fired = true;
      ringPulse(k.a.ticker);
    });
  });
  if (fired) {
    alerted = alerted.slice(-300);
    try { localStorage.setItem('tv2Alerted', JSON.stringify(alerted)); } catch (e) {}
  }
}
/* ── RING view (2026-12-06, user's sketch + spec): every asset as a node
   on a ring in the centre (symbol · 24h % · G/S/B tier from the board's
   gates), hover = the gate state per timeframe, click = select (again =
   deselect); the selected asset's panels around the ring -- 1H top-left,
   30M top-centre, 15M right, 4H bottom-right (biggest), 5M bottom-left --
   drawn by the same cascade code (MP channel, Impulse MACD strip, FORMING
   strip, drawings mirrored); the ECON CALENDAR as a fixed left panel with
   a countdown to the next release (collapsible, localStorage
   tv2NewsPanel). Display only: nothing here proposes or places orders. ── */
const RING_SLOT_IDS = ['a', 'b', 'c', 'd'];              // left · right · bottom-left · bottom-right (d only for a 4-panel layer)
let newsOpen = true, ringPulses = {}, nwNext = null;
try { newsOpen = localStorage.getItem('tv2NewsPanel') !== '0'; } catch (e) {}
let assetsOpen = true;
try { assetsOpen = localStorage.getItem('tv3AssetsPanel') !== '0'; } catch (e) {}
$('#rg-grid').classList.toggle('noassets', !assetsOpen);
function renderRing() {
  renderNews(); renderRingSvg(); renderRingInfo(); renderRingBoard();
}
function setLayer(l) {
  ringLayer = RING_LAYERS[l] ? l : 'L1';
  try { localStorage.setItem('tv2RingLayer', ringLayer); } catch (e) {}
  ringCharts(); renderRingInfo();
}
document.addEventListener('keydown', ev => {
  const tag = (ev.target && ev.target.tagName || '').toLowerCase();
  if (tag === 'input' || tag === 'textarea' || tag === 'select' || ev.ctrlKey || ev.metaKey || ev.altKey) return;
  if (ev.key === '1') setLayer('L1'); else if (ev.key === '2') setLayer('L2');
  else if (ev.key === 'a' || ev.key === 'A') toggleAssets();
});
function toggleAssets() {
  assetsOpen = !assetsOpen;
  try { localStorage.setItem('tv3AssetsPanel', assetsOpen ? '1' : '0'); } catch (e) {}
  $('#rg-grid').classList.toggle('noassets', !assetsOpen);
  renderRingInfo(); renderRingSvg();
  if (cascadePayload) ringTfs().forEach(cascSchedule);     // the charts take / give back the width
}
// the LEADERBOARD beside the ring: every asset by tier (G first), then 24h %,
/* RED / GREEN FRAME markers (user spec, 2026-12-12): per asset and per
   15m / 30m / 1h / 4h, from the board's LAST CLOSED bar -- display only,
   added on top of everything (no existing logic replaced).
   GREEN = ADX >= 20 AND DI+ >= 20 (its cross above 20 on the last closed
   bar is already "above") AND Impulse MACD md above its signal sb;
   RED   = ADX >= 20 AND DI- >= 20 AND md below sb.
   Both at once on one tf (only possible at md == sb) shows neither. */
const FRAME_TFS = ['15m', '30m', '1h', '4h'];
const FR_G = '#16925a', FR_R = '#cf3a35';
const frameCol = m => m === 'g' ? FR_G : FR_R;
function frameFor(t) {
  const a = boardData && boardData.assets && boardData.assets.find(x => x.ticker === t);
  if (!a || !a.tfs) return null;
  const marks = {};
  let any = 0;
  FRAME_TFS.forEach(tf => {
    const c = a.tfs[tf];
    if (!c) return;
    // the SERVER judges on unrounded values ('frame'); judging the rounded
    // adx/dip/dim here lit a true 19.96 as 20.0 (SOL 15m, 2026-12-13)
    if (c.frame === 'g' || c.frame === 'r') { marks[tf] = c.frame; any++; }
  });
  return any ? marks : null;
}
function frameRowHtml(t) {
  const m = frameFor(t);
  if (!m) return '';
  return `<span class="frmk">` + FRAME_TFS.filter(tf => m[tf]).map(tf =>
    `<i style="color:${frameCol(m[tf])};border-color:${frameCol(m[tf])}" title="${tf.toUpperCase()} ${m[tf] === 'g' ? 'GREEN: ADX & DI+ \u2265 20, IMACD over its signal' : 'RED: ADX & DI\u2212 \u2265 20, IMACD under its signal'} (last closed bar)">${tf.toUpperCase()}</i>`).join('') + `</span>`;
}
/* HTF-BOX breakout chips + toasts for ALL assets (2026-12-13): the board
   ships a fresh bx = {s,p,t} per 15m/30m/1h/4h when a closed lower-tf bar
   just crossed the last completed box's edge (same rule as the panels).
   Chip in the assets column (own line under the frame chips); toasts +
   beep removed 2026-12-15 by user. Display only. */
const BX_L = '#3a46b8', BX_S = '#14161c';
const bxSeen = {};
let bxInit = false;
function boxRowHtml(t) {
  const a = boardData && boardData.assets && boardData.assets.find(x => x.ticker === t);
  if (!a || !a.tfs) return '';
  const parts = FRAME_TFS.filter(tf => a.tfs[tf] && a.tfs[tf].bx).map(tf => {
    const b = a.tfs[tf].bx, col = b.s === 'L' ? BX_L : BX_S;
    return `<i style="color:${col};border-color:${col}" title="${tf.toUpperCase()} BOX ${b.s === 'L' ? 'LONG' : 'SHORT'} break @ ${fmtPrice(b.p)} (fresh, closed-bar cross of the last completed ${tf.toUpperCase()} range; display only)">${tf.toUpperCase()} BOX${b.s === 'L' ? '↑' : '↓'}</i>`;
  });
  return parts.length ? `<span class="bxk">${parts.join('')}</span>` : '';
}
function scanBoardBoxes() {
  if (!boardData || !boardData.assets) return;
  for (const a of boardData.assets) {
    if (!a.tfs) continue;
    for (const tf of FRAME_TFS) {
      const b = a.tfs[tf] && a.tfs[tf].bx;
      if (!b) continue;
      const key = `${a.ticker}|${tf}|${b.s}`;
      if (bxSeen[key] == null || b.t > bxSeen[key]) bxSeen[key] = b.t;
    }
  }
  bxInit = true;
}
function frameRowStyle(t) {
  const m = frameFor(t);
  if (!m) return '';
  const top = ['4h', '1h', '30m', '15m'].find(tf => m[tf]);   // the frame takes the HIGHEST tf's colour
  return `box-shadow: inset 0 0 0 1.5px ${frameCol(m[top])};`;
}
// with one square per board timeframe (teal LONG / red SHORT / gold flip,
// outlined when it agrees with the 4H); click = select
function renderRingBoard() {
  const el = document.querySelector('#ring .rg-board');
  if (!el) return;
  const rank = { G: 0, S: 1, B: 2 }, tfs = boardData && boardData.tfs || [];
  const rows = assets.map(a => ({ a, tier: ringTier(a.ticker) })).sort((p, q) => (rank[p.tier] ?? 3) - (rank[q.tier] ?? 3) || (q.a.change_24h || 0) - (p.a.change_24h || 0));
  el.innerHTML = `<b class="ttl">${assets.length} MARKETS · BY TIER${tfs.length ? ' · squares = ' + tfs.map(t => t.toUpperCase()).join(' ') : ' · board loading…'}</b><div class="rg-chips">` + rows.map(({ a, tier }) => {
    const b = boardData && boardData.assets.find(x => x.ticker === a.ticker), ch = a.change_24h;
    const dots = tfs.map(tf => { const c = b && b.tfs && b.tfs[tf], sh = c && (c.show || c.side);
      return `<i class="${sh ? (c.flip ? 'flip' : sh) + ((c.show_align || c.align) === 'with' ? ' with' : '') : ''}" title="${tf.toUpperCase()}: ${sh ? sh.toUpperCase() + ' gate · ADX ' + c.adx + (c.flip ? ' · exhausted ' + c.side.toUpperCase() : '') : 'no gate'}"></i>`; }).join('');
    return `<div class="rg-row${a.ticker === curTicker ? ' sel' : ''}" data-t="${esc(a.ticker)}" style="${frameRowStyle(a.ticker)}" title="${esc(a.ticker)} · 4h channel ${a.channel || '—'} · click = load the charts">` +
      `<span class="tb" style="background:${tier ? TIER_COL[tier] : '#79797c'}">${tier || ''}</span><span class="tk">${esc(a.ticker)}</span>${frameRowHtml(a.ticker)}${boxRowHtml(a.ticker)}` +
      `<span class="ch ${(ch || 0) >= 0 ? 'up' : 'down'}">${ch == null ? '—' : (ch >= 0 ? '+' : '') + ch.toFixed(2) + '%'}</span><span class="dots">${dots}</span></div>`;
  }).join('') + `</div><div class="leg"><i style="background:${TIER_COL.G};color:#000;font-style:normal;font-weight:800;padding:0 4px;border-radius:6px">G</i> gates with the 4H on 3+ tfs · <i style="background:${TIER_COL.S};color:#000;font-style:normal;font-weight:800;padding:0 4px;border-radius:6px">S</i> 1–2 · <i style="background:${TIER_COL.B};color:#000;font-style:normal;font-weight:800;padding:0 4px;border-radius:6px">B</i> none · squares: teal LONG · red SHORT · gold ⇄ exhausted · outlined = with the 4H · node colour = 4h channel</div>`;
}
// the selected asset's panels in the three slots (none selected = empty frames):
// the current layer's timeframes, left -> right -> bottom
function ringCharts() {
  const ok = cascadePayload && cascadePayload.ticker === curTicker, tfs = ringTfs();
  $('#rg-grid').classList.toggle('four', tfs.length >= 4);
  $('#rg-grid').classList.toggle('two', tfs.length === 2);
  $('#rg-grid').classList.toggle('l1', ringLayer === 'L1' && tfs.length > 2);   // the old 3-panel sketch CSS; dead while L1 = two hybrid panels
  $('#rg-grid').classList.toggle('l3', l3On());
  $('#rg-grid').classList.toggle('noassets', !assetsOpen);
  RING_SLOT_IDS.forEach((id, i) => {
    const slot = document.querySelector(`#ring .rg-slot[data-slot="${id}"]`), tf = tfs[i];
    if (!slot) return;
    if (!tf) { slot.innerHTML = ''; return; }
    const b = ok && cascadePayload.timeframes[tf];
    if (!(b && b.candles && b.candles.length >= 30)) {
      slot.innerHTML = `<div class="rg-empty">${curTicker ? (ok ? `no ${tf.toUpperCase()} data` : `${esc(curTicker)} ${tf.toUpperCase()} · loading…`) : `${tf.toUpperCase()} · pick an asset on the ring`}</div>`;
      return;
    }
    if (!slot.querySelector(`.casc-cell[data-ctf="${tf}"]`)) slot.innerHTML = `<div class="casc-cell fresh" data-ctf="${tf}"></div>`;
  });
  renderHead();
  tfs.filter(tf => tf !== '4h').concat(tfs.includes('4h') ? ['4h'] : []).forEach(cascCellDraw);   // the 4H (bands) last
  renderRingSvg(); renderRingInfo(); renderRingBoard();
}
// G / S / B tier from the board: gates WITH the higher-timeframe bias on
// 3+ timeframes = G, on 1-2 (or 2+ gates any side) = S, else B
function ringTier(t) {
  const a = boardData && boardData.assets.find(x => x.ticker === t);
  if (!a || !a.tfs) return null;
  const cells = Object.values(a.tfs).filter(c => c && (c.show || c.side));
  const withN = cells.filter(c => (c.show_align || c.align) === 'with').length;
  return withN >= 3 ? 'G' : (withN >= 1 || cells.length >= 2) ? 'S' : 'B';
}
const TIER_COL = { G: '#7d5a00', S: '#232326', B: '#976634' };
// one tile per board timeframe: side arrow + ADX, "4H" mark when it agrees with the bias
function ringGateChips(t) {
  const a = boardData && boardData.assets.find(x => x.ticker === t);
  if (!a) return `<span class="rg-chip">${boardData ? 'no board data' : 'board loading…'}</span>`;
  return `<div class="tfgrid">` + (boardData.tfs || []).map(tf => {
    const c = a.tfs && a.tfs[tf], sh = c && (c.show || c.side);
    if (!sh) return `<span class="rg-tf" title="${tf.toUpperCase()}: no ADX gate"><b>${tf.toUpperCase()}</b><i>·</i><small>&nbsp;</small></span>`;
    const al = c.show_align || c.align;
    return `<span class="rg-tf ${sh}${al === 'with' ? ' with' : ''}${c.flip ? ' flip' : ''}" title="${tf.toUpperCase()} ${sh.toUpperCase()} gate · ADX ${c.adx} · DI+ ${c.dip} · DI− ${c.dim}${c.flip ? ' · EXHAUSTED ' + c.side.toUpperCase() + ' read as ' + sh.toUpperCase() : ''}${al ? ' · ' + al + ' the 4H' : ''}">` +
      `<b>${tf.toUpperCase()}</b><i>${sh === 'long' ? '▲' : '▼'} ${Math.round(c.adx)}</i><small>${al === 'with' ? 'with 4H' : al === 'against' ? 'against' : '&nbsp;'}</small></span>`;
  }).join('') + `</div>`;
}
function ringAssetHead(a) {
  const ch = a.change_24h, tier = ringTier(a.ticker), b = boardData && boardData.assets.find(x => x.ticker === a.ticker);
  const cls = (ch || 0) >= 0 ? 'up' : 'down';
  return `<div class="ah"><span class="tk">${esc(a.ticker)}</span><span class="px ${cls}">${fmtPrice(a.price)}<small>${ch == null ? '' : (ch >= 0 ? '+' : '') + ch.toFixed(2) + '%'}</small></span>` +
    (tier ? `<span class="tier" style="background:${TIER_COL[tier]}">${tier}</span>` : '') +
    `<span class="chn">4H ${a.channel === 'bull' ? '<span class="up">▲ rising</span>' : a.channel === 'bear' ? '<span class="down">▼ falling</span>' : '—'}</span></div>` +
    (b && b.bias && b.bias.dir ? `<div class="bias">bias <b>${b.bias.dir.toUpperCase()}</b> from the ${(b.bias.from || '4h').toUpperCase()}</div>` : '') +
    `<div class="book"></div>`;
}
// the top of the centre column: the LAYER switch + the selected asset
function renderRingInfo() {
  const el = document.querySelector('#ring .rg-top');
  if (!el) return;
  const a = assets.find(x => x.ticker === curTicker);
  const ly = l => `<span class="ly${ringLayer === l ? ' on' : ''}" data-ly="${l}" title="key ${l.slice(1)}${l === 'L3' ? ' · one 5M chart with aligned 15M · 30M · 1H · 4H rungs + the releases on its time axis' : ''}">${l}<small>${l === 'L3' ? 'LADDER' : RING_LAYERS[l].map(t => t.toUpperCase()).join(' · ')}</small></span>`;
  el.innerHTML = `<div class="rg-layers">${ly('L1')}${ly('L2')}<span class="rg-hide" title="${assetsOpen ? 'hide' : 'show'} the assets panel (key A)">${assetsOpen ? '»' : '«'}</span></div>` +
    (a ? ringAssetHead(a) : `<div class="hint">Click a node or a chip to load its charts. Click again to clear. Hover a node for its gates. Keys 1 / 2 switch the layer.</div>`);
  renderBook();
}
function renderRingSvg() {
  const host = $('#rg-svgbox'), svg = host && host.querySelector('svg');
  if (!svg) return;
  const W = host.clientWidth, H = host.clientHeight;
  if (W < 60 || H < 60) return;
  const n = assets.length, cx = W / 2, cy = H / 2;
  const R = Math.max(36, Math.min(Math.min(W, H) / 2 - 46, l1On() || l3On() ? W / 2 - 60 : Infinity));            // room for the labels outside
  const nr = Math.max(12, Math.min(26, Math.round(R * Math.PI / Math.max(1, n) / 1.7)));
  const fs = Math.max(8, Math.min(12.5, nr * 0.62)), now = Date.now();
  const sel = assets.find(x => x.ticker === curTicker);
  const inner = Math.max(10, R - nr - 16);
  let s = `<defs>` +
    `<radialGradient id="rgBull" cx="35%" cy="30%" r="80%"><stop offset="0" stop-color="#4d5ad0"/><stop offset="1" stop-color="#2a3594"/></radialGradient>` +
    `<radialGradient id="rgBear" cx="35%" cy="30%" r="80%"><stop offset="0" stop-color="#3a3d46"/><stop offset="1" stop-color="#0c0d10"/></radialGradient>` +
    `<radialGradient id="rgNone" cx="35%" cy="30%" r="80%"><stop offset="0" stop-color="#a4a6ab"/><stop offset="1" stop-color="#8b8d93"/></radialGradient>` +
    `<radialGradient id="rgSel" cx="35%" cy="30%" r="80%"><stop offset="0" stop-color="#0a38c1"/><stop offset="1" stop-color="#15307a"/></radialGradient>` +
    `<radialGradient id="rgCore" cx="50%" cy="50%" r="50%"><stop offset="0" stop-color="#9f9fa0"/><stop offset="1" stop-color="#969697"/></radialGradient>` +
    `<filter id="rgGlow" x="-60%" y="-60%" width="220%" height="220%"><feGaussianBlur stdDeviation="3" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter>` +
    `</defs>`;
  // the ring: a faint track + one TIER-coloured arc per asset (its slice of the circle)
  s += `<circle cx="${cx}" cy="${cy}" r="${R}" fill="none" stroke="#7b7c7f" stroke-width="6" opacity=".9"/>`;
  const step = 2 * Math.PI / Math.max(1, n), gap = Math.min(0.08, step * 0.18);
  assets.forEach((a, i) => {
    const tier = ringTier(a.ticker);
    const a0 = -Math.PI / 2 + i * step - step / 2 + gap, a1 = a0 + step - 2 * gap;
    const p0 = [cx + R * Math.cos(a0), cy + R * Math.sin(a0)], p1 = [cx + R * Math.cos(a1), cy + R * Math.sin(a1)];
    s += `<path d="M ${p0[0].toFixed(1)} ${p0[1].toFixed(1)} A ${R} ${R} 0 0 1 ${p1[0].toFixed(1)} ${p1[1].toFixed(1)}" fill="none" ` +
         `stroke="${tier ? TIER_COL[tier] : '#79797c'}" stroke-width="${a.ticker === curTicker ? 5 : 3}" stroke-linecap="round" opacity="${tier ? (a.ticker === curTicker ? 1 : 0.55) : 0.5}"/>`;
  });
  s += `<circle cx="${cx}" cy="${cy}" r="${inner}" fill="url(#rgCore)" stroke="#a9abb0"/>` +
       `<circle cx="${cx}" cy="${cy}" r="${Math.max(4, inner - 6)}" fill="none" stroke="#7b7c7f" stroke-dasharray="2,5"/>`;
  if (sel) {
    const i = assets.indexOf(sel), ang = -Math.PI / 2 + i * step;
    s += `<line class="rg-spoke" x1="${(cx + inner * Math.cos(ang)).toFixed(1)}" y1="${(cy + inner * Math.sin(ang)).toFixed(1)}" x2="${(cx + (R - nr) * Math.cos(ang)).toFixed(1)}" y2="${(cy + (R - nr) * Math.sin(ang)).toFixed(1)}"/>`;
    const ch = sel.change_24h, tier = ringTier(sel.ticker), big = Math.max(13, Math.min(26, inner / 4.2)), small = Math.max(9, Math.min(13, inner / 8.5));
    const chCol = (ch || 0) >= 0 ? '#3a46b8' : '#14161c';
    s += `<text x="${cx}" y="${cy - big * 0.55}" text-anchor="middle" font-size="${big}" font-weight="800" fill="#0b0c0f" letter-spacing=".5">${esc(sel.ticker)}</text>` +
         (inner > 34 ? `<text x="${cx}" y="${cy + small * 0.9}" text-anchor="middle" font-size="${small}" font-weight="800" fill="${chCol}">${fmtPrice(sel.price)}${ch == null ? '' : '  ' + (ch >= 0 ? '+' : '') + ch.toFixed(2) + '%'}</text>` : '') +
         (inner <= 50 ? '' : `<text x="${cx}" y="${cy + small * 2.3}" text-anchor="middle" font-size="${Math.max(8, small - 2)}" font-weight="700" fill="#2c2f36" letter-spacing=".8">4H ${sel.channel === 'bull' ? '▲ RISING' : sel.channel === 'bear' ? '▼ FALLING' : '—'}${tier ? '  ·  TIER ' + tier : ''}</text>`);
    // the gates as a dot row: one square per board timeframe, teal / red / empty
    const a = boardData && boardData.assets.find(x => x.ticker === sel.ticker), tfs = boardData && boardData.tfs || [];
    if (a && tfs.length && inner > 56) {
      const dw = Math.max(6, Math.min(10, inner / 9)), x0 = cx - (tfs.length * (dw + 3) - 3) / 2, yy = cy + small * 3.3;
      tfs.forEach((tf, k) => {
        const c = a.tfs && a.tfs[tf], sh = c && (c.show || c.side);
        s += `<rect x="${(x0 + k * (dw + 3)).toFixed(1)}" y="${yy.toFixed(1)}" width="${dw}" height="${dw}" rx="2" fill="${sh === 'long' ? '#3a46b8' : sh === 'short' ? '#14161c' : '#7b7c7f'}" opacity="${sh ? 0.95 : 0.8}"><title>${tf.toUpperCase()}: ${sh ? sh.toUpperCase() + ' gate · ADX ' + c.adx : 'no gate'}</title></rect>`;
      });
    }
  } else {
    s += `<text x="${cx}" y="${cy + 4}" text-anchor="middle" font-size="${Math.max(9, Math.min(12, R / 9))}" font-weight="800" fill="#383b41" letter-spacing="1.5">${n ? 'PICK AN ASSET' : 'LOADING MARKETS…'}</text>`;
  }
  assets.forEach((a, i) => {
    const ang = -Math.PI / 2 + i * step, cs = Math.cos(ang), sn = Math.sin(ang);
    const x = cx + R * cs, y = cy + R * sn;
    const col = a.channel === 'bull' ? '#3a46b8' : a.channel === 'bear' ? '#14161c' : '#383b41';
    const isSel = a.ticker === curTicker, tier = ringTier(a.ticker), ch = a.change_24h;
    const pulse = ringPulses[a.ticker] && ringPulses[a.ticker] > now;
    const fill = isSel ? 'url(#rgSel)' : a.channel === 'bull' ? 'url(#rgBull)' : a.channel === 'bear' ? 'url(#rgBear)' : 'url(#rgNone)';
    // the 24h % in a small pill outside the node, along the radius
    const lf = Math.max(8, fs - 1.5), txt = ch == null ? '' : (ch >= 0 ? '+' : '') + ch.toFixed(2) + '%';
    const pw = txt.length * lf * 0.62 + 10, ph = lf + 6, d = nr + 7;
    const px = cs * d + (cs > 0.3 ? 0 : cs < -0.3 ? -pw : -pw / 2), py = sn * d + (sn > 0.3 ? 0 : sn < -0.3 ? -ph : -ph / 2);
    s += `<g class="rg-node${isSel ? ' sel' : ''}${pulse ? ' pulse' : ''}" data-t="${esc(a.ticker)}" transform="translate(${x.toFixed(1)},${y.toFixed(1)})"><g class="nd">` +
         `<circle class="halo" r="${nr + 5}"/>` +
         `<circle class="body" r="${nr}" fill="${fill}" stroke="${isSel ? '#22252d' : col}" stroke-width="${isSel ? 2.5 : 1.8}"/>` +
         `<text y="${(fs * 0.36).toFixed(1)}" text-anchor="middle" font-size="${fs}" font-weight="800" fill="#fff" letter-spacing=".3">${esc(a.ticker)}</text>` +
         (txt ? `<rect class="pill" x="${px.toFixed(1)}" y="${py.toFixed(1)}" width="${pw.toFixed(1)}" height="${ph}" rx="${ph / 2}"/>` +
                `<text x="${(px + pw / 2).toFixed(1)}" y="${(py + ph / 2 + lf * 0.36).toFixed(1)}" text-anchor="middle" font-size="${lf}" font-weight="800" fill="${ch >= 0 ? '#3a46b8' : '#14161c'}">${txt}</text>` : '') +
         (tier ? `<circle cx="${(nr * 0.72).toFixed(1)}" cy="${(-nr * 0.72).toFixed(1)}" r="${Math.max(6, nr * 0.38)}" fill="${TIER_COL[tier]}" stroke="#949494" stroke-width="1.5"/>` +
                 `<text x="${(nr * 0.72).toFixed(1)}" y="${(-nr * 0.72 + Math.max(6, nr * 0.38) * 0.55).toFixed(1)}" text-anchor="middle" font-size="${Math.max(7, nr * 0.44)}" font-weight="800" fill="#000">${tier}</text>` : '') +
         `</g></g>`;
  });
  svg.setAttribute('viewBox', `0 0 ${W} ${H}`);
  svg.innerHTML = s;
}
function ringUpdate() {            // after a board fetch: tiers, chips, flip tags on the small panels, alerts
  renderRingSvg(); renderRingInfo(); renderRingBoard(); ['15m', '5m', '30m'].forEach(cascSchedule); boardAlerts();
}
function ringPulse(t) {
  ringPulses[t] = Date.now() + 3600;
  renderRingSvg(); setTimeout(renderRingSvg, 3700);
}
function ringFlipHtml(tf) {
  if (!boardData || !curTicker) return '';
  const a = boardData.assets.find(x => x.ticker === curTicker), c = a && a.tfs && a.tfs[tf];
  return c && c.flip ? flipTag(c) : '';
}
// hover = the gate state per timeframe; click = select / clear
(() => {
  const host = $('#rg-centre'), tip = $('#rg-tip');
  if (!host) return;
  host.addEventListener('mouseover', ev => {
    const nd = ev.target.closest('.rg-node');
    if (!nd) return;
    const a = assets.find(x => x.ticker === nd.dataset.t);
    if (!a) return;
    tip.innerHTML = ringAssetHead(a) + ringGateChips(a.ticker) + `<div class="hint">click = ${a.ticker === curTicker ? 'clear' : 'load the charts'}</div>`;
    tip.hidden = false;
    const r = nd.getBoundingClientRect(), hr = host.getBoundingClientRect();
    let x = r.left - hr.left + r.width + 8, y = r.top - hr.top - 6;
    if (x + tip.offsetWidth > hr.width - 4) x = r.left - hr.left - tip.offsetWidth - 8;
    if (y + tip.offsetHeight > hr.height - 4) y = hr.height - tip.offsetHeight - 4;
    tip.style.left = Math.max(2, x) + 'px'; tip.style.top = Math.max(2, y) + 'px';
  });
  host.addEventListener('mouseout', ev => { if (ev.target.closest('.rg-node') && !(ev.relatedTarget && ev.relatedTarget.closest && ev.relatedTarget.closest('.rg-node'))) tip.hidden = true; });
  host.addEventListener('click', ev => {
    const ly = ev.target.closest('.rg-layers .ly');
    if (ly) { setLayer(ly.dataset.ly); return; }
    if (ev.target.closest('.rg-hide')) { toggleAssets(); return; }
    const row = ev.target.closest('.rg-row');
    if (row) { selectAsset(row.dataset.t === curTicker ? null : row.dataset.t); return; }
    const nd = ev.target.closest('.rg-node');
    if (!nd) return;
    tip.hidden = true;
    selectAsset(nd.dataset.t === curTicker ? null : nd.dataset.t);
  });
  new ResizeObserver(() => { renderRingSvg(); if (cascadePayload) ringTfs().forEach(cascSchedule); }).observe($('#rg-grid'));
})();
// ── the NEWS panel: upcoming release groups as a list, the live / next
//    group highlighted, a countdown to the next release ──
function newsGroups() {
  if (!calData || !calData.events) return [];
  const now = Date.now();
  const evs = calData.events.filter(e => !e.holiday && (calShowLow ? e.impact !== 'none' : CAL_RANK[e.impact] >= 2)).filter(e => e.ts > now - 3 * 3600000);
  const groups = [];
  evs.forEach(e => { const g = groups[groups.length - 1]; if (g && g.ts === e.ts) g.evs.push(e); else groups.push({ ts: e.ts, evs: [e] }); });
  return groups;
}
function renderNews() {
  const el = $('#news');
  if (!el) return;
  el.className = newsOpen ? 'open' : 'closed';
  const now = Date.now(), groups = newsGroups();
  const nxt = groups.find(g => g.ts > now - 60000 && g.evs.some(e => !e.ended));
  const live = groups.filter(g => g.ts <= now && g.ts > now - NEWS_AFTER_MS).pop();
  nwNext = nxt ? { ts: nxt.ts, sev: calSev(nxt.evs) } : null;
  const z = v => String(v).padStart(2, '0'), today = new Date().toDateString();
  let html = `<div class="nw-head"><span class="nw-tg" title="collapse / expand the news panel">${newsOpen ? '◂' : '▸'}</span><b>ECON CALENDAR</b>` +
    `<span class="nw-low${calShowLow ? ' on' : ''}" title="${calShowLow ? 'showing HIGH + MEDIUM + LOW impact · click = HIGH + MEDIUM only' : 'showing HIGH + MEDIUM impact only · click = also LOW'}">+ LOW</span></div>`;
  // with LOW hidden, a low-impact release that comes sooner than the next shown one
  let lowNext = null;
  if (!calShowLow && calData && calData.events) {
    const lows = calData.events.filter(e => !e.holiday && e.impact === 'low' && !e.ended && e.ts > now - 60000 && (!nxt || e.ts < nxt.ts));
    if (lows.length) lowNext = { ts: lows[0].ts, evs: lows.filter(e => e.ts === lows[0].ts) };
  }
  if (nxt) {
    const top = nxt.evs.slice().sort((a, b) => CAL_RANK[b.impact] - CAL_RANK[a.impact])[0], sev = calSev(nxt.evs);
    html += `<div class="nw-next ${sev}${sev === 'red' && nxt.ts - now < CAL_SOON_MS ? ' soon' : ''}" title="${esc(nxt.evs.map(e => e.impact.toUpperCase() + ' ' + (calWho(e) ? calWho(e) + ' ' : '') + e.title).join('\n'))}">` +
      `<span class="lbl">NEXT${nxt.evs.length > 1 ? ' · ' + nxt.evs.length + ' AT ONCE' : ''}</span><span class="cd" id="nw-cd">${newsLeft(nxt.ts - now)}</span>` +
      `<span class="ev">${z(new Date(nxt.ts).getHours())}:${z(new Date(nxt.ts).getMinutes())} ${calWho(top) ? esc(calWho(top)) + ' ' : ''}${esc(top.title)}</span>` +
      `<span class="bar"><i id="nw-bar" style="width:${newsBarPct(groups, nxt, now)}%"></i></span></div>`;
  } else {
    html += `<div class="nw-next"><span class="lbl">NEXT</span><span class="cd">—</span><span class="ev">${calData ? (calData.error ? 'calendar unavailable' : 'no release ahead') : 'loading…'}</span></div>`;
  }
  if (lowNext) {
    const e = lowNext.evs[0];
    html += `<div class="nw-lowhint" data-ts="${lowNext.ts}" title="${esc(lowNext.evs.map(x => (calWho(x) ? calWho(x) + ' ' : '') + x.title).join('\n'))}\n\nclick = show LOW-impact releases too">` +
      `<span class="dot"></span><span class="cd">${newsLeft(lowNext.ts - now)}</span><span class="ev">LOW · ${z(new Date(lowNext.ts).getHours())}:${z(new Date(lowNext.ts).getMinutes())} ${calWho(e) ? esc(calWho(e)) + ' ' : ''}${esc(e.title)}${lowNext.evs.length > 1 ? ` ×${lowNext.evs.length}` : ''}</span></div>`;
  }
  if (!groups.length) html += `<div class="nw-note">${calData ? 'no events in the window' : 'calendar loading…'}</div>`;
  let list = '', day = '';
  groups.forEach(g => {
    const d = new Date(g.ts), dk = d.toDateString();
    if (dk !== day) { day = dk; list += `<div class="nw-day">${dk === today ? 'TODAY' : d.toLocaleDateString(undefined, { weekday: 'short', day: 'numeric' }).toUpperCase()}</div>`; }
    const sev = calSev(g.evs), past = g.ts <= now, cls = `nw-row ${sev}${past ? ' past' : ''}${g === live ? ' cur' : ''}${g === nxt ? ' next' : ''}`;
    g.evs.forEach((e, i) => {
      list += `<div class="${cls}" title="${esc(e.impact.toUpperCase() + ' · ' + e.title + (e.actual ? ' = ' + e.actual : e.consensus ? ' (cons. ' + e.consensus + ')' : ''))}">` +
        `<span class="t">${i ? '' : z(d.getHours()) + ':' + z(d.getMinutes())}</span><span class="dot" title="${e.impact.toUpperCase()}"></span><span class="c">${esc(e.ccy || (e.country || '').slice(0, 4).toUpperCase())}</span>` +
        `<span class="n">${esc(e.title)}${!i && g.evs.length > 1 ? `<i>×${g.evs.length}</i>` : ''}</span></div>`;
    });
  });
  html += `<div class="nw-list">${list}</div>`;
  el.innerHTML = html;
  if (l3On() && cascadePayload) cascSchedule('5m');          // the LADDER's lines / hatch follow the panel's NEXT
}
const newsLeft = ms => ms < 3600000 ? fmtLeft(Math.max(0, ms / 1000)) : calLeft(ms);
// how far we are from the previous group to the next one (the thin bar under the countdown)
function newsBarPct(groups, nxt, now) {
  const prev = groups.filter(g => g.ts < nxt.ts).pop();
  const t0 = prev ? prev.ts : nxt.ts - 6 * 3600000;
  return Math.min(100, Math.max(0, 100 * (now - t0) / Math.max(60000, nxt.ts - t0))).toFixed(1);
}
function newsTick() {
  // only the trailing text node is rewritten, so a <title> child (the lane flag's tooltip) survives the tick
  document.querySelectorAll('.casc-cell .nwc').forEach(e => { const l = +e.dataset.ts - Date.now(); if (!isFinite(l)) return; const n = e.lastChild; if (n && n.nodeType === 3) n.nodeValue = newsLeft(l); else e.textContent = newsLeft(l); });
  const el = document.getElementById('nw-cd');
  if (!nwNext || !el) {
    const lh = document.querySelector('#news .nw-lowhint');
    if (lh && lh.dataset.ts) { const l = +lh.dataset.ts - Date.now(); lh.querySelector('.cd').textContent = newsLeft(l); if (l < -60000) renderNews(); }
    return;
  }
  const left = nwNext.ts - Date.now();
  el.textContent = newsLeft(left);
  const bar = document.getElementById('nw-bar');
  if (bar) bar.style.width = newsBarPct(newsGroups(), nwNext, Date.now()) + '%';
  const lh = document.querySelector('#news .nw-lowhint');
  if (lh && lh.dataset.ts) { const l = +lh.dataset.ts - Date.now(); lh.querySelector('.cd').textContent = newsLeft(l); if (l < -60000) renderNews(); }
  if (left < -60000) renderNews();            // released: move on to the next group
}
$('#news').addEventListener('click', ev => {
  if (ev.target.closest('.nw-low') || ev.target.closest('.nw-lowhint')) { calLowToggle(); return; }
  if (!ev.target.closest('.nw-tg')) return;
  newsOpen = !newsOpen;
  try { localStorage.setItem('tv2NewsPanel', newsOpen ? '1' : '0'); } catch (e) {}
  renderNews(); renderRingSvg(); if (cascadePayload) ringTfs().forEach(cascSchedule);
});

function toast(side, title, body, ticker, label) {
  const el = document.getElementById('toasts');
  if (!el) return;
  const t = document.createElement('div');
  t.className = 'toast ' + side + (label ? ' labeled' : '');
  t.innerHTML = (label ? `<span class="tl">${esc(label)}</span>` : '') + `<b>${esc(title)}</b><small>${esc(body)}</small>`;
  t.title = 'show this asset';
  t.addEventListener('click', () => { selectAsset(ticker); t.remove(); });
  el.appendChild(t);
  setTimeout(() => t.remove(), label ? 180000 : 25000);    // AUTO cards stay 3 min (they come every 15)
}
let audioCtx = null;
function beep() {
  try {
    audioCtx = audioCtx || new (window.AudioContext || window.webkitAudioContext)();
    const o = audioCtx.createOscillator(), g = audioCtx.createGain();
    o.type = 'sine'; o.frequency.value = 880; g.gain.value = 0.08;
    o.connect(g); g.connect(audioCtx.destination);
    o.start(); o.stop(audioCtx.currentTime + 0.18);
  } catch (e) {}
}
/* LONG/SHORT POP-UPS (user 2026-12-15, screenshot rule): the server ships
   cell.pop = 'long'/'short' on the closed bar where ADX>=20 rising + one DI
   >=20 with the other <20 + Impulse MACD beyond zero, beyond its signal and
   moving away STARTS (quiet for the 5 bars before). One toast + beep per
   ticker|tf|side|bar, remembered in localStorage tv3Pops so a reload never
   repeats it; an event older than ~2 bars is not shown. Display only. */
let popSeen = [];
try { popSeen = JSON.parse(localStorage.getItem('tv3Pops') || '[]'); } catch (e) { popSeen = []; }
function scanBoardPops() {
  if (!boardData || !boardData.assets) return;
  const now = Date.now() / 1000;
  let fired = false;
  for (const a of boardData.assets) {
    if (!a.tfs) continue;
    for (const tf of FRAME_TFS) {
      const c = a.tfs[tf];
      if (!c || !c.pop || !c.t || !c.sec) continue;
      const id = `${a.ticker}|${tf}|${c.pop}|${c.t}`;
      if (popSeen.includes(id)) continue;
      popSeen.push(id);
      if (now > c.t + 3 * c.sec) continue;                 // bar opened t, closed t+sec: allow ~2 bars of delay
      fired = true;
      const L = c.pop === 'long';
      toast(c.pop, `${a.ticker} ${tf.toUpperCase()} · ${L ? 'LONG' : 'SHORT'} forming`,
            `ADX ${c.adx.toFixed(0)} ↑ · ${L ? 'DI+' : 'DI-'} ${(L ? c.dip : c.dim).toFixed(0)} · ${L ? 'DI-' : 'DI+'} ${(L ? c.dim : c.dip).toFixed(0)} · IMACD ${L ? 'green' : 'red'} · close ${fmtPrice(c.close)} (display only)`, a.ticker);
    }
  }
  popSeen = popSeen.slice(-400);
  try { localStorage.setItem('tv3Pops', JSON.stringify(popSeen)); } catch (e) {}
  if (fired) beep();
}
/* NSDT BAR (user 2026-12-15): all assets, green = close above a GREEN NSDT
   line, red = below a RED one (server cell.nsa 'G'/'R'/null, last closed
   bar, unrounded). The user didn't know which tf -- measured: none predicts
   the next 4 bars (47-51%), so it's a switch (tv3NsTf, default 1H) plus
   four dots per chip showing 15M/30M/1H/4H together. Click = load asset. */
const NS_TFS = ['15m', '30m', '1h', '4h'];
let nsTf = '1h';
try { const v = localStorage.getItem('tv3NsTf'); if (NS_TFS.includes(v)) nsTf = v; } catch (e) {}
function renderNsBar() {
  const el = document.getElementById('nsbar');
  if (!el) return;
  const tfBtns = `<span class="lbl">NSDT</span><span class="tfb">` +
    NS_TFS.map(tf => `<button data-nstf="${tf}" class="${tf === nsTf ? 'on' : ''}">${tf.toUpperCase()}</button>`).join('') + `</span>`;
  if (!boardData || !boardData.assets || !boardData.assets.length) { el.innerHTML = tfBtns + `<span class="lbl">board loading…</span>`; return; }
  const st = (a, tf) => (a.tfs && a.tfs[tf] && a.tfs[tf].nsx) || null;
  const rank = { G: 0, R: 1 };
  const rows = boardData.assets.slice().sort((p, q) => (rank[st(p, nsTf)] ?? 2) - (rank[st(q, nsTf)] ?? 2) || p.ticker.localeCompare(q.ticker));
  const nG = rows.filter(a => st(a, nsTf) === 'G').length, nR = rows.filter(a => st(a, nsTf) === 'R').length;
  const word = (a, tf) => {
    const c = a.tfs && a.tfs[tf], s = c && c.nsx;
    if (!c) return 'no data';
    const pos = c.nsa === 'G' ? 'above green line' : c.nsa === 'R' ? 'below red line' : 'not beyond a coloured line';
    return (s === 'G' ? 'GREEN' : s === 'R' ? 'RED' : 'grey') + ` (${pos}, ADX ${c.adx})`;
  };
  el.innerHTML = tfBtns +
    `<span class="cnt" style="color:#16925a">▲ ${nG}</span><span class="cnt" style="color:#cf3a35">▼ ${nR}</span>` +
    rows.map(a => {
      const s = st(a, nsTf);
      const tip = `${a.ticker} · ` + NS_TFS.map(tf => `${tf.toUpperCase()} ${word(a, tf)}`).join(' · ') + ' · green = above green NSDT + ADX≥20, red = below red NSDT + ADX≥20 (closed bars; display only) · click = load the charts';
      const dots = NS_TFS.map(tf => `<i class="${st(a, tf) || ''}${tf === nsTf ? ' cur' : ''}"></i>`).join('');
      return `<span class="nsc ${s || ''}${a.ticker === curTicker ? ' sel' : ''}" data-nst="${esc(a.ticker)}" title="${esc(tip)}">${esc(a.ticker)}<span class="dd">${dots}</span></span>`;
    }).join('') + `<span class="auto-st"></span>`;
  try { renderAutoStatus(); } catch (e) {}            // may run before the AUTO state is declared
}
// pop-up when an asset turns GREEN / RED on the bar's SELECTED tf (server
// cell.nsx_on = state just started, quiet 5 bars before); once per
// ticker|tf|state|bar via localStorage tv3NsPops, older than ~2 bars silent
let nsPopSeen = [];
try { nsPopSeen = JSON.parse(localStorage.getItem('tv3NsPops') || '[]'); } catch (e) { nsPopSeen = []; }
function scanNsPops() {
  if (!boardData || !boardData.assets) return;
  const now = Date.now() / 1000;
  let fired = false;
  for (const a of boardData.assets) {
    const c = a.tfs && a.tfs[nsTf];
    if (!c || !c.nsx_on || !c.nsx || !c.t || !c.sec) continue;
    const id = `${a.ticker}|${nsTf}|${c.nsx}|${c.t}`;
    if (nsPopSeen.includes(id)) continue;
    nsPopSeen.push(id);
    if (now > c.t + 3 * c.sec) continue;
    fired = true;
    const G = c.nsx === 'G';
    toast(G ? 'long' : 'short', `${a.ticker} ${nsTf.toUpperCase()} · NSDT ${G ? 'GREEN' : 'RED'}`,
          `close ${fmtPrice(c.close)} ${G ? 'above the green' : 'below the red'} NSDT line · ADX ${c.adx.toFixed(0)} ≥ 20 (display only)`, a.ticker);
  }
  nsPopSeen = nsPopSeen.slice(-400);
  try { localStorage.setItem('tv3NsPops', JSON.stringify(nsPopSeen)); } catch (e) {}
  if (fired) beep();
}
/* AUTO ANALYZER (user 2026-12-17, "add the auto pop ups every 15
   minutes"): once per 15M bar, as soon as the board holds the bar that
   just closed, every asset is read the way the manual ADA / XRP / all-asset
   reviews read the charts:
     SHORT = 4H and 1H red (below a red NSDT line, ADX >= 20), 30M still
             below its red NSDT line, the last 15M bars bounced UP to the
             15M NSDT line (tch_hi) and THIS 15M close turned red (nsx_on),
             with room left in the 15M channel (pos >= AUTO_ROOM);
     LONG  = the mirror (green / above / tch_lo / pos <= 1 - AUTO_ROOM).
   Stop = the bounce's extreme over the last 8 closed 15M bars, target =
   the far 15M channel edge; fired only when reward / risk >= AUTO_MIN_RR.
   A high-impact USD release within AUTO_NEWS_MIN adds a warning. Toast
   labelled AUTO + beep, once per ticker|side|bar (localStorage
   tv3AutoSeen). NOT backtested (the user declined downloading history);
   display only, never places an order. */
const AUTO_MIN_RR = 1.5, AUTO_ROOM = 0.3, AUTO_NEWS_MIN = 60;
let autoSlot = null, autoLast = { at: null, n: 0, list: [] };
let autoSeen = [];
try { autoSeen = JSON.parse(localStorage.getItem('tv3AutoSeen') || '[]'); } catch (e) { autoSeen = []; }
function autoEval(a) {
  const T = a.tfs || {}, c15 = T['15m'], c30 = T['30m'], c1 = T['1h'], c4 = T['4h'];
  if (!c15 || !c30 || !c1 || !c4 || !c15.au || c15.nsx_on !== true || c15.pos == null) return null;
  const au = c15.au, px = c15.close;
  let side = null, sl, tp;
  if (c15.nsx === 'R' && c4.nsx === 'R' && c1.nsx === 'R' && c30.nsa === 'R' && au.tch_hi && c15.pos >= AUTO_ROOM) {
    side = 'short'; sl = au.hi8; tp = au.lo;
  } else if (c15.nsx === 'G' && c4.nsx === 'G' && c1.nsx === 'G' && c30.nsa === 'G' && au.tch_lo && c15.pos <= 1 - AUTO_ROOM) {
    side = 'long'; sl = au.lo8; tp = au.up;
  }
  if (!side) return null;
  const risk = side === 'short' ? sl - px : px - sl, reward = side === 'short' ? px - tp : tp - px;
  if (!(risk > 0) || !(reward > 0)) return null;
  const rr = reward / risk;
  if (rr < AUTO_MIN_RR) return null;
  return { side, entry: px, sl, tp, rr, t: c15.t, adx4: c4.adx, adx1: c1.adx, adx15: c15.adx, pos: c15.pos };
}
function autoNewsWarn() {
  if (!calData || !calData.events) return '';
  const now = Date.now();
  const e = calData.events.find(x => x.impact === 'high' && x.ccy === 'USD' && !x.ended && x.ts > now && x.ts - now <= AUTO_NEWS_MIN * 60000);
  return e ? ` · ⚠ USD ${e.title} in ${Math.round((e.ts - now) / 60000)} min` : '';
}
function autoTick() {
  if (!boardData || !boardData.assets || !boardData.assets.length) return;
  const now = Date.now() / 1000, slot = Math.floor(now / 900), want = (slot - 1) * 900;   // open time of the 15M bar that just closed
  if (autoSlot === slot) return;
  const cells = boardData.assets.map(a => a.tfs && a.tfs['15m']).filter(Boolean);
  const fresh = cells.filter(c => c.t === want).length;
  if (fresh < Math.ceil(cells.length / 2) && now % 900 < 300) return;   // board not caught up yet: retry on the next load
  autoSlot = slot;
  const found = [];
  for (const a of boardData.assets) {
    const r = autoEval(a);
    if (r && r.t === want) found.push({ a, r });
  }
  const warn = autoNewsWarn();
  let fired = false;
  for (const { a, r } of found) {
    const id = `${a.ticker}|${r.side}|${r.t}`;
    if (autoSeen.includes(id)) continue;
    autoSeen.push(id); fired = true;
    const S = r.side === 'short';
    toast(r.side, `${a.ticker} ${S ? 'SHORT' : 'LONG'} · 15M`,
          `entry ${fmtPrice(r.entry)} · SL ${fmtPrice(r.sl)} · TP ${fmtPrice(r.tp)} · R:R ${r.rr.toFixed(1)} · ` +
          `4H/1H ${S ? 'red' : 'green'} (ADX ${r.adx4.toFixed(0)}/${r.adx1.toFixed(0)}), 15M turned ${S ? 'red after a bounce to' : 'green after a dip to'} NSDT${warn} (display only)`,
          a.ticker, 'AUTO');
  }
  autoSeen = autoSeen.slice(-400);
  try { localStorage.setItem('tv3AutoSeen', JSON.stringify(autoSeen)); } catch (e) {}
  if (fired) beep();
  autoLast = { at: Date.now(), n: found.length, list: found.map(f => `${f.a.ticker} ${f.r.side.toUpperCase()}`) };
  renderAutoStatus();
}
function renderAutoStatus() {
  const el = document.querySelector('#nsbar .auto-st');
  if (!el) return;
  const next = (Math.floor(Date.now() / 900000) + 1) * 900000;
  const left = Math.max(0, Math.round((next - Date.now()) / 1000)), z = v => String(v).padStart(2, '0');
  const last = autoLast.at ? `last ${new Date(autoLast.at).toTimeString().slice(0, 5)}: ${autoLast.n ? autoLast.list.join(', ') : 'no setup'}` : 'waiting for the first 15M close';
  el.innerHTML = `<b>AUTO</b>${esc(last)} · next ${z(Math.floor(left / 60))}:${z(left % 60)}`;
  el.title = 'AUTO analyzer: every 15M close, all assets -- SHORT = 4H+1H red, 30M below red NSDT, 15M bounced to NSDT and closed red; LONG mirrors; stop = bounce extreme, target = far 15M channel edge, R:R >= ' + AUTO_MIN_RR + '. Not backtested; display only.';
}
setInterval(renderAutoStatus, 1000);
document.getElementById('nsbar').addEventListener('click', e => {
  const b = e.target.closest('[data-nstf]');
  if (b) { nsTf = b.dataset.nstf; try { localStorage.setItem('tv3NsTf', nsTf); } catch (err) {} renderNsBar(); return; }
  const c = e.target.closest('[data-nst]');
  if (c) { selectAsset(c.dataset.nst); renderNsBar(); }
});
// start: the RING is the only view
renderNsBar();
renderRing(); loadBoard();

/* ── top-bar timer: driven entirely by the 5-minute cascade cycle
   (the 60s card refresher was removed with the cards, 2026-11-26) ── */
let nextRefreshAt = null, lastRefreshAt = null;
setInterval(() => {
  const el = $('#timer');
  if (!el || !lastRefreshAt) return;
  const left = nextRefreshAt ? Math.max(0, Math.ceil((nextRefreshAt - Date.now()) / 1000)) : null;
  const d = new Date(lastRefreshAt), z = v => String(v).padStart(2, '0');
  el.innerHTML = `<span class="live"></span>updated ${z(d.getHours())}:${z(d.getMinutes())}:${z(d.getSeconds())}` +
                 (left != null ? ` · next in <b>${left}s</b>` : '');
}, 1000);

loadAssets();
setInterval(loadAssets, 120000);
</script>
</body>
</html>"""


# DARK THEME (user, 2026-12-22: "add a trading dark theme", then a
# TradingView mobile screenshot: "apply this theme") -- BLACK ground, teal-
# green up candles (#26a69a), red down candles (#ef5350), light grey text.
# It is the DEFAULT since that request; the gray theme stays one click away
# (the THEME button in the top bar stores the choice in the tv3theme cookie).
# PAGE above is the GRAY theme and stays the single source: the dark page is
# derived from it here, colour by colour, so any later edit to PAGE shows up
# in both. Roles are read off the gray palette:
#   neutral >= 105  = a surface (page 148, panels lighter, borders darker)
#                     -> black, the further from the page grey the lighter
#   neutral <  105  = ink (text, channel lines) -> light grey
#   #14161c         = "down" (candles, ask side, bearish marks) -> red
#   blue            = "up" / accent -> teal-green
#   other hues      = signals, darkened for gray -> lifted back for dark
_DK_BG = "#000000"
_DK_MAP = {"#3a46b8": "#26a69a", "#2a3594": "#5fd3c7", "#4a57c9": "#3bbfb1", "#2438ff": "#7df5e6",
           "#14161c": "#ef5350", "#000000": "#ff918c",
           "#5a68aa": "#7f93d6", "#7b7d84": "#8a8f9c", "#ffffff": "#0b0b0d", "#1b1400": "#1b1400"}
_DK_RGBA = {(58, 70, 184): (38, 166, 154), (20, 22, 28): (239, 83, 80), (158, 158, 160): (10, 10, 12),
            (168, 128, 10): (232, 184, 62), (111, 143, 192): (127, 147, 214)}
_DK_NODES = {"#4d5ad0": "#2bb5a8", "#2a3594": "#14776d", "#3a3d46": "#e0524f", "#0c0d10": "#8e2a28"}


def _dk_hex(m):
    h = m.group(0).lower()
    if h in _DK_MAP:
        return _DK_MAP[h]
    r, g, b = (int(h[i:i + 2], 16) for i in (1, 3, 5))
    if max(r, g, b) - min(r, g, b) <= 12:
        if r >= 105:
            v = int(abs(r - 148) * 1.3)
            return "#%02x%02x%02x" % (v, v + 1, v + 4)
        v = int(225 - r * 1.25)
        return "#%02x%02x%02x" % (v, min(255, v + 3), min(255, v + 10))
    import colorsys
    hh, l, sat = colorsys.rgb_to_hls(r / 255, g / 255, b / 255)
    if l < 0.42:
        r, g, b = (int(x * 255) for x in colorsys.hls_to_rgb(hh, 0.62, sat))
        return "#%02x%02x%02x" % (r, g, b)
    return h


def _dk_rgba(m):
    c = tuple(int(x) for x in m.group(1, 2, 3))
    al = m.group(4)
    if c == (0, 0, 0):
        c, al = (255, 255, 255), ("%.3f" % (float(al) * 0.7)).rstrip("0")
    else:
        c = _DK_RGBA.get(c, c)
    return "rgba(%d,%d,%d,%s)" % (c + (al,))


def _dark_page(page):
    out = []
    for line in page.split("\n"):
        if line.startswith("const DRAW_PAL") or re.search(r'radialGradient id="rg(Bull|Bear|None|Sel)"', line):
            for a, b in _DK_NODES.items():      # ring nodes: bull = green, bear = red
                line = line.replace(a, b)
            out.append(line)
            continue
        line = re.sub(r"rgba\((\d+),\s*(\d+),\s*(\d+),\s*([.\d]+)\)", _dk_rgba, line)
        out.append(re.sub(r"#[0-9a-fA-F]{6}\b", _dk_hex, line))
    p = "\n".join(out)
    for a, b in (
        ("const tint = rising ? '58,70,184' : '20,22,28';", "const tint = rising ? '38,166,154' : '239,83,80';"),
        ("+m[1] * 0.62 * (1 - t) + 70 * t", "+m[1] * (1 - t) + 139 * t"),
        ("+m[2] * 0.62 * (1 - t) + 60 * t", "+m[2] * (1 - t) + 149 * t"),
        ("+m[3] * 0.62 * (1 - t) + 95 * t", "+m[3] * (1 - t) + 167 * t"),
    ):
        if a not in p:
            print("TV3 dark theme: anchor not found:", a)
        p = p.replace(a, b)
    return p


PAGE_DARK = _dark_page(PAGE)


@app.route("/")
def index():
    # never let the browser show a stale copy of the page after a restart
    resp = app.make_response(PAGE if (request.args.get("theme") or request.cookies.get("tv3theme")) == "gray" else PAGE_DARK)
    resp.headers["Cache-Control"] = "no-store"
    return resp


def _already_running(port):
    """Single-instance guard (user, 2026-11-29: "only one working instance").
    Windows lets a second process bind the same port (SO_REUSEADDR), so two
    copies of this app can silently share :5557 -- requests then go to
    whichever bound last, and an old copy keeps serving stale code after a
    restart. Probe the port before serving and refuse to start twice."""
    # An HTTP probe, retried: right after a kill the old listening socket
    # can linger for a moment and a bare TCP connect would still succeed
    # (seen 2026-11-29: the restarted app refused to start against its own
    # dead predecessor). Only a real HTTP answer counts as "running".
    import urllib.request
    for _ in range(3):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=2) as r:
                if r.status:
                    return True
        except Exception:
            pass
        time.sleep(0.7)
    return False


# ---------------------------------------------------------------------------
# TV3 hybrid panels (4H = 1h candles, 1H = 15m candles under the bigger
# tf's indicators). Wraps _get_payload / _slim_block -- callers look the
# names up at call time, so the wrappers take effect everywhere.
# ---------------------------------------------------------------------------
# Hybrid panels: (block tf) -> (lower tf of the candles, lower-tf minutes,
# bars to fetch). Enough lower-tf bars to cover the longest MP window
# (400 bars of the block's tf): 400 x 4h = 1600 x 1h, 400 x 1h = 1600 x 15m.
HYBRID = {
    "4h": {"lo": "1h", "lo_min": 60, "hi_min": 240, "bars": 1700},     # 1h candles under 4h indicators
    "1h": {"lo": "15m", "lo_min": 15, "hi_min": 60, "bars": 2000},    # 15m candles under 1h indicators
    # L1 mirrors L2 (2026-12-12, user: "make it as the L2 logic"): the same
    # pairs one step down, both 3:1; 1300 lower bars cover a 400-bar MP window
    "30m": {"lo": "10m", "lo_min": 10, "hi_min": 30, "bars": 1300},   # 10m candles under 30m indicators
    "15m": {"lo": "5m", "lo_min": 5, "hi_min": 15, "bars": 1300},     # 5m candles under 15m indicators
    # (briefly EMPTY on 2026-12-09 evening -- misread; the user wanted the
    # OPTION added, not the hybrid replaced. Each hybrid block now also
    # carries "own" = the same indicators computed on the lower-tf candles
    # themselves; the page's IND button swaps between the two sets and
    # "<hi> CH" overlays the higher-tf channel while the own set is shown.)
    # The old note, for the record: (user: "on the 4h graph show the 1h
    # candle, apply indicators for 1h, and have the option to see the
    # channel of the big graphs"): the two panels are now PLAIN 15M and 1H
    # charts (candles + indicators of their own tf) and the higher-tf
    # channels (1H / 4H) are OVERLAYS switched on with header buttons --
    # TV2's L1 "x CH" mechanism, opened up for the L2 layer (L2_CH below).
    # The hybrid code stays for the record; re-enable by adding entries:
    #   "4h": {"lo": "1h", "lo_min": 60, "hi_min": 240, "bars": 1700},
    #   "1h": {"lo": "15m", "lo_min": 15, "hi_min": 60, "bars": 2000},
}


def _candles_lo(ticker, lo_tf, lo_min, bars):
    """Long lower-tf series: contract first (aggregated from its 5m
    history), Binance spot (max 1000 per request) then Revolut X spot."""
    if lo_min == 10:          # no venue serves 10m bars: aggregate the 5m series
        c5, src = _candles_lo(ticker, "5m", 5, 2 * bars + 4)
        return (_aggregate_utc(c5, 2, 300)[-bars:] if c5 else []), src
    fresh = lambda cs: bool(cs) and time.time() - cs[-1]["t"] <= 3 * lo_min * 60
    try:
        c = _ot_candles(_futures_code(ticker), lo_tf, bars)
    except Exception:
        c = []
    if fresh(c):
        return c, None
    try:
        c = _binance_klines(f"{ticker}USDT", lo_tf, 1000)
    except Exception:
        c = []
    if fresh(c):
        return c, "binance"
    try:
        c = _revx_candles(ticker, lo_min, 1000)
    except Exception:
        c = []
    return c, ("revolutx" if c else None)


def _center_index(t_hi, t_lo_0, lo_sec, ratio):
    # fractional lower-tf index of a higher-tf bar's CENTER: the bar covers
    # `ratio` lower bars starting at j = (t_hi - t_lo_0) / lo_sec
    return (t_hi - t_lo_0) / float(lo_sec) + (ratio - 1) / 2.0


def _containing(c_lo, c_hi, hi_sec):
    """For every lower-tf bar the index of the higher-tf bar that contains
    it (None before the first higher-tf bar)."""
    out, k = [], 0
    n = len(c_hi)
    for b in c_lo:
        while k + 1 < n and c_hi[k + 1]["t"] <= b["t"]:
            k += 1
        out.append(k if c_hi[k]["t"] <= b["t"] < c_hi[k]["t"] + hi_sec else None)
    return out


def _step(series_hi, owner):
    return [None if k is None else series_hi[k] for k in owner]


def _interp(series_hi, owner, centers):
    """Numeric higher-tf series on the lower-tf bars, linear between the
    higher-tf bar CENTERS (held at the edges) -- smooth instead of stepped
    (user, 2026-12-09: "fix the adx and impulse macd to be with smooth lines")."""
    out = []
    n = len(series_hi)
    for i, k in enumerate(owner):
        if k is None or series_hi[k] is None:
            out.append(None); continue
        a = k - 1 if i < centers[k] else k + 1
        v = series_hi[k]
        if 0 <= a < n and series_hi[a] is not None and centers[a] != centers[k]:
            w = max(0.0, min(1.0, (i - centers[k]) / (centers[a] - centers[k])))
            v = series_hi[k] + (series_hi[a] - series_hi[k]) * w
        out.append(float(v))
    return out


def _nsdt_on_lo(ns_hi, c_hi, owner, centers):
    if not ns_hi or not ns_hi.get("ma"):
        return None
    ma_hi, col_hi = ns_hi["ma"], ns_hi["color"]
    ma, col = [], []
    for i, k in enumerate(owner):
        if k is None or ma_hi[k] is None:
            ma.append(None); col.append(None); continue
        a = k - 1 if i < centers[k] else k + 1        # neighbour center to interpolate toward
        v = ma_hi[k]
        if 0 <= a < len(c_hi) and ma_hi[a] is not None and centers[a] != centers[k]:
            w = (i - centers[k]) / (centers[a] - centers[k])
            w = max(0.0, min(1.0, w))
            v = ma_hi[k] + (ma_hi[a] - ma_hi[k]) * w
        ma.append(float(v)); col.append(col_hi[k])
    return {"ma": ma, "color": col}


def _hybrid_block(ticker, tf, b_hi):
    """b_hi = TV2's block for `tf` (candles + indicators on that tf).
    Returns the same block drawn on the lower tf's candles: every
    indicator keeps the higher-tf numbers, only its x-positions move."""
    spec = HYBRID[tf]
    c_hi = b_hi["candles"]
    c_lo, src = _candles_lo(ticker, spec["lo"], spec["lo_min"], spec["bars"])
    if len(c_lo) < 30 or not c_hi:
        return b_hi
    lo_sec, hi_sec = spec["lo_min"] * 60, spec["hi_min"] * 60
    ratio = hi_sec // lo_sec
    t0 = c_lo[0]["t"]
    cidx = lambda t: _center_index(t, t0, lo_sec, ratio)
    owner = _containing(c_lo, c_hi, hi_sec)
    centers = [cidx(b["t"]) for b in c_hi]

    mp = dict(b_hi["market_profile"]) if b_hi.get("market_profile") else None
    if mp:
        mp["oldest_index"] = cidx(mp["t_oldest"])
        mp["newest_index"] = cidx(mp["t_newest"])
        mp["from_tf"] = tf

    def stepped(d):
        # numeric lines interpolated (smooth), per-bar colour lists stepped
        if not d:
            return None
        return {k: ((_step(v, owner) if k == "color" else _interp(v, owner, centers))
                    if isinstance(v, list) else v) for k, v in d.items()}

    srv2 = None
    if b_hi.get("srv2"):
        s_ = b_hi["srv2"]
        to_lo = lambda idx: [int(round(centers[i])) for i in idx if 0 <= i < len(c_hi)]
        srv2 = {"zones": s_.get("zones", []), "cross_over": to_lo(s_.get("cross_over", [])),
                "cross_under": to_lo(s_.get("cross_under", []))}

    out = {"candles": c_lo, "market_profile": mp,
           "nsdt": _nsdt_on_lo(b_hi.get("nsdt"), c_hi, owner, centers),
           "adx": stepped(b_hi.get("adx")), "imacd": stepped(b_hi.get("imacd")),
           "live_pattern": None, "srv2": srv2,
           "hybrid": f"{tf} indicators on {spec['lo']} candles",
           # S/R zones of the lower-tf series itself (user, 2026-12-09: "add
           # the support and resistance lines but for 30 min, purple"):
           # computed on c_lo, so its cross indices are already lower-tf indices
           "srv2_30m": _srv2_series(c_lo),
           # the lower tf's OWN channel on the same candles (user,
           # 2026-12-09: "apply indicators for 1h ... and again have the
           # option to see the channel of the big graphs"). SLIMMED
           # 2026-12-12 ("optimize the graphs"): the page only ever reads
           # own.market_profile (hybBlock), yet the full set was ~850 KB
           # of the 2.3 MB payload -- nsdt/adx/imacd/srv2/live_pattern on
           # 1300-2000 bars x 4 blocks, computed and shipped unread. To
           # restore any of them, add the _xxx_series(c_lo) call back here.
           "own": {"market_profile": _mp_overlay(c_lo)}}
    if src:
        out["src"] = src
    return out


_orig_get_payload = _get_payload


def _get_payload_hybrid(ticker):
    data = _orig_get_payload(ticker)
    if not data:
        return data
    todo = [tf for tf in HYBRID if data["timeframes"].get(tf) and not data["timeframes"][tf].get("hybrid")]
    if not todo:
        return data
    out = dict(data)
    out["timeframes"] = dict(data["timeframes"])
    for tf in todo:
        try:
            out["timeframes"][tf] = _hybrid_block(ticker.upper(), tf, data["timeframes"][tf])
        except Exception as exc:        # never lose the whole payload over the experiment
            print(f"[tv3] hybrid {tf} failed for {ticker}: {exc!r}")
    with _payload_lock:        # cache the hybrids so the TTL still applies
        _payload_cache[ticker.upper()] = out
    return out


_get_payload = _get_payload_hybrid

# CHANNEL EDGES OF ALL ASSETS (user 2027-01-02: the purple-dot summary +
# pop-up "for all ten markets"). Read from the SAME payload the chart panels
# draw (_get_payload: each timeframe's channel laid over its lower-tf
# candles), so the row always agrees with the charts -- the board's own
# channels are fitted on other windows (measured on ETH that day: board 4H
# edges 1535-1709, panel 4H edges 986-1607) and must not be used for this.
# Rule = the page's dots: a candle reaches an edge when its high / low is
# within CH_EDGE_TOL of the channel's width of it, or beyond. Checked on the
# forming candle AND the last closed one (right after a 5-minute boundary
# the forming candle is only seconds old). ~3.5 s per asset, so it is built
# once per 5-minute bucket in a background thread; the route serves the
# previous snapshot meanwhile.
CH_EDGE_TOL = 0.03
_ched_lock = threading.Lock()
_ched = {"bucket": None, "busy": False, "data": None}


def _ched_asset(ticker):
    out = {}
    try:
        data = _get_payload(ticker) or {}
    except Exception:
        return out
    for tf in ("15m", "30m", "1h", "4h"):
        try:
            b = (data.get("timeframes") or {}).get(tf) or {}
            mp, cs = b.get("market_profile"), b.get("candles") or []
            if not mp or not mp.get("channel") or len(cs) < 3:
                continue
            oi, ni, ch = mp["oldest_index"], mp["newest_index"], mp["channel"]
            if not ni > oi:
                continue

            def edges(i):
                k = (i - oi) / (ni - oi)
                return (ch["upper_start"] + (ch["upper_end"] - ch["upper_start"]) * k,
                        ch["lower_start"] + (ch["lower_end"] - ch["lower_start"]) * k)
            top = bot = False
            for i in (len(cs) - 1, len(cs) - 2):
                u, d = edges(i)
                if u <= d:
                    continue
                tol = (u - d) * CH_EDGE_TOL
                top = top or cs[i]["h"] >= u - tol
                bot = bot or cs[i]["l"] <= d + tol
            u, d = edges(len(cs) - 1)
            if u <= d:
                continue
            px = cs[-1]["c"]
            out[tf] = {"cht": ("T" if top else "") + ("D" if bot else ""),
                       "chp": round((px - d) / (u - d) * 100), "chpx": px}
        except Exception:
            continue
    return out


def _ched_build(bucket):
    try:
        wait = bucket * 300 + 8 - time.time()       # let the venue publish the new bar first
        if wait > 0:
            time.sleep(wait)
        board = _board_get() or {}
        tickers = [a["ticker"] for a in board.get("assets", [])]
        if tickers:
            with ThreadPoolExecutor(max_workers=2) as pool:
                rows = list(pool.map(_ched_asset, tickers))
            with _ched_lock:
                _ched["data"] = {"generated_at": time.time(), "assets": dict(zip(tickers, rows))}
                _ched["bucket"] = bucket
    except Exception as exc:
        print(f"[tv3] channel edges failed: {exc!r}")
    finally:
        with _ched_lock:
            _ched["busy"] = False


@app.route("/api/chedges")
def api_chedges():
    bucket = int(time.time() // 300)
    with _ched_lock:
        start = _ched["bucket"] != bucket and not _ched["busy"]
        if start:
            _ched["busy"] = True
        data, pending = _ched["data"], _ched["bucket"] != bucket
    if start:
        threading.Thread(target=_ched_build, args=(bucket,), daemon=True).start()
    out = dict(data or {"assets": {}})
    out["pending"] = pending
    return jsonify(out)

_orig_slim_block = _slim_block


def _slim_block_hybrid(b):
    out = _orig_slim_block(b)
    if out and b.get("srv2_30m"):
        out["srv2_30m"] = b["srv2_30m"]
    if out and b.get("own"):
        out["own"] = b["own"]
    return out


_slim_block = _slim_block_hybrid


# ---------------------------------------------------------------------------
# ORDER BOOK pressure (user, 2026-12-12, with a Revolut X app screenshot:
# "go in revolut x, search for my credentials, take this summary of the
# buy or selling ... to know whether this asset is buy or selling").
# The account's signed API (revx_client, .env + private_key.pem) serves
# the same 50-level spot book the app's Order book panel shows; this
# summarises it: bid share of total visible QUANTITY (the app's own
# "Bid x% | Ask y%" footer), plus the share within +-0.5% of mid and the
# spread. READ-ONLY and display-only: it never places or sizes an order.
# Keyless fallback (2026-12-13, for a fresh clone of the repo with no
# .env/private_key.pem): Binance's public /depth serves the same shape of
# 50-level spot book with no credentials; the Revolut X book stays the
# first choice when keys are configured. "src" in the payload names which
# venue's book the numbers came from.
# ---------------------------------------------------------------------------
BOOK_TTL = 10.0
_book_cache = {}
_book_lock = threading.Lock()


def _binance_depth(ticker):
    """(bids, asks) as [(price, qty), ...] from Binance's public spot depth
    endpoint -- no API keys needed, best prices first (same order as the
    Revolut X book)."""
    resp = _session.get("https://api.binance.com/api/v3/depth",
                        params={"symbol": f"{ticker}USDT", "limit": 50},
                        timeout=15)
    resp.raise_for_status()
    d = resp.json()
    return ([(float(p), float(q)) for p, q in d.get("bids", [])],
            [(float(p), float(q)) for p, q in d.get("asks", [])])


@app.route("/api/tv2book/<ticker>")
def api_tv2_book(ticker):
    ticker = ticker.upper()
    now = time.time()
    with _book_lock:
        hit = _book_cache.get(ticker)
    if hit and now - hit["at"] < BOOK_TTL:
        return jsonify(hit["data"])
    bids = asks = None
    src = None
    errs = []
    if revx_client.is_configured():
        try:
            _revx_throttle()
            d = revx_client.fetch_order_book(ticker)
            bids = [(float(x["p"]), float(x["q"])) for x in d.get("bids", [])]
            asks = [(float(x["p"]), float(x["q"])) for x in d.get("asks", [])]
            if not bids or not asks:
                raise RuntimeError("empty book")
            src = "revx"
        except Exception as exc:
            msg = str(exc)
            if "400" in msg or "404" in msg:    # e.g. TAO: futures-only, no Revolut X spot pair
                msg = f"{ticker}-USD is not listed on Revolut X spot"
            errs.append(msg[:160])
            bids = asks = None
    if not bids or not asks:
        try:
            bids, asks = _binance_depth(ticker)
            if not bids or not asks:
                raise RuntimeError("empty book")
            src = "binance"
        except Exception as exc:
            msg = str(exc)
            if "400" in msg or "404" in msg:
                msg = f"{ticker}USDT is not listed on Binance spot"
            errs.append(msg[:160])
            bids = asks = None
    try:
        if not bids or not asks:
            raise RuntimeError(" / ".join(errs) or "no book source")
        bb, aa = bids[0][0], asks[0][0]
        mid = (bb + aa) / 2
        bq = sum(q for _, q in bids)
        aq = sum(q for _, q in asks)
        near_b = sum(q for p, q in bids if (mid - p) / mid <= 0.005)
        near_a = sum(q for p, q in asks if (p - mid) / mid <= 0.005)
        out = {"ok": True, "ticker": ticker,
               "bid_pct": round(100 * bq / (bq + aq), 2),
               "near_bid_pct": (round(100 * near_b / (near_b + near_a), 2)
                                if near_b + near_a > 0 else None),
               "best_bid": bb, "best_ask": aa,
               "spread_pct": round(100 * (aa - bb) / mid, 4),
               "bid_qty": round(bq, 4), "ask_qty": round(aq, 4),
               "levels": len(bids) + len(asks), "src": src, "at": now}
    except Exception as exc:
        out = {"ok": False, "ticker": ticker, "error": str(exc)[:160], "at": now}
    with _book_lock:
        _book_cache[ticker] = {"at": now, "data": out}
        if len(_book_cache) > 15:
            del _book_cache[min(_book_cache, key=lambda t: _book_cache[t]["at"])]
    return jsonify(out)


# ---------------------------------------------------------------------------
# Parabolic RSI [ChartPrime] (user, 2026-12-12: "apply directly on the
# channel"). Port of the Pine v6 script: a parabolic SAR run on RSI(14)
# (Wilder's, = Pine's ta.rsi) instead of price; only the script's CHART
# shapes are kept (its force_overlay diamonds) -- a flip of the SAR side
# marks the bar: up-flip under the bar, down-flip over it; a flip beyond
# the 30/70 band is the script's "strong" signal (its bigger diamond).
# Script defaults kept: start/inc 0.02, max 0.2, thresholds 70/30.
# Computed on the candles the panel SHOWS (so on the hybrid panels these
# are the lower-tf candles); the lists hold indices into that candle list.
# The last (forming) bar never signals: Pine gates every signal with
# barstate.isconfirmed, and a repainting diamond would flicker.
# ---------------------------------------------------------------------------
PRSI_LEN, PRSI_START, PRSI_INC, PRSI_MAX = 14, 0.02, 0.02, 0.2
PRSI_UPPER, PRSI_LOWER = 70, 30


def _prsi_series(candles):
    n = len(candles)
    if n < PRSI_LEN + 10:
        return None
    close = [k["c"] for k in candles]
    rsi = [None] * n
    ag = al = None
    g = l = 0.0
    for i in range(1, n):
        d = close[i] - close[i - 1]
        u, dn_ = (d, 0.0) if d > 0 else (0.0, -d)
        if i <= PRSI_LEN:
            g += u; l += dn_
            if i == PRSI_LEN:
                ag, al = g / PRSI_LEN, l / PRSI_LEN
        else:
            ag = (ag * (PRSI_LEN - 1) + u) / PRSI_LEN
            al = (al * (PRSI_LEN - 1) + dn_) / PRSI_LEN
        if ag is not None:
            rsi[i] = 100.0 if al == 0 else 100.0 - 100.0 / (1.0 + ag / al)

    # pine_sar(rsi, start, inc, max): src_high / src_low are rsi +- 1
    hi = lambda i: rsi[i] + 1.0
    lo = lambda i: rsi[i] - 1.0
    below = [None] * n
    sar = [None] * n
    result = max_min = acc = None
    is_below = False
    for i in range(1, n):
        if rsi[i] is None or rsi[i - 1] is None:
            continue
        first = False
        if i <= PRSI_LEN + 2 or result is None:    # the script's warm-up window
            if rsi[i] > rsi[i - 1]:
                is_below, max_min, result = True, hi(i), lo(i - 1)
            else:
                is_below, max_min, result = False, lo(i), hi(i - 1)
            first, acc = True, PRSI_START
        result = result + acc * (max_min - result)
        if is_below:
            if result > lo(i):
                first, is_below = True, False
                result, max_min, acc = max(hi(i), max_min), lo(i), PRSI_START
        else:
            if result < hi(i):
                first, is_below = True, True
                result, max_min, acc = min(lo(i), max_min), hi(i), PRSI_START
        if not first:
            if is_below:
                if hi(i) > max_min:
                    max_min, acc = hi(i), min(acc + PRSI_INC, PRSI_MAX)
            else:
                if lo(i) < max_min:
                    max_min, acc = lo(i), min(acc + PRSI_INC, PRSI_MAX)
        if is_below:
            result = min(result, lo(i - 1))
            if i > 1 and rsi[i - 2] is not None:
                result = min(result, lo(i - 2))
        else:
            result = max(result, hi(i - 1))
            if i > 1 and rsi[i - 2] is not None:
                result = max(result, hi(i - 2))
        below[i], sar[i] = is_below, result

    up, dn, s_up, s_dn = [], [], [], []
    for i in range(1, n - 1):                      # n-1 = the forming bar
        if below[i] is None or below[i - 1] is None or below[i] == below[i - 1]:
            continue
        v = sar[i]
        if below[i]:                               # SAR now under the RSI -> up
            (s_up if v <= PRSI_LOWER else up).append(i)
        else:
            (s_dn if v >= PRSI_UPPER else dn).append(i)
    return {"up": up[-150:], "dn": dn[-150:], "s_up": s_up[-150:], "s_dn": s_dn[-150:]}


def _sig(v, fmt):
    return None if v is None else float(fmt % v)


def _round_block(b):
    """Trim float noise before a block is cached/served ("optimize the
    graphs", 2026-12-12): the hybrid interpolation leaves 17-digit floats
    in every line series, tripling their JSON size for precision the
    screen cannot show. 8 significant digits for price-scale lines (NSDT,
    Impulse MACD, volume), 6 for the 0-100 ADX trio. Idempotent, mutates
    in place (the same dicts sit in the payload caches)."""
    if not b:
        return b
    try:
        ns = b.get("nsdt")
        if ns and ns.get("ma"):
            ns["ma"] = [_sig(v, "%.8g") for v in ns["ma"]]
        a = b.get("adx")
        if a:
            for k in ("di_plus", "di_minus", "adx"):
                if a.get(k):
                    a[k] = [_sig(v, "%.6g") for v in a[k]]
        im = b.get("imacd")
        if im:
            for k in ("md", "sb"):
                if im.get(k):
                    im[k] = [_sig(v, "%.8g") for v in im[k]]
        for c in b.get("candles") or []:
            v = c.get("v")
            if v is not None:
                c["v"] = _sig(v, "%.8g")
    except Exception as exc:
        print(f"[tv3] round failed: {exc!r}")
    return b


def _with_prsi(b):
    if b and b.get("candles") and "prsi" not in b:
        try:
            b["prsi"] = _prsi_series(b["candles"])
        except Exception as exc:       # display-only: never lose the block over it
            print(f"[tv3] prsi failed: {exc!r}")
            b["prsi"] = None
    return b


# every block the cascade serves passes through one of these three
_prsi_slim = _slim_block               # = _slim_block_hybrid


def _slim_block_prsi(b):
    return _round_block(_with_prsi(_prsi_slim(b)))


_slim_block = _slim_block_prsi

_orig_small_blocks = _cascade_small_blocks


def _cascade_small_blocks_prsi(ticker):
    b5, b10 = _orig_small_blocks(ticker)
    return _round_block(_with_prsi(b5)), _round_block(_with_prsi(b10))


_cascade_small_blocks = _cascade_small_blocks_prsi

_orig_long_block = _long_block


def _long_block_prsi(ticker, minutes, interval):
    return _round_block(_with_prsi(_orig_long_block(ticker, minutes, interval)))


_long_block = _long_block_prsi


if __name__ == "__main__":
    if _already_running(PORT):
        import sys
        print(f"TV3 is already running on http://127.0.0.1:{PORT} -- not starting a second instance.")
        sys.exit(1)
    print(f"TV3 on http://127.0.0.1:{PORT}")
    app.run(host="127.0.0.1", port=PORT, threaded=True)
