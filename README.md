# TV3

A single-file crypto chart dashboard (Flask + vanilla JS/SVG) for watching
Revolut X / Binance markets on hybrid multi-timeframe panels. **Display
only** — it never places, sizes or suggests orders.

## Features

- **Hybrid panels**: higher-timeframe indicators drawn over lower-timeframe
  candles — L2 = 4H indicators · 1H candles + 1H indicators · 15M candles,
  L1 = 15M · 5M + 30M · 10M.
- Indicators: market-profile channel, NSDT HAMA line, ADX/DI strip,
  Impulse MACD [LazyBear] strip, SRv2 support/resistance (gold when a level
  is shared between panels), Parabolic RSI [ChartPrime] diamonds.
- **HTF range boxes** (Pine port, see `htf_range_boxes.pine` for the
  TradingView original): breakout entry/SL/TP lines, both long and short,
  with toasts on fresh breakouts — on the panels and scanned across all
  assets.
- Order-book **bid/ask pressure** bar with a BUYING / SELLING / BALANCED
  verdict.
- Economic-calendar line, drawing tools (trend/level/ray/rect/pen/text)
  mirrored across panels, synced crosshair, resizable layout, "lamp"
  highlighting of unusually strong candles.

## Data sources — no API keys required

Candles come from public endpoints: the One Trading contract feed
(Revolut X futures venue) first, Binance spot as fallback. The order-book
panel also works keyless via Binance's public depth endpoint.

Optionally, with Revolut X signed-API credentials (see `.env.example`),
the order-book panel reads the Revolut X spot book instead and the
Revolut X spot candle fallback is enabled. Keys are used **read-only**.

## Run

```bash
pip install -r requirements.txt
python tv3_app.py
```

Then open http://127.0.0.1:5558 — a single-instance guard keeps one server
per port.

## Layout

- `tv3_app.py` — the whole app: Flask server + the page (HTML/JS/CSS) as a
  string literal.
- `indicators/` — the indicator computations (pandas/numpy).
- `pattern_engine.py` — candle-pattern detection used by the panels.
- `revx_client.py` — optional signed Revolut X client (reads `.env` +
  `private_key.pem`; everything works without them).

## Disclaimer

For information and study only. Nothing here is trading advice, and none
of the displayed signals have a measured edge.
