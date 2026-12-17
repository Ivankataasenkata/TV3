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
  on the panels, plus breakout chips scanned across all assets.
- **LONG / SHORT pop-ups** (15m / 30m / 1h / 4h, all assets): fire once
  when this shape starts on a closed bar — ADX ≥ 20 and rising, one DI ≥ 20
  with the other below 20, and Impulse MACD beyond zero, beyond its signal
  and moving away from it (no same-side signal in the 5 bars before), with
  the close above a green (long) / below a red (short) NSDT line.
- **NSDT bar** under the header: one chip per asset, GREEN = close above
  a green NSDT line and ADX ≥ 20, RED = close below a red NSDT line and
  ADX ≥ 20, grey otherwise. 15M / 30M / 1H / 4H switch plus four dots per
  chip for all of them; a pop-up fires when an asset turns green or red on
  the selected timeframe. Click a chip to load its charts.
- **AUTO analyzer**: after every 15M close, all assets are checked for a
  pullback-and-resume setup — SHORT when 4H and 1H are red (below a red
  NSDT line, ADX ≥ 20), 30M is still below its red NSDT line, the 15M bars
  bounced up to the NSDT line and the new 15M close turned red, with room
  left in the 15M channel; LONG mirrors it. Stop = the bounce's extreme,
  target = the far 15M channel edge, shown only when reward/risk ≥ 1.5.
  Pop-ups carry an **AUTO** label (entry / SL / TP / R:R, plus a warning
  when high-impact USD news is under an hour away); the status and a
  countdown sit at the right end of the NSDT bar. Not backtested — display
  only, it never places orders.
- **Hide the assets panel**: the » button next to L1 / L2 (or key **A**) folds
  the right assets column to a thin strip that keeps L1 / L2 and « to open
  it again; the charts take the freed width. The choice is remembered.
- **Laptop layout**: works on 1280–1536 px wide screens. Panel headers wrap
  their buttons to a second row instead of cutting them off, and the
  calendar, assets column and top bars are more compact on small or short
  windows.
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

## How to run

### Prerequisites

- **Python 3.10 or newer** (developed and tested on 3.14) — check with
  `python --version`
- An **internet connection** — all market data is fetched live from
  public exchange APIs; nothing is bundled
- No API keys, no accounts, no configuration needed

### 1. Get the code

```bash
git clone https://github.com/Ivankataasenkata/TV3.git
cd TV3
```

(Or download the ZIP from GitHub and unpack it.)

### 2. Install the dependencies

```bash
pip install -r requirements.txt
```

Optionally do this inside a virtual environment first:

```bash
python -m venv .venv
# Windows:
.venv\Scripts\activate
# macOS / Linux:
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Start the app

```bash
python tv3_app.py
```

### 4. Open it

Go to **http://127.0.0.1:5558** in your browser.

The first load of an asset takes a few seconds (the server fetches full
candle histories for all timeframes); after that, responses come from a
cache and refresh automatically.

### Optional: Revolut X API keys

The app is fully functional without keys. If you have Revolut X
signed-API credentials and want the order-book panel to read the
Revolut X spot book (instead of the keyless Binance fallback):

1. Copy `.env.example` to `.env` and put your API key in it.
2. Place your `private_key.pem` next to the app.

Both files are gitignored — they never get committed. The keys are used
read-only; the app never places orders.

### Troubleshooting

- **"already running" / exits at startup** — a single-instance guard
  allows one server per port; another copy is already running on 5558.
  Close it, or change `PORT = 5558` near the top of `tv3_app.py`.
- **Empty charts or errors in panels** — usually a network hiccup or an
  exchange API rate limit; the panels retry on their own refresh cycle.
- **`pip install` fails on `cryptography`** — upgrade pip first:
  `python -m pip install --upgrade pip`. The package is only needed by
  the optional Revolut X client.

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
