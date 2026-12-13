"""
Revolut X client. Loads credentials from a local .env file (or the
environment) and signs requests with the Ed25519 private key.

Includes live market-order placement (place_market_order) -- used by the
auto-trading engine in smart_app.py. Handle with care: this moves real
money.
"""
import base64
import json
import os
import time
import uuid
from pathlib import Path

import requests
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

BASE_DIR = Path(__file__).resolve().parent
ENV_FILE = BASE_DIR / ".env"
REVX_BASE_URL = "https://revx.revolut.com"

_env_cache = None
_private_key_cache = None

# GET-only retry/backoff, matching smart_app.py's Binance session -- POST
# (place_market_order) must never be auto-retried here: if a POST times out
# after Revolut X already accepted and filled the order, retrying it would
# submit a second, duplicate market order with real money. allowed_methods
# is explicit about this rather than relying on urllib3's default exclusion.
_session = requests.Session()
class _CappedRetry(Retry):
    # Revolut X answers a burst with 429 + Retry-After. Honoured, but capped:
    # uncapped, one rate-limited GET stalled its caller for minutes (the Cross
    # scan's six workers all sat in sleep_for_retry, 2026-10-23) -- and the
    # same session serves the trade panels' charts and the balance check
    # before an order.
    RETRY_AFTER_CAP_SECONDS = 10

    def get_retry_after(self, response):
        value = super().get_retry_after(response)
        return None if value is None else min(value, self.RETRY_AFTER_CAP_SECONDS)


_retry = _CappedRetry(total=3, backoff_factor=0.5, status_forcelist=[429, 500, 502, 503, 504], allowed_methods=["GET"])
_session.mount("https://", HTTPAdapter(max_retries=_retry))


def _load_env():
    global _env_cache
    if _env_cache is not None:
        return _env_cache
    env = dict(os.environ)
    if ENV_FILE.exists():
        for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            env.setdefault(key.strip(), value.strip())
    _env_cache = env
    return env


def _get_api_key(env):
    return env.get("API_KEY") or env.get("API_KEY_2") or env.get("REVOLUT_X_API_KEY")


def is_configured():
    env = _load_env()
    return bool(_get_api_key(env) and env.get("PRIVATE_KEY"))


def _get_private_key():
    global _private_key_cache
    if _private_key_cache is not None:
        return _private_key_cache
    env = _load_env()
    key_path = env.get("PRIVATE_KEY")
    if not key_path:
        raise RuntimeError("PRIVATE_KEY is not set (.env or environment)")
    path = Path(key_path)
    if not path.is_absolute():
        path = BASE_DIR / path  # lets .env say PRIVATE_KEY=private_key.pem on any OS
    pem_bytes = path.read_bytes()
    try:
        private_key = serialization.load_pem_private_key(pem_bytes, password=None)
    except TypeError:
        passphrase = env.get("PRIVATE_KEY_PASSPHRASE")
        if not passphrase:
            raise RuntimeError(
                "Private key is passphrase-protected; set PRIVATE_KEY_PASSPHRASE in .env"
            )
        private_key = serialization.load_pem_private_key(pem_bytes, password=passphrase.encode())
    if not isinstance(private_key, Ed25519PrivateKey):
        raise RuntimeError(f"Expected an Ed25519 private key, got {type(private_key).__name__}")
    _private_key_cache = private_key
    return private_key


def _signed_get(path, query=""):
    env = _load_env()
    api_key = _get_api_key(env)
    if not api_key:
        raise RuntimeError("API_KEY / REVOLUT_X_API_KEY is not set (.env or environment)")
    private_key = _get_private_key()
    timestamp_ms = str(int(time.time() * 1000))
    message = f"{timestamp_ms}GET{path}{query}".encode()
    signature = base64.b64encode(private_key.sign(message)).decode()
    headers = {
        "X-Revx-API-Key": api_key,
        "X-Revx-Timestamp": timestamp_ms,
        "X-Revx-Signature": signature,
    }
    url = f"{REVX_BASE_URL}{path}" + (f"?{query}" if query else "")
    # _session retries transiently-failed GETs (network blips, 429/5xx) with
    # backoff -- note the signature/timestamp above are computed once and
    # reused on every retry (urllib3 retries the same prepared request, it
    # doesn't re-sign). Fine in practice: network-level failures never reach
    # Revolut X at all, and the total backoff window here (a few seconds) is
    # well inside any reasonable signature freshness tolerance -- but if
    # retries ever start showing up as auth/signature errors specifically,
    # that's the tell that this assumption stopped holding.
    resp = _session.get(url, headers=headers, timeout=15)
    resp.raise_for_status()
    return resp.json()


def fetch_balances():
    return _signed_get("/api/1.0/balances")


def fetch_private_trades(currency, limit=500):
    # Used to derive average cost basis (Revolut X has no cost-basis/P&L
    # endpoint of its own): weighted-average buy price across every fill,
    # reduced proportionally on sells, gives the same number the Revolut X
    # app itself would show as "average price" for an open position.
    resp = _signed_get(f"/api/1.0/trades/private/{currency}-USD", query=f"limit={limit}")
    return resp.get("data", [])


def fetch_tickers(currencies):
    """Revolut X's own matched-market prices (bid/ask/mid/last_price) for
    each currency, keyed by currency code -- e.g. fetch_tickers(["OXT"]) ->
    {"OXT": {"last_price": "0.008037", ...}}. Used for the portfolio panel
    so its USD values match what the Revolut X app itself shows, instead of
    Binance's price for the same ticker (which can diverge significantly on
    thin/illiquid pairs).

    Only safe to call with currencies already known to be listed on Revolut
    X (e.g. from the account's own balances) -- the `symbols` filter is
    applied server-side, and a single unrecognized symbol in the list makes
    the *whole* request 400, not just that one. For currencies from an
    external source (e.g. Binance tickers) that may or may not be on
    Revolut X at all, use fetch_all_tickers() and look up locally instead.
    """
    if not currencies:
        return {}
    query = "symbols=" + ",".join(f"{c}-USD" for c in currencies)
    resp = _signed_get("/api/1.0/tickers", query=query)
    return {row["symbol"].split("/")[0]: row for row in resp.get("data", [])}


def fetch_all_tickers():
    """Every USD-quoted market Revolut X currently lists, keyed by currency
    code. Unlike fetch_tickers(), nothing is filtered server-side, so an
    unrecognized currency just isn't in the result -- it can't 400 the
    whole call. Costs one HTTP round trip either way (currently ~380
    markets), so prefer this over fetch_tickers() whenever the currencies
    being looked up aren't already known-good Revolut X listings."""
    resp = _signed_get("/api/1.0/tickers")
    return {
        row["symbol"].split("/")[0]: row
        for row in resp.get("data", [])
        if row["symbol"].endswith("/USD")
    }


def _signed_post(path, body_obj):
    env = _load_env()
    api_key = _get_api_key(env)
    if not api_key:
        raise RuntimeError("API_KEY / REVOLUT_X_API_KEY is not set (.env or environment)")
    private_key = _get_private_key()
    timestamp_ms = str(int(time.time() * 1000))
    body_json = json.dumps(body_obj, separators=(",", ":"))
    message = f"{timestamp_ms}POST{path}{body_json}".encode()
    signature = base64.b64encode(private_key.sign(message)).decode()
    headers = {
        "X-Revx-API-Key": api_key,
        "X-Revx-Timestamp": timestamp_ms,
        "X-Revx-Signature": signature,
        "Content-Type": "application/json",
    }
    # Deliberately plain requests.post, not _session -- POST (place_market_order)
    # must never be auto-retried: a timeout after Revolut X already accepted
    # and filled the order would submit a second, duplicate market order.
    resp = requests.post(f"{REVX_BASE_URL}{path}", headers=headers, data=body_json, timeout=15)
    resp.raise_for_status()
    return resp.json()


def place_market_order(currency, side, quote_size=None, base_size=None):
    """
    side: "buy" or "sell". Exactly one of quote_size (dollar amount, for
    buys) or base_size (asset quantity, for sells) must be given, per the
    Revolut X OpenAPI MarketOrderConfiguration schema.
    """
    if (quote_size is None) == (base_size is None):
        raise ValueError("place_market_order: pass exactly one of quote_size or base_size")
    market_cfg = {"quote_size": str(quote_size)} if quote_size is not None else {"base_size": str(base_size)}
    body = {
        "client_order_id": str(uuid.uuid4()),
        "symbol": f"{currency}-USD",
        "side": side,
        "order_configuration": {"market": market_cfg},
    }
    return _signed_post("/api/1.0/orders", body)


def get_order(venue_order_id):
    return _signed_get(f"/api/1.0/orders/{venue_order_id}")


def wait_for_fill(venue_order_id, attempts=8, delay=1.0):
    # Market orders on a liquid exchange fill near-instantly; this exists so
    # we log the *actual* average fill price rather than an estimate.
    # Observed live (2026-07-24): a lookup fired immediately after placement
    # can 404 -- the venue hadn't finished indexing the brand-new order yet
    # -- even though the order had genuinely already filled. That's a
    # transient condition, not proof the order doesn't exist, so a failed
    # attempt is retried the same as a non-terminal state instead of
    # aborting the whole poll (and mislabeling a real fill as "error" with
    # no price/P&L recorded) on the very first exception.
    terminal_states = {"filled", "partially_filled", "cancelled", "rejected"}
    for _ in range(attempts):
        try:
            order = get_order(venue_order_id)
        except requests.exceptions.RequestException:
            time.sleep(delay)
            continue
        data = order.get("data", order)
        state = data.get("status") or data.get("state")
        if state in terminal_states:
            return data
        time.sleep(delay)
    return None


# ---------------------------------------------------------------------------
# Limit orders -- SCHEMA VERIFIED LIVE 2026-08-08
# ---------------------------------------------------------------------------
# Verified against the real API by placing a non-marketable order (40% below
# market, ~$7 notional, post_only) and cancelling it. Confirmed:
#     order_configuration.limit = {base_size, price, post_only}
#     accepted response -> {"venue_order_id", "client_order_id", "state":"new"}
#     get_order(id) -> state "new" (rested, did NOT cross)
#     DELETE /api/1.0/orders/{id} -> 200, empty body
# The first attempt used "limit_price" and the server replied
# "Required 'price' is missing" -- the field is `price`. That error is exactly
# why this was gated behind a flag instead of shipped on a guess: the same
# mistake on a marketable order would have placed a real trade at a wrong
# price. Cost of verifying properly: $0.
#
# place_market_order() above cites the real "Revolut X OpenAPI
# MarketOrderConfiguration schema". There is NO equivalent reference for
# limit orders anywhere in this repo or in Revolut X's published docs, so
# every field name below is an educated guess modelled on the market-order
# shape and on common exchange conventions ("limit", "limit_price",
# "base_size", "post_only", "time_in_force").
#
# Why that matters more here than elsewhere: a wrong field on a READ call
# returns bad data you can notice. A wrong field on an ORDER PLACEMENT call
# can submit a real order at the wrong price, the wrong size, or silently
# fall back to a market order -- with real money. This is the same judgement
# that stopped wait_for_fill()'s partial-fill quantity from being "fixed"
# with an invented field name.
#
# Before enabling (smart_app.CONFLUENCE_REAL_LIMIT_ENTRIES), verify against
# the actual spec: the configuration key, the price/size field names, whether
# post_only is supported (it is what guarantees the 0% maker fee rather than
# accidentally crossing as a taker), and the cancel endpoint + method below.
def place_limit_order(currency, side, base_size, limit_price, post_only=True):
    """Resting limit order. post_only=True is what earns the 0% maker fee --
    it makes the venue reject rather than fill an order that would cross the
    spread, so this can never silently become a 0.09% taker fill."""
    body = {
        "client_order_id": str(uuid.uuid4()),
        "symbol": f"{currency}-USD",
        "side": side,
        "order_configuration": {
            "limit": {
                "base_size": str(base_size),
                "price": str(limit_price),
                "post_only": bool(post_only),
            }
        },
    }
    return _signed_post("/api/1.0/orders", body)


def cancel_order(venue_order_id):
    """UNVERIFIED endpoint/method. Deliberately NOT auto-retried: like
    _signed_post, a retry after the venue already actioned the request is
    not safe to assume idempotent."""
    env = _load_env()
    api_key = _get_api_key(env)
    if not api_key:
        raise RuntimeError("API_KEY / REVOLUT_X_API_KEY is not set (.env or environment)")
    private_key = _get_private_key()
    path = f"/api/1.0/orders/{venue_order_id}"
    timestamp_ms = str(int(time.time() * 1000))
    message = f"{timestamp_ms}DELETE{path}".encode()
    signature = base64.b64encode(private_key.sign(message)).decode()
    headers = {
        "X-Revx-API-Key": api_key,
        "X-Revx-Timestamp": timestamp_ms,
        "X-Revx-Signature": signature,
    }
    resp = requests.delete(f"{REVX_BASE_URL}{path}", headers=headers, timeout=15)
    resp.raise_for_status()
    return resp.json() if resp.content else {}


def fetch_order_book(currency):
    """The visible order book (50 levels a side) for <currency>-USD -- the
    same book the Revolut X app's "Order book" panel shows. Read-only;
    used by TV3's bid/ask pressure summary (2026-12-12). Returns
    {"bids": [{"p": price, "q": quantity, ...}, ...], "asks": [...]},
    best prices first."""
    resp = _signed_get(f"/api/1.0/order-book/{currency}-USD")
    return resp.get("data", {})
