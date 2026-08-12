from inspect import CO_ASYNC_GENERATOR
import math
from operator import and_
import os
import random
import sys
import threading
import time
from datetime import datetime, timezone

import requests

# Allow running as python market_maker.py from src/script/ or from project root
_script_dir = os.path.dirname(os.path.abspath(__file__))
_src_root = os.path.dirname(_script_dir)
if _src_root not in sys.path:
    sys.path.insert(0, _src_root)
# Also expose the script dir so we can import the shared prediction model.
if _script_dir not in sys.path:
    sys.path.insert(0, _script_dir)

# Per-market log files live under <project_root>/logs/<slug>.log
_project_root = os.path.dirname(_src_root)
LOG_DIR = os.path.join(_project_root, "logs")
os.makedirs(LOG_DIR, exist_ok=True)

# Preserve the real stdout once so Tee never wraps another Tee on rotation.
_REAL_STDOUT = sys.stdout


class Tee:
    """Write to both the real stdout and a file."""
    def __init__(self, file):
        self._file = file
        self._stdout = _REAL_STDOUT

    def write(self, data):
        self._stdout.write(data)
        self._file.write(data)
        self._file.flush()

    def flush(self):
        self._stdout.flush()
        self._file.flush()


_current_log_file = None
_current_log_slug = None


def _sanitize_slug(slug: str) -> str:
    """Keep only filename-safe chars so a weird slug can't escape LOG_DIR."""
    safe = "".join(c if (c.isalnum() or c in "-_.") else "-" for c in (slug or "").strip())
    return safe or "unknown-market"


def switch_log_file(slug: str) -> None:
    """Rotate stdout to logs/<slug>.log for the new market.

    No-op if the slug hasn't changed. Previous file is flushed and closed.
    """
    global _current_log_file, _current_log_slug
    safe_slug = _sanitize_slug(slug)
    if safe_slug == _current_log_slug and _current_log_file is not None:
        return

    prev = _current_log_file
    path = os.path.join(LOG_DIR, f"{safe_slug}.log")
    try:
        new_file = open(path, "a", buffering=1, encoding="utf-8")
    except OSError as e:
        sys.stdout = _REAL_STDOUT
        _current_log_file = None
        _current_log_slug = None
        print(f"⚠️ Could not open log file {path}: {e}")
        return

    sys.stdout = Tee(new_file)
    _current_log_file = new_file
    _current_log_slug = safe_slug
    print(f"📝 Logging to {path}")

    if prev is not None:
        try:
            prev.flush()
            prev.close()
        except Exception:
            pass

from dotenv import load_dotenv
load_dotenv()

import config.config as config
from service.polymarket_bot import PolymarketBot

# Shared prediction model (same one used by crypto_analytics.py): one continuous
# prior lookback window (default 15m) + optional live in-progress window.
import crypto_analytics as ca

# Prior lookback in market units (3 × 5m = one continuous 15m window).
PREDICT_LOOKBACK_MARKETS = 3

# Selective-bet gates (override via .env).
MIN_FAIR_PROB = float(os.getenv("SELECTIVE_MIN_FAIR_PROB", "0.53"))
MIN_EDGE = float(os.getenv("SELECTIVE_MIN_EDGE", "0.12"))
MAX_ENTRY_PRICE = float(os.getenv("SELECTIVE_MAX_ENTRY_PRICE", "0.40"))
MIN_CONFIDENCE_PCT = float(os.getenv("SELECTIVE_MIN_CONFIDENCE", "53"))
MIN_SIGNALS_AGREE = int(os.getenv("SELECTIVE_MIN_SIGNALS", "2"))

# Per-market prediction + trade gate (shared with on_message momentum callback).
_market_pred_direction: str | None = None
_market_trade_decision: ca.TradeDecision | None = None
_market_pred_history: list | None = None
_market_skipped_static: bool = False
_traded_this_market = False
_trade_state_lock = threading.Lock()

# Min UP/DOWN token prices seen during the current market (from order book).
_min_up_token_price: float | None = None
_min_down_token_price: float | None = None
_book_extremes_lock = threading.Lock()


def _reset_book_extremes() -> None:
    global _min_up_token_price, _min_down_token_price
    with _book_extremes_lock:
        _min_up_token_price = None
        _min_down_token_price = None


def _record_up_min(ask: float) -> None:
    """Lowest UP-token ask (buy-UP price) seen this 5-minute market."""
    global _min_up_token_price
    if ask <= 0.0 or ask > 1.0:
        return
    with _book_extremes_lock:
        if _min_up_token_price is None or ask < _min_up_token_price:
            _min_up_token_price = ask


def _record_down_min(ask: float) -> None:
    """Lowest DOWN-token ask (buy-DOWN price) seen this 5-minute market."""
    global _min_down_token_price
    if ask <= 0.0 or ask > 1.0:
        return
    with _book_extremes_lock:
        if _min_down_token_price is None or ask < _min_down_token_price:
            _min_down_token_price = ask


def _log_market_book_extremes() -> None:
    with _book_extremes_lock:
        min_up = _min_up_token_price
        min_down = _min_down_token_price
    up_s = f"{min_up:.3f}" if min_up is not None else "N/A"
    down_s = f"{min_down:.3f}" if min_down is not None else "N/A"
    print(
        f"📉 5MIN MARKET MIN PRICES | MIN UP TOKEN: {up_s} | MIN DOWN TOKEN: {down_s}"
    )


def _predicted_side_price(direction: str) -> float | None:
    """Current ask to buy the predicted token (UP ask or DOWN ask)."""
    if direction == "UP":
        if 0.0 < config.BEST_ASK < 1.0:
            return config.BEST_ASK
        return None
    if direction == "DOWN":
        if 0.0 < config.BEST_BID < 1.0:
            return 1.0 - config.BEST_BID
        return None
    return None


def _evaluate_selective_setup(
    pred: ca.Prediction,
    history: list,
    *,
    beat_price: float | None = None,
    spot_price: float | None = None,
) -> ca.TradeDecision:
    """Run selective-bet gates for the current prediction."""
    mp = _predicted_side_price(pred.direction) if pred.direction else None
    return ca.evaluate_trade_setup(
        pred,
        history,
        mp,
        beat_price=beat_price,
        spot_price=spot_price,
        min_fair_prob=MIN_FAIR_PROB,
        min_edge=MIN_EDGE,
        max_entry_price=MAX_ENTRY_PRICE,
        min_confidence_pct=MIN_CONFIDENCE_PCT,
        min_signals=MIN_SIGNALS_AGREE,
    )


def _log_selective_decision(dec: ca.TradeDecision, *, phase: str = "open") -> None:
    """Log TRADE / SKIP / WAIT with reasons."""
    icon = {"TRADE": "✅", "SKIP": "⏭️", "WAIT": "⏳"}.get(dec.action, "❓")
    print(f"{icon} SELECTIVE [{phase}] | {ca.format_trade_decision(dec)}")
    if dec.signal_detail:
        print(f"   signals ({dec.signals_agree}): " + " | ".join(dec.signal_detail))
    if dec.action != "TRADE" and dec.skip_reasons:
        for reason in dec.skip_reasons:
            print(f"   · {reason}")


def _append_selective_log(
    slug: str,
    dec: ca.TradeDecision,
    *,
    traded: bool,
    real_result: str | None,
    pnl: float | None,
) -> None:
    """Append one row to logs/selective_bets.csv (best-effort)."""
    path = os.path.join(LOG_DIR, "selective_bets.csv")
    header = [
        "logged_utc", "slug", "action", "direction", "fair_prob", "market_price",
        "edge", "signals", "traded", "real_result", "pnl", "skip_reasons",
    ]
    new_file = not os.path.exists(path) or os.path.getsize(path) == 0
    try:
        import csv
        with open(path, "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            if new_file:
                w.writerow(header)
            w.writerow([
                datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                slug or "",
                dec.action,
                dec.direction or "",
                f"{dec.fair_prob:.3f}",
                "" if dec.market_price is None else f"{dec.market_price:.3f}",
                f"{dec.edge:.3f}",
                dec.signals_agree,
                int(traded),
                real_result or "",
                "" if pnl is None else f"{pnl:.2f}",
                "; ".join(dec.skip_reasons),
            ])
    except OSError as e:
        print(f"⚠️ Could not write selective log: {e}")


def _start_prediction(bot: PolymarketBot) -> int:
    """Seed the prediction model's data: the live Coinbase WS the bot already
    runs (``bot.coinbase_client``) keeps a rolling trade buffer; here we just
    REST-backfill the prior markets once so they have data immediately at
    startup. No second WebSocket is opened. Returns the market interval."""
    asset = (os.getenv("ASSET") or "BTC").strip().upper() or "BTC"
    symbol = f"{asset}-USD"
    interval = int(os.getenv("MARKET_INTERVAL_SECONDS", "300") or "300")
    try:
        session = requests.Session()
        session.headers.update({"User-Agent": "poly-mm-bot/arb-predict"})
        hist_start = (
            math.floor(time.time() / interval) * interval
            - PREDICT_LOOKBACK_MARKETS * interval
        )
        print(f"📈 Prediction model: backfilling {symbol} trades since "
              f"{datetime.fromtimestamp(hist_start, tz=timezone.utc):%H:%M:%S} UTC ...")
        backfill = ca.fetch_trades(session, symbol, hist_start)
        # Merge the REST history into the live WS buffer (dedup by trade_id).
        bot.coinbase_client.seed_trades([
            {"ts": t.ts, "price": t.price, "size": t.size, "side": t.side, "tid": t.tid}
            for t in backfill
        ])
        print(f"📈 Prediction model: seeded {len(backfill)} historical trades")
    except Exception as e:  # noqa: BLE001 — never let prediction setup kill the bot
        print(f"⚠️ Prediction model backfill failed: {e}")
    return interval


def _log_market_open_trend(bot: PolymarketBot, interval: int, beat_price: float | None = None):
    """At market open, log prediction + selective TRADE/SKIP/WAIT verdict.

    Returns (prediction, history windows) or (None, None)."""
    try:
        raw = bot.coinbase_client.get_trades()
        trades = [
            ca.Trade(ts=t["ts"], price=t["price"], size=t["size"], side=t["side"], tid=t.get("tid"))
            for t in raw
        ]
        history, _live, _ = ca.build_prior_window(
            interval, PREDICT_LOOKBACK_MARKETS, trades, [], time.time(),
        )
        pred_prev = ca.predict(history, None, trades=trades, interval=interval)
    except Exception as e:  # noqa: BLE001
        print(f"⚠️ trend error: {e}")
        return None, None

    lookback_min = PREDICT_LOOKBACK_MARKETS * interval // 60
    prior = history[0] if history else None
    if prior is not None and prior.pct_change is not None:
        prior_s = f"{prior.direction} {prior.pct_change:+.3f}%"
    else:
        prior_s = "N/A"
    print(
        f"📊 NEW MARKET TREND (prior {lookback_min}m) | STATUS: {pred_prev.direction} "
        f"| CONF: {pred_prev.confidence:.1f}% | SCORE: {pred_prev.raw_score:+.3f} "
        f"| prior: {prior_s} "
        f"| VOL: {pred_prev.vol_status} ({pred_prev.vol_score:.2f}) "
        f"| REGIME: {pred_prev.regime} (flip risk {pred_prev.flip_risk}, {pred_prev.chop_score:.2f})"
    )

    spot = config.COIN_BASE_CURRENT_PRICE if config.COIN_BASE_CURRENT_PRICE > 0 else None
    dec = _evaluate_selective_setup(
        pred_prev, history, beat_price=beat_price, spot_price=spot,
    )
    _log_selective_decision(dec, phase="open")

    if dec.action == "TRADE":
        print(f"   ⏳ Armed {dec.direction} — waiting for momentum + price <= {MAX_ENTRY_PRICE:.2f}")
    elif dec.action == "WAIT":
        print(f"   ⏳ Static gates passed — waiting for book price (need <= {MAX_ENTRY_PRICE:.2f}, edge >= {MIN_EDGE:.0%})")
    else:
        print("   ⏭️ Market skipped — static gates failed")

    return pred_prev, history


def _buy_on_prediction(direction: str) -> bool:
    """Paper-buy ORDER_SIZE shares of the predicted token at the current book.

    UP  → buy UP  at BEST_ASK.
    DOWN→ buy DOWN at (1 - BEST_BID).
    Returns True once a fill is recorded; False if the book isn't ready yet
    (so the caller can retry on the next loop)."""
    if direction == "UP":
        price = config.BEST_ASK
        if price <= 0.0 or price >= 1.0:
            return False
        fee = config.calculate_fee(config.ORDER_SIZE, config.FEE_RATE, price)
        config.COST_UP_SHARE += config.ORDER_SIZE
        config.COST_USDC += price * config.ORDER_SIZE + fee
        print(f"🟢 BUY UP (prediction) | PRICE: {price:.3f} | SIZE: {config.ORDER_SIZE} "
              f"| COST_USDC: {config.round_usdc(config.COST_USDC)}")
        return True
    if direction == "DOWN":
        price = 1.0 - config.BEST_BID
        if price <= 0.0 or price >= 1.0:
            return False
        fee = config.calculate_fee(config.ORDER_SIZE, config.FEE_RATE, price)
        config.COST_DOWN_SHARE += config.ORDER_SIZE
        config.COST_USDC += price * config.ORDER_SIZE + fee
        print(f"🔴 BUY DOWN (prediction) | PRICE: {price:.3f} | SIZE: {config.ORDER_SIZE} "
              f"| COST_USDC: {config.round_usdc(config.COST_USDC)}")
        return True
    return False


def _safe_chainlink_price(bot: PolymarketBot, ts, retries: int = 8, delay: float = 2.0):
    """Fetch a Chainlink TWAP-30 price, tolerating transient errors.

    The report for a just-passed timestamp (e.g. the market end) is often not in
    the DB yet and the API returns 404; that previously raised and crashed the
    whole bot. Here we retry a few times and return None if it never appears, so
    the caller can skip settlement for this market instead of dying."""
    for attempt in range(max(retries, 1)):
        try:
            px = bot.chainlink_twap_client.get_price_at_timestamp(ts)
            if px and float(px) > 0:
                return float(px)
        except Exception as e:  # noqa: BLE001 — never let settlement kill the bot
            if attempt == 0:
                print(f"⚠️ chainlink price fetch failed (ts={ts}): {e} — retrying...")
        if attempt < retries - 1:
            time.sleep(delay)
    return None


def _check_private_key(key: str | None) -> str:
    """Validate PRIVATE_KEY is set and is 64 hex chars (with optional 0x prefix)."""
    if not key or not key.strip():
        raise SystemExit(
            "PRIVATE_KEY is missing or empty. Set it in .env to your wallet private key (64 hex chars, with or without 0x)."
        )
    raw = key.strip().removeprefix("0x").strip()
    if len(raw) != 64 or not all(c in "0123456789abcdefABCDEF" for c in raw):
        raise SystemExit(
            "PRIVATE_KEY must be 64 hexadecimal characters (with or without 0x). "
            "Remove any spaces, newlines, or non-hex characters from .env."
        )
    return key.strip()

def redeem_positions(bot: PolymarketBot, market_id: str, token_ids: list[int]):
    count = 0
    while True:
        time.sleep(30)
        bot.redeem_positions(market_id, token_ids)
        count += 1
        if count > 3:
            break

def trade(bot: PolymarketBot, crypto_price: float, observed: str):
    # if config.TRADING_HALTED:
    #     return

    diff = max(abs(crypto_price - config.PRICE_TO_BEAT_COINBASE ) * 0.5, 5.0)
    end_ts = bot.current_market_end_timestamp or (time.time() + bot.market_interval)
    time.sleep(random.uniform(0.2, 0.8))
    if config.TRADING_HALTED:
        return
    if observed == "UP":
        price  = config.BEST_ASK
        fee = config.calculate_fee(config.ORDER_SIZE, config.FEE_RATE, price)
        config.COST_UP_SHARE += config.ORDER_SIZE
        config.COST_USDC += (price * config.ORDER_SIZE) + fee
        print(f"BUY UP | PRICE: {price} | SIZE: {config.ORDER_SIZE}")
        config.UP_TRADING_ENABLED = False
        # while True:
        #     if config.TRADING_HALTED:
        #         break
        #     if time.time() >= end_ts:
        #         break;
        #     if config.UP_TRADING_ENABLED:
        #         break;
        #     # if max(price * 0.5, 0.02) >= config.BEST_BID:
        #     #     config.COST_DOWN_SHARE += config.ORDER_SIZE
        #     #     config.COST_USDC += (1 - config.BEST_BID) * config.ORDER_SIZE
        #     #     print(f"BUY DOWN | PRICE: {1 - config.BEST_BID} | SIZE: {config.ORDER_SIZE}")
        #     #     break;
        #     if config.COIN_BASE_CURRENT_PRICE <= crypto_price - diff:
        #         random_time_delay = random.uniform(0.2, 0.8)
        #         time.sleep(random_time_delay)
        #         fee = config.calculate_fee(config.ORDER_SIZE, config.FEE_RATE, 1 - config.BEST_BID)
        #         config.COST_DOWN_SHARE += config.ORDER_SIZE
        #         config.COST_USDC += (1 - config.BEST_BID) * config.ORDER_SIZE + fee
        #         print(f"BUY DOWN | PRICE: {1 - config.BEST_BID} | SIZE: {config.ORDER_SIZE}")
        #         config.UP_TRADING_ENABLED = True
        #         break;
        #     time.sleep(0.05)

    else:
        price  = 1 - config.BEST_BID
        fee = config.calculate_fee(config.ORDER_SIZE, config.FEE_RATE, price)
        config.COST_DOWN_SHARE += config.ORDER_SIZE
        config.COST_USDC += (price * config.ORDER_SIZE) + fee
        print(f"BUY DOWN | PRICE: {price} | SIZE: {config.ORDER_SIZE}")
        config.DOWN_TRADING_ENABLED = False
        # while True:
        #     if config.TRADING_HALTED:
        #         break
        #     if time.time() >= end_ts:
        #         break;
        #     if config.DOWN_TRADING_ENABLED:
        #         break;
        #     # if max(1 - config.BEST_ASK, 0.02) <= price * 0.5:
        #     #     config.COST_UP_SHARE += config.ORDER_SIZE
        #     #     config.COST_USDC += (config.BEST_ASK) * config.ORDER_SIZE
        #     #     print(f"BUY UP | PRICE: {config.BEST_ASK} | SIZE: {config.ORDER_SIZE}")
        #     #     break;
        #     if config.COIN_BASE_CURRENT_PRICE >= crypto_price + diff:

        #         random_time_delay = random.uniform(0.2, 0.8)
        #         time.sleep(random_time_delay)
        #         config.COST_UP_SHARE += config.ORDER_SIZE
        #         fee = config.calculate_fee(config.ORDER_SIZE, config.FEE_RATE, config.BEST_ASK)
        #         config.COST_USDC += (config.BEST_ASK) * config.ORDER_SIZE + fee
        #         print(f"BUY UP | PRICE: {config.BEST_ASK} | SIZE: {config.ORDER_SIZE}")
        #         config.DOWN_TRADING_ENABLED = True
        #         break;
        #     time.sleep(0.05)


def sell_positions() -> None:
    """Paper-sell all open UP and DOWN shares at current book prices."""
    temp_up = config.COST_UP_SHARE
    temp_down = config.COST_DOWN_SHARE
    if temp_up <= 0 and temp_down <= 0:
        return

    time.sleep(random.uniform(0.8, 1.2))
    total_proceeds = 0.0

    if temp_up > 0:
        fee_up = config.calculate_fee(temp_up, config.FEE_RATE, config.BEST_BID)
        up_proceeds = temp_up * config.BEST_BID - fee_up
        total_proceeds += up_proceeds
        config.COST_UP_SHARE = 0.0
        print(
            f"SELL POSITIONS | UP | size={temp_up} | bid={config.BEST_BID:.2f} "
            f"| proceeds={config.round_usdc(up_proceeds)}"
        )

    if temp_down > 0:
        down_price = 1 - config.BEST_ASK
        fee_down = config.calculate_fee(temp_down, config.FEE_RATE, down_price)
        down_proceeds = temp_down * down_price - fee_down
        total_proceeds += down_proceeds
        config.COST_DOWN_SHARE = 0.0
        print(
            f"SELL POSITIONS | DOWN | size={temp_down} | price={down_price:.2f} "
            f"| proceeds={config.round_usdc(down_proceeds)}"
        )
    config.COST_USDC = config.COST_USDC - total_proceeds
    # config.INITIAL_USDC = config.round_usdc(config.INITIAL_USDC + total_proceeds)
    config.UP_TRADING_ENABLED = False
    config.DOWN_TRADING_ENABLED = False
    config.TRADING_HALTED = True
    config.UP_ROI = 0.0
    config.DOWN_ROI = 0.0
    config.ROI = 0.0
    print(
        f"SELL ALL (profit take — trading halted) | up={temp_up} down={temp_down} | "
        f"total_proceeds={config.round_usdc(total_proceeds)} | "
        f"INITIAL_USDC={config.INITIAL_USDC}"
    )


def ROI_calculation():

    pre_roi = 0.0

    while True:
        if config.TRADING_HALTED:
            time.sleep(0.05)
            continue
        if config.COST_USDC == 0:
            # Must sleep here: a bare ``continue`` busy-spins and hogs the GIL,
            # starving the market WS dispatcher thread → stale BEST_BID/BEST_ASK.
            time.sleep(0.05)
            continue
        config.ROI = (config.BEST_BID * config.COST_UP_SHARE + (1 - config.BEST_ASK) * config.COST_DOWN_SHARE - config.COST_USDC) / config.COST_USDC
        # if config.COIN_BASE_CURRENT_PRICE < config.COIN_PRICE_AVG and config.COST_UP_SHARE > 0:
        #     sell_positions("UP")
        # elif config.COIN_BASE_CURRENT_PRICE > config.COIN_PRICE_AVG and config.COST_DOWN_SHARE > 0:
        #     sell_positions("DOWN")
        # if config.ROI < - config.ROI_THRESHOLD_HIGH:
        #     sell_positions()
        #     config.LOSS_COUNT += 1
        # elif config.ROI > config.ROI_THRESHOLD_MEDIUM:
        #     config.BIG_WIN_COUNT += 1
        #     sell_positions()
        if round(config.ROI, 2) > config.ROI_THRESHOLD_LOW:
            if pre_roi > round(config.ROI, 2):
                sell_positions()

        pre_roi = config.ROI
        time.sleep(0.05)


def _make_on_message(bot: PolymarketBot):
    """Build on_message callback that has access to bot so we can set config.BEST_ASK_UP / BEST_ASK_DOWN from token IDs."""

    def on_message(data: dict):
        global _market_pred_direction, _market_trade_decision, _market_skipped_static, _traded_this_market

        if not isinstance(data, dict):
            return
        event_type = data.get("event_type")
        if event_type != "book":
            return


        # if config.WIN_COUNT > 1 or config.BIG_WIN_COUNT > 0:
        #     return
        asset_id = data.get("asset_id")
        bids = data.get("bids") or []
        asks = data.get("asks") or []

        if not asset_id or not bids or not asks:
            return

        aid = str(asset_id)
        up_id = str(bot.up_token_id)
        down_id = str(bot.down_token_id)

        try:
            best_bid = float(bids[-1].get("price") or 0)
            best_ask = float(asks[-1].get("price") or 0)

            # Track min buy prices for both tokens over the full 5-minute market.
            if aid == down_id:
                _record_down_min(best_ask)
                return
            if aid != up_id:
                return

            _record_up_min(best_ask)
            
            # now = time.monotonic()
            # if now - config.LAST_PLACE_TS < config.MIN_PLACE_INTERVAL_SEC:
            #     return
            
            # if  best_bid <= 0.55 and best_ask >= 0.45:
            #     return
            if best_ask > 0.99 or best_bid < 0.01:
                return

            config.BEST_BID = best_bid
            config.BEST_ASK = best_ask

            # Skip entire market if static selective gates failed at open.
            with _trade_state_lock:
                if _market_skipped_static or _traded_this_market:
                    return
                if _market_pred_direction is None:
                    return

            # coinbase part — momentum entry trigger
            if (round(config.COIN_BASE_CURRENT_PRICE, 1) - round(config.PREV_COIN_BASE_CURRENT_PRICE, 1)) > 3 and (round(config.PREV_COIN_BASE_CURRENT_PRICE, 1) - round(config.PREV_COIN_BASE_PRICE_1S, 1)) > 5 and config.BEST_ASK < 0.5:

                if config.BEST_BID <= config.PREV_BEST_BID or config.COIN_BASE_CURRENT_PRICE <= config.PREV_MOMENTUM_PRICE:
                    observed = ""
                else:
                    observed = "UP"
                    token_id = bot.up_token_id
                    # config.DOWN_TRADING_ENABLED = False
                config.PREV_MOMENTUM_PRICE = config.COIN_BASE_CURRENT_PRICE
                config.PREV_BEST_ASK = config.BEST_ASK
                config.PREV_BEST_BID = config.BEST_BID + 0.01
            elif (round(config.PREV_COIN_BASE_CURRENT_PRICE, 1) - round(config.COIN_BASE_CURRENT_PRICE, 1)) > 3 and (round(config.PREV_COIN_BASE_PRICE_1S, 1) - round(config.PREV_COIN_BASE_CURRENT_PRICE, 1)) > 5 and config.BEST_BID > 0.5:
                # observed = "DOWN"
                # token_id = bot.down_token_id
                # price = 1 - config.BEST_BID
                if config.BEST_ASK >= config.PREV_BEST_ASK or config.COIN_BASE_CURRENT_PRICE >= config.PREV_MOMENTUM_PRICE:
                    observed = ""
                else:
                    observed = "DOWN"
                    token_id = bot.down_token_id
                    # config.UP_TRADING_ENABLED = False
                config.PREV_MOMENTUM_PRICE = config.COIN_BASE_CURRENT_PRICE
                config.PREV_BEST_BID = config.BEST_BID
                config.PREV_BEST_ASK = config.BEST_ASK - 0.01
            else:
                observed = ""
            if observed == "":
                return

            # Selective gates: momentum must match prediction; entry price + edge must pass.
            with _trade_state_lock:
                if _market_skipped_static:
                    return
                if _traded_this_market:
                    return
                if _market_pred_direction is None:
                    return
                if observed != _market_pred_direction:
                    return

            entry_price = _predicted_side_price(observed)
            if entry_price is None:
                return
            if entry_price > MAX_ENTRY_PRICE:
                return

            # Re-evaluate edge with live book at momentum trigger.
            with _trade_state_lock:
                dec = _market_trade_decision
            fair = dec.fair_prob if dec is not None else MIN_FAIR_PROB
            live_edge = fair - entry_price
            if live_edge < MIN_EDGE:
                return

            with _trade_state_lock:
                _traded_this_market = True

            dt = datetime.now(timezone.utc)
            print(
                f" {dt.strftime('%d/%m/%Y, %-H:%M:%S %Z')} | C: {round(config.COIN_BASE_CURRENT_PRICE, 1)} "
                f"| AVG: {round(config.COIN_PRICE_AVG, 1)} | UP: {round(config.BEST_ASK, 2)} "
                f"| DOWN: {round(1 - config.BEST_BID, 2)} ---------------- "
                f"SIGNAL: {observed} (selective TRADE @ {entry_price:.2f}, edge {live_edge * 100:.1f}¢)"
            )

            thread = threading.Thread(
                target=trade, args=(bot, round(config.COIN_BASE_CURRENT_PRICE, 1), observed)
            )
            thread.start()
        except Exception as e:
            print(f"Error in on_message: {e}")
            best_bid = 0.0
            best_ask = 0.0

    return on_message

def on_connect():
    print("Connected to WebSocket")

def on_connect_user():
    print("Connected to User WebSocket (order/trade updates)")

def on_disconnect(code: int, msg: str):
    print(f"Disconnected from WebSocket: {code} {msg}")

def on_disconnect_user(code: int, msg: str):
    print(f"Disconnected from User WebSocket: {code} {msg}")

def on_error(error: str):
    print(f"Error: {error}")

def on_error_user(error):
    print(f"User WebSocket error: {error}")


def _make_on_message_user(bot: PolymarketBot):
    """Build user WS callback: detect leg-1 fill → place opposite leg-2."""
    
    def on_message_user(data: dict):
        event_type = data.get("event_type")
        status = data.get("status")
        maker_address = data.get("maker_address")
        if (
            str(event_type).upper() != "TRADE" 
            or str(status).upper() != "MATCHED"
            or str(maker_address).upper() != (os.getenv("FUNDER") or "").upper()
        ):
            return

        price = float(data.get("price"))
        size = float(data.get("size"))
        token_id = data.get("asset_id")
        if token_id == bot.up_token_id:
            config.COST_UP_SHARE += size
            config.COST_USDC += price * size + config.calculate_fee(size, config.FEE_RATE, price)
            print(f"UP TRADE: {price} | SIZE: {size} | COST_USDC: {config.COST_USDC}")
        else:
            config.COST_DOWN_SHARE += size
            config.COST_USDC += price * size + config.calculate_fee(size, config.FEE_RATE, price)
            print(f"DOWN TRADE: {price} | SIZE: {size} | COST_USDC: {config.COST_USDC}")
        # # if not config.ORDER_ID_1:
        # #     return
        # # print("ORDER ID 1: ", config.ORDER_ID_1)
        # for maker in data.get("maker_orders", []):
        #     order_id = maker.get("order_id", "")
        #     if order_id != config.ORDER_ID_1:
        #         continue

        #     filled_amount = int(float(maker.get("matched_amount", "0")))
        #     filled_price = maker.get("price", "0")
        #     print(f"LEG 1 FILLED: {order_id} | {filled_amount} @ {filled_price}")

        #     # thread = threading.Thread(target=_place_leg2, args=(bot, config.LEG2_TOKEN_ID, config.LEG2_PRICE, config.LEG_SIZE))
        #     # thread.start()
        #     config.ORDER_ID_1 = ""
        #     config.LEG1_TOKEN_ID = ""
        #     return

    return on_message_user


def _ensure_websocket_and_subscribe(
    bot: PolymarketBot,
    ws_url: str | None,
    token_ids: dict[str, str] | None,
) -> bool:
    """
    If the WebSocket dropped, reconnect and resubscribe to the current market.
    After a new connection, use subscribe_to_market (full subscribe), not update.
    """
    if bot.is_websocket_connected():
        return True
    print("⚠️ WebSocket disconnected — reconnecting...")
    if not bot.reconnect_websocket(ws_url=ws_url, debug=False):
        print("❌ WebSocket reconnect failed; will retry on next loop")
        return False
    if token_ids:
        if bot.subscribe_to_market([token_ids["up_token_id"], token_ids["down_token_id"]]):
            print("✅ Resubscribed to market after reconnect")
        else:
            print("❌ Resubscribe after reconnect failed; will retry on next loop")
            return False
    return True




def main():
 
    try:
        print(f"\n--- {datetime.now(timezone.utc).isoformat()} ---")
        _main_impl()
    finally:
        print("Exiting...")


def _main_impl():
    global _market_pred_direction, _market_trade_decision, _market_pred_history
    global _market_skipped_static, _traded_this_market
    private_key = _check_private_key(os.getenv("PRIVATE_KEY"))
    bot = PolymarketBot(
        private_key=private_key,
        market_interval=os.getenv("MARKET_INTERVAL_SECONDS"),
        funder=os.getenv("FUNDER"),
        relayer_url=os.getenv("RELAYER_URL"),
    )
       
    bot.set_websocket_callbacks(
        on_message=_make_on_message(bot),
        on_connect=on_connect,
        on_disconnect=on_disconnect,
        on_error=on_error,
        on_message_user=_make_on_message_user(bot),
        on_connect_user=on_connect_user,
        on_disconnect_user=on_disconnect_user,
        on_error_user=on_error_user,
    )
    ws_url = os.getenv("CLOB_WS_URL")

    bot.find_active_market()

    if not bot.connect_websocket(ws_url=ws_url, debug=False):
        print("❌ Initial WebSocket connect failed")

    # Seed the prediction model (reuses the bot's existing Coinbase WS buffer).
    pred_interval = _start_prediction(bot)
    print(
        f"🎯 Selective bet gates | min fair {MIN_FAIR_PROB:.0%} | min edge {MIN_EDGE:.0%} "
        f"| max entry {MAX_ENTRY_PRICE:.2f} | min conf {MIN_CONFIDENCE_PCT:.0f}% "
        f"| min signals {MIN_SIGNALS_AGREE}"
    )

    prev_token_ids = None
    prev_market_id = None
    new_market_id = None
    # thread = threading.Thread(target=ROI_calculation, args=())
    # thread.start()

    while True:
        # ensure websocket is connected and subscribed to market and user market
        _ensure_websocket_and_subscribe(bot, ws_url, prev_token_ids)
        # find active market
        market = bot.find_active_market()
        # rotate stdout to per-market log file: logs/<slug>.log
        slug = None
        if isinstance(market, dict):
            slug = market.get("slug")
            if not slug:
                markets = market.get("markets") or []
                if markets:
                    slug = markets[0].get("slug")
        if not slug and bot.current_market_start_timestamp is not None:
            try:
                slug = bot.generate_slug(int(float(bot.current_market_start_timestamp)))
            except Exception:
                slug = None
        if slug:
            switch_log_file(slug)
        # print market start timestamp
        if bot.current_market_start_timestamp is not None:
            try:
                ts_val = int(float(bot.current_market_start_timestamp))
                iso = datetime.fromtimestamp(ts_val, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
                print(f"market_start={ts_val} ({iso})")
            except (TypeError, ValueError, OSError):
                print(f"market_start={bot.current_market_start_timestamp}")
        # set initial config
        
        # config.PRICE_TO_BEAT_BINANCE = bot.binance_client.get_price_at_timestamp(bot.current_market_start_timestamp)
        beat_price = _safe_chainlink_price(bot, bot.current_market_start_timestamp, retries=3, delay=1.0)
        print(f"BEAT PRICE: {beat_price}")    
        if beat_price is not None:
            config.PRICE_TO_BEAT_COINBASE = beat_price
        config.COST_USDC = 0.0
        config.COST_UP_SHARE = 0.0
        config.COST_DOWN_SHARE = 0.0
        config.WIN_COUNT = 0
        config.LOSS_COUNT = 0
        config.TRADING_HALTED = False
        config.UP_TRADING_ENABLED = True
        config.DOWN_TRADING_ENABLED = True
        # Clear the order book so a stale price from the previous market can't
        # be used for this market's prediction display or verdict buy. The buy
        # waits until the new market's first book frame refreshes these.
        config.BEST_ASK = 0.0
        config.BEST_BID = 0.0
        _reset_book_extremes()
        # get token ids
        token_ids = bot.get_token_ids(market)
        # if token ids are found and market is active
        if token_ids and market:

        # unsubscribe from old market and user market1
            if prev_token_ids is not None:
                bot.unsubscribe_from_market([prev_token_ids["up_token_id"], prev_token_ids["down_token_id"]])
            if prev_market_id is not None:
                bot.unsubscribe_from_user_markets([prev_market_id])
        # subscribe to new market and user market
            if prev_token_ids is None:
                # First market: use initial subscribe
                if bot.subscribe_to_market([token_ids["up_token_id"], token_ids["down_token_id"]]):
                    print("✅ Subscribed to market")
                else:
                    print("❌ Failed to subscribe to market")
            else:
                # Next market: use dynamic subscribe (operation: subscribe)
                if bot.subscribe_to_market_update([token_ids["up_token_id"], token_ids["down_token_id"]]):
                    print("✅ Subscribed to next market")
                else:
                    print("❌ Failed to subscribe to next market")    
            if bot.subscribe_to_user_markets(bot.current_market_id):
                print("✅ Subscribed to user market")
            else:
                print("❌ Failed to subscribe to user market")
            prev_token_ids = token_ids
        
        # wait for market to end
        
        c_prev_price = round(config.COIN_BASE_CURRENT_PRICE, 1)
        # b_prev_price = round(config.BINANCE_CURRENT_PRICE, 1)
        config.PREV_MOMENTUM_PRICE = config.COIN_BASE_CURRENT_PRICE
        # Per-market prediction state (reset each market): selective gates at open.
        market_pred, market_history = _log_market_open_trend(
            bot, pred_interval, beat_price=beat_price,
        )
        last_pred = market_pred
        initial_dec = None
        if market_pred is not None and market_history is not None:
            spot = config.COIN_BASE_CURRENT_PRICE if config.COIN_BASE_CURRENT_PRICE > 0 else None
            initial_dec = _evaluate_selective_setup(
                market_pred, market_history, beat_price=beat_price, spot_price=spot,
            )
        with _trade_state_lock:
            _market_pred_direction = market_pred.direction if market_pred else None
            _market_pred_history = market_history
            _market_trade_decision = initial_dec
            _market_skipped_static = (
                initial_dec is not None and initial_dec.action == "SKIP"
            )
            _traded_this_market = False
        last_dec_logged = initial_dec.action if initial_dec else "N/A"
        # thread = threading.Thread(target=hedge, args=(bot,))
        # thread.start()
        while bot.current_market_end_timestamp and time.time() <= bot.current_market_end_timestamp:
            _ensure_websocket_and_subscribe(bot, ws_url, prev_token_ids)
            # Re-evaluate price gates once book is live (WAIT -> log when ready).
            with _trade_state_lock:
                skipped_static = _market_skipped_static
                already_traded = _traded_this_market
            if (
                market_pred is not None
                and market_history is not None
                and not skipped_static
                and not already_traded
                and config.BEST_ASK > 0.0
                and config.BEST_BID > 0.0
            ):
                spot = config.COIN_BASE_CURRENT_PRICE if config.COIN_BASE_CURRENT_PRICE > 0 else None
                live_dec = _evaluate_selective_setup(
                    market_pred, market_history, beat_price=beat_price, spot_price=spot,
                )
                with _trade_state_lock:
                    _market_trade_decision = live_dec
                if live_dec.action != last_dec_logged and live_dec.action in ("TRADE", "SKIP"):
                    _log_selective_decision(live_dec, phase="book")
                    last_dec_logged = live_dec.action
                    if live_dec.action == "SKIP" and not _traded_this_market:
                        with _trade_state_lock:
                            _market_skipped_static = True
            # if b_prev_price != round(config.BINANCE_CURRENT_PRICE, 1):
            #     config.PREV_BINANCE_PRICE_1S = round(config.PREV_BINANCE_CURRENT_PRICE, 1)
            #     config.PREV_BINANCE_CURRENT_PRICE = round(config.BINANCE_CURRENT_PRICE, 1)
            #     b_prev_price = round(config.BINANCE_CURRENT_PRICE, 1)   
            # if time.time() >= bot.current_market_end_timestamp:
            #     sell_positions()
            #     break
            if c_prev_price != round(config.COIN_BASE_CURRENT_PRICE, 1):
                config.PREV_COIN_BASE_PRICE_1S = config.PREV_COIN_BASE_CURRENT_PRICE
                config.PREV_COIN_BASE_CURRENT_PRICE = config.COIN_BASE_CURRENT_PRICE
                c_prev_price = round(config.COIN_BASE_CURRENT_PRICE, 1)
            config.PREV_MOMENTUM_PRICE = config.COIN_BASE_CURRENT_PRICE
            config.PREV_BEST_ASK = config.BEST_ASK
            config.PREV_BEST_BID = config.BEST_BID
            if config.BEST_ASK > 0.0:
                _record_up_min(config.BEST_ASK)
            if config.BEST_BID > 0.0:
                _record_down_min(1.0 - config.BEST_BID)
            config.DIFF = round(config.COIN_BASE_CURRENT_PRICE, 1) - round(config.PRICE_TO_BEAT_COINBASE, 1)
            config.COIN_PRICE_AVG = config.record_coin_price_sample(config.COIN_BASE_CURRENT_PRICE)
            if config.COIN_PRICE_AVG == None:
                config.COIN_PRICE_AVG = 0.0
            time.sleep(1)
            ts = time.time()
            dt = datetime.fromtimestamp(ts, timezone.utc)
            # print(f"{dt.strftime("%d/%m/%Y, %-H:%M:%S %Z")} | C: {round(config.COIN_BASE_CURRENT_PRICE, 1)}| {round(config.CURRENT_PRICE, 1)} | DIFF: {round(config.DIFF, 1)} | ROI: {round(config.ROI, 2)} | UP: {round(config.BEST_ASK, 2)} | DOWN: {round(1 - config.BEST_BID, 2)} | COST_USDC: {config.COST_USDC} | COST_UP_SHARE: {config.COST_UP_SHARE} | COST_DOWN_SHARE: {config.COST_DOWN_SHARE}")
        _log_market_book_extremes()
        config.PRICE_TO_BEAT = _safe_chainlink_price(bot, bot.current_market_start_timestamp, retries=4, delay=1.5)
        end_price = _safe_chainlink_price(bot, bot.current_market_end_timestamp, retries=8, delay=2.0)
        print(f"END PRICE: {end_price}")
        print(f"PRICE TO BEAT: {config.PRICE_TO_BEAT}")

        if end_price is None or config.PRICE_TO_BEAT is None:
            # Chainlink report never showed up for this window; skip settlement
            # for this market rather than crashing. We'll settle the next one.
            print(
                "⚠️ SETTLEMENT SKIPPED | Chainlink report unavailable for this market "
                f"(beat={config.PRICE_TO_BEAT}, end={end_price}). No PnL applied."
            )
        else:
            if end_price > config.PRICE_TO_BEAT:
                real_result = "UP"
                pnl = config.COST_UP_SHARE - config.COST_USDC
                print(f"UP WON | PNL = {pnl} ")
            else:
                real_result = "DOWN"
                pnl = config.COST_DOWN_SHARE - config.COST_USDC
                print(f"DOWN WON | PNL = {pnl} ")
            config.INITIAL_USDC = config.round_usdc(config.INITIAL_USDC + pnl)
            print(f"USD CASH BALANCE: {config.INITIAL_USDC}")

            # Result of the side we actually bought (selective TRADE + momentum).
            with _trade_state_lock:
                traded_this_market = _traded_this_market
                final_dec = _market_trade_decision
            traded_side = market_pred.direction if (market_pred is not None and traded_this_market) else None
            if traded_side is not None:
                won = "WIN ✓" if traded_side == real_result else "LOSS ✗"
                print(
                    f"💰 TRADE RESULT | BOUGHT: {traded_side} | REAL: {real_result} | {won} "
                    f"| PNL: {config.round_usdc(pnl)} | BALANCE: {config.INITIAL_USDC}"
                )
            elif final_dec is not None and final_dec.action == "SKIP":
                print(
                    f"⏭️ TRADE RESULT | SKIPPED | predicted {final_dec.direction} "
                    f"| REAL: {real_result} | "
                    f"{'would WIN ✓' if final_dec.direction == real_result else 'would LOSE ✗'}"
                )
            else:
                print(
                    "⏭️ TRADE RESULT | SKIPPED | no qualifying entry "
                    f"(momentum/price/edge) | REAL: {real_result}"
                )

            if final_dec is not None:
                _append_selective_log(
                    slug or "",
                    final_dec,
                    traded=traded_this_market,
                    real_result=real_result,
                    pnl=pnl if traded_this_market else None,
                )

            # Compare the market-open prediction against the real (chainlink) result.
            if last_pred is not None:
                verdict = "CORRECT ✓" if last_pred.direction == real_result else "WRONG ✗"
                print(
                    f"🔮 MODEL vs REAL | PREDICTED: {last_pred.direction} "
                    f"({last_pred.confidence:.1f}%) | REAL: {real_result} | {verdict}"
                )
            else:
                print("🔮 MODEL vs REAL | no prediction was available this market")
            
        # get end price and calculate loss count



if __name__ == "__main__":
    main()