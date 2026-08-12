import os
import random
import sys
import threading
import time
from datetime import datetime, timezone
from typing import Any

# Allow running as python market_maker.py from src/script/ or from project root
_script_dir = os.path.dirname(os.path.abspath(__file__))
_src_root = os.path.dirname(_script_dir)
if _src_root not in sys.path:
    sys.path.insert(0, _src_root)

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
TRADING_ENABLED = False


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

_trade_lock = threading.Lock()
_trade_in_progress = False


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
        if count >= 2:
            break

def sell_positions(bot: PolymarketBot):
    res = bot.place_multiple_limit_orders([
        {
            "token_id": bot.up_token_id,
            "side": "SELL",
            "price": 0.01,
            "size": config.COST_UP_SHARE,
        },
        {
            "token_id": bot.down_token_id,
            "side": "SELL",
            "price": 0.01,
            "size": config.COST_DOWN_SHARE,
        },
    ])
    print(f"SELL POSITIONS: {res}")
    config.UP_TRADING_ENABLED = False
    config.DOWN_TRADING_ENABLED = False
    config.TRADING_HALTED = True
    config.ROI = 0.0
    config.COST_UP_SHARE = 0.0
    config.COST_DOWN_SHARE = 0.0
    config.COST_USDC = 0.0

def ROI_calculation(bot: PolymarketBot):
    pre_roi = 0.0
    while True:
        if config.TRADING_HALTED:
            time.sleep(0.05)
            continue
        if config.COST_USDC == 0:
            time.sleep(0.05)
            continue
        config.ROI = (config.BEST_BID * config.COST_UP_SHARE + (1 - config.BEST_ASK) * config.COST_DOWN_SHARE - config.COST_USDC) / config.COST_USDC

        if round(config.ROI, 2) > config.ROI_THRESHOLD_LOW:
            if pre_roi > round(config.ROI, 2):
                sell_positions(bot)
                break

        pre_roi = round(config.ROI, 2)

        time.sleep(0.1)

def split_tokens(bot: PolymarketBot):
    bot.split_tokens(bot.current_market_id, int(100 * 10**6))




def trade(bot: PolymarketBot, crypto_price: float, observed: str) -> None:
    """Leg 1 on signal, leg 2 when Coinbase moves by ``diff`` (buy both shares)."""
    if not TRADING_ENABLED:
        return

    try:
        beat = config.PRICE_TO_BEAT_COINBASE
        diff = max(abs(crypto_price - beat) * 0.5, 5.0)
        end_ts = bot.current_market_end_timestamp or (time.time() + bot.market_interval)
        size = float(config.ORDER_SIZE)

        if observed == "UP":
            res = bot.place_limit_order(
                token_id=bot.up_token_id,
                side="BUY",
                price=0.99,
                size=size,
            )
            while time.time() < end_ts:
                if config.TRADING_HALTED:
                    break
                if config.COIN_BASE_CURRENT_PRICE <= crypto_price - diff:
                    bot.place_limit_order(
                        token_id=bot.down_token_id,
                        side="BUY",
                        price=0.99,
                        size=size,
                    )
                    config.UP_TRADING_ENABLED = True
                    break
                time.sleep(0.05)
        else:
            bot.place_limit_order(
                token_id=bot.down_token_id,
                side="BUY",
                price=0.99,
                size=size,
            )
            while time.time() < end_ts:
                if config.TRADING_HALTED:
                    break
                if config.COIN_BASE_CURRENT_PRICE >= crypto_price + diff:
                    bot.place_limit_order(
                        token_id=bot.up_token_id,
                        side="BUY",
                        price=0.99,
                        size=size,
                    )
                    config.DOWN_TRADING_ENABLED = True
                    break
                time.sleep(0.05)
    except Exception as e:
        print(f"Error in {observed} trade: {e}")

def _make_on_message(bot: PolymarketBot):
    """Build on_message callback that has access to bot so we can set config.BEST_ASK_UP / BEST_ASK_DOWN from token IDs."""

    def on_message(data: dict):

        if not isinstance(data, dict):
            return
        event_type = data.get("event_type")
        if event_type != "book":
            return

        asset_id = data.get("asset_id")
        bids = data.get("bids") or []
        asks = data.get("asks") or []

        if not asset_id or not bids or not asks:
            return

        aid = str(asset_id)
        up_id = str(bot.up_token_id)
        if aid != up_id:
            return

        try:
            best_bid = (
                float(bids[-1].get("price") or 0)
            )
            best_ask = (
                float(asks[-1].get("price") or 0)
            )
            
            if best_ask > 0.99 or best_bid < 0.01:
                return

            config.BEST_BID = best_bid
            config.BEST_ASK = best_ask

            if config.TRADING_HALTED:
                return
            if not TRADING_ENABLED:
                return
            # if round(best_ask - best_bid, 2) < config.LOW_SPREAD_THRESHOLD or round(best_ask - best_bid, 2) > config.HIGH_SPREAD_THRESHOLD:
            #     return
            # if round(best_ask - best_bid, 2) != config.HIGH_SPREAD_THRESHOLD:
            #     return
            if (round(config.COIN_BASE_CURRENT_PRICE, 1) - round(config.PREV_COIN_BASE_CURRENT_PRICE, 1)) > 0.1 and (round(config.PREV_COIN_BASE_CURRENT_PRICE, 1) - round(config.PREV_COIN_BASE_PRICE_1S, 1)) > 1 and config.UP_TRADING_ENABLED:

                if config.BEST_BID >= config.PREV_BEST_BID or config.COIN_BASE_CURRENT_PRICE <= config.PREV_MOMENTUM_PRICE:
                    observed = ""
                else:
                    observed = "UP"
                    config.UP_TRADING_ENABLED = False
                config.PREV_MOMENTUM_PRICE = config.COIN_BASE_CURRENT_PRICE
                config.PREV_BEST_ASK = config.BEST_ASK
                config.PREV_BEST_BID = config.BEST_BID + 0.01
            elif (round(config.PREV_COIN_BASE_CURRENT_PRICE, 1) - round(config.COIN_BASE_CURRENT_PRICE, 1)) > 0.1 and (round(config.PREV_COIN_BASE_PRICE_1S, 1) - round(config.PREV_COIN_BASE_CURRENT_PRICE, 1)) > 1 and config.DOWN_TRADING_ENABLED:

                if config.BEST_ASK <= config.PREV_BEST_ASK or config.COIN_BASE_CURRENT_PRICE >= config.PREV_MOMENTUM_PRICE:
                    observed = ""
                else:
                    observed = "DOWN"
                    config.DOWN_TRADING_ENABLED = False
                config.PREV_MOMENTUM_PRICE = config.COIN_BASE_CURRENT_PRICE
                config.PREV_BEST_BID = config.BEST_BID
                config.PREV_BEST_ASK = config.BEST_ASK - 0.01
            else:
                observed = ""

            if observed == "":
                return

            thread = threading.Thread(
                target=trade,
                args=(bot, round(config.COIN_BASE_CURRENT_PRICE, 1), observed),
                daemon=True,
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
    global TRADING_ENABLED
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

    _run_market_loop(bot, ws_url)


def _run_market_loop(bot: PolymarketBot, ws_url: str | None) -> None:
    global TRADING_ENABLED

    prev_token_ids = None
    prev_market_id = None
    skip_trade_first_market = True
    first_market_id = None
    TRADING_ENABLED = False

    thread = threading.Thread(target=ROI_calculation, args=(bot,), daemon=True)
    thread.start()
    while True:
        # ensure websocket is connected and subscribed to market and user market
        _ensure_websocket_and_subscribe(bot, ws_url, prev_token_ids)
        # find active market
        market = bot.find_active_market()
        current_market_id = bot.current_market_id
        if skip_trade_first_market:
            if first_market_id is None and current_market_id:
                first_market_id = current_market_id
                prev_market_id = current_market_id
                print(
                    f"Startup: observing first market only ({first_market_id}); "
                    "split and trade disabled."
                )
            elif (
                first_market_id is not None
                and current_market_id
                and current_market_id != first_market_id
            ):
                skip_trade_first_market = False
                TRADING_ENABLED = True
                prev_market_id = current_market_id
                print(
                    f"Startup complete: split and trade enabled for market "
                    f"{current_market_id}."
                )
        elif current_market_id:
            prev_market_id = current_market_id

        if TRADING_ENABLED:
            threading.Thread(target=split_tokens, args=(bot,), daemon=True).start()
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
            prev_market_id = bot.current_market_id

        if bot.current_market_start_timestamp is not None:
            last_err = None
            for attempt in range(3):
                try:
                    beat = bot.chainlink_twap_client.get_price_at_timestamp(
                        bot.current_market_start_timestamp
                    )
                    if beat is not None:
                        config.PRICE_TO_BEAT_COINBASE = float(beat)
                        last_err = None
                        break
                    last_err = "get_price_at_timestamp returned None"
                except Exception as e:
                    last_err = e
                if attempt < 2:
                    time.sleep(0.5)
            if last_err is not None:
                print(f"⚠️ Could not fetch PRICE_TO_BEAT_COINBASE after 3 attempts: {last_err}")

        config.COST_USDC = 0.0
        config.COST_UP_SHARE = 0.0
        config.COST_DOWN_SHARE = 0.0
        if TRADING_ENABLED:
            config.TRADING_HALTED = False
            config.UP_TRADING_ENABLED = True
            config.DOWN_TRADING_ENABLED = True

        config.PREV_MOMENTUM_PRICE = config.COIN_BASE_CURRENT_PRICE
        c_prev_price = round(config.COIN_BASE_CURRENT_PRICE, 1)

        while bot.current_market_end_timestamp and time.time() < bot.current_market_end_timestamp + 2:
            _ensure_websocket_and_subscribe(bot, ws_url, prev_token_ids)
            if c_prev_price != round(config.COIN_BASE_CURRENT_PRICE, 1):
                config.PREV_COIN_BASE_PRICE_1S = round(config.PREV_COIN_BASE_CURRENT_PRICE, 1)
                config.PREV_COIN_BASE_CURRENT_PRICE = config.COIN_BASE_CURRENT_PRICE
                c_prev_price = round(config.COIN_BASE_CURRENT_PRICE, 1)

            config.PREV_MOMENTUM_PRICE = config.COIN_BASE_CURRENT_PRICE
            config.PREV_BEST_ASK = config.BEST_ASK
            config.PREV_BEST_BID = config.BEST_BID
            config.DIFF = round(config.COIN_BASE_CURRENT_PRICE - config.PRICE_TO_BEAT_COINBASE, 1)
            if not config.TRADING_HALTED:
                ts = time.time()
                dt = datetime.fromtimestamp(ts, timezone.utc)
                print(f"{dt.strftime("%d/%m/%Y, %-H:%M:%S %Z")} | {round(config.COIN_BASE_CURRENT_PRICE, 1)} | | {config.DIFF} | ROI: {round(config.ROI, 2) } | UP: {round(config.BEST_ASK, 2)} | DOWN: {round(1 - config.BEST_BID, 2)} | COST_USDC: {round(config.COST_USDC, 2)} | COST_UP_SHARE: {round(config.COST_UP_SHARE, 2)} | COST_DOWN_SHARE: {round(config.COST_DOWN_SHARE, 2)}")
            
            time.sleep(1)


if __name__ == "__main__":
    main()