from inspect import CO_ASYNC_GENERATOR
import math
from operator import and_
import os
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

def trade(bot: PolymarketBot, token_id: str, size: float, price: float, observed: str):
    res = bot.place_limit_order(token_id, "BUY", price, size)
    if not res:
        return
    bought_price = float(res["makingAmount"]) / float(res["takingAmount"])
    price_opposite = max(1 - bought_price - 0.2, 0.01)
    print(f"Bought {observed} | PRICE: {bought_price} | SIZE: {size}")
    if observed == "UP":
        res_opposite = bot.place_limit_order(bot.down_token_id, "BUY", price_opposite, size)
        print(f"PUSH DOWN | PRICE: {price_opposite} | SIZE: {size}")
    elif observed == "DOWN":
        res_opposite = bot.place_limit_order(bot.up_token_id, "BUY", price_opposite, size)
        print(f"PUSH UP | PRICE: {price_opposite} | SIZE: {size}")

    if not res_opposite:
        # The hedge leg failed to place; nothing to monitor for cancellation.
        return
    opposite_order_id = res_opposite["orderID"]

    # Hard upper bound on how long this trade thread is allowed to live.
    # Even if none of the directional exit conditions trigger, the thread
    # MUST die at round-end so we never accumulate zombie threads across
    # markets. Falls back to "now + market_interval" if the bot hasn't
    # populated the timestamp yet (defensive).
    end_ts = bot.current_market_end_timestamp or (time.time() + bot.market_interval)

    while True:
        # 1. Hard exit when the round ends (or the bot is shutting down).
        if time.time() >= end_ts:
            break

        # 2. Directional exits.
        if observed == "UP":
            if config.BEST_BID - bought_price >= 0.2:
                break
            if  bought_price - config.BEST_BID >= 0.2:
                res = bot.place_limit_order(bot.down_token_id, "BUY", 0.99, size)
                if res:
                    print(f"CANCEL Original {opposite_order_id} DOWN | PRICE: {price_opposite} | SIZE: {size} and Bought DOWN {res["orderID"]}")
                    bot.cancel_order(opposite_order_id)
                    break
            # if config.OBSERVED != "UP":
            #     res = bot.place_limit_order(bot.down_token_id, "BUY", 0.99, size)
            #     if res:
            #         print(f"CANCEL Original {opposite_order_id} DOWN | PRICE: {price_opposite} | SIZE: {size} and Bought DOWN {res["orderID"]}")
            #         bot.cancel_order(opposite_order_id)
            #         break
            #     break
        elif observed == "DOWN":
            if 1 - config.BEST_ASK - bought_price >= 0.2:
                break
            if bought_price + config.BEST_ASK >= 1.2:
                res = bot.place_limit_order(bot.up_token_id, "BUY", 0.99, size)
                if res:
                    print(f"CANCEL Original {opposite_order_id} UP | PRICE: {price_opposite} | SIZE: {size} and Bought UP {res["orderID"]}")
                    bot.cancel_order(opposite_order_id)
                    break   
            # if config.OBSERVED != "DOWN":
            #     res = bot.place_limit_order(bot.up_token_id, "BUY", 0.99, size)
            #     if res:
            #         print(f"CANCEL Original {opposite_order_id} UP | PRICE: {price_opposite} | SIZE: {size} and Bought UP {res["orderID"]}")
            #         bot.cancel_order(opposite_order_id)
            #         break
            #     break

        # 3. Yield the GIL. With the WebSocket worker on a separate process
        # this is no longer strictly required for connection stability, but
        # it keeps each thread's CPU usage near zero when conditions aren't
        # met and lets many threads coexist cheaply.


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
        up_id = str(getattr(bot, "up_token_id", ""))
        if aid != up_id:
            return

        try:
            best_bid = (
                float(bids[-1].get("price") or 0)
            )
            best_ask = (
                float(asks[-1].get("price") or 0)
            )
            
            if best_ask >= 0.99 or best_bid <= 0.01:
                return

            config.BEST_BID = best_bid
            config.BEST_ASK = best_ask

            # if round(best_ask - best_bid, 2) < config.LOW_SPREAD_THRESHOLD or round(best_ask - best_bid, 2) > config.HIGH_SPREAD_THRESHOLD:
            #     return
            # if round(best_ask - best_bid, 2) != config.HIGH_SPREAD_THRESHOLD:
            #     return
            base_size = config.ORDER_SIZE
            if (round(config.COIN_BASE_CURRENT_PRICE, 1) - round(config.PREV_COIN_BASE_CURRENT_PRICE, 1)) > 0 and (round(config.PREV_COIN_BASE_CURRENT_PRICE, 1) - round(config.PREV_COIN_BASE_PRICE_1S, 1)) > 3:
            # if round(config.COIN_BASE_CURRENT_PRICE, 1) - round(config.PREV_COIN_BASE_CURRENT_PRICE, 1) > 0:

                if config.BEST_BID <= config.PREV_BEST_BID or config.COIN_BASE_CURRENT_PRICE <= config.PREV_MOMENTUM_PRICE:
                    observed = ""
                else:
                    observed = "UP"
                    token_id = bot.up_token_id
                    price = config.BEST_ASK
                config.PREV_MOMENTUM_PRICE = config.COIN_BASE_CURRENT_PRICE
                config.PREV_BEST_ASK = config.BEST_ASK
                config.PREV_BEST_BID = config.BEST_BID
            elif (round(config.PREV_COIN_BASE_CURRENT_PRICE, 1) - round(config.COIN_BASE_CURRENT_PRICE, 1)) > 0 and (round(config.PREV_COIN_BASE_PRICE_1S, 1) - round(config.PREV_COIN_BASE_CURRENT_PRICE, 1)) > 3:
            # elif round(config.PREV_COIN_BASE_CURRENT_PRICE, 1) - round(config.COIN_BASE_CURRENT_PRICE, 1) > 0:
                # observed = "DOWN"
                # token_id = bot.down_token_id
                # price = 1 - config.BEST_BID
                if config.BEST_BID >= config.PREV_BEST_BID or config.COIN_BASE_CURRENT_PRICE >= config.PREV_MOMENTUM_PRICE:
                    observed = ""
                else:
                    observed = "DOWN"
                    token_id = bot.down_token_id
                    price = 1 - config.BEST_BID
                config.PREV_MOMENTUM_PRICE = config.COIN_BASE_CURRENT_PRICE
                config.PREV_BEST_BID = config.BEST_BID
                config.PREV_BEST_ASK = config.BEST_ASK
            else:
                observed = ""

            if observed == "":
                return

            config.OBSERVED = observed
            price = 0.99
            print(f" {round(config.COIN_BASE_CURRENT_PRICE, 1)} | UP: {round(config.BEST_ASK, 2)} | DOWN: {round(1 - config.BEST_BID, 2)} ---------------- SIGNAL: {observed}")
            thread = threading.Thread(target=trade, args=(bot, token_id, base_size, price, observed))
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
        # print(f"EVENT TYPE: {event_type}")
        # print(f"DATA: {data}")
        # if str(event_type).upper() != "TRADE":
        #     return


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

    prev_token_ids = None
    prev_market_id = None
    new_market_id = None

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
        config.PRICE_TO_BEAT = bot.chainlink_client.get_price_at_timestamp(bot.current_market_start_timestamp)
        # config.PRICE_TO_BEAT_BINANCE = bot.binance_client.get_price_at_timestamp(bot.current_market_start_timestamp)
        config.PREV_MOMENTUM_PRICE = config.COIN_BASE_CURRENT_PRICE
        # get token ids
        token_ids = bot.get_token_ids(market)
        # if token ids are found and market is active
        if token_ids and market:

        # unsubscribe from old market and user market1
            if prev_token_ids is not None:
                bot.unsubscribe_from_market([prev_token_ids["up_token_id"], prev_token_ids["down_token_id"]])
            # if prev_market_id is not None:
            #     bot.unsubscribe_from_user_markets([prev_market_id])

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
            # if bot.subscribe_to_user_markets(bot.current_market_id):
            #     print("✅ Subscribed to user market")
            # else:
            #     print("❌ Failed to subscribe to user market")
            prev_token_ids = token_ids
        
        # if prev_market_id:
        #     thread = threading.Thread(target=redeem_positions, args=(bot,prev_market_id))
        #     thread.start()  
        prev_market_id = new_market_id
        # wait for market to end
        
        c_prev_price = round(config.COIN_BASE_CURRENT_PRICE, 1)
        while bot.current_market_end_timestamp and time.time() < bot.current_market_end_timestamp + 2:
            _ensure_websocket_and_subscribe(bot, ws_url, prev_token_ids)
            # Shift the rolling window only when BTC actually moves to a new
            # 0.1-rounded price. Order matters: save the OLD prev into
            # PREV_COIN_BASE_PRICE_1S BEFORE overwriting prev with the new
            # current. Without this, PREV_COIN_BASE_PRICE_1S stays at its
            # default 0.0 and the DOWN momentum gate (prev_1s - prev > 0)
            # becomes "0 - 75000 > 0" — always false, so DOWN never fires.
            if c_prev_price != round(config.COIN_BASE_CURRENT_PRICE, 1):
                config.PREV_COIN_BASE_PRICE_1S = config.PREV_COIN_BASE_CURRENT_PRICE
                config.PREV_COIN_BASE_CURRENT_PRICE = config.COIN_BASE_CURRENT_PRICE
                c_prev_price = round(config.COIN_BASE_CURRENT_PRICE, 1)

            config.PREV_MOMENTUM_PRICE = config.COIN_BASE_CURRENT_PRICE
            config.PREV_BEST_ASK = config.BEST_ASK
            config.PREV_BEST_BID = config.BEST_BID

            time.sleep(1)
            ts = time.time()
            dt = datetime.fromtimestamp(ts, timezone.utc)
            print(f"{dt.strftime("%d/%m/%Y, %-H:%M:%S %Z")} | {round(config.COIN_BASE_CURRENT_PRICE, 1)} | UP: {round(config.BEST_ASK, 2)} | DOWN: {round(1 - config.BEST_BID, 2)}")

        end_price = bot.chainlink_client.get_price_at_timestamp(bot.current_market_end_timestamp)
        print(f"END PRICE: {end_price}")
        print(f"PRICE TO BEAT: {config.PRICE_TO_BEAT}")
        if end_price > config.PRICE_TO_BEAT:
            print(f"UP WON")
        else:
            print(f"DOWN WON")

if __name__ == "__main__":
    main()