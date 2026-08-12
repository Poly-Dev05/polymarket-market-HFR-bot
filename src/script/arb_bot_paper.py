from inspect import CO_ASYNC_GENERATOR
import json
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

# Per-market log files live under <project_root>/logs/<slug>.log
_project_root = os.path.dirname(_src_root)
LOG_DIR = os.path.join(_project_root, "logs")
CHAINLINK_LOG_DIR = os.path.join(LOG_DIR, "chainlink")
os.makedirs(LOG_DIR, exist_ok=True)
os.makedirs(CHAINLINK_LOG_DIR, exist_ok=True)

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


def _save_chainlink_market_log(slug: str | None, record: dict) -> str | None:
    """Write beat + final-30s benchmark samples + end TWAP to logs/chainlink/."""
    safe_slug = _sanitize_slug(slug or record.get("slug") or "unknown-market")
    record = {**record, "slug": safe_slug}
    path = os.path.join(CHAINLINK_LOG_DIR, f"{safe_slug}.json")
    try:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(record, f, indent=2)
            f.write("\n")
    except OSError as e:
        print(f"⚠️ Could not write chainlink log {path}: {e}")
        return None
    summary_path = os.path.join(CHAINLINK_LOG_DIR, "summary.jsonl")
    try:
        with open(summary_path, "a", encoding="utf-8") as f:
            f.write(json.dumps(record, separators=(",", ":")) + "\n")
    except OSError as e:
        print(f"⚠️ Could not append chainlink summary {summary_path}: {e}")
    print(f"📊 Chainlink log saved: {path}")
    return path


# The end TWAP is the arithmetic mean of the per-second benchmark prices over
# the final TWAP_WINDOW_SECONDS. Once N samples are known, N/30 of the result is
# already fixed; the rest is estimated by holding the current benchmark flat.
TWAP_WINDOW_SECONDS = 30
PREDICT_AT_SECONDS_LEFT = 5
# Calls closer than this to the beat price sit inside the estimator's noise band.
MIN_PREDICT_MARGIN = 1.0
# A benchmark this old means the Chainlink stream stalled; the estimate is unusable.
MAX_BENCHMARK_AGE_MS = 3000.0

_pred_total = 0
_pred_correct = 0
_pred_abs_err_sum = 0.0


def _predict_end_twap(prices: list[float], current: float) -> float | None:
    """Estimate the final TWAP from the benchmark samples seen so far.

    Unknown seconds are filled with ``current`` (flat-hold assumption).
    """
    if not prices:
        return None
    if len(prices) >= TWAP_WINDOW_SECONDS:
        window = prices[-TWAP_WINDOW_SECONDS:]
        return sum(window) / TWAP_WINDOW_SECONDS
    last = current if current > 0 else prices[-1]
    remaining = TWAP_WINDOW_SECONDS - len(prices)
    return (sum(prices) + remaining * last) / TWAP_WINDOW_SECONDS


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
        if aid != up_id:
            return

        try:
            best_bid = float(bids[-1].get("price") or 0)
            best_ask = float(asks[-1].get("price") or 0)
            
            # now = time.monotonic()
            # if now - config.LAST_PLACE_TS < config.MIN_PLACE_INTERVAL_SEC:
            #     return
            
            # if  best_bid <= 0.55 and best_ask >= 0.45:
            #     return
            if best_ask > 0.99 or best_bid < 0.01:
                return

            config.BEST_BID = best_bid
            config.BEST_ASK = best_ask

            # if config.TRADING_HALTED:
            #     return

            # if bot.current_market_end_timestamp - 30 > time.time():
            #     return
            # binance part
            
            # if (round(config.BINANCE_CURRENT_PRICE, 1) - round(config.PREV_BINANCE_CURRENT_PRICE, 1)) > 3 and (round(config.PREV_BINANCE_CURRENT_PRICE, 1) - round(config.PREV_BINANCE_PRICE_1S, 1)) > 0:
            # # if round(config.BINANCE_CURRENT_PRICE, 1) - round(config.PREV_BINANCE_CURRENT_PRICE, 1) > config.DIFF * 0.1:
            #     observed = "UP"
            #     price = config.BEST_ASK
            #     if config.BEST_BID <= config.PREV_BEST_BID:
            #         return
            #     if config.BINANCE_CURRENT_PRICE <= config.PREV_MOMENTUM_PRICE:
            #         return
            #     config.PREV_MOMENTUM_PRICE = config.BINANCE_CURRENT_PRICE
            #     config.PREV_BEST_BID = config.BEST_BID
            # elif (round(config.PREV_BINANCE_CURRENT_PRICE, 1) - round(config.BINANCE_CURRENT_PRICE, 1)) > 3 and (round(config.PREV_BINANCE_PRICE_1S, 1) - round(config.PREV_BINANCE_CURRENT_PRICE, 1)) > 0:
            # # elif round(config.PREV_BINANCE_CURRENT_PRICE, 1) - round(config.BINANCE_CURRENT_PRICE, 1) > config.DIFF * 0.1:
            #     observed = "DOWN"
            #     price = 1 - config.BEST_BID
            #     if config.BEST_ASK >= config.PREV_BEST_ASK:
            #         return    
            #     if config.BINANCE_CURRENT_PRICE >= config.PREV_MOMENTUM_PRICE:
            #         return
            #     config.PREV_MOMENTUM_PRICE = config.BINANCE_CURRENT_PRICE
            #     config.PREV_BEST_ASK = config.BEST_ASK
            # else:
            #     observed = ""
            #     return

            # coinbase part
            if (round(config.COIN_BASE_CURRENT_PRICE, 1) - round(config.PREV_COIN_BASE_CURRENT_PRICE, 1)) > 3 and (round(config.PREV_COIN_BASE_CURRENT_PRICE, 1) - round(config.PREV_COIN_BASE_PRICE_1S, 1)) > 5:

                if config.BEST_BID <= config.PREV_BEST_BID or config.COIN_BASE_CURRENT_PRICE <= config.PREV_MOMENTUM_PRICE:
                    observed = ""
                else:
                    observed = "UP"
                    token_id = bot.up_token_id
                    # config.DOWN_TRADING_ENABLED = False
                config.PREV_MOMENTUM_PRICE = config.COIN_BASE_CURRENT_PRICE
                config.PREV_BEST_ASK = config.BEST_ASK
                config.PREV_BEST_BID = config.BEST_BID + 0.01
            elif (round(config.PREV_COIN_BASE_CURRENT_PRICE, 1) - round(config.COIN_BASE_CURRENT_PRICE, 1)) > 3 and (round(config.PREV_COIN_BASE_PRICE_1S, 1) - round(config.PREV_COIN_BASE_CURRENT_PRICE, 1)) > 5 :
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
            
            dt = datetime.now(timezone.utc)
            print(f" {dt.strftime("%d/%m/%Y, %-H:%M:%S %Z")} | C: {round(config.COIN_BASE_CURRENT_PRICE, 1)} | AVG: {round(config.COIN_PRICE_AVG, 1)} | UP: {round(config.BEST_ASK, 2)} | DOWN: {round(1 - config.BEST_BID, 2)} ---------------- SIGNAL: {observed}")
            
            thread = threading.Thread(target=trade, args=(bot,round(config.COIN_BASE_CURRENT_PRICE, 1), observed))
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
    global _pred_total, _pred_correct, _pred_abs_err_sum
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
        config.COST_USDC = 0.0
        config.COST_UP_SHARE = 0.0
        config.COST_DOWN_SHARE = 0.0
        config.WIN_COUNT = 0
        config.LOSS_COUNT = 0
        config.TRADING_HALTED = False
        config.UP_TRADING_ENABLED = True
        config.DOWN_TRADING_ENABLED = True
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

        end_ts = bot.current_market_end_timestamp
        config.END_TWAP_PRICE = 0.0

        # Beat = Chainlink benchmark at market open.
        beat = bot.polymarket_twap_client.wait_for_benchmark(timeout_sec=10.0)
        if beat is not None and beat > 0:
            config.PRICE_TO_BEAT = float(beat)
            config.PRICE_TO_BEAT_COINBASE = float(beat)
            print(f"PRICE TO BEAT (benchmark): {config.PRICE_TO_BEAT:.2f}")
        else:
            print("⚠️ Could not get opening benchmark from Polymarket stream")

        # Wait until the final 30 seconds of this market.
        if end_ts:
            while time.time() < end_ts - 30:
                _ensure_websocket_and_subscribe(bot, ws_url, prev_token_ids)
                time.sleep(0.5)

        beat = config.PRICE_TO_BEAT
        benchmark_final_30s: list[dict] = []
        prediction: dict | None = None

        # Final 30s: Chainlink benchmark prices (T-30 → T-0), one sample per second.
        while end_ts and time.time() < end_ts + 1:
            _ensure_websocket_and_subscribe(bot, ws_url, prev_token_ids)

            now = time.time()
            seconds_left = end_ts - now
            benchmark = config.CURRENT_PRICE
            if benchmark > 0 and end_ts - 30 <= now <= end_ts:
                side = "UP" if beat > 0 and benchmark > beat else ("DOWN" if beat > 0 else "?")
                dt = datetime.fromtimestamp(now, timezone.utc)
                benchmark_final_30s.append({
                    "ts": round(now, 3),
                    "iso": dt.isoformat(),
                    "seconds_left": round(seconds_left, 1),
                    "benchmark_price": round(benchmark, 2),
                    "vs_beat": side,
                })
                print(
                    f"{dt.strftime('%d/%m/%Y, %-H:%M:%S %Z')} | "
                    f"T-{seconds_left:.0f}s | benchmark={benchmark:.2f} | beat={beat:.2f} | {side}"
                )

                if prediction is None and seconds_left <= PREDICT_AT_SECONDS_LEFT:
                    prices = [s["benchmark_price"] for s in benchmark_final_30s]
                    est = _predict_end_twap(prices, benchmark)
                    if est is not None:
                        age_ms = (now * 1000.0) - config.CURRENT_PRICE_TS_MS
                        stale = (
                            config.CURRENT_PRICE_TS_MS <= 0
                            or age_ms > MAX_BENCHMARK_AGE_MS
                            or len(set(prices)) < 2
                        )
                        margin = est - beat if beat > 0 else 0.0
                        if beat <= 0 or abs(margin) < MIN_PREDICT_MARGIN:
                            pred_side = "NO_CALL"
                        else:
                            pred_side = "UP" if margin > 0 else "DOWN"
                        prediction = {
                            "seconds_left": round(seconds_left, 1),
                            "samples_known": len(prices),
                            "locked_fraction": round(len(prices) / TWAP_WINDOW_SECONDS, 3),
                            "current_benchmark": round(benchmark, 2),
                            "predicted_twap": round(est, 2),
                            "margin_vs_beat": round(margin, 2),
                            "predicted_side": pred_side,
                            "benchmark_age_ms": round(max(age_ms, 0.0), 1),
                            "stale_feed": stale,
                        }
                        print(
                            f"🔮 PREDICT @T-{seconds_left:.0f}s | est_twap={est:.2f} "
                            f"| beat={beat:.2f} | margin={margin:+.2f} | {pred_side} "
                            f"| locked={len(prices)}/{TWAP_WINDOW_SECONDS}"
                            + (" | ⚠️ STALE FEED" if stale else "")
                        )

            time.sleep(1)

        # End settlement: TWAP only (wait briefly for post-end update).
        end_twap = bot.polymarket_twap_client.wait_for_twap(timeout_sec=10.0)
        if end_twap is not None:
            config.END_TWAP_PRICE = float(end_twap)

        result = None
        print(f"END TWAP: {end_twap}")
        print(f"PRICE TO BEAT (benchmark): {config.PRICE_TO_BEAT}")

        if end_twap is not None and config.PRICE_TO_BEAT > 0:
            if end_twap > config.PRICE_TO_BEAT:
                result = "UP"
                print(f"RESULT: UP (TWAP {end_twap:.2f} > beat {config.PRICE_TO_BEAT:.2f})")
            else:
                result = "DOWN"
                print(f"RESULT: DOWN (TWAP {end_twap:.2f} <= beat {config.PRICE_TO_BEAT:.2f})")
        else:
            print("⚠️ Settlement skipped — missing end TWAP or beat price")

        if prediction is None:
            print("🔮 PREDICTION: none made this market (no benchmark samples in final 5s)")
        elif end_twap is None:
            print("🔮 PREDICTION: cannot verify — no end TWAP")
        else:
            err = prediction["predicted_twap"] - end_twap
            prediction["actual_twap"] = round(end_twap, 2)
            prediction["error"] = round(err, 2)
            prediction["actual_side"] = result
            print(
                f"🔮 PREDICTED TWAP: {prediction['predicted_twap']:.2f} | "
                f"ACTUAL TWAP: {end_twap:.2f} | ERROR: {err:+.2f}"
            )
            if prediction["predicted_side"] == "NO_CALL":
                prediction["side_correct"] = None
                print(
                    f"🔮 SIDE: NO_CALL (margin {prediction['margin_vs_beat']:+.2f} "
                    f"< ${MIN_PREDICT_MARGIN:.2f}) | ACTUAL: {result}"
                )
            else:
                correct = prediction["predicted_side"] == result
                prediction["side_correct"] = correct
                _pred_total += 1
                _pred_correct += 1 if correct else 0
                _pred_abs_err_sum += abs(err)
                print(
                    f"🔮 SIDE: predicted {prediction['predicted_side']} | actual {result} | "
                    f"{'CORRECT ✓' if correct else 'WRONG ✗'}"
                )
                print(
                    f"🔮 RUNNING: {_pred_correct}/{_pred_total} correct "
                    f"({_pred_correct / _pred_total * 100:.1f}%) | "
                    f"MAE ${_pred_abs_err_sum / _pred_total:.2f}"
                )

        start_ts = bot.current_market_start_timestamp
        _save_chainlink_market_log(slug, {
            "market_start_ts": int(start_ts) if start_ts else None,
            "market_end_ts": int(end_ts) if end_ts else None,
            "beat_price": round(config.PRICE_TO_BEAT, 2) if config.PRICE_TO_BEAT else None,
            "benchmark_prices_final_30s": benchmark_final_30s,
            "end_twap_price": round(end_twap, 2) if end_twap is not None else None,
            "result": result,
            "prediction": prediction,
            "recorded_at": datetime.now(timezone.utc).isoformat(),
        })

        # get end price and calculate loss count



if __name__ == "__main__":
    main()