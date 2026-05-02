import os
import sys
import threading
import time

import requests

# Allow running as python test_function.py from src/ or python src/test_function.py from project root
_script_dir = os.path.dirname(os.path.abspath(__file__))
_src_root = os.path.dirname(_script_dir)
if _src_root not in sys.path:
    sys.path.insert(0, _src_root)

from config import config
from dotenv import load_dotenv
load_dotenv()

from src.service.polymarket_bot import PolymarketBot
def time_out(order_id: str, time_out: int):
    time.sleep(time_out)
    print(f"Time out: {order_id} {time_out} now count is 5")


def test_function():
    print("Hello, World!")
    bot = PolymarketBot(
        private_key=os.getenv("PRIVATE_KEY"),
        host=os.getenv("CLOB_API_HOST"),
        market_interval=int(os.getenv("MARKET_INTERVAL_SECONDS")),
        relayer_url=os.getenv("RELAYER_URL"),
        chain_id=int(os.getenv("CHAIN_ID", 137)),
        funder=os.getenv("FUNDER"),
    )

   
    market = bot.find_active_market()
    token_ids = bot.get_token_ids(market)
    start_time = time.time()*1000
    # res = bot.place_limit_order(token_id=token_ids["up_token_id"], side="BUY", price=0.99, size=5)
    # print(res)
    # orders = [
    #     {
    #         "token_id": bot.down_token_id,
    #         "side": "BUY",
    #         "price": 0.99,
    #         "size": 5
    #     },
    #     {
    #         "token_id": bot.down_token_id,
    #         "side": "SELL",
    #         "price": 0.99,
    #         "size": 5
    #     },
    # ]
    # res = bot.place_multiple_limit_orders(orders)
    res = bot.place_limit_order(token_id=bot.down_token_id, side="BUY", price=0.01, size=5)
    print(res)
    # price = max(1 - float(res["makingAmount"]) / float(res["takingAmount"]) - 0.1, 0.01)
    # res1 = bot.place_limit_order(token_id=bot.up_token_id, side="BUY", price=price, size=5)
    # print(res1)
    # time.sleep(3)
    end_time = time.time()*1000
    print(f"Time taken: {end_time - start_time}ms")
    result = bot.cancel_order(res["orderID"])
    print(result)
    
test_function()