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
    # bot.place_limit_order(bot.up_token_id, "BUY", 0.99, 5)
    # bot.place_limit_order(bot.up_token_id, "SELL", 0.01, 5)
    bot.place_multiple_limit_orders([{"token_id": bot.up_token_id, "side": "BUY", "price": 0.40, "size": 5}, {"token_id": bot.up_token_id, "side": "BUY", "price": 0.40, "size": 5}])


test_function()