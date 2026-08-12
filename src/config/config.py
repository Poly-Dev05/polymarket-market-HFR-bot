# Shared runtime state for arb bots and market-data clients.
import os
import time
from collections import deque


ORDER_SIZE: int = 30

# Polygon mainnet — Polymarket Conditional Tokens (ERC1155); split/merge/redeem + balanceOf for position IDs.
# https://docs.polymarket.com/developers/CTF/deployment-resources
CTF_ADDRESS: str = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"


def fetch_ctf_outcome_balances_shares(
    up_token_id: str,
    down_token_id: str,
) -> float | None:
    """
    On-chain outcome share balance for one CLOB token id (same id as CTF ERC1155 position).

    Returns shares in human units (raw balance / 1e6), or None on error / missing inputs.
    Requires POLYGON_RPC (or any Polygon HTTP RPC) and the address that holds positions (e.g. bot funder).
    """

    try:
        from web3 import Web3
    except ImportError:
        return None

    rpc = os.getenv("POLYGON_RPC")
    w = os.getenv("FUNDER")
    u_tid = (up_token_id or "").strip()
    d_tid = (down_token_id or "").strip()
    if not rpc or not w or not u_tid or not d_tid:
        return None
    abi = [
        {
            "inputs": [
                {"name": "account", "type": "address"},
                {"name": "id", "type": "uint256"},
            ],
            "name": "balanceOf",
            "outputs": [{"name": "", "type": "uint256"}],
            "stateMutability": "view",
            "type": "function",
        }
    ]
    try:
        w3 = Web3(Web3.HTTPProvider(rpc))
        if not w3.is_connected():
            return 0, 0
        c = w3.eth.contract(address=Web3.to_checksum_address(CTF_ADDRESS), abi=abi)
        owner = Web3.to_checksum_address(w)
        up_shares = int(c.functions.balanceOf(owner, int(u_tid)).call())
        down_shares = int(c.functions.balanceOf(owner, int(d_tid)).call())
        return up_shares / 1_000_000.0, down_shares / 1_000_000.0
    except Exception:
        return 0, 0


def calculate_fee(c: float, fee_rate: float, p: float) -> float:
    """fee = c * fee_rate * p * (1 - p)."""
    return c * fee_rate * p * (1.0 - p)


def round_usdc(value: float) -> float:
    """Round paper USDC ledger amounts to 2 decimals."""
    return round(value, 2)


FEE_RATE: float = 0.072
PRICE_TO_BEAT: float = 0.0
PRICE_TO_BEAT_COINBASE: float = 0.0
COIN_BASE_CURRENT_PRICE: float = 0.0
COIN_BASE_CURRENT_SIDE: str = ""
# Wall-clock timestamp (ms) of the most recent Coinbase ``match`` event
# processed by CoinbaseClient. Lets the bot detect a stalled feed:
# ``time.time()*1000 - COIN_BASE_LAST_UPDATE_MS`` is the age of the price.
COIN_BASE_LAST_UPDATE_MS: float = 0.0
PREV_COIN_BASE_CURRENT_PRICE: float = 0.0
PREV_COIN_BASE_PRICE_1S: float = 0.0

# Rolling Coinbase samples (~10 × 1s when updated in the market loop).
COIN_PRICE_HISTORY: deque = deque(maxlen=10)
COIN_PRICE_AVG: float = 0.0
# BULLISH / BEARISH / NEUTRAL from current price vs COIN_PRICE_AVG.
# LONG_REGIME: str = "NEUTRAL"
# Min samples before regime filter applies; |current - avg| must exceed this ($).
# COIN_PRICE_REGIME_MIN_SAMPLES: int = 3
# COIN_PRICE_REGIME_THRESHOLD: float = float(os.getenv("COIN_PRICE_REGIME_THRESHOLD", "8"))

BINANCE_CURRENT_PRICE: float = 0.0
DIFF: float = 0.0
PREV_MOMENTUM_PRICE: float = 0.0

CURRENT_PRICE: float = 0.0
# Chainlink benchmark observation time (ms) from Polymarket RTDS.
CURRENT_PRICE_TS_MS: float = 0.0
CURRENT_TWAP_PRICE: float = 0.0
# Chainlink observation time (ms) from the latest Polymarket TWAP event payload.
CURRENT_TWAP_TS_MS: float = 0.0
# Settlement TWAP captured closest to market end (set by arb bots).
END_TWAP_PRICE: float = 0.0

# Book on the UP token (strategy also uses complementary: 1 - ask for mirrored side)
BEST_ASK: float = 0.0
BEST_BID: float = 0.0
PREV_BEST_ASK: float = 0.0
PREV_BEST_BID: float = 0.0
UP_TRADING_ENABLED: bool = True
DOWN_TRADING_ENABLED: bool = True
# Set True after sell_positions() (profit take); blocks new trade threads until next market.
TRADING_HALTED: bool = False

COST_USDC: float = round_usdc(0.0)
COST_UP_SHARE: float = 0.0
COST_DOWN_SHARE: float = 0.0
INITIAL_USDC: float = round_usdc(1000.0)

# ROI calculation
UP_ROI: float = 0.0
DOWN_ROI: float = 0.0
ROI: float = 0.0
ROI_THRESHOLD_LOW: float = 0.10
ROI_THRESHOLD_MEDIUM: float = 0.15
ROI_THRESHOLD_HIGH: float = 0.20
WIN_COUNT: int = 0
LOSS_COUNT: int = 0
BIG_WIN_COUNT: int = 0

def reset_coin_price_history() -> None:
    """Clear rolling history at the start of each market."""
    COIN_PRICE_HISTORY.clear()
    COIN_PRICE_AVG = 0.0


def record_coin_price_sample(price: float) -> None:
    """Append one (timestamp, price) sample and refresh avg + long regime."""
    if price <= 0:
        return
    COIN_PRICE_HISTORY.append((time.time(), price))
    return sum([p for _, p in COIN_PRICE_HISTORY]) / len(COIN_PRICE_HISTORY)


