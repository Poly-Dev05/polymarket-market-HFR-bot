# Order sizing and book spread gates (market_maker_arb*)
import os


ORDER_SIZE: int = 20

HIGH_SPREAD_THRESHOLD: float = 0.03
LOW_SPREAD_THRESHOLD: float = 0.02
MIN_PLACE_INTERVAL_SEC: float = 0.1

# --- Momentum detection thresholds (see src/script/arb_bot.py) ---
# Primary branch is the original two-step gate: d_1s > $3 AND d_2s > $5.
# The two knobs below add OR-branches to catch moves the primary gate misses.

# A) Single-tick surge: one explosive 1-sec BTC move (dollars).
# Captures news-print / liquidation spikes where the prior second was flat.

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

def truncate_2(x: float) -> float:
    return int(x * 100) / 100

FEE_RATE: float = 0.072
ARB_RUN_FLAG: bool = False
PRICE_TO_BEAT: float = 0.0
PRICE_TO_BEAT_BINANCE: float = 0.0
PRICE_TO_BEAT_COINBASE: float = 0.0
COIN_BASE_CURRENT_PRICE: float = 0.0
# Wall-clock timestamp (ms) of the most recent Coinbase ``match`` event
# processed by CoinbaseClient. Lets the bot detect a stalled feed:
# ``time.time()*1000 - COIN_BASE_LAST_UPDATE_MS`` is the age of the price.
COIN_BASE_LAST_UPDATE_MS: float = 0.0
PREV_COIN_BASE_CURRENT_PRICE: float = 0.0
PREV_COIN_BASE_PRICE_1S: float = 0.0

BINANCE_CURRENT_PRICE: float = 0.0
PREV_BINANCE_CURRENT_PRICE: float = 0.0
PREV_BINANCE_PRICE_1S: float = 0.0
DIFF: float = 0.0
OBSERVED: str = ""
PREV_MOMENTUM_PRICE: float = 0.0

CURRENT_PRICE: float = 0.0

# Book on the UP token (strategy also uses complementary: 1 - ask for mirrored side)
BEST_ASK: float = 0.0
BEST_BID: float = 0.0
PREV_BEST_ASK: float = 0.0
PREV_BEST_BID: float = 0.0
LAST_PLACE_TS: float = 0.0

COST_USDC: float = 0.0
COST_UP_SHARE: float = 0.0
COST_DOWN_SHARE: float = 0.0
INITIAL_USDC: float = 1000.0

TRADE_COUNT: int = 0
LOSS_COUNT: int = 0
RPC_COUNT: int = 0