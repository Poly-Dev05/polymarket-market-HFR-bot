"""
PolymarketBot - Trading bot for Polymarket BTC 5-minute up/down markets
Uses PolyClient for trading operations and PolyRelayerClient for on-chain operations
"""
import json
import multiprocessing as mp
import os
import queue as _queue
from zoneinfo import ZoneInfo
# from client.chainlink_client.chainlink_client import ChainlinkClient
from client.binance_client.binance_client import BinanceClient
# from client.coinbase_client.coinbase_client import CoinbaseClient
from client.chainlink_client.chainlink_client import ChainlinkClient
from client.coinbase_client.coinbase_client import CoinbaseClient
from client.polymarket_twap_client.polymarket_twap_client import PolymarketTwapClient
import config.config as config
import time
import threading
from datetime import datetime
from typing import Optional, Dict, Any, List, Callable, Union
from dotenv import load_dotenv
load_dotenv()

try:
    import requests
    WEBSOCKET_AVAILABLE = True
except ImportError:
    websocket = None  # type: ignore
    WEBSOCKET_AVAILABLE = False

try:
    from py_builder_signing_sdk.signing.hmac import build_hmac_signature
    BUILDER_SIGNING_AVAILABLE = True
except ImportError:
    build_hmac_signature = None  # type: ignore
    BUILDER_SIGNING_AVAILABLE = False

from client.poly_client.poly_client import PolyClient
from client.poly_relayer_client.poly_relayer_client import PolyRelayerClient
from service.ws_worker import ws_worker_main
from service.ws_user_worker import ws_user_worker_main


# Use "spawn" so child processes start with a clean Python interpreter and
# do not fork the parent's already-loaded sockets, threads, and CLOB client
# state. Calling this at import time is safe: it's a no-op when the start
# method has already been set to "spawn", and harmless before any Process
# has been created. ``force=True`` allows the call to override an earlier
# unset/default value without raising.
try:
    mp.set_start_method("spawn", force=True)
except RuntimeError:
    # Some embedding contexts forbid changing the start method after a
    # multiprocessing primitive has been touched. In that case the
    # already-configured method will be used; we don't fail the import.
    pass


class PolymarketBot:
    """
    Trading bot for Polymarket BTC 5-minute up/down markets
    
    This class provides a unified interface for:
    - Trading operations via PolyClient (market/limit orders)
    - On-chain operations via PolyRelayerClient (split/merge/redeem tokens)
    - Real-time data via WebSocket connections
    """
    
    def __init__(
        self,
        private_key: str,
        market_interval: int,
        host: str = "https://clob.polymarket.com",
        chain_id: int = 137,
        poly_client: PolyClient = None,
        poly_relayer_client: PolyRelayerClient = None,
        signature_type: int = 2,
        funder: Optional[str] = None,
        relayer_url: Optional[str] = None,
        order_price: Optional[float] = None,
        order_size: Optional[int] = None,
    ):
        """
        Initialize PolymarketBot
        
        Args:
            private_key: Private key for signing transactions
            host: CLOB API host URL (default: "https://clob.polymarket.com")
            chain_id: Blockchain chain ID (default: 137 for Polygon)
            signature_type: Signature type for orders (default: 1)
            funder: Optional funder address
            relayer_url: Optional relayer URL for on-chain operations
            builder_api_key: Optional Builder API key
            builder_secret: Optional Builder API secret
            builder_passphrase: Optional Builder API passphrase
        """
        self.private_key = private_key
        # Coerce to int (e.g. when passed from os.getenv("MARKET_INTERVAL_SECONDS"))
        self.market_interval = int(market_interval) if market_interval not in (None, "") else 300
        self.host = host
        self.chain_id = chain_id
        self.funder = funder
        self.current_market = None
        self.current_market_id = ""
        self.current_market_end_timestamp: Optional[int] = None  # when current 5-min market ends (epoch sec)
        self.current_market_start_timestamp: Optional[int] = None  # when current 5-min market starts (epoch sec)
        self.builder_api_key = os.getenv("BUILDER_API_KEY")
        self.builder_secret = os.getenv("BUILDER_SECRET")
        self.builder_passphrase = os.getenv("BUILDER_PASS_PHRASE")
        # Only stream prices in the last N seconds of each market (default 60 = 1 min before end)
        self.stream_window_seconds = int(os.getenv("STREAM_WINDOW_BEFORE_END_SECONDS", "60"))
        self.order_price = order_price
        self.order_size = order_size
        # Gamma API endpoints
        self.base_url = "https://gamma-api.polymarket.com"

        # WebSocket URL (from env or pass to connect_websocket)
        self.ws_url = os.getenv("CLOB_WS_URL", "wss://ws-subscriptions-clob.polymarket.com/ws/market")
        self.ws_url_user = os.getenv("CLOB_WS_USER_URL", "wss://ws-subscriptions-clob.polymarket.com/ws/user")
        
        # Use provided PolyClient or create new one
        if poly_client is not None:
            self.poly_client = poly_client
        else:
            self.poly_client = PolyClient(
                private_key=private_key,
                host=host,
                chain_id=chain_id,
                signature_type=signature_type,
                funder=funder
            )
        
        # Use provided PolyRelayerClient or create new one
        if poly_relayer_client is not None:
            self.relayer_client = poly_relayer_client
        else:
            if relayer_url:
                self.relayer_client = PolyRelayerClient(
                    relayer_url=relayer_url,
                    chain_id=chain_id,
                    private_key=private_key,
                    builder_api_key=self.builder_api_key,
                    builder_secret=self.builder_secret,
                    builder_passphrase=self.builder_passphrase
                )
            else:
                self.relayer_client = None
                print("Warning: RELAYER_URL not provided. On-chain operations will not be available.")
        
        # WebSocket configuration
        # self.binance_client = BinanceClient()
        # self.binance_client.start()
        # Keep a rolling trade buffer so the prediction model can read recent
        # Coinbase trades from this single WS feed (no second socket needed).
        # Span = 5 market intervals, enough for 3 prior markets + live + slack.
        _mi = int(os.getenv("MARKET_INTERVAL_SECONDS", "300") or "300")
        self.coinbase_client = CoinbaseClient(buffer_seconds=5 * _mi)
        self.coinbase_client.start()
        # Historical TWAP-30 lookups only; live stream via polymarket_twap_client.
        self.chainlink_client = ChainlinkClient(
            feed_id=(os.getenv("CHAINLINK_BTC_FEED_ID") or "").strip(),
            price_config_key="CURRENT_PRICE",
            start_stream_thread=False,
        )
        self.chainlink_twap_client = ChainlinkClient(
            feed_id=(os.getenv("CHAINLINK_TWAP_30S_FEED_ID") or "").strip(),
            price_config_key="CURRENT_TWAP_PRICE",
            start_stream_thread=False,
        )
        _twap_window = int(os.getenv("CHAINLINK_TWAP_WINDOW_SECONDS", "30") or "30")
        self.polymarket_twap_client = PolymarketTwapClient(window_seconds=_twap_window)
        self.polymarket_twap_client.start()

        # ------------------------------------------------------------------
        # Market WebSocket runs in a dedicated child process. The dispatcher
        # thread in the parent reads JSON-decoded book frames off
        # ``_event_q`` and invokes ``on_message_callback`` synchronously.
        # That callback can spawn as many trader threads as it likes without
        # ever starving the socket reader, because the reader is on the
        # other side of a process boundary and has its own GIL.
        # ------------------------------------------------------------------
        self._ws_proc: Optional[mp.Process] = None
        self._event_q: Optional[Any] = None      # mp.Queue, declared loosely for typing
        self._control_q: Optional[Any] = None    # mp.Queue
        self._dispatch_thread: Optional[threading.Thread] = None
        self._dispatch_stop: Optional[threading.Event] = None
        self.connected = False
        self.running = False

        # User WebSocket (order/trade updates) in a dedicated child process,
        # same architecture as the market channel (see ws_user_worker).
        self._ws_user_proc: Optional[mp.Process] = None
        self._user_event_q: Optional[Any] = None
        self._user_control_q: Optional[Any] = None
        self._user_dispatch_thread: Optional[threading.Thread] = None
        self._user_dispatch_stop: Optional[threading.Event] = None
        self.connected_user = False
        self._user_markets: List[str] = []  # condition IDs to subscribe to

        # WebSocket callbacks (market channel)
        self.on_message_callback: Optional[Callable] = None
        self.on_connect_callback: Optional[Callable] = None
        self.on_disconnect_callback: Optional[Callable] = None
        self.on_error_callback: Optional[Callable] = None

        # WebSocket callbacks (user channel)
        self.on_message_callback_user: Optional[Callable] = None
        self.on_connect_callback_user: Optional[Callable] = None
        self.on_disconnect_callback_user: Optional[Callable] = None
        self.on_error_callback_user: Optional[Callable] = None
    
    def get_current_timestamp(self) -> int:
        """
        Get current Unix timestamp
        
        Returns:
            Current Unix timestamp as integer
        """
        return int(time.time())
    
    def generate_slug(self, timestamp: int) -> str:
        """
        Generate BTC up/down 5-minute market slug from timestamp
        
        Format: btc-updown-5m-{timestamp}
        
        Args:
            timestamp: Unix timestamp. If None, uses current time
            
        Returns:
            Market slug string
        """
        if self.market_interval == 3600:
            et = datetime.now(ZoneInfo("America/New_York"))
            return f"bitcoin-up-or-down-{et.strftime("%B").lower()}-{et.day}-{et.year}-{et.strftime("%I").lstrip("0")}{et.strftime("%p").lower()}-et"
        # Round UP to next 5-minute interval
        # 5 minutes = 300 seconds
        # Formula: ((timestamp + 299) // 300) * 300
        market_timestamp = ((timestamp) // self.market_interval) * self.market_interval
    
        asset = os.getenv("ASSET" or "btc")
        if asset is None:
            raise ValueError("ASSET is not set in the environment variables")
        return f"{asset}-updown-{int(self.market_interval / 60)}m-{market_timestamp}"
    
    def find_active_market(self, slug: Optional[str] = None) -> Optional[Dict[Any, Any]]:
        """
        Find active BTC 5-minute up/down market using Gamma API
        
        Args:
            slug: Market slug. If None, generates from current timestamp
            
        Returns:
            Market data dictionary or None if not found
        """
        current_timestamp = self.get_current_timestamp()
        
        if slug is None:
            slug = self.generate_slug(current_timestamp)
        
        try:
            
            # Use Gamma API to fetch market by slug
            response = requests.get(f"{self.base_url}/events/slug/{slug}")

            
            if response.status_code == 200:
                market_data = response.json()
                self.current_market = market_data.get("markets")[0]
                self.current_market_id = market_data.get("markets")[0].get("conditionId")
                # slug is e.g. "btc-updown-5m-1739872800" -> market ends at timestamp + 300
                try:
                    self.current_market_end_timestamp = datetime.fromisoformat(self.current_market.get("endDate")).timestamp()
                    self.current_market_start_timestamp = self.current_market_end_timestamp - self.market_interval
                except (IndexError, ValueError):
                    self.current_market_end_timestamp = None
                    self.current_market_start_timestamp = None
                return market_data
            else:
                print(f"Market not found: {slug} (Status: {response.status_code})")
                return None
                
        except requests.exceptions.RequestException as e:
            print(f"Error fetching market: {e}")
            return None   

    def find_next_active_market(self) -> Optional[Dict[Any, Any]]:
        """
        Find the next active BTC 5-minute market.
        The active market timestamp is the NEXT 5-minute interval (rounded up).
        
        Returns:
            Market data dictionary or None if not found
        """
        current_timestamp = self.get_current_timestamp()
        market_timestamp = ((current_timestamp + self.market_interval - 1) // self.market_interval) * self.market_interval
        slug = self.generate_slug(market_timestamp)
        try:
            
            # Use Gamma API to fetch market by slug
            response = requests.get(f"{self.base_url}/events/slug/{slug}")

            
            if response.status_code == 200:
                market_data = response.json()
                self.next_market = market_data.get("markets")[0]
                self.next_market_id = market_data.get("markets")[0].get("conditionId")
                # slug is e.g. "btc-updown-5m-1739872800" -> market ends at timestamp + 300

                return market_data
            else:
                print(f"Market not found: {slug} (Status: {response.status_code})")
                return None
                
        except requests.exceptions.RequestException as e:
            print(f"Error fetching market: {e}")
            return None   
        


    def is_current_market_still_active(self) -> bool:
        """
        Return True if the current 5-min market has not ended yet (actual end time).
        When False, the bot should switch to the next market.
        """
        if self.current_market_end_timestamp is None:
            return True
        return time.time() < self.current_market_end_timestamp

    def is_in_stream_window(self) -> bool:
        """
        Return True only when we're in the "last N seconds" of the current market.
        Bot should subscribe and stream only when this is True (default: last 1 min).
        """
        if self.current_market_end_timestamp is None:
            return False
        now = time.time()
        start = self.current_market_end_timestamp - self.stream_window_seconds
        return start <= now < self.current_market_end_timestamp

    def place_market_order(
        self,
        token_id: str,
        side: str,
        size: float
    ) -> Optional[Dict[Any, Any]]:
        """
        Place a market order on Polymarket CLOB using PolyClient
        
        Args:
            token_id: The token ID to trade
            side: "BUY" or "SELL"
            size: Size of the order
            
        Returns:
            Order response dictionary or None if failed
        """
        if not self.poly_client.is_available():
            print("Error: PolyClient not available.")
            return None
        
        return self.poly_client.place_market_order(
            token_id=token_id,
            side=side,
            size=size
        )
    
    def place_multiple_limit_orders(self, orders: List[Dict[Any, Any]]) -> Optional[Dict[Any, Any]]:
        """
        Place multiple limit orders on Polymarket CLOB using PolyClient
        
        Args:
            orders: List of order dictionaries
            
        Returns:
            Order response dictionary or None if failed
        """
        if not self.poly_client.is_available():
            print("Error: PolyClient not available.")
            return None
        
        return self.poly_client.place_multiple_limit_orders(orders=orders)

    def place_limit_order(
        self,
        token_id: str,
        side: str,
        price: float,
        size: float
    ) -> Optional[Dict[Any, Any]]:
        """
        Place a limit order on Polymarket CLOB using PolyClient
        
        Args:
            token_id: The token ID to trade
            side: "BUY" or "SELL"
            price: Price per share (0.0 to 1.0)
            size: Size of the order
            
        Returns:
            Order response dictionary or None if failed
        """
        if not self.poly_client.is_available():
            print("Error: PolyClient not available.")
            return None
        
        return self.poly_client.place_limit_order(
            token_id=token_id,
            side=side,
            price=price,
            size=size
        )
    
    def merge_tokens(
        self,
        condition_id: str,
        amount: int
    ) -> Optional[Any]:
        """
        Merge outcome tokens back into collateral using PolyRelayerClient
        
        Args:
            condition_id: The condition ID of the market (bytes32)
            amount: Amount to merge (in token units, e.g., 1 * 10^6 for 1 token with 6 decimals)
            
        Returns:
            Transaction response object or None if failed
        """
        if not self.relayer_client or not self.relayer_client.is_available():
            print("Error: PolyRelayerClient not available. Cannot merge tokens.")
            return None
        
        return self.relayer_client.merge_tokens(
            condition_id=condition_id,
            amount=amount
        )

    def split_tokens(self, condition_id: str, amount: int) -> Optional[Any]:
        """
        Split collateral into full outcome sets (UP+DOWN) via CTF splitPosition.

        ``amount`` uses the same units as ``merge_tokens`` (e.g. 1e6 for 1 USDC).
        """
        if not self.relayer_client or not self.relayer_client.is_available():
            print("Error: PolyRelayerClient not available. Cannot split tokens.")
            return None

        return self.relayer_client.split_tokens(
            condition_id=condition_id,
            amount=amount,
        )

    def get_balance(self) -> Optional[int]:
        params = {
        "market": self.current_market_id,
        "status": "OPEN",
        "limit": 50,
        "user": self.funder
        }
        url = 'https://data-api.polymarket.com/v1/market-positions'
        try:
            response = requests.get(url, params=params, timeout=10)
            if response.text != []:
                data = response.json()
                if data[0]["token"] == self.up_token_id:
                    return {"up_balance": float(data[0]["positions"][0]["size"]), "down_balance": float(data[1]["positions"][0]["size"])}
                else:
                    return {"up_balance": float(data[1]["positions"][0]["size"]), "down_balance": float(data[0]["positions"][0]["size"])}
            else:
                print("No data found for token_id: ")
                return None
        except Exception as e:
            return None



    def redeem_positions(
        self,
        condition_id: str,
        index_sets: Optional[List[int]] = None
    ) -> Optional[Any]:
        """
        Redeem winning outcome tokens for collateral using PolyRelayerClient
        
        Args:
            condition_id: The condition ID of the market (bytes32)
            index_sets: Index sets to redeem (default: [1, 2] for binary markets)
            
        Returns:
            Transaction response object or None if failed
        """
        if not self.relayer_client or not self.relayer_client.is_available():
            print("Error: PolyRelayerClient not available. Cannot redeem positions.")
            return None
        
        return self.relayer_client.redeem_positions(
            condition_id=condition_id,
            index_sets=index_sets
        )
    

    def _build_builder_headers(
        self, method: str, request_path: str, body: Optional[str] = None
    ) -> Optional[Dict[str, str]]:
        """
        Build Polymarket builder auth headers using py-builder-signing-sdk HMAC.
        Requires BUILDER_API_KEY, BUILDER_SECRET, BUILDER_PASS_PHRASE and py-builder-signing-sdk.
        """
        if not all([self.builder_api_key, self.builder_secret, self.builder_passphrase]):
            return None
        if not BUILDER_SIGNING_AVAILABLE or build_hmac_signature is None:
            return None
        timestamp = str(int(time.time()))
        signature = build_hmac_signature(
            self.builder_secret, timestamp, method.upper(), request_path, body
        )

        return {
            "POLY_BUILDER_API_KEY": self.builder_api_key,
            "POLY_BUILDER_PASSPHRASE": self.builder_passphrase,
            "POLY_BUILDER_SIGNATURE": signature,
            "POLY_BUILDER_TIMESTAMP": timestamp,
        }

    def get_open_orders(
        self
    ) -> Optional[List[Dict[Any, Any]]]:
        """
        Get open orders from Polymarket CLOB using the same credentials as place_order.
        Uses PolyClient (Level 2 auth) so you see orders you placed with this bot.

        Args:
            order_id: Optional order ID to filter by
            market: Optional market/condition ID to filter by
            asset_id: Optional token/asset ID to filter by

        Returns:
            List of order dictionaries or None if failed
        """
        return self.poly_client.get_orders()
    def cancel_order(self, order_id: str) -> Optional[Dict[Any, Any]]:
        """
        Cancel an open order on Polymarket CLOB using PolyClient
        
        Args:
            order_id: The order ID to cancel
            
        Returns:
            Order response dictionary or None if failed
        """
        if not self.poly_client.is_available():
            print("Error: PolyClient not available.")
            return None
        
        return self.poly_client.cancel_order(order_id=order_id)
    
    def cancel_all_orders(self) -> Optional[Dict[Any, Any]]:
        """
        Cancel all orders on Polymarket CLOB using PolyClient
        
        Returns:
            Cancel response dictionary or None if failed
        """
        return self.poly_client.cancel_all_orders()

        
    def connect_websocket(self, ws_url: Optional[str] = None, debug: bool = False) -> bool:
        """Start the market-channel WebSocket worker process and dispatcher.

        The actual WebSocket connection lives in a child process spawned from
        :mod:`service.ws_worker`. This method:

        1. Creates the bidirectional queues (event_q child→parent, control_q
           parent→child).
        2. Launches the worker process.
        3. Starts a dispatcher thread that drains ``event_q`` and forwards
           events to the user-supplied callbacks.
        4. Optionally starts the user-channel WebSocket worker process.

        Args:
            ws_url: WebSocket URL (defaults to CLOB_WS_URL env var).
            debug:  Enable verbose error reporting.

        Returns:
            True iff the child process reports a successful connect within
            the connect timeout.
        """
        if not WEBSOCKET_AVAILABLE:
            print("Error: websocket-client not installed. Install with: pip install websocket-client")
            return False

        # If we already have a live worker, treat the call as idempotent.
        if self.connected and self._ws_proc is not None and self._ws_proc.is_alive():
            return True

        # Tear down any prior worker before starting a fresh one. This keeps
        # reconnect semantics simple and avoids leaking child processes.
        self.disconnect_websocket()

        ws_url = ws_url or self.ws_url
        if not ws_url:
            print("Error: WebSocket URL not provided. Set CLOB_WS_URL environment variable or pass ws_url parameter.")
            return False

        self._debug = debug

        # Generous queue sizes: book updates can burst at >100/sec on volatile
        # markets, and we never want the child to block on put_nowait. The
        # control queue stays small (admin traffic only).
        self._event_q = mp.Queue(maxsize=10_000)
        self._control_q = mp.Queue(maxsize=1_000)
        self._dispatch_stop = threading.Event()

        self._ws_proc = mp.Process(
            target=ws_worker_main,
            args=(ws_url, self._event_q, self._control_q),
            name="polymarket-ws-worker",
            daemon=True,
        )
        self._ws_proc.start()

        self._dispatch_thread = threading.Thread(
            target=self._dispatch_loop,
            name="polymarket-ws-dispatch",
            daemon=True,
        )
        self.running = True
        self._dispatch_thread.start()

        self._start_user_websocket_if_configured()

        # Block briefly for the first "_status: connected" event.
        timeout = 15.0
        deadline = time.time() + timeout
        while not self.connected and time.time() < deadline:
            if not self._ws_proc.is_alive():
                print("Error: WebSocket worker process exited before connect.")
                return False
            time.sleep(0.1)

        return self.connected

    def _dispatch_loop(self) -> None:
        """Drain ``_event_q`` and route events to user callbacks.

        Runs in a daemon thread inside the parent process. Keeping this on
        a single thread preserves message ordering for downstream consumers
        and means we never re-enter ``on_message_callback`` concurrently.
        """
        stop = self._dispatch_stop
        event_q = self._event_q
        if stop is None or event_q is None:
            return

        while not stop.is_set():
            try:
                msg = event_q.get(timeout=0.5)
            except _queue.Empty:
                continue
            except (EOFError, OSError):
                # Queue was closed underneath us (e.g. worker crashed).
                break
            except Exception as e:
                if self._debug:
                    print(f"Dispatcher error reading event_q: {e}")
                continue

            etype = msg.get("event_type") if isinstance(msg, dict) else None

            if etype == "_status":
                self._handle_status_event(bool(msg.get("connected")))
                continue
            if etype == "_error":
                if self.on_error_callback:
                    try:
                        self.on_error_callback(msg.get("error"))
                    except Exception:
                        pass
                elif self._debug:
                    print(f"WebSocket worker error: {msg.get('error')}")
                continue

            # Normal book/event payload — forward to the trading callback.
            if self.on_message_callback:
                try:
                    self.on_message_callback(msg)
                except Exception as e:
                    if self._debug:
                        print(f"on_message callback error: {e}")
                    if self.on_error_callback:
                        try:
                            self.on_error_callback(e)
                        except Exception:
                            pass

    def _handle_status_event(self, connected: bool) -> None:
        """Flip the connected flag and fire the connect/disconnect callbacks."""
        was_connected = self.connected
        self.connected = connected
        if connected and not was_connected and self.on_connect_callback:
            try:
                self.on_connect_callback()
            except Exception:
                pass
        if not connected and was_connected and self.on_disconnect_callback:
            try:
                # The child cannot tell us a precise (code, msg) pair; the
                # underlying library normally surfaces them via its own
                # close handler, but those frames are now consumed inside
                # the worker. Pass (None, None) to preserve the callback
                # signature.
                self.on_disconnect_callback(None, None)
            except Exception:
                pass

    def _start_user_websocket_if_configured(self) -> None:
        """Start the user-channel WebSocket worker process and dispatcher."""
        if not WEBSOCKET_AVAILABLE:
            return
        creds = self.poly_client.get_api_creds() if self.poly_client else None
        if not (creds and self.ws_url_user):
            if self._debug and not creds:
                print("User WebSocket skipped: no API creds (set CLOB_API_KEY/SECRET/PASSPHRASE or derive from wallet)")
            return

        if (
            self.connected_user
            and self._ws_user_proc is not None
            and self._ws_user_proc.is_alive()
        ):
            return

        self._stop_user_websocket()

        self._user_event_q = mp.Queue(maxsize=10_000)
        self._user_control_q = mp.Queue(maxsize=1_000)
        self._user_dispatch_stop = threading.Event()

        self._ws_user_proc = mp.Process(
            target=ws_user_worker_main,
            args=(self.ws_url_user, self._user_event_q, self._user_control_q),
            name="polymarket-ws-user-worker",
            daemon=True,
        )
        self._ws_user_proc.start()

        self._user_dispatch_thread = threading.Thread(
            target=self._user_dispatch_loop,
            name="polymarket-ws-user-dispatch",
            daemon=True,
        )
        self._user_dispatch_thread.start()

        market_ids = self._user_market_ids_for_subscription()
        if market_ids:
            self._send_user_subscription(markets=market_ids)

    def _user_dispatch_loop(self) -> None:
        """Drain ``_user_event_q`` and route events to user callbacks."""
        stop = self._user_dispatch_stop
        event_q = self._user_event_q
        if stop is None or event_q is None:
            return

        while not stop.is_set():
            try:
                msg = event_q.get(timeout=0.5)
            except _queue.Empty:
                continue
            except (EOFError, OSError):
                break
            except Exception as e:
                if self._debug:
                    print(f"User dispatcher error reading event_q: {e}")
                continue

            etype = msg.get("event_type") if isinstance(msg, dict) else None

            if etype == "_status":
                self._handle_user_status_event(bool(msg.get("connected")))
                continue
            if etype == "_error":
                if self.on_error_callback_user:
                    try:
                        self.on_error_callback_user(msg.get("error"))
                    except Exception:
                        pass
                elif self._debug:
                    print(f"User WebSocket worker error: {msg.get('error')}")
                continue

            if isinstance(msg, dict):
                self._process_message_user(msg)

    def _handle_user_status_event(self, connected: bool) -> None:
        was_connected = self.connected_user
        self.connected_user = connected
        if connected and not was_connected:
            self._send_user_subscription()
            if self.on_connect_callback_user:
                try:
                    self.on_connect_callback_user()
                except Exception:
                    pass
        if not connected and was_connected and self.on_disconnect_callback_user:
            try:
                self.on_disconnect_callback_user(None, None)
            except Exception:
                pass

    def _stop_user_websocket(self) -> None:
        """Stop user worker process and dispatcher. Idempotent."""
        self.connected_user = False

        if self._user_control_q is not None:
            try:
                self._user_control_q.put_nowait({"kind": "shutdown"})
            except Exception:
                pass

        if self._user_dispatch_stop is not None:
            self._user_dispatch_stop.set()
        if self._user_dispatch_thread is not None:
            try:
                self._user_dispatch_thread.join(timeout=2.0)
            except Exception:
                pass
            self._user_dispatch_thread = None

        if self._ws_user_proc is not None:
            try:
                self._ws_user_proc.join(timeout=3.0)
            except Exception:
                pass
            if self._ws_user_proc.is_alive():
                try:
                    self._ws_user_proc.terminate()
                    self._ws_user_proc.join(timeout=2.0)
                except Exception:
                    pass
            self._ws_user_proc = None

        self._user_event_q = None
        self._user_control_q = None
        self._user_dispatch_stop = None

    def _push_user_control(self, command: dict) -> bool:
        ctrl = self._user_control_q
        if ctrl is None:
            return False
        try:
            ctrl.put_nowait(command)
            return True
        except Exception:
            return False

    def disconnect_websocket(self) -> None:
        """Stop the worker process, dispatcher, and user-channel thread.

        Safe to call multiple times; idempotent.
        """
        self.running = False
        self.connected = False
        self.connected_user = False

        # 1. Tell the worker to shut down its socket cleanly.
        if self._control_q is not None:
            try:
                self._control_q.put_nowait({"kind": "shutdown"})
            except Exception:
                pass

        # 2. Stop the dispatcher loop.
        if self._dispatch_stop is not None:
            self._dispatch_stop.set()
        if self._dispatch_thread is not None:
            try:
                self._dispatch_thread.join(timeout=2.0)
            except Exception:
                pass
            self._dispatch_thread = None

        # 3. Reap the worker process.
        if self._ws_proc is not None:
            try:
                self._ws_proc.join(timeout=3.0)
            except Exception:
                pass
            if self._ws_proc.is_alive():
                try:
                    self._ws_proc.terminate()
                    self._ws_proc.join(timeout=2.0)
                except Exception:
                    pass
            self._ws_proc = None

        # 4. Drop the queues. They will be garbage collected once no other
        # reference is held; we don't need to .close() them explicitly here
        # because the worker is already gone.
        self._event_q = None
        self._control_q = None
        self._dispatch_stop = None

        self._stop_user_websocket()

    def reconnect_websocket(self, ws_url: Optional[str] = None, debug: bool = False) -> bool:
        """Restart the worker process from scratch.

        With the multiprocessing architecture the child process performs its
        own auto-reconnect loop with backoff, so callers usually don't need
        to invoke this directly. It remains available as a hard-reset
        escape hatch (e.g. when the worker process itself has crashed).
        """
        self.disconnect_websocket()
        time.sleep(1)
        return self.connect_websocket(ws_url=ws_url, debug=debug)

    def is_websocket_connected(self) -> bool:
        """Check whether the worker reports an open market-channel socket."""
        if self._ws_proc is None or not self._ws_proc.is_alive():
            return False
        return self.connected
    
    def _push_control(self, command: dict) -> bool:
        """Send a control command to the WebSocket worker process.

        Returns False (without raising) if the worker isn't running yet or
        the queue is full. Subscribes that arrive before the first connect
        are deferred and retried inside the worker, so this just needs to
        succeed in putting the command on the queue.
        """
        ctrl = self._control_q
        if ctrl is None:
            return False
        try:
            ctrl.put_nowait(command)
            return True
        except Exception:
            return False

    def subscribe_to_market(self, asset_ids: List[str]) -> bool:
        """Initial market subscribe.

        Use after the very first connect. For dynamic add/remove on an
        already-subscribed socket, use ``subscribe_to_market_update`` and
        ``unsubscribe_from_market``.
        """
        if not asset_ids:
            return True
        return self._push_control({"kind": "subscribe", "asset_ids": list(asset_ids)})

    def unsubscribe_from_market(self, asset_ids: List[str]) -> bool:
        """Dynamic unsubscribe; safe to call even when not connected."""
        if not asset_ids:
            return True
        return self._push_control({"kind": "unsubscribe", "asset_ids": list(asset_ids)})

    def subscribe_to_market_update(self, asset_ids: List[str]) -> bool:
        """Dynamic add of asset IDs to an already-subscribed market socket."""
        if not asset_ids:
            return True
        return self._push_control({"kind": "subscribe_update", "asset_ids": list(asset_ids)})

    def _process_message_user(self, data: Dict):
        """Forward user channel event to callback."""
        if not isinstance(data, dict):
            return
        if self.on_message_callback_user:
            self.on_message_callback_user(data)

    def _user_market_ids_for_subscription(self) -> List[str]:
        """Deduplicated condition IDs for user channel (API expects a string array, never [""])."""
        seen: set[str] = set()
        out: List[str] = []
        for x in ([self.current_market_id] if self.current_market_id else []) + list(self._user_markets):
            if x and x not in seen:
                seen.add(x)
                out.append(x)
        return out

    def _send_user_subscription(self, markets: Optional[List[str]] = None) -> bool:
        """
        Initial user channel subscribe: auth + type + markets (array of condition IDs).
        Polymarket closes the socket if no valid subscription is sent soon after connect.
        """
        creds = self.poly_client.get_api_creds() if self.poly_client else None
        if not creds:
            return False

        market_ids = markets if markets is not None else self._user_market_ids_for_subscription()
        return self._push_user_control({
            "kind": "subscribe",
            "markets": market_ids,
            "auth": {
                "apiKey": creds.get("apiKey"),
                "secret": creds.get("secret"),
                "passphrase": creds.get("passphrase"),
            },
        })

    def subscribe_to_user_markets(self, market_id: Union[str, List[str]]) -> bool:
        """
        Dynamic subscribe: {"markets": [...], "operation": "subscribe"} per Polymarket docs.
        Use condition_id(s), not asset IDs.
        """
        if isinstance(market_id, str):
            ids = [market_id] if market_id else []
        else:
            ids = [m for m in market_id if m]
        if not ids:
            return True
        for m in ids:
            if m not in self._user_markets:
                self._user_markets.append(m)
        if self.connected_user:
            return self._push_user_control({"kind": "subscribe_update", "markets": ids})
        return self._send_user_subscription()

    def unsubscribe_from_user_markets(self, condition_ids: List[str]) -> bool:
        """Unsubscribe from condition IDs (dynamic unsubscribe)."""
        if not condition_ids:
            return True
        for c in condition_ids:
            if c in self._user_markets:
                self._user_markets.remove(c)
        if not self.connected_user:
            return True
        return self._push_user_control({"kind": "unsubscribe", "markets": list(condition_ids)})

    def is_user_websocket_connected(self) -> bool:
        """Check if User WebSocket worker reports an open socket."""
        if self._ws_user_proc is None or not self._ws_user_proc.is_alive():
            return False
        return self.connected_user

    def set_websocket_callbacks(
        self,
        on_message: Optional[Callable] = None,
        on_connect: Optional[Callable] = None,
        on_disconnect: Optional[Callable] = None,
        on_error: Optional[Callable] = None,
        *,
        on_message_user: Optional[Callable] = None,
        on_connect_user: Optional[Callable] = None,
        on_disconnect_user: Optional[Callable] = None,
        on_error_user: Optional[Callable] = None,
    ):
        """
        Set WebSocket callback functions.

        Market channel: order book, best bid/ask, etc.
        User channel: order placements, trades, fills.

        Args:
            on_message: Callback for market messages (receives message dict)
            on_connect: Callback for market connection opened
            on_disconnect: Callback for market connection closed (receives code, msg)
            on_error: Callback for market errors
            on_message_user: Callback for user events (order, trade updates)
            on_connect_user: Callback for user connection opened
            on_disconnect_user: Callback for user connection closed
            on_error_user: Callback for user errors
        """
        self.on_message_callback = on_message
        self.on_connect_callback = on_connect
        self.on_disconnect_callback = on_disconnect
        self.on_error_callback = on_error
        self.on_message_callback_user = on_message_user
        self.on_connect_callback_user = on_connect_user
        self.on_disconnect_callback_user = on_disconnect_user
        self.on_error_callback_user = on_error_user
    
    def get_token_ids(self, market: Optional[Dict[Any, Any]] = None) -> Optional[Dict[str, str]]:
        """
        Get Up and Down token IDs from market data using clobTokenIds
        
        Args:
            market: Market data dictionary from Gamma API. If None, returns None
            
        Returns:
            Dictionary with 'up_token_id' and 'down_token_id' keys, or None if not found
        """
        if not market:
            return None
        
        try:
            # Extract token IDs from market data
            markets = market.get('markets', [])

            if not markets or len(markets) == 0:
                print("Market data does not contain markets array")
                return None
            
            # Get the first market (should be the main market)
            main_market = markets[0]
            clob_token_ids_raw = main_market.get('clobTokenIds', None)
            
            if clob_token_ids_raw is None:
                print("Market does not contain clobTokenIds")
                return None
            
            # clobTokenIds might be a stringified JSON array, parse it if needed
            if isinstance(clob_token_ids_raw, str):
                try:
                    clob_token_ids = json.loads(clob_token_ids_raw)
                except json.JSONDecodeError:
                    print(f"Failed to parse clobTokenIds as JSON: {clob_token_ids_raw}")
                    return None
            elif isinstance(clob_token_ids_raw, list):
                clob_token_ids = clob_token_ids_raw
            else:
                print(f"clobTokenIds is not a string or list: {type(clob_token_ids_raw)}")
                return None

            if len(clob_token_ids) < 2:
                print(f"Market does not have enough clobTokenIds: {clob_token_ids}")
                return None
            
            # Extract Up and Down token IDs
            self.up_token_id = clob_token_ids[0]
            self.down_token_id = clob_token_ids[1]
            
            if self.up_token_id and self.down_token_id:
                return {
                    'up_token_id': self.up_token_id,
                    'down_token_id': self.down_token_id
                }
            else:
                print(f"Could not extract token IDs from clobTokenIds: {clob_token_ids}")
                return None
                
        except Exception as e:
            print(f"Error extracting token IDs: {e}")
            import traceback
            traceback.print_exc()
            return None
