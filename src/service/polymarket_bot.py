"""
PolymarketBot - Trading bot for Polymarket BTC 5-minute up/down markets
Uses PolyClient for trading operations and PolyRelayerClient for on-chain operations
"""
import json
import os
from zoneinfo import ZoneInfo
# from client.chainlink_client.chainlink_client import ChainlinkClient
from client.binance_client.binance_client import BinanceClient
# from client.coinbase_client.coinbase_client import CoinbaseClient
from client.chainlink_client.chainlink_client import ChainlinkClient
from client.coinbase_client.coinbase_client import CoinbaseClient
import config.config as config
import websocket  # pyright: ignore[reportMissingImports]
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


class PolymarketBot:
    """
    Trading bot for Polymarket BTC 5-minute up/down markets
    
    This class provides a unified interface for:
    - Trading operations via PolyClient (market/limit orders)
    - On-chain operations via PolyRelayerClient (merge/redeem tokens)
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
        self.coinbase_client = CoinbaseClient()
        self.coinbase_client.start()
        self.chainlink_client = ChainlinkClient(feed_id=(os.getenv("CHAINLINK_BTC_FEED_ID") or "").strip())
        self.ws = None
        self.ws_thread = None
        self.connected = False
        self.running = False

        # User WebSocket (order/trade updates)
        self.ws_user = None
        self.ws_user_thread = None
        self.connected_user = False
        self._user_markets: List[str] = []  # condition IDs to subscribe to
        self._user_ping_stop: Optional[threading.Event] = None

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
        """
        Connect to Polymarket CLOB WebSocket
        
        Args:
            ws_url: WebSocket URL (defaults to CLOB_WS_URL env var)
            debug: Enable debug mode
            
        Returns:
            True if connected successfully, False otherwise
        """
        if not WEBSOCKET_AVAILABLE:
            print("Error: websocket-client not installed. Install with: pip install websocket-client")
            return False
        
        # Only skip if we truly have a live socket (avoids stale connected flag / dead ws ref)
        if self.connected and self.ws is not None:
            return True

        # After remote disconnect, _on_close sets connected=False but self.ws may still hold the old app.
        # Close and clear before opening a new connection so reconnect_websocket works reliably.
        if self.ws is not None:
            self.running = False
            try:
                self.ws.close()
            except Exception:
                pass
            self.ws = None
            time.sleep(0.2)
        
        ws_url = ws_url or self.ws_url
        if not ws_url:
            print("Error: WebSocket URL not provided. Set CLOB_WS_URL environment variable or pass ws_url parameter.")
            return False
        
        self._debug = debug
        
        self.ws = websocket.WebSocketApp(
            ws_url,
            on_message=self._on_message,
            on_error=self._on_error,
            on_close=self._on_close,
            on_open=self._on_open
        )

        self.running = True

        # User WebSocket (optional, requires API creds)
        creds = self.poly_client.get_api_creds() if self.poly_client else None
        if creds and self.ws_url_user:
            if self._user_ping_stop is not None:
                self._user_ping_stop.set()
            self._user_ping_stop = threading.Event()

            self.ws_user = websocket.WebSocketApp(
                self.ws_url_user,
                on_message=self._on_message_user,
                on_error=self._on_error_user,
                on_close=self._on_close_user,
                on_open=self._on_open_user
            )

            def run_ws_user():
                try:
                    self.ws_user.run_forever(ping_interval=15, ping_timeout=10)
                except Exception as e:
                    self.connected_user = False
                    if self._debug:
                        print(f"User WebSocket error: {e}")

            self.ws_user_thread = threading.Thread(target=run_ws_user, daemon=True)
            # self.ws_user_thread.start()

            def user_text_ping_loop():
                stop = self._user_ping_stop
                if stop is None:
                    return
                while not stop.wait(10.0):
                    if not self.ws_user or not self.connected_user:
                        continue
                    try:
                        self.ws_user.send("PING")
                    except Exception:
                        break

            threading.Thread(target=user_text_ping_loop, daemon=True).start()
        else:
            if self._debug and not creds:
                print("User WebSocket skipped: no API creds (set CLOB_API_KEY/SECRET/PASSPHRASE or derive from wallet)")
        
        def run_ws():
            try:
                self.ws.run_forever(
                    ping_interval=15,
                    ping_timeout=10
                )
            except Exception as e:
                self.connected = False
                if self._debug:
                    print(f"WebSocket error: {e}")
        
        self.ws_thread = threading.Thread(target=run_ws, daemon=True)
        self.ws_thread.start()
        
        # Wait for connection
        timeout = 15
        start_time = time.time()
        while not self.connected and (time.time() - start_time) < timeout:
            time.sleep(0.1)
        
        if not self.connected:
            return False
        
        return True
    
    def disconnect_websocket(self):
        """Disconnect from WebSockets (market and user)"""
        self.running = False
        self.connected = False
        self.connected_user = False
        if self._user_ping_stop is not None:
            self._user_ping_stop.set()
            self._user_ping_stop = None
        if self.ws:
            try:
                self.ws.close()
            except Exception:
                pass
            self.ws = None
        if self.ws_user:
            try:
                self.ws_user.close()
            except Exception:
                pass
            self.ws_user = None

    def reconnect_websocket(self, ws_url: Optional[str] = None, debug: bool = False) -> bool:
        """
        Disconnect (if needed) and connect again. Use when connection was lost.
        Returns True if reconnected successfully.
        """
        self.disconnect_websocket()
        time.sleep(1)
        return self.connect_websocket(ws_url=ws_url, debug=debug)

    def is_websocket_connected(self) -> bool:
        """Check if WebSocket is connected"""
        return self.connected
    
    def _on_message(self, ws, message):
        """Handle incoming WebSocket messages"""
        if not message or len(message) == 0:
            return
        
        # Skip binary ping/pong frames
        if isinstance(message, bytes):
            return
        
        try:
            data = json.loads(message)
            
            # Handle if data is a list (array of events)
            if isinstance(data, list):
                for item in data:
                    self._process_message(item)
            else:
                self._process_message(data)
                
        except json.JSONDecodeError:
            # Skip non-JSON messages (like ping/pong)
            pass
        except Exception as e:
            if hasattr(self, '_debug') and self._debug:
                print(f"Error processing message: {e}")
            if self.on_error_callback:
                self.on_error_callback(e)
    
    def subscribe_to_market(self, asset_ids: List[str]) -> bool:
        """
        Subscribe to order book updates for the given token/asset IDs.
        Use this on initial connect. For switching to a new market after connect,
        use unsubscribe_from_market(old_ids) then subscribe_to_market_update(new_ids).
        """
        if not self.ws or not self.connected:
            return False
        msg = {"type": "market", "assets_ids": asset_ids, "custom_feature_enabled": True}
        try:
            self.ws.send(json.dumps(msg))
            return True
        except Exception:
            return False

    def unsubscribe_from_market(self, asset_ids: List[str]) -> bool:
        """
        Unsubscribe from the given asset IDs (dynamic update, no reconnect).
        Call before subscribe_to_market_update when switching to the next market.
        """
        if not self.ws or not self.connected:
            return False
        if not asset_ids:
            return True
        msg = {"type": "market", "assets_ids": asset_ids, "operation": "unsubscribe"}
        try:
            self.ws.send(json.dumps(msg))
            return True
        except Exception:
            return False

    def subscribe_to_market_update(self, asset_ids: List[str]) -> bool:
        """
        Subscribe to additional asset IDs (dynamic update, no reconnect).
        Use when switching to the next market after unsubscribe_from_market.
        """
        if not self.ws or not self.connected:
            return False
        if not asset_ids:
            return True
        msg = {"type": "market", "assets_ids": asset_ids, "operation": "subscribe", "custom_feature_enabled": True}
        try:
            self.ws.send(json.dumps(msg))
            return True
        except Exception:
            return False

    def _process_message(self, data: Dict):
        """Process a single message object — forward to user callback only."""
        if not isinstance(data, dict):
            return
        if self.on_message_callback:
            self.on_message_callback(data)
    
    def _on_open(self, ws):
        """Handle WebSocket connection opened"""
        self.connected = True
        if self.on_connect_callback:
            self.on_connect_callback()
    
    def _on_close(self, ws, close_status_code, close_msg):
        """Handle WebSocket connection closed"""
        self.connected = False
        if self.on_disconnect_callback:
            self.on_disconnect_callback(close_status_code, close_msg)
    
    def _on_error(self, ws, error):
        """Handle WebSocket errors"""
        if self.on_error_callback:
            self.on_error_callback(error)
        elif hasattr(self, '_debug') and self._debug:
            print(f"WebSocket error: {error}")

    def _on_message_user(self, ws, message):
        """Handle incoming User WebSocket messages (order/trade updates)"""
        if not message or len(message) == 0:
            return
        if isinstance(message, bytes):
            return
        try:
            data = json.loads(message)
            # print(f"User WebSocket message: {data}")
            if isinstance(data, list):
                for item in data:
                    self._process_message_user(item)
            else:
                self._process_message_user(data)
        except json.JSONDecodeError:
            pass
        except Exception as e:
            if hasattr(self, '_debug') and self._debug:
                print(f"Error processing user message: {e}")
            if self.on_error_callback_user:
                self.on_error_callback_user(e)

    def _process_message_user(self, data: Dict):
        """Forward user channel event to callback."""
        if not isinstance(data, dict):
            return
        if self.on_message_callback_user:
            self.on_message_callback_user(data)

    def _on_open_user(self, ws):
        """Handle User WebSocket connection opened — must subscribe immediately or CLOB drops it."""
        self.connected_user = True
        self._send_user_subscription()
        if self.on_connect_callback_user:
            self.on_connect_callback_user()

    def _on_close_user(self, ws, close_status_code, close_msg):
        """Handle User WebSocket connection closed"""
        self.connected_user = False
        if self.on_disconnect_callback_user:
            self.on_disconnect_callback_user(close_status_code, close_msg)

    def _on_error_user(self, ws, error):
        """Handle User WebSocket errors"""
        if self.on_error_callback_user:
            self.on_error_callback_user(error)
        elif hasattr(self, '_debug') and self._debug:
            print(f"User WebSocket error: {error}")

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
        if not self.ws_user or not self.connected_user:
            return False
        creds = self.poly_client.get_api_creds() if self.poly_client else None
        if not creds:
            return False

        market_ids = markets if markets is not None else self._user_market_ids_for_subscription()
        msg = {
            "auth": {
                "apiKey": creds.get("apiKey"),
                "secret": creds.get("secret"),
                "passphrase": creds.get("passphrase"),
            },
            "markets": market_ids,
            "type": "user",
        }
        try:
            self.ws_user.send(json.dumps(msg))
            return True
        except Exception:
            return False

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
        if not (self.connected_user and self.ws_user):
            return False
        msg = {"markets": ids, "operation": "subscribe"}
        try:
            self.ws_user.send(json.dumps(msg))
            return True
        except Exception:
            return False

    def unsubscribe_from_user_markets(self, condition_ids: List[str]) -> bool:
        """Unsubscribe from condition IDs (dynamic unsubscribe)."""
        if not condition_ids:
            return True
        for c in condition_ids:
            if c in self._user_markets:
                self._user_markets.remove(c)
        if not (self.connected_user and self.ws_user):
            return False
        msg = {"markets": condition_ids, "operation": "unsubscribe"}
        try:
            self.ws_user.send(json.dumps(msg))
            return True
        except Exception:
            return False

    def is_user_websocket_connected(self) -> bool:
        """Check if User WebSocket is connected"""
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
