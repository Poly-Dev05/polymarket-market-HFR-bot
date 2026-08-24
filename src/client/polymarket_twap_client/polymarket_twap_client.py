"""
Polymarket Chainlink TWAP-30 stream via Polymarket RTDS (no Chainlink API keys).

For 5-minute BTC UP/DOWN markets, Polymarket resolves using Chainlink TWAP-30
(beat at open, settlement at end). This client subscribes to
``prices.crypto.chainlink.twap`` (30s) and mirrors values into
``config.CURRENT_TWAP_PRICE`` and ``config.CURRENT_PRICE`` (legacy alias).
"""
from __future__ import annotations

import asyncio
import logging
import os
import sys
import threading
import time
from pathlib import Path
from typing import Optional

_src = Path(__file__).resolve().parent.parent.parent
if str(_src) not in sys.path:
    sys.path.insert(0, str(_src))

import config.config as config

logger = logging.getLogger(__name__)

try:
    from polymarket import AsyncPublicClient
    from polymarket.streams import CryptoPricesChainlinkTwapSpec

    POLYMARKET_CHAINLINK_AVAILABLE = True
except ImportError:
    AsyncPublicClient = None  # type: ignore[assignment,misc]
    CryptoPricesChainlinkTwapSpec = None  # type: ignore[assignment,misc]
    POLYMARKET_CHAINLINK_AVAILABLE = False

# Back-compat alias used elsewhere in the repo.
POLYMARKET_TWAP_AVAILABLE = POLYMARKET_CHAINLINK_AVAILABLE


def _asset_to_symbol(asset: str) -> str:
    a = (asset or "btc").strip().lower() or "btc"
    return f"{a}/usd"


class PolymarketTwapClient:
    """Polymarket RTDS: Chainlink TWAP-30 background stream."""

    def __init__(
        self,
        window_seconds: int = 30,
        symbol: Optional[str] = None,
        debug: bool = False,
    ) -> None:
        self.window_seconds = int(window_seconds)
        self.symbol = symbol or _asset_to_symbol(os.getenv("ASSET", "btc"))
        self._debug = debug

        self._thread: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._running = False

        self._last_twap: Optional[float] = None
        self._last_twap_ts_ms: Optional[int] = None

    @property
    def last_price(self) -> Optional[float]:
        """Last TWAP-30 price."""
        return self._last_twap

    @property
    def last_obs_ts_ms(self) -> Optional[int]:
        return self._last_twap_ts_ms

    def start(self) -> None:
        if self._running:
            return
        if not POLYMARKET_CHAINLINK_AVAILABLE:
            logger.warning(
                "polymarket-client not installed; Chainlink TWAP stream disabled. "
                "pip install polymarket-client"
            )
            return
        self._running = True
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run_thread,
            name="polymarket-chainlink-twap",
            daemon=True,
        )
        self._thread.start()

    def stop(self) -> None:
        self._running = False
        self._stop.set()
        if self._thread is not None:
            try:
                self._thread.join(timeout=3.0)
            except Exception:
                pass
            self._thread = None

    def wait_for_twap(self, timeout_sec: float = 15.0) -> Optional[float]:
        """Block until a positive Chainlink TWAP-30 price arrives."""
        deadline = time.time() + timeout_sec
        while time.time() < deadline:
            px = config.CURRENT_TWAP_PRICE
            if px and px > 0:
                return float(px)
            time.sleep(0.2)
        return None

    def wait_for_benchmark(self, timeout_sec: float = 15.0) -> Optional[float]:
        """Legacy alias → ``wait_for_twap`` (beat/settlement use TWAP-30)."""
        return self.wait_for_twap(timeout_sec)

    def wait_for_price(self, timeout_sec: float = 15.0) -> Optional[float]:
        """Legacy alias → ``wait_for_twap``."""
        return self.wait_for_twap(timeout_sec)

    def _set_twap(self, price: float, obs_ms: object) -> None:
        config.CURRENT_TWAP_PRICE = price
        config.CURRENT_PRICE = price  # legacy alias
        self._last_twap = price
        if obs_ms is not None:
            ts = float(obs_ms)
            config.CURRENT_TWAP_TS_MS = ts
            config.CURRENT_PRICE_TS_MS = ts  # legacy alias
            self._last_twap_ts_ms = int(obs_ms)

    def _run_thread(self) -> None:
        while self._running and not self._stop.is_set():
            try:
                asyncio.run(self._stream_loop())
            except Exception:
                logger.exception("Polymarket Chainlink TWAP stream error")
            if self._stop.is_set() or not self._running:
                break
            logger.warning("Polymarket Chainlink TWAP stream ended; reconnecting in 5s")
            time.sleep(5.0)

    async def _stream_loop(self) -> None:
        assert AsyncPublicClient is not None
        assert CryptoPricesChainlinkTwapSpec is not None

        specs = [
            CryptoPricesChainlinkTwapSpec(
                window_seconds=self.window_seconds,
                symbols=[self.symbol],
            ),
        ]
        async with AsyncPublicClient() as client:
            async with await client.subscribe(specs) as stream:
                if self._debug:
                    print(
                        f"✅ Polymarket Chainlink TWAP stream connected "
                        f"({self.symbol}, {self.window_seconds}s)"
                    )
                async for event in stream:
                    if self._stop.is_set():
                        break
                    payload = event.payload
                    try:
                        price = float(payload.value)
                    except (TypeError, ValueError):
                        continue
                    if price <= 0:
                        continue
                    self._set_twap(price, getattr(payload, "timestamp", None))
