"""
Polymarket Chainlink price streams via Polymarket RTDS (no Chainlink API keys).

Subscribes to:
- ``prices.crypto.chainlink`` → benchmark → ``config.CURRENT_PRICE``
- ``prices.crypto.chainlink.twap`` (30s) → ``config.CURRENT_TWAP_PRICE`` (settlement only)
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
    from polymarket.streams import CryptoPricesChainlinkTwapSpec, CryptoPricesSpec

    POLYMARKET_CHAINLINK_AVAILABLE = True
except ImportError:
    AsyncPublicClient = None  # type: ignore[assignment,misc]
    CryptoPricesChainlinkTwapSpec = None  # type: ignore[assignment,misc]
    CryptoPricesSpec = None  # type: ignore[assignment,misc]
    POLYMARKET_CHAINLINK_AVAILABLE = False

# Back-compat alias used elsewhere in the repo.
POLYMARKET_TWAP_AVAILABLE = POLYMARKET_CHAINLINK_AVAILABLE


def _asset_to_symbol(asset: str) -> str:
    a = (asset or "btc").strip().lower() or "btc"
    return f"{a}/usd"


class PolymarketTwapClient:
    """Polymarket RTDS: Chainlink benchmark + TWAP-30 background streams."""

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

        self._last_benchmark: Optional[float] = None
        self._last_twap: Optional[float] = None
        self._last_benchmark_ts_ms: Optional[int] = None
        self._last_twap_ts_ms: Optional[int] = None

    @property
    def last_price(self) -> Optional[float]:
        """Last TWAP price (legacy alias)."""
        return self._last_twap

    @property
    def last_obs_ts_ms(self) -> Optional[int]:
        return self._last_twap_ts_ms

    def start(self) -> None:
        if self._running:
            return
        if not POLYMARKET_CHAINLINK_AVAILABLE:
            logger.warning(
                "polymarket-client not installed; Chainlink streams disabled. "
                "pip install polymarket-client"
            )
            return
        self._running = True
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run_thread,
            name="polymarket-chainlink",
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

    def wait_for_benchmark(self, timeout_sec: float = 15.0) -> Optional[float]:
        """Block until a positive Chainlink benchmark price arrives."""
        deadline = time.time() + timeout_sec
        while time.time() < deadline:
            px = config.CURRENT_PRICE
            if px and px > 0:
                return float(px)
            time.sleep(0.2)
        return None

    def wait_for_twap(self, timeout_sec: float = 15.0) -> Optional[float]:
        """Block until a positive TWAP price arrives (use after market end)."""
        deadline = time.time() + timeout_sec
        while time.time() < deadline:
            px = config.CURRENT_TWAP_PRICE
            if px and px > 0:
                return float(px)
            time.sleep(0.2)
        return None

    def wait_for_price(self, timeout_sec: float = 15.0) -> Optional[float]:
        """Legacy alias → ``wait_for_twap``."""
        return self.wait_for_twap(timeout_sec)

    def _run_thread(self) -> None:
        while self._running and not self._stop.is_set():
            try:
                asyncio.run(self._stream_loop())
            except Exception:
                logger.exception("Polymarket Chainlink stream error")
            if self._stop.is_set() or not self._running:
                break
            logger.warning("Polymarket Chainlink stream ended; reconnecting in 5s")
            time.sleep(5.0)

    async def _stream_loop(self) -> None:
        assert AsyncPublicClient is not None
        assert CryptoPricesSpec is not None
        assert CryptoPricesChainlinkTwapSpec is not None

        specs = [
            CryptoPricesSpec(topic="prices.crypto.chainlink", symbols=[self.symbol]),
            CryptoPricesChainlinkTwapSpec(
                window_seconds=self.window_seconds,
                symbols=[self.symbol],
            ),
        ]
        async with AsyncPublicClient() as client:
            async with await client.subscribe(specs) as stream:
                if self._debug:
                    print(
                        f"✅ Polymarket Chainlink streams connected "
                        f"({self.symbol}, benchmark + TWAP {self.window_seconds}s)"
                    )
                async for event in stream:
                    if self._stop.is_set():
                        break
                    topic = getattr(event, "topic", "")
                    payload = event.payload
                    try:
                        price = float(payload.value)
                    except (TypeError, ValueError):
                        continue
                    if price <= 0:
                        continue
                    obs_ms = getattr(payload, "timestamp", None)

                    if topic == "prices.crypto.chainlink":
                        config.CURRENT_PRICE = price
                        self._last_benchmark = price
                        if obs_ms is not None:
                            config.CURRENT_PRICE_TS_MS = float(obs_ms)
                            self._last_benchmark_ts_ms = int(obs_ms)
                    elif topic == "prices.crypto.chainlink.twap":
                        config.CURRENT_TWAP_PRICE = price
                        self._last_twap = price
                        if obs_ms is not None:
                            config.CURRENT_TWAP_TS_MS = float(obs_ms)
                            self._last_twap_ts_ms = int(obs_ms)
