#!/usr/bin/env python3
"""Stream realtime BTC price from Chainlink Data Streams using py_chainlink_streams."""
import asyncio
import logging
import os
import statistics
import sys
import time
from collections import deque
from pathlib import Path
import threading
from typing import Callable, Optional, List, Tuple

# Ensure project root is on path so src.config can be found (whether run from root or src/)
_root = Path(__file__).resolve().parent.parent.parent.parent
if str(_root) not in sys.path:
    sys.path.insert(0, str(_root))
try:
    from dotenv import load_dotenv  # pyright: ignore[reportMissingImports]
    load_dotenv(_root / ".env")
except ImportError:
    pass

import config.config as config

try:
    from py_chainlink_streams import ChainlinkClient as ChainlinkStreamsClient, ChainlinkConfig, ReportResponse  # pyright: ignore[reportMissingImports]
    CHAINLINK_STREAMS_AVAILABLE = True
except ImportError:
    ChainlinkStreamsClient = None  # type: ignore[assignment]
    ChainlinkConfig = None  # type: ignore[assignment]
    ReportResponse = None  # type: ignore[assignment]
    CHAINLINK_STREAMS_AVAILABLE = False

logger = logging.getLogger(__name__)

# Delay between full stream restarts after library exhausts its reconnects (seconds)
STREAM_RESTART_DELAY = 5


def _decode_v2_report_data(report_blob: bytes) -> dict:
    """Decode v2 report blob (TWAP feeds). py_chainlink_streams only supports v3."""
    from eth_abi import decode  # pyright: ignore[reportMissingImports]

    types = [
        "bytes32",  # feedId
        "uint32",   # validFromTimestamp
        "uint32",   # observationsTimestamp
        "uint192",  # nativeFee
        "uint192",  # linkFee
        "uint32",   # expiresAt
        "int192",   # benchmarkPrice (TWAP)
    ]
    decoded = decode(types, report_blob)
    return {
        "observationsTimestamp": decoded[2],
        "benchmarkPrice": decoded[6],
    }


def _extract_report_price(report: "ReportResponse") -> tuple[float, Optional[int]]:
    """Decode benchmark (v3) or TWAP (v2) price from a Chainlink report."""
    schema = ReportResponse.get_schema_version(report.feed_id)
    if schema == 3:
        prices = report.get_decoded_prices()
        obs_ts = prices.get("observationsTimestamp")
        return float(prices.get("benchmarkPrice", 0.0)), int(obs_ts) if obs_ts is not None else None
    if schema == 2:
        structure = ReportResponse._decode_report_structure(report.full_report)
        data = _decode_v2_report_data(structure["reportBlob"])
        price = ReportResponse.convert_fixed_point_to_decimal(data["benchmarkPrice"])
        return price, int(data.get("observationsTimestamp", report.observations_timestamp))
    raise ValueError(f"Unsupported Chainlink report schema v{schema} for feed {report.feed_id}")


class ChainlinkClient:
    def __init__(
        self,
        feed_id: str,
        start_stream_thread: bool = True,
        price_config_key: str = "CURRENT_PRICE",
    ):
        self.streams_config = None
        self.client = None
        self.feed_id = feed_id
        self.feed_ids = [feed_id] if feed_id else []
        self.price_config_key = price_config_key
        self._price_history: deque = deque(maxlen=3000)
        self._last_price: Optional[float] = None
        self._last_update_time: Optional[int] = None
        self.running = True

        api_key = (os.getenv("CHAINLINK_STREAMS_API_KEY") or "").strip()
        api_secret = (os.getenv("CHAINLINK_STREAMS_API_SECRET") or "").strip()
        has_creds = bool(api_key and api_secret)

        if CHAINLINK_STREAMS_AVAILABLE and ChainlinkConfig is not None and ChainlinkStreamsClient is not None and has_creds:
            self.streams_config = ChainlinkConfig(
                api_key=api_key,
                api_secret=api_secret,
                ws_max_reconnect=999999,  # effectively infinite; we still restart in _stream loop if needed
            )
            self.client = ChainlinkStreamsClient(self.streams_config)
        else:
            if not CHAINLINK_STREAMS_AVAILABLE:
                logger.warning("py_chainlink_streams is not installed; Chainlink stream features are disabled.")
            elif not has_creds:
                logger.warning("CHAINLINK_STREAMS_API_KEY/SECRET missing; Chainlink stream features are disabled.")
            else:
                logger.warning("Chainlink streams client unavailable; stream features are disabled.")

        if not self.feed_id:
            logger.warning(
                "Chainlink feed_id missing for %s; stream and historical fetch disabled.",
                self.price_config_key,
            )

        if start_stream_thread and self.client is not None and self.feed_id:
            self.thread = threading.Thread(
                target=self._stream,
                daemon=True,
                name=f"chainlink-{self.price_config_key}",
            )
            self.thread.start()

    def _price_at_ago_ms(self, history: List[Tuple[int, float]], now_ms: int, ago_ms: int) -> Optional[float]:
        """Return price from history closest to (now_ms - ago_ms)."""
        target = now_ms - ago_ms
        if not history:
            return None
        best_price: Optional[float] = None
        best_diff = float("inf")
        for ts, price in history:
            diff = abs(ts - target)
            if diff < best_diff:
                best_diff = diff
                best_price = price
        return best_price

    @property
    def last_price(self) -> Optional[float]:
        """Last received trade price, or None if no update yet."""
        return self._last_price

    @property
    def last_update_time(self) -> Optional[int]:
        """Timestamp (ms) of last price update, or None."""
        return self._last_update_time

    def get_price_at_timestamp(self, timestamp: int | float | str) -> float:
        """
        Get the Chainlink Data Streams benchmark price for this feed at a specific Unix timestamp (seconds).

        Uses the authenticated Data Streams API to fetch the report at the given time
        and returns the decoded benchmark price.
        """
        if not self.feed_id:
            raise ValueError("feed_id is not set; cannot get report")
        if self.client is None:
            logger.warning("Chainlink client unavailable; returning 0.0 for get_price_at_timestamp.")
            return 0.0
        # Data Streams expects Unix seconds as an integer string/number.
        try:
            ts_int = int(float(timestamp))
        except (TypeError, ValueError):
            logger.warning("Invalid timestamp for Chainlink report: %r", timestamp)
            return 0.0
        report = self.client.get_report(self.feed_id, ts_int)
        price, _obs_ts = _extract_report_price(report)
        return price

    def _stream(self) -> None:
        if self.client is None:
            logger.warning("Chainlink stream unavailable; _stream exiting.")
            return
        while self.running:
            try:
                if not self.feed_ids:
                    logger.warning("No feed_id configured; stream not started.")
                    break
                asyncio.run(
                    self.client.stream_with_status_callback(
                        self.feed_ids,
                        self._process_report,
                        status_callback=self._on_connection_status,
                    )
                )
            except Exception as e:
                logger.exception("Stream error: %s", e)
            if self.running:
                logger.warning("Connection lost. Restarting stream in %ss...", STREAM_RESTART_DELAY)
                time.sleep(STREAM_RESTART_DELAY)

    def _on_connection_status(self, is_connected: bool, host: str, _origin: str) -> None:
        if is_connected:
            logger.info("Chainlink stream connected to %s (%s)", host, self.price_config_key)
        else:
            logger.warning("Chainlink stream disconnected from %s (%s)", host, self.price_config_key)

    async def _process_report(self, report_data: dict) -> None:
        if ReportResponse is None:
            return
        try:
            report = ReportResponse.from_dict(report_data)
            price, obs_ts = _extract_report_price(report)
        except Exception:
            logger.exception("Failed to decode Chainlink report for %s", self.price_config_key)
            return
        self._last_price = price
        if obs_ts is not None:
            self._last_update_time = int(obs_ts) * 1000
        setattr(config, self.price_config_key, price)
