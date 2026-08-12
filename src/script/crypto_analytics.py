"""
crypto_analytics.py — Coinbase BTC (or any ASSET-USD) short-window price analytics
and a transparent directional prediction for the *current* market.

Why this exists
---------------
The arb bot trades fixed-length markets (``MARKET_INTERVAL_SECONDS``, default
300s = 5 min) on whether the Coinbase price finishes UP or DOWN versus the
price at market open. To trade those markets well you want a *numeric* read on
how the underlying behaved over the immediately preceding markets — not a
chart. This tool fetches real Coinbase Exchange data and reports, per window:

* open / close / high (max) / low (min)
* net change and % change, total range and % range
* direction (UP / DOWN / FLAT)
* realized volatility (stdev of per-second returns, in $ and %)
* average price speed ($/s) and average |speed| ($/s)
* max upward / downward / absolute price move in a single second
* traded volume, trade count, and buy/sell pressure

It analyzes the three previous markets (by default the windows that started
15 min, 10 min, and 5 min ago) plus the live, in-progress market, then prints
a transparent, weighted prediction (UP/DOWN + confidence) for the current
market with the reasoning spelled out.

Data sources (public, no auth needed)
-------------------------------------
* ``/products/{sym}/candles`` (granularity=60) — robust OHLCV per minute.
* ``/products/{sym}/trades``  — tick data, paginated via the ``CB-AFTER``
  cursor, used for sub-minute (per-second) statistics.

Usage
-----
    python src/script/crypto_analytics.py                 # BTC, 5-min windows
    python src/script/crypto_analytics.py --asset eth     # ETH-USD
    python src/script/crypto_analytics.py --interval 300 --windows 3
    python src/script/crypto_analytics.py --json          # machine-readable

NOTE: this is a statistical, momentum-based read of recent price action. Crypto
is close to a random walk on a 5-minute horizon; treat the confidence as an
edge estimate, not a guarantee. Never size a trade as if the prediction is
certain.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import os
import statistics
import sys
import threading
import time
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Optional

import requests

COINBASE_REST_URL = "https://api.exchange.coinbase.com"
_HTTP_TIMEOUT = 10
_MAX_TRADE_PAGES = 60          # hard cap so we never paginate forever
_TRADE_PAGE_LIMIT = 1000       # Coinbase max page size for /trades


# ---------------------------------------------------------------------------
# Data fetching
# ---------------------------------------------------------------------------

def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


def fetch_candles(session: requests.Session, symbol: str, start: float, end: float) -> list[list[float]]:
    """Return 1-minute candles in [time, low, high, open, close, volume] form,
    sorted oldest -> newest. Empty list on failure."""
    url = f"{COINBASE_REST_URL}/products/{symbol}/candles"
    params = {"granularity": 60, "start": _iso(start), "end": _iso(end)}
    try:
        r = session.get(url, params=params, timeout=_HTTP_TIMEOUT)
        r.raise_for_status()
        data = r.json()
    except (requests.RequestException, ValueError):
        return []
    if not isinstance(data, list):
        return []
    rows = [c for c in data if isinstance(c, (list, tuple)) and len(c) >= 6]
    rows.sort(key=lambda c: c[0])
    return [[float(x) for x in c[:6]] for c in rows]


@dataclass
class Trade:
    ts: float          # epoch seconds (float, sub-second precision)
    price: float
    size: float
    side: str          # "buy" or "sell" (taker side as reported by Coinbase)
    tid: Optional[int] = None  # Coinbase trade_id (used to dedup REST vs WS)


def _parse_trade_time(s: str) -> float:
    # Coinbase: "2026-06-10T11:05:10.788778Z"
    s = s.replace("Z", "+00:00")
    return datetime.fromisoformat(s).timestamp()


def fetch_trades(session: requests.Session, symbol: str, since: float) -> list[Trade]:
    """Page backwards through /trades until we've covered everything at or after
    ``since`` (epoch seconds). Returns trades sorted oldest -> newest.

    Coinbase returns trades newest-first; the ``CB-AFTER`` response header is
    the cursor for the *older* page. We stop once the oldest trade on a page is
    older than ``since`` (or we hit the page cap / run out of pages).
    """
    url = f"{COINBASE_REST_URL}/products/{symbol}/trades"
    out: list[Trade] = []
    after: Optional[str] = None
    for _ in range(_MAX_TRADE_PAGES):
        params: dict = {"limit": _TRADE_PAGE_LIMIT}
        if after is not None:
            params["after"] = after
        try:
            r = session.get(url, params=params, timeout=_HTTP_TIMEOUT)
            r.raise_for_status()
            page = r.json()
        except (requests.RequestException, ValueError):
            break
        if not isinstance(page, list) or not page:
            break

        oldest_ts_on_page = math.inf
        for t in page:
            try:
                ts = _parse_trade_time(t["time"])
                tid = t.get("trade_id")
                out.append(Trade(
                    ts=ts,
                    price=float(t["price"]),
                    size=float(t["size"]),
                    side=str(t.get("side", "")),
                    tid=int(tid) if tid is not None else None,
                ))
                oldest_ts_on_page = min(oldest_ts_on_page, ts)
            except (KeyError, TypeError, ValueError):
                continue

        after = r.headers.get("CB-AFTER")
        if after is None or oldest_ts_on_page <= since:
            break
        # Be polite to the public rate limit (~10 req/s).
        time.sleep(0.12)

    out.sort(key=lambda t: t.ts)
    return out


# ---------------------------------------------------------------------------
# Per-window analytics
# ---------------------------------------------------------------------------

@dataclass
class WindowStats:
    label: str
    start: float
    end: float
    is_live: bool = False
    source: str = "trades"      # "trades" or "candles"

    open: Optional[float] = None
    close: Optional[float] = None
    high: Optional[float] = None
    low: Optional[float] = None
    net_change: Optional[float] = None
    pct_change: Optional[float] = None
    price_range: Optional[float] = None
    pct_range: Optional[float] = None
    direction: str = "N/A"

    volume: Optional[float] = None
    trade_count: int = 0
    buy_volume: float = 0.0
    sell_volume: float = 0.0
    buy_sell_ratio: Optional[float] = None  # buy_vol / sell_vol

    vol_dollar_per_s: Optional[float] = None   # stdev of per-second $ returns
    vol_pct_per_s: Optional[float] = None      # stdev of per-second % returns
    avg_speed: Optional[float] = None          # signed net $/s
    avg_abs_speed: Optional[float] = None       # mean |$ move per second|
    max_up_per_s: Optional[float] = None
    max_down_per_s: Optional[float] = None
    max_abs_per_s: Optional[float] = None
    seconds_observed: int = 0

    notes: list[str] = field(default_factory=list)


def _second_series(trades: list[Trade], start: float, end: float) -> list[tuple[int, float]]:
    """Collapse trades into (second, last_price) samples, then forward-fill so
    every elapsed second in [start, end) has a price. Returns sorted samples."""
    last_in_sec: dict[int, float] = {}
    for t in trades:
        last_in_sec[int(t.ts)] = t.price  # trades are time-sorted -> keeps last
    if not last_in_sec:
        return []
    s0, s1 = int(start), int(end)
    series: list[tuple[int, float]] = []
    prev = None
    for sec in range(s0, s1):
        if sec in last_in_sec:
            prev = last_in_sec[sec]
        if prev is not None:
            series.append((sec, prev))
    return series


def analyze_window_from_trades(label: str, start: float, end: float, trades: list[Trade], is_live: bool) -> WindowStats:
    w = trades_in = [t for t in trades if start <= t.ts < end]
    duration = max(end - start, 1.0)
    st = WindowStats(label=label, start=start, end=end, is_live=is_live, source="trades")

    if not trades_in:
        st.source = "none"
        st.notes.append("no trades returned for this window")
        return st

    prices = [t.price for t in trades_in]
    st.open = trades_in[0].price
    st.close = trades_in[-1].price
    st.high = max(prices)
    st.low = min(prices)
    st.net_change = st.close - st.open
    st.pct_change = (st.net_change / st.open * 100.0) if st.open else None
    st.price_range = st.high - st.low
    st.pct_range = (st.price_range / st.low * 100.0) if st.low else None
    st.direction = "UP" if st.net_change > 0 else ("DOWN" if st.net_change < 0 else "FLAT")

    st.trade_count = len(trades_in)
    st.volume = sum(t.size for t in trades_in)
    st.buy_volume = sum(t.size for t in trades_in if t.side == "buy")
    st.sell_volume = sum(t.size for t in trades_in if t.side == "sell")
    st.buy_sell_ratio = (st.buy_volume / st.sell_volume) if st.sell_volume > 0 else None
    st.avg_speed = st.net_change / duration

    series = _second_series(trades_in, start, end)
    st.seconds_observed = len(series)
    if len(series) >= 2:
        d_abs, d_pct = [], []
        max_up = -math.inf
        max_down = math.inf
        for (_, p0), (_, p1) in zip(series, series[1:]):
            d = p1 - p0
            d_abs.append(d)
            if p0:
                d_pct.append(d / p0)
            max_up = max(max_up, d)
            max_down = min(max_down, d)
        st.max_up_per_s = max(max_up, 0.0)
        st.max_down_per_s = min(max_down, 0.0)
        st.max_abs_per_s = max(abs(max_up), abs(max_down))
        st.avg_abs_speed = statistics.fmean(abs(x) for x in d_abs)
        if len(d_abs) >= 2:
            st.vol_dollar_per_s = statistics.pstdev(d_abs)
            st.vol_pct_per_s = statistics.pstdev(d_pct) * 100.0 if d_pct else None
    return st


def analyze_window_from_candles(label: str, start: float, end: float, candles: list[list[float]], is_live: bool) -> WindowStats:
    """Fallback when tick data doesn't reach this far back. Uses 1-min OHLCV."""
    st = WindowStats(label=label, start=start, end=end, is_live=is_live, source="candles")
    rows = [c for c in candles if start <= c[0] < end]
    if not rows:
        st.source = "none"
        st.notes.append("no candles for this window")
        return st
    rows.sort(key=lambda c: c[0])
    st.open = rows[0][3]
    st.close = rows[-1][4]
    st.high = max(c[2] for c in rows)
    st.low = min(c[1] for c in rows)
    st.net_change = st.close - st.open
    st.pct_change = (st.net_change / st.open * 100.0) if st.open else None
    st.price_range = st.high - st.low
    st.pct_range = (st.price_range / st.low * 100.0) if st.low else None
    st.direction = "UP" if st.net_change > 0 else ("DOWN" if st.net_change < 0 else "FLAT")
    st.volume = sum(c[5] for c in rows)
    st.avg_speed = st.net_change / max(end - start, 1.0)
    st.notes.append("per-second stats unavailable (candle fallback)")
    return st


# ---------------------------------------------------------------------------
# Prediction
# ---------------------------------------------------------------------------

@dataclass
class Prediction:
    direction: str
    confidence: float       # 0..100, prob of the chosen direction
    raw_score: float
    reasons: list[str] = field(default_factory=list)
    # Flip/chop regime read from the previous markets (filled by predict()).
    chop_score: float = 0.0     # 0..1, higher = more whipsaw/flip-prone
    regime: str = "N/A"         # "TREND" | "MIXED" | "CHOP/FLIP"
    flip_risk: str = "N/A"      # "LOW" | "MEDIUM" | "HIGH"
    # Volatility regime from previous markets (filled by predict()).
    vol_score: float = 0.0      # 0..1, higher = more volatile expected
    vol_status: str = "N/A"     # "LOW" | "NORMAL" | "HIGH"


@dataclass
class TradeDecision:
    """Selective-bet gate result: TRADE only when regime, edge, price, and signals align."""
    action: str                     # "TRADE" | "SKIP" | "WAIT"
    direction: Optional[str] = None # UP / DOWN (predicted side)
    fair_prob: float = 0.0          # 0..1 for chosen direction
    market_price: Optional[float] = None
    edge: float = 0.0               # fair_prob - market_price (in probability units)
    signals_agree: int = 0
    signal_detail: list[str] = field(default_factory=list)
    skip_reasons: list[str] = field(default_factory=list)
    regime_ok: bool = False
    confidence_ok: bool = False
    edge_ok: bool = False
    price_ok: bool = False
    signals_ok: bool = False


# Selective-bet thresholds (override via env in the arb bot).
MIN_FAIR_PROB = 0.53
MIN_EDGE = 0.12
MAX_ENTRY_PRICE = 0.40
MIN_CONFIDENCE_PCT = 53.0
MIN_SIGNALS_AGREE = 2
FLOW_RATIO_BULL = 1.05
FLOW_RATIO_BEAR = 0.95


@dataclass
class VolAssessment:
    """Expected volatility of the upcoming market from completed prior windows."""
    score: float            # 0..1
    status: str             # "LOW" | "NORMAL" | "HIGH" | "N/A"
    mean_pct_range: Optional[float] = None
    reasons: list[str] = field(default_factory=list)


# Baselines for normalising BTC window stats (tune from your logs).
_VOL_BASELINE_RANGE_PCT_5M = 0.10    # typical high-low % per 5m window
_VOL_BASELINE_STDEV_PCT = 0.008      # typical vol_pct_per_s (per-second, duration-invariant)
_VOL_BASELINE_SPIKE_USD = 20.0       # typical max_abs_per_s at ~$60k BTC


def _range_baseline_pct(w: WindowStats) -> float:
    """Scale the 5m range baseline to the window length (√time scaling)."""
    duration_factor = max((w.end - w.start) / 300.0, 1.0)
    return _VOL_BASELINE_RANGE_PCT_5M * math.sqrt(duration_factor)


def _window_vol_score(w: WindowStats) -> Optional[float]:
    """Normalised volatility score for one completed window (0..~1+)."""
    range_baseline = _range_baseline_pct(w)
    parts: list[float] = []
    if w.pct_range is not None and w.pct_range > 0:
        parts.append(0.40 * (w.pct_range / range_baseline))
    if w.vol_pct_per_s is not None and w.vol_pct_per_s > 0:
        parts.append(0.35 * (w.vol_pct_per_s / _VOL_BASELINE_STDEV_PCT))
    if w.max_abs_per_s is not None and w.max_abs_per_s > 0:
        parts.append(0.25 * (w.max_abs_per_s / _VOL_BASELINE_SPIKE_USD))
    if not parts:
        if w.pct_range is not None and w.pct_range > 0:
            return min(w.pct_range / range_baseline, 2.0)
        return None
    return sum(parts)


def assess_volatility(history: list[WindowStats]) -> VolAssessment:
    """Predict whether the new market will be HIGH or LOW volatility from prior windows."""
    usable = [w for w in history if w.net_change is not None]
    if not usable:
        return VolAssessment(0.0, "N/A", None, ["not enough completed markets for vol read"])

    scores = [s for w in usable if (s := _window_vol_score(w)) is not None]
    if not scores:
        return VolAssessment(0.0, "N/A", None, ["no volatility stats in prior windows"])

    score = statistics.fmean(scores)
    score = max(0.0, min(1.0, score))
    ranges = [w.pct_range for w in usable if w.pct_range is not None]
    mean_range = statistics.fmean(ranges) if ranges else None

    if score >= 0.70:
        status = "HIGH"
    elif score <= 0.30:
        status = "LOW"
    else:
        status = "NORMAL"

    reasons = [f"mean prior range: {mean_range:.3f}%" if mean_range else "mean prior range: N/A"]
    for w in usable:
        if w.pct_range is not None:
            reasons.append(f"{w.label}: range {w.pct_range:.3f}%")
    return VolAssessment(score, status, mean_range, reasons)


@dataclass
class ChopAssessment:
    """Will the next market be a 'flipchart' (price often up & down) or trend?

    Read purely from the completed previous markets. Higher ``score`` => more
    choppy / mean-reverting / whipsaw => momentum predictions are less reliable.
    """
    score: float            # 0..1, higher = choppier / more flip-prone
    regime: str             # "TREND" | "MIXED" | "CHOP/FLIP" | "N/A"
    flip_risk: str          # "LOW" | "MEDIUM" | "HIGH" | "N/A"
    alternation: float      # 0..1 fraction of UP/DOWN flips between markets
    efficiency: float       # 0..1 mean range efficiency (1 = clean trend)
    path_eff: Optional[float]  # 0..1 mean tick-path efficiency (1 = straight)
    reasons: list[str] = field(default_factory=list)


def _sub_windows_in_range(
    w: WindowStats, trades: list[Trade], segment_seconds: int,
) -> list[WindowStats]:
    """Split a continuous window into equal segments for intra-window flip detection."""
    n_seg = max(int((w.end - w.start) / segment_seconds), 1)
    out: list[WindowStats] = []
    for k in range(n_seg):
        seg_start = w.start + k * segment_seconds
        seg_end = min(seg_start + segment_seconds, w.end)
        if seg_end <= seg_start:
            continue
        sw = analyze_window_from_trades(f"seg-{k}", seg_start, seg_end, trades, is_live=False)
        if sw.net_change is not None:
            out.append(sw)
    return out


def _alternation_from_windows(windows: list[WindowStats]) -> tuple[float, int, int]:
    signs = [1 if w.net_change > 0 else (-1 if w.net_change < 0 else 0) for w in windows]
    pairs = [(a, b) for a, b in zip(signs, signs[1:]) if a != 0 and b != 0]
    flips = sum(1 for a, b in pairs if a != b)
    alternation = (flips / len(pairs)) if pairs else 0.0
    return alternation, flips, len(pairs)


def assess_chop(
    history: list[WindowStats],
    trades: Optional[list[Trade]] = None,
    interval: Optional[int] = None,
) -> ChopAssessment:
    """Estimate whether the upcoming market will whipsaw ('flipchart').

    For a single continuous prior window (e.g. 15m), direction alternation is
    measured on equal sub-segments inside that window. Range and tick-path
    efficiency use the full window.
    """
    usable = [w for w in history if w.net_change is not None]
    reasons: list[str] = []
    if not usable:
        return ChopAssessment(0.0, "N/A", "N/A", 0.0, 1.0, None,
                              ["not enough data to judge flip risk"])

    # 1) Direction alternation — sub-segments within one prior window, or across
    # multiple completed windows when history has more than one entry.
    if len(usable) == 1 and trades and interval and interval > 0:
        subs = _sub_windows_in_range(usable[0], trades, interval)
        if len(subs) >= 2:
            alternation, flips, n_pairs = _alternation_from_windows(subs)
            reasons.append(
                f"direction flips inside prior window: {flips}/{n_pairs} ({alternation*100:.0f}%)"
            )
        else:
            alternation, flips, n_pairs = 0.0, 0, 0
            reasons.append("not enough sub-segments in prior window for flip count")
    elif len(usable) >= 2:
        alternation, flips, n_pairs = _alternation_from_windows(usable)
        reasons.append(
            f"direction flips between windows: {flips}/{n_pairs} ({alternation*100:.0f}%)"
        )
    else:
        alternation, flips, n_pairs = 0.0, 0, 0
        reasons.append("single window, no sub-segment data — alternation skipped")

    # 2) Range efficiency: |net| / range on the prior window(s).
    ers = [min(abs(w.net_change) / w.price_range, 1.0)
           for w in usable if w.price_range and w.price_range > 0]
    efficiency = statistics.fmean(ers) if ers else 1.0

    # 3) Tick-path efficiency where per-second stats exist.
    path_vals = [min(abs(w.avg_speed) / w.avg_abs_speed, 1.0)
                 for w in usable
                 if w.avg_abs_speed and w.avg_abs_speed > 0 and w.avg_speed is not None]
    path_eff = statistics.fmean(path_vals) if path_vals else None

    eff_for_blend = path_eff if path_eff is not None else efficiency
    score = 0.45 * alternation + 0.55 * (1.0 - eff_for_blend)
    score = max(0.0, min(1.0, score))

    if score >= 0.60:
        regime, flip_risk = "CHOP/FLIP", "HIGH"
    elif score >= 0.40:
        regime, flip_risk = "MIXED", "MEDIUM"
    else:
        regime, flip_risk = "TREND", "LOW"

    reasons.append(f"range efficiency (1=clean trend): {efficiency:.2f}")
    if path_eff is not None:
        reasons.append(f"tick-path efficiency (1=straight): {path_eff:.2f}")
    return ChopAssessment(score, regime, flip_risk, alternation, efficiency, path_eff, reasons)


def _logistic(x: float) -> float:
    return 1.0 / (1.0 + math.exp(-x))


def predict(
    history: list[WindowStats],
    live: Optional[WindowStats],
    trades: Optional[list[Trade]] = None,
    interval: Optional[int] = None,
) -> Prediction:
    """Transparent momentum model from the continuous prior lookback window.

    Direction comes from net % change over the single prior window (e.g. 15m).
    Chop and volatility are read from that same window. Optional live-window
    momentum and order-flow nudges apply when ``live`` is provided.
    """
    reasons: list[str] = []
    score = 0.0

    usable = [w for w in history if w.pct_change is not None]
    if len(usable) == 1:
        w = usable[0]
        pct = w.pct_change or 0.0
        score += math.copysign(min(abs(pct), 0.5), pct) * 4.0
        reasons.append(f"{w.label}: {w.direction} {pct:+.3f}% (continuous prior window)")
        # Mean-reversion guard on an outsized move over the full lookback.
        if abs(pct) > 0.20:
            score -= math.copysign(0.6, pct)
            reasons.append("prior window move outsized -> partial fade (mean-reversion)")
    elif len(usable) > 1:
        for w in usable:
            contrib = math.copysign(min(abs(w.pct_change or 0.0), 0.5), w.pct_change or 0.0)
            score += contrib * 4.0
            reasons.append(f"{w.label}: {w.direction} {w.pct_change:+.3f}%")
        dirs = [1 if w.net_change > 0 else -1 for w in usable if w.net_change]
        if dirs and all(d == dirs[0] for d in dirs):
            score += dirs[0] * 1.2
            reasons.append("all completed windows agree on direction (+momentum)")

    # Live, in-progress window: momentum so far + order-flow pressure.
    if live is not None and live.pct_change is not None:
        score += math.copysign(min(abs(live.pct_change), 0.5), live.pct_change) * 6.0
        reasons.append(f"live window so far: {live.direction} {live.pct_change:+.3f}% (heavy weight)")
        if live.buy_sell_ratio is not None:
            # ratio>1 => buy-side pressure (bullish); convert to a bounded nudge
            tilt = math.log(live.buy_sell_ratio)
            score += max(min(tilt, 1.0), -1.0) * 0.8
            reasons.append(f"live order flow buy/sell ratio = {live.buy_sell_ratio:.2f}")

    # Flip/chop regime: in a whipsaw market, momentum continuation is unreliable,
    # so shrink the directional edge toward a coin flip (don't fight chop).
    chop = assess_chop(history, trades, interval)
    vol = assess_volatility(history)
    if chop.regime != "N/A":
        score *= (1.0 - 0.6 * chop.score)
        reasons.append(
            f"flip/chop regime: {chop.regime} (flip risk {chop.flip_risk}, "
            f"score {chop.score:.2f}) -> confidence dampened"
        )
        reasons.extend("  · " + r for r in chop.reasons)
    if vol.status != "N/A":
        reasons.append(
            f"volatility regime: {vol.status} (score {vol.score:.2f}, "
            f"mean range {vol.mean_pct_range:.3f}%)" if vol.mean_pct_range else
            f"volatility regime: {vol.status} (score {vol.score:.2f})"
        )

    prob_up = _logistic(score)
    if prob_up >= 0.5:
        direction, confidence = "UP", prob_up * 100.0
    else:
        direction, confidence = "DOWN", (1.0 - prob_up) * 100.0

    # Don't overstate certainty on a near-random-walk horizon. In a high-flip
    # regime, cap confidence harder still (the market is closer to a coin toss).
    cap = 92.0
    if chop.flip_risk == "HIGH":
        cap = 65.0
    elif chop.flip_risk == "MEDIUM":
        cap = 80.0
    confidence = min(confidence, cap)
    return Prediction(
        direction=direction, confidence=confidence, raw_score=score, reasons=reasons,
        chop_score=chop.score, regime=chop.regime, flip_risk=chop.flip_risk,
        vol_score=vol.score, vol_status=vol.status,
    )


def _count_agreeing_signals(
    pred: Prediction,
    history: list[WindowStats],
    *,
    beat_price: Optional[float] = None,
    spot_price: Optional[float] = None,
) -> tuple[int, list[str]]:
    """Independent signals that agree with ``pred.direction`` (need >= 2 to trade)."""
    direction = pred.direction
    detail: list[str] = []
    count = 0

    usable = [w for w in history if w.pct_change is not None]
    prior = usable[-1] if usable else None

    # 1) Prior-window momentum matches prediction.
    if prior is not None and prior.direction == direction:
        count += 1
        pct = prior.pct_change or 0.0
        detail.append(f"momentum: prior {prior.label} {direction} {pct:+.3f}%")

    # 2) Order-flow pressure on the prior window.
    if prior is not None and prior.buy_sell_ratio is not None:
        ratio = prior.buy_sell_ratio
        flow_up = ratio >= FLOW_RATIO_BULL
        flow_down = ratio <= FLOW_RATIO_BEAR
        if (direction == "UP" and flow_up) or (direction == "DOWN" and flow_down):
            count += 1
            detail.append(f"flow: buy/sell ratio {ratio:.2f} supports {direction}")

    # 3) Trend regime (not chop).
    if pred.regime == "TREND":
        count += 1
        detail.append(f"regime: {pred.regime} (flip risk {pred.flip_risk})")

    # 4) Model confidence above minimum.
    if pred.confidence >= MIN_CONFIDENCE_PCT:
        count += 1
        detail.append(f"confidence: {pred.confidence:.1f}% >= {MIN_CONFIDENCE_PCT:.0f}%")

    # 5) Spot vs strike at market open (when available).
    if beat_price is not None and spot_price is not None and beat_price > 0 and spot_price > 0:
        spot_up = spot_price > beat_price
        spot_down = spot_price < beat_price
        if (direction == "UP" and spot_up) or (direction == "DOWN" and spot_down):
            count += 1
            diff_bps = (spot_price - beat_price) / beat_price * 10_000
            detail.append(f"spot vs strike: {diff_bps:+.1f} bps supports {direction}")

    return count, detail


def evaluate_trade_setup(
    pred: Prediction,
    history: list[WindowStats],
    market_price: Optional[float] = None,
    *,
    beat_price: Optional[float] = None,
    spot_price: Optional[float] = None,
    min_fair_prob: float = MIN_FAIR_PROB,
    min_edge: float = MIN_EDGE,
    max_entry_price: float = MAX_ENTRY_PRICE,
    min_confidence_pct: float = MIN_CONFIDENCE_PCT,
    min_signals: int = MIN_SIGNALS_AGREE,
) -> TradeDecision:
    """Decide TRADE / SKIP / WAIT using selective-bet gates.

    Static gates (regime, confidence, signals) run without a book price.
    When ``market_price`` is missing the decision is WAIT until the book arrives.
    """
    direction = pred.direction
    fair_prob = pred.confidence / 100.0
    skip: list[str] = []

    # Gate 1 — regime clarity: skip chop / high flip risk.
    regime_ok = pred.regime not in ("CHOP/FLIP", "N/A") and pred.flip_risk != "HIGH"
    if pred.regime == "CHOP/FLIP":
        skip.append(f"regime unclear: {pred.regime} (flip risk {pred.flip_risk})")
    elif pred.flip_risk == "HIGH":
        skip.append(f"flip risk too high: {pred.flip_risk} (regime {pred.regime})")
    elif pred.regime == "N/A":
        skip.append("regime unknown — not enough prior data")

    # Gate 2 — minimum model confidence / fair probability.
    confidence_ok = fair_prob >= min_fair_prob and pred.confidence >= min_confidence_pct
    if not confidence_ok:
        skip.append(
            f"confidence too low: {pred.confidence:.1f}% "
            f"(need >= {min_confidence_pct:.0f}% / fair {min_fair_prob:.0%})"
        )

    # Gate 3 — independent signal agreement.
    signals_agree, signal_detail = _count_agreeing_signals(
        pred, history, beat_price=beat_price, spot_price=spot_price,
    )
    signals_ok = signals_agree >= min_signals
    if not signals_ok:
        skip.append(
            f"signals disagree: {signals_agree}/{min_signals} agreeing "
            f"({'; '.join(signal_detail) or 'none'})"
        )

    # Gate 4 — edge vs market price (needs book).
    edge = 0.0
    edge_ok = False
    price_ok = False
    if market_price is not None and 0.0 < market_price < 1.0:
        edge = fair_prob - market_price
        edge_ok = edge >= min_edge
        price_ok = market_price <= max_entry_price
        if not edge_ok:
            skip.append(
                f"edge too thin: {edge * 100:.1f}¢ "
                f"(fair {fair_prob:.0%} vs market {market_price:.2f}, need >= {min_edge:.0%})"
            )
        if not price_ok:
            skip.append(
                f"entry too expensive: {market_price:.2f} "
                f"(need <= {max_entry_price:.2f})"
            )
    else:
        skip.append("book price not ready yet")

    static_ok = regime_ok and confidence_ok and signals_ok
    if not static_ok:
        action = "SKIP"
    elif market_price is None or not (0.0 < market_price < 1.0):
        action = "WAIT"
    elif edge_ok and price_ok:
        action = "TRADE"
    else:
        action = "SKIP"

    return TradeDecision(
        action=action,
        direction=direction,
        fair_prob=fair_prob,
        market_price=market_price,
        edge=edge,
        signals_agree=signals_agree,
        signal_detail=signal_detail,
        skip_reasons=skip,
        regime_ok=regime_ok,
        confidence_ok=confidence_ok,
        edge_ok=edge_ok,
        price_ok=price_ok,
        signals_ok=signals_ok,
    )


def format_trade_decision(dec: TradeDecision) -> str:
    """One-line summary for logging."""
    if dec.action == "TRADE":
        mp = f"{dec.market_price:.2f}" if dec.market_price is not None else "?"
        return (
            f"TRADE {dec.direction} | fair {dec.fair_prob:.0%} | market {mp} "
            f"| edge {dec.edge * 100:.1f}¢ | signals {dec.signals_agree}"
        )
    reasons = "; ".join(dec.skip_reasons) if dec.skip_reasons else "no reason recorded"
    return f"{dec.action} | predicted {dec.direction or 'N/A'} | {reasons}"


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------

def _fmt(v: Optional[float], nd: int = 2, suffix: str = "") -> str:
    if v is None:
        return "   N/A"
    return f"{v:,.{nd}f}{suffix}"


def print_report(symbol: str, interval: int, history: list[WindowStats], live: Optional[WindowStats], pred: Prediction) -> None:
    now = datetime.now(timezone.utc)
    bar = "=" * 78
    print(bar)
    print(f"  {symbol} — Coinbase short-window analytics")
    print(f"  generated: {now.strftime('%Y-%m-%d %H:%M:%S UTC')}   market length: {interval}s ({interval//60}m)")
    print(bar)

    all_windows = list(history)
    if live is not None:
        all_windows = all_windows + [live]

    for w in all_windows:
        tag = " (LIVE / in-progress)" if w.is_live else ""
        srctag = "" if w.source == "trades" else f"  [source: {w.source}]"
        t0 = datetime.fromtimestamp(w.start, tz=timezone.utc).strftime("%H:%M:%S")
        t1 = datetime.fromtimestamp(w.end, tz=timezone.utc).strftime("%H:%M:%S")
        print(f"\n── {w.label}{tag}  [{t0} → {t1} UTC]{srctag}")
        if w.source == "none":
            print("     (no data available for this window)")
            continue
        print(f"     open  {_fmt(w.open)}   close {_fmt(w.close)}   "
              f"direction: {w.direction}  ({_fmt(w.pct_change, 3, '%')})")
        print(f"     max   {_fmt(w.high)}   min   {_fmt(w.low)}   "
              f"range {_fmt(w.price_range)} ({_fmt(w.pct_range, 3, '%')})")
        print(f"     net change {_fmt(w.net_change, 2, ' $')}   avg speed {_fmt(w.avg_speed, 4, ' $/s')}   "
              f"avg |speed| {_fmt(w.avg_abs_speed, 4, ' $/s')}")
        print(f"     max move/sec  ↑ {_fmt(w.max_up_per_s, 2, ' $')}   "
              f"↓ {_fmt(w.max_down_per_s, 2, ' $')}   |max| {_fmt(w.max_abs_per_s, 2, ' $')}")
        print(f"     volatility (per-sec)  σ {_fmt(w.vol_dollar_per_s, 4, ' $')}  "
              f"({_fmt(w.vol_pct_per_s, 4, '%')})   seconds w/ data: {w.seconds_observed}")
        vol = _fmt(w.volume, 4)
        if w.trade_count:
            flow = f"buy {_fmt(w.buy_volume, 3)} / sell {_fmt(w.sell_volume, 3)}"
            ratio = _fmt(w.buy_sell_ratio, 2) if w.buy_sell_ratio is not None else "N/A"
            print(f"     volume {vol}   trades {w.trade_count:,}   flow {flow}   buy/sell {ratio}")
        else:
            print(f"     volume {vol}")
        for note in w.notes:
            print(f"     · {note}")

    print(f"\n{bar}")
    print("  PREDICTION FOR CURRENT MARKET")
    print(bar)
    print(f"  ▶ {pred.direction}   confidence ≈ {pred.confidence:.1f}%   (model score {pred.raw_score:+.3f})")
    print("  why:")
    for r in pred.reasons:
        print(f"     - {r}")

    print("\n  Professional read:")
    for line in _professional_opinion(history, live, pred):
        print(f"     {line}")
    print(bar)


def _professional_opinion(history: list[WindowStats], live: Optional[WindowStats], pred: Prediction) -> list[str]:
    """Human-style interpretation + risk caveats."""
    out: list[str] = []
    usable = [w for w in history if w.pct_change is not None]

    # Trend description
    if usable:
        dirs = [w.direction for w in usable]
        if len(set(dirs)) == 1 and dirs[0] != "FLAT":
            out.append(f"Clear {dirs[0]} trend across all {len(usable)} prior markets — momentum favors continuation.")
        elif dirs and dirs[-1] != "FLAT":
            out.append(f"Choppy/mixed prior markets; most recent leaned {dirs[-1]}. Lower-conviction setup.")
        else:
            out.append("Prior markets are flat/indecisive — essentially a coin-flip horizon.")

    # Volatility regime
    vols = [w.vol_dollar_per_s for w in usable if w.vol_dollar_per_s is not None]
    if vols:
        avgvol = statistics.fmean(vols)
        if avgvol > 5:
            out.append(f"Elevated volatility (~${avgvol:.2f}/s per-sec σ): wider stops, fills slip, edge decays fast.")
        else:
            out.append(f"Calm tape (~${avgvol:.2f}/s per-sec σ): grinding moves, momentum signals more reliable.")

    # Spike risk
    spikes = [w.max_abs_per_s for w in usable if w.max_abs_per_s is not None]
    if spikes:
        out.append(f"Largest 1-second jump seen recently: ${max(spikes):.2f} — size for the possibility of a sudden tick.")

    # Live confirmation
    if live is not None and live.pct_change is not None:
        if live.direction == pred.direction:
            out.append(f"Live market is already moving {live.direction} ({live.pct_change:+.3f}%), confirming the call.")
        elif live.direction != "FLAT":
            out.append(f"Caution: live market is moving {live.direction}, against the prediction — wait for confirmation.")

    # Confidence framing
    if pred.confidence < 58:
        out.append("Confidence is low (near 50/50). On a 5-min horizon BTC is close to a random walk — consider skipping or trading minimum size.")
    elif pred.confidence < 70:
        out.append("Moderate edge only. Trade reduced size; don't treat the % as a guarantee.")
    else:
        out.append("Relatively strong signal, but still bound by short-horizon noise — keep risk controlled.")

    out.append("Disclaimer: statistical estimate from recent price action, not financial advice.")
    return out


def _build_window_stats(
    label: str,
    start: float,
    end: float,
    is_live: bool,
    trades: list[Trade],
    candles: list[list[float]],
    trade_floor: float,
) -> WindowStats:
    if trades and start >= trade_floor - 1.0:
        st = analyze_window_from_trades(label, start, end, trades, is_live)
        if st.source != "none":
            return st
    return analyze_window_from_candles(label, start, end, candles, is_live)


def build_prior_window(
    interval: int,
    lookback_markets: int,
    trades: list[Trade],
    candles: list[list[float]],
    now: float,
) -> tuple[list[WindowStats], WindowStats, float]:
    """Build one continuous prior lookback window + the live in-progress window.

    For 5m markets with ``lookback_markets=3``, history is a single 15-minute
    slice ending at the current market open. Returns (history, live, cur_start).
    """
    cur_start = math.floor(now / interval) * interval
    lookback_sec = lookback_markets * interval
    prior_start = cur_start - lookback_sec
    lookback_min = lookback_sec // 60
    trade_floor = trades[0].ts if trades else math.inf

    prior = _build_window_stats(
        f"prior {lookback_min}m", prior_start, cur_start, False,
        trades, candles, trade_floor,
    )
    live = _build_window_stats(
        "market CURRENT", cur_start, now, True, trades, candles, trade_floor,
    )
    return [prior], live, cur_start


def build_windows(
    interval: int,
    n_windows: int,
    trades: list[Trade],
    candles: list[list[float]],
    now: float,
) -> tuple[list[WindowStats], WindowStats, float]:
    """Build the N completed per-market history windows + the live window.

    Prefer :func:`build_prior_window` for prediction (single continuous slice).
    """
    cur_start = math.floor(now / interval) * interval
    trade_floor = trades[0].ts if trades else math.inf

    history: list[WindowStats] = []
    for k in range(n_windows, 0, -1):
        start = cur_start - k * interval
        end = start + interval
        mins_ago = k * interval // 60
        history.append(_build_window_stats(
            f"market -{mins_ago}m", start, end, False, trades, candles, trade_floor,
        ))

    live = _build_window_stats(
        "market CURRENT", cur_start, now, True, trades, candles, trade_floor,
    )
    return history, live, cur_start


# ---------------------------------------------------------------------------
# Live trade stream (Coinbase ticker WebSocket) for --watch mode
# ---------------------------------------------------------------------------

COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"


class CoinbaseTradeStream:
    """Maintains a rolling, thread-safe buffer of recent trades.

    Backfills history from the REST ``/trades`` endpoint, then keeps the buffer
    fresh by subscribing to the Coinbase Exchange ``ticker`` channel (one update
    per trade). REST and WS trades are de-duplicated by ``trade_id`` so the
    handover never double-counts. The buffer is pruned to ``retain_seconds`` on
    every append so memory stays bounded during long watch sessions.
    """

    def __init__(self, symbol: str, retain_seconds: float, debug: bool = False) -> None:
        self.symbol = symbol
        self.retain_seconds = retain_seconds
        self._debug = debug
        self._lock = threading.Lock()
        self._trades: list[Trade] = []
        self._seen: set[int] = set()
        self._ws = None
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.connected = False

    # -- buffer -----------------------------------------------------------
    def _add(self, tr: Trade) -> None:
        with self._lock:
            if tr.tid is not None:
                if tr.tid in self._seen:
                    return
                self._seen.add(tr.tid)
            self._trades.append(tr)
            # Keep buffer sorted & pruned. Appends are usually already in order;
            # a small tail re-sort guards against out-of-order WS/REST overlap.
            self._trades.sort(key=lambda t: t.ts)
            cutoff = time.time() - self.retain_seconds
            if self._trades and self._trades[0].ts < cutoff:
                self._trades = [t for t in self._trades if t.ts >= cutoff]
                self._seen = {t.tid for t in self._trades if t.tid is not None}

    def snapshot(self) -> list[Trade]:
        with self._lock:
            return list(self._trades)

    def backfill(self, session: requests.Session, since: float) -> None:
        for tr in fetch_trades(session, self.symbol, since):
            self._add(tr)

    # -- websocket --------------------------------------------------------
    def start(self) -> None:
        self._thread = threading.Thread(target=self._run_ws, name="cb-ticker", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        ws = self._ws
        if ws is not None:
            try:
                ws.close()
            except Exception:
                pass

    def _on_message(self, _ws, message) -> None:
        if isinstance(message, bytes):
            try:
                message = message.decode("utf-8")
            except UnicodeDecodeError:
                return
        try:
            data = json.loads(message)
        except (json.JSONDecodeError, TypeError):
            return
        if not isinstance(data, dict) or data.get("type") != "ticker":
            return
        if data.get("product_id") != self.symbol:
            return
        try:
            price = float(data["price"])
        except (KeyError, TypeError, ValueError):
            return
        t_str = data.get("time")
        ts = _parse_trade_time(t_str) if t_str else time.time()
        try:
            size = float(data.get("last_size") or 0.0)
        except (TypeError, ValueError):
            size = 0.0
        tid = data.get("trade_id")
        self._add(Trade(
            ts=ts, price=price, size=size, side=str(data.get("side", "")),
            tid=int(tid) if tid is not None else None,
        ))

    def _run_ws(self) -> None:
        import websocket  # local import: only paid for in watch mode

        def on_open(ws):
            self.connected = True
            try:
                ws.send(json.dumps({
                    "type": "subscribe",
                    "product_ids": [self.symbol],
                    "channels": ["ticker"],
                }))
            except Exception:
                pass

        def on_close(_ws, *_a):
            self.connected = False

        def on_error(_ws, _err):
            self.connected = False

        delay = 1.0
        while not self._stop.is_set():
            app = websocket.WebSocketApp(
                COINBASE_WS_URL,
                on_open=on_open,
                on_close=on_close,
                on_error=on_error,
                on_message=self._on_message,
            )
            self._ws = app
            try:
                app.run_forever(ping_interval=20, ping_timeout=10, skip_utf8_validation=True)
            except Exception:
                pass
            self.connected = False
            self._ws = None
            if self._stop.is_set():
                break
            time.sleep(delay)
            delay = min(delay * 1.5, 10.0)


@dataclass
class MarketRecord:
    """One finalized market: what we predicted vs what actually happened."""
    start: float
    end: float
    predicted: str          # "UP" / "DOWN" / "N/A"
    confidence: float       # 0..100 (0 if N/A)
    score: float
    actual: str             # "UP" / "DOWN" / "FLAT" / "N/A"
    result: str             # "HIT" / "MISS" / "—"
    pct_change: Optional[float] = None


class PredictionLog:
    """Append-only log of per-market predictions vs outcomes.

    Writes a CSV row per finalized market and keeps an in-memory tail so the
    watch view can show a running scoreboard (direction, confidence, result,
    accuracy)."""

    CSV_HEADER = [
        "logged_utc", "market_start_utc", "market_window",
        "predicted", "confidence_pct", "model_score", "actual", "pct_change", "result",
    ]

    def __init__(self, path: Optional[str], symbol: str) -> None:
        self.path = path
        self.symbol = symbol
        self.records: list[MarketRecord] = []
        self.hits = 0
        self.total = 0
        if path:
            try:
                os.makedirs(os.path.dirname(path), exist_ok=True)
                new = not os.path.exists(path) or os.path.getsize(path) == 0
                if new:
                    with open(path, "a", newline="", encoding="utf-8") as f:
                        csv.writer(f).writerow(self.CSV_HEADER)
            except OSError:
                self.path = None  # logging to file is best-effort

    @staticmethod
    def _window_str(start: float, end: float) -> str:
        t0 = datetime.fromtimestamp(start, tz=timezone.utc).strftime("%H:%M")
        t1 = datetime.fromtimestamp(end, tz=timezone.utc).strftime("%H:%M")
        return f"{t0}-{t1}"

    def finalize(self, start: float, end: float, predicted: str, confidence: float,
                 score: float, actual: str, pct_change: Optional[float]) -> MarketRecord:
        result = "—"
        if predicted in ("UP", "DOWN") and actual in ("UP", "DOWN"):
            result = "HIT" if predicted == actual else "MISS"
            self.total += 1
            self.hits += 1 if result == "HIT" else 0
        rec = MarketRecord(start, end, predicted, confidence, score, actual, result, pct_change)
        self.records.append(rec)
        if self.path:
            try:
                with open(self.path, "a", newline="", encoding="utf-8") as f:
                    csv.writer(f).writerow([
                        datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                        datetime.fromtimestamp(start, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                        self._window_str(start, end),
                        predicted, f"{confidence:.1f}", f"{score:+.3f}", actual,
                        "" if pct_change is None else f"{pct_change:+.3f}", result,
                    ])
            except OSError:
                pass
        return rec

    @property
    def accuracy(self) -> Optional[float]:
        return (100.0 * self.hits / self.total) if self.total else None

    def format_line(self, rec: MarketRecord) -> str:
        win = self._window_str(rec.start, rec.end)
        conf = f"{rec.confidence:4.1f}%" if rec.predicted in ("UP", "DOWN") else "  N/A"
        pred = f"{rec.predicted:>4}"
        actual = f"{rec.actual:>4}"
        pct = f"{rec.pct_change:+.3f}%" if rec.pct_change is not None else "   N/A"
        mark = {"HIT": "✓", "MISS": "✗", "—": "·"}.get(rec.result, "·")
        return f"  {win} | PRED {pred} {conf} | ACTUAL {actual} ({pct}) | {rec.result} {mark}"

    def print_scoreboard(self, tail: int = 10) -> None:
        if not self.records:
            return
        acc = self.accuracy
        acc_str = f"{acc:.1f}% ({self.hits}/{self.total})" if acc is not None else "n/a"
        print("\n" + "-" * 78)
        print(f"  PREDICTION LOG (per market)   accuracy: {acc_str}")
        print("-" * 78)
        for rec in self.records[-tail:]:
            print(self.format_line(rec))


def _retrospective_history_log(
    plog: PredictionLog,
    trades: list[Trade],
    interval: int,
    lookback_markets: int,
    cur_start: float,
) -> None:
    """At startup, log completed markets: prior-15m prediction vs actual outcome."""
    for k in range(1, lookback_markets + 1):
        mstart = cur_start - k * interval
        mend = mstart + interval
        ended = analyze_window_from_trades(f"market -{k * interval // 60}m", mstart, mend, trades, False)
        if ended.pct_change is None:
            continue
        prior, _, _ = build_prior_window(interval, lookback_markets, trades, [], mstart + 0.001)
        pr = predict(prior, None, trades=trades, interval=interval)
        plog.finalize(
            ended.start, ended.end,
            pr.direction, pr.confidence, pr.raw_score,
            ended.direction, ended.pct_change,
        )


def watch(asset: str, interval: int, n_windows: int, refresh: float, clear: bool,
          log_file: Optional[str]) -> int:
    """Continuously refresh the report + prediction in real time, rolling into
    each new market automatically. Logs each market's prediction vs outcome.
    Ctrl-C to stop."""
    symbol = f"{asset.strip().upper()}-USD"
    session = requests.Session()
    session.headers.update({"User-Agent": "poly-mm-bot/crypto-analytics"})

    # Retain a little more than the analyzed span so window edges always have data.
    retain = (n_windows + 2) * interval
    stream = CoinbaseTradeStream(symbol, retain_seconds=retain)
    plog = PredictionLog(log_file, symbol)

    now = time.time()
    hist_start = math.floor(now / interval) * interval - n_windows * interval
    print(f"Backfilling {symbol} trades since {datetime.fromtimestamp(hist_start, tz=timezone.utc):%H:%M:%S} UTC ...")
    stream.backfill(session, hist_start)
    stream.start()

    # Seed the scoreboard with the already-completed prior markets.
    seed_trades = stream.snapshot()
    _cur = math.floor(time.time() / interval) * interval
    _retrospective_history_log(plog, seed_trades, interval, n_windows, _cur)
    if log_file:
        print(f"Logging per-market predictions to {log_file}")

    last_cur_start: Optional[float] = None
    pred_by_start: dict[float, Prediction] = {}
    try:
        while True:
            now = time.time()
            trades = stream.snapshot()
            # Refresh candles only occasionally (per rollover) as a fallback source.
            candles: list[list[float]] = []
            if not trades:
                candles = fetch_candles(session, symbol, now - n_windows * interval, now + 1)
            history, live, cur_start = build_prior_window(
                interval, n_windows, trades, candles, now,
            )
            pred = predict(history, live, trades=trades, interval=interval)
            pred_by_start[cur_start] = pred

            rolled = last_cur_start is not None and cur_start != last_cur_start
            if rolled:
                ended = analyze_window_from_trades(
                    "ended market",
                    last_cur_start,
                    last_cur_start + interval,
                    trades,
                    is_live=False,
                )
                if ended.pct_change is not None:
                    prev_pred = pred_by_start.get(last_cur_start)
                    plog.finalize(
                        ended.start, ended.end,
                        prev_pred.direction if prev_pred else "N/A",
                        prev_pred.confidence if prev_pred else 0.0,
                        prev_pred.raw_score if prev_pred else 0.0,
                        ended.direction, ended.pct_change,
                    )
                # Drop stale prediction entries to bound memory.
                for k in list(pred_by_start):
                    if k < cur_start - (n_windows + 2) * interval:
                        pred_by_start.pop(k, None)
            last_cur_start = cur_start

            if clear:
                print("\033[2J\033[H", end="")
            ws_state = "live ✓" if stream.connected else "reconnecting…"
            secs_into = int(now - cur_start)
            secs_left = interval - secs_into
            if rolled:
                print(">>> NEW MARKET STARTED — rolling windows forward <<<\n")
            print(f"[stream: {ws_state}  buffer: {len(trades):,} trades  "
                  f"market clock: {secs_into}s in / {secs_left}s left  refresh: {refresh:.0f}s]")
            print_report(symbol, interval, history, live, pred)
            # Live (not-yet-final) prediction for the current market, then the log.
            print(f"\n  CURRENT (live, not final): {pred.direction} {pred.confidence:.1f}% "
                  f"— {secs_left}s left to settle")
            plog.print_scoreboard()
            time.sleep(max(refresh, 1.0))
    except KeyboardInterrupt:
        print("\nStopping watch…")
    finally:
        stream.stop()
    return 0


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def run(asset: str, interval: int, n_windows: int, as_json: bool) -> int:
    symbol = f"{asset.strip().upper()}-USD"
    now = time.time()
    hist_start = math.floor(now / interval) * interval - n_windows * interval

    session = requests.Session()
    session.headers.update({"User-Agent": "poly-mm-bot/crypto-analytics"})

    candles = fetch_candles(session, symbol, hist_start, now + 1)
    trades = fetch_trades(session, symbol, hist_start)

    history, live, _ = build_prior_window(interval, n_windows, trades, candles, now)
    pred = predict(history, live, trades=trades, interval=interval)

    if as_json:
        payload = {
            "symbol": symbol,
            "interval_seconds": interval,
            "generated_utc": datetime.now(timezone.utc).isoformat(),
            "windows": [asdict(w) for w in history],
            "live": asdict(live),
            "prediction": asdict(pred),
        }
        print(json.dumps(payload, indent=2, default=str))
    else:
        print_report(symbol, interval, history, live, pred)
    return 0


def main(argv: Optional[list[str]] = None) -> int:
    p = argparse.ArgumentParser(description="Coinbase short-window crypto analytics + prediction")
    p.add_argument("--asset", default=os.getenv("ASSET", "BTC"), help="asset symbol (default from ASSET env or BTC)")
    p.add_argument("--interval", type=int, default=int(os.getenv("MARKET_INTERVAL_SECONDS", "300")),
                   help="market length in seconds (default 300 = 5 min)")
    p.add_argument("--windows", type=int, default=3, help="number of previous markets to analyze (default 3)")
    p.add_argument("--json", action="store_true", help="emit machine-readable JSON (one-shot only)")
    p.add_argument("--watch", action="store_true",
                   help="real-time mode: stream live trades and continuously re-predict, rolling into each new market")
    p.add_argument("--refresh", type=float, default=5.0, help="watch refresh interval in seconds (default 5)")
    p.add_argument("--no-clear", action="store_true", help="in watch mode, don't clear the screen between refreshes")
    _default_log = os.path.join(
        os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))),
        "logs", "analytics_predictions.csv",
    )
    p.add_argument("--log-file", default=_default_log,
                   help="watch mode: CSV file for per-market prediction vs outcome logging")
    p.add_argument("--no-log-file", action="store_true", help="watch mode: disable writing the CSV log")
    args = p.parse_args(argv)
    try:
        if args.watch:
            log_file = None if args.no_log_file else args.log_file
            return watch(args.asset, args.interval, max(args.windows, 1), args.refresh,
                         clear=not args.no_clear, log_file=log_file)
        return run(args.asset, args.interval, max(args.windows, 1), args.json)
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
