"""Extract per-round metrics from btc-updown-5m logs and summarize patterns.

Run: python scripts/analyze_logs.py
"""
from __future__ import annotations

import collections
import os
import re
import sys
from pathlib import Path

LOG_DIR = Path(__file__).resolve().parents[1] / "logs"

SIGNAL_RE = re.compile(
    r"\| C: (?P<c>[\d.]+) \| UP: (?P<up>[\d.]+) \| DOWN: (?P<down>[\d.]+) "
    r"-+ SIGNAL: (?P<side>UP|DOWN)"
)
BUY_RE = re.compile(r"^BUY (UP|DOWN) \| PRICE: ([\d.]+) \| SIZE: ([\d.]+)")
TS_LINE_RE = re.compile(r"^\s?(\d{2}/\d{2}/\d{4}, \d{1,2}:\d{2}:\d{2}) UTC")
SECOND_PREFIX_RE = re.compile(r"^\s?(\d{2}/\d{2}/\d{4}, \d{1,2}:\d{2}:\d{2}) UTC")
COST_RE = re.compile(r"COST_USDC: ([\d.]+)")
END_PRICE_RE = re.compile(r"END PRICE: ([\d.]+)")
PRICE_TO_BEAT_RE = re.compile(r"PRICE TO BEAT: ([\d.]+)")
WINNER_RE = re.compile(r"^(UP|DOWN) WON \| PNL = (-?[\d.]+)")
MARKET_START_RE = re.compile(r"market_start=(\d+)")


def analyze(path: Path) -> dict | None:
    text = path.read_text(errors="replace").splitlines()
    market_start = None
    end_price = None
    price_to_beat = None
    winner = None
    pnl = None
    final_cost = 0.0

    signals = []  # list of (side, up, down, c)
    buys = []  # list of (side, price, ts_str_or_none)
    fill_ts = []  # raw second-strings adjacent to BUY lines
    last_ts = None
    has_cost_line = False

    for line in text:
        m = MARKET_START_RE.search(line)
        if m:
            market_start = int(m.group(1))

        ts_match = SECOND_PREFIX_RE.match(line)
        if ts_match:
            last_ts = ts_match.group(1)

        sig = SIGNAL_RE.search(line)
        if sig:
            signals.append(
                {
                    "side": sig.group("side"),
                    "c": float(sig.group("c")),
                    "up": float(sig.group("up")),
                    "down": float(sig.group("down")),
                    "ts": last_ts,
                }
            )
            continue

        b = BUY_RE.match(line)
        if b:
            buys.append({"side": b.group(1), "price": float(b.group(2)), "ts": last_ts})
            fill_ts.append(last_ts)
            continue

        c = COST_RE.search(line)
        if c:
            has_cost_line = True
            final_cost = float(c.group(1))

        e = END_PRICE_RE.search(line)
        if e:
            end_price = float(e.group(1))

        p = PRICE_TO_BEAT_RE.search(line)
        if p:
            price_to_beat = float(p.group(1))

        w = WINNER_RE.match(line)
        if w:
            winner = w.group(1)
            pnl = float(w.group(2))

    if winner is None:
        return None  # round did not finish (probably last open round)

    # Open price buckets
    open_prices = [b["price"] for b in buys]
    open_buckets = collections.Counter()
    for p in open_prices:
        if p < 0.55:
            open_buckets["<0.55"] += 1
        elif p < 0.65:
            open_buckets["0.55-0.65"] += 1
        elif p < 0.80:
            open_buckets["0.65-0.80"] += 1
        elif p < 0.95:
            open_buckets["0.80-0.95"] += 1
        else:
            open_buckets[">=0.95"] += 1

    # Same-second burst: how many BUY lines fall on the same second
    by_second = collections.Counter(t for t in fill_ts if t)
    burst_seconds = sum(1 for t, n in by_second.items() if n >= 3)
    bursts_total_fills = sum(n for n in by_second.values() if n >= 3)

    # Cost contributed by toxic-priced opens
    toxic_cost = sum(20.0 * p for p in open_prices if p >= 0.80)
    toxic_count = sum(1 for p in open_prices if p >= 0.80)

    # Actual EV of toxic opens: on a $20 fill at price p, if side wins we
    # collect $20 (gross profit = 20*(1-p)); if side loses we collect $0
    # (gross loss = 20*p).
    toxic_pnl = 0.0
    toxic_winning = 0
    toxic_losing = 0
    bucket_pnl: dict[str, float] = collections.defaultdict(float)
    bucket_count: dict[str, int] = collections.defaultdict(int)
    bucket_wins: dict[str, int] = collections.defaultdict(int)
    for b in buys:
        p = b["price"]
        side = b["side"]
        if p < 0.55:
            bucket = "<0.55"
        elif p < 0.65:
            bucket = "0.55-0.65"
        elif p < 0.80:
            bucket = "0.65-0.80"
        elif p < 0.95:
            bucket = "0.80-0.95"
        else:
            bucket = ">=0.95"
        bucket_count[bucket] += 1
        won = side == winner
        if won:
            bucket_wins[bucket] += 1
            bucket_pnl[bucket] += 20.0 * (1.0 - p)
        else:
            bucket_pnl[bucket] += -20.0 * p
        if p >= 0.80:
            if won:
                toxic_winning += 1
                toxic_pnl += 20.0 * (1.0 - p)
            else:
                toxic_losing += 1
                toxic_pnl += -20.0 * p

    return {
        "file": path.name,
        "market_start": market_start,
        "winner": winner,
        "pnl": pnl,
        "final_cost": final_cost,
        "fills": len(buys),
        "signals": len(signals),
        "open_buckets": dict(open_buckets),
        "burst_seconds": burst_seconds,
        "bursts_total_fills": bursts_total_fills,
        "toxic_count": toxic_count,
        "toxic_cost": toxic_cost,
        "toxic_pnl": toxic_pnl,
        "toxic_winning": toxic_winning,
        "toxic_losing": toxic_losing,
        "bucket_pnl": dict(bucket_pnl),
        "bucket_count": dict(bucket_count),
        "bucket_wins": dict(bucket_wins),
        "end_price": end_price,
        "price_to_beat": price_to_beat,
    }


def main() -> int:
    rows = []
    for path in sorted(LOG_DIR.glob("btc-updown-5m-*.log")):
        info = analyze(path)
        if info is None:
            print(f"skip (incomplete): {path.name}")
            continue
        rows.append(info)

    print()
    header = (
        f"{'file':40s} {'win':4s} {'pnl':>9s} {'cost':>9s} {'fills':>5s} "
        f"{'sigs':>5s} {'<.55':>4s} {'.55-65':>6s} {'.65-80':>6s} "
        f".80-95 >.95 {'tox$':>7s} {'burstSec':>8s} {'burstFills':>10s}"
    )
    print(header)
    print("-" * len(header))
    total_pnl = 0.0
    total_cost = 0.0
    total_fills = 0
    total_toxic_count = 0
    total_toxic_cost = 0.0
    total_burst_fills = 0
    wins = 0
    losses = 0

    for r in rows:
        ob = r["open_buckets"]
        line = (
            f"{r['file']:40s} {r['winner']:4s} {r['pnl']:>9.2f} {r['final_cost']:>9.2f} "
            f"{r['fills']:>5d} {r['signals']:>5d} "
            f"{ob.get('<0.55', 0):>4d} {ob.get('0.55-0.65', 0):>6d} "
            f"{ob.get('0.65-0.80', 0):>6d} "
            f"{ob.get('0.80-0.95', 0):>6d} {ob.get('>=0.95', 0):>4d} "
            f"{r['toxic_cost']:>7.0f} {r['burst_seconds']:>8d} "
            f"{r['bursts_total_fills']:>10d}"
        )
        print(line)
        total_pnl += r["pnl"]
        total_cost += r["final_cost"]
        total_fills += r["fills"]
        total_toxic_count += r["toxic_count"]
        total_toxic_cost += r["toxic_cost"]
        total_burst_fills += r["bursts_total_fills"]
        if r["pnl"] > 0:
            wins += 1
        else:
            losses += 1

    print("-" * len(header))
    n = len(rows)
    print(
        f"\nTotals over {n} rounds: PnL={total_pnl:+.2f}  "
        f"Cost={total_cost:.2f}  "
        f"Win/Loss={wins}/{losses}  "
        f"Fills={total_fills}  "
        f"AvgFills/round={total_fills / max(n, 1):.1f}  "
        f"AvgCost/round={total_cost / max(n, 1):.2f}"
    )
    print(
        f"Toxic opens (price>=0.80): {total_toxic_count} fills, "
        f"${total_toxic_cost:.0f} cost "
        f"({total_toxic_cost / max(total_cost, 1) * 100:.1f}% of total cost)"
    )
    print(
        f"Burst seconds (>=3 fills/sec): contributed "
        f"{total_burst_fills} fills "
        f"({total_burst_fills / max(total_fills, 1) * 100:.1f}% of all fills)"
    )

    # Aggregate per-bucket
    print("\nPer-entry-price-bucket EV (across all rounds):")
    print(
        f"  {'bucket':>10s} {'fills':>6s} {'wins':>5s} {'win%':>6s} "
        f"{'pnl':>9s} {'$/fill':>7s}"
    )
    agg_count: dict[str, int] = collections.defaultdict(int)
    agg_wins: dict[str, int] = collections.defaultdict(int)
    agg_pnl: dict[str, float] = collections.defaultdict(float)
    for r in rows:
        for k, v in r["bucket_count"].items():
            agg_count[k] += v
        for k, v in r["bucket_wins"].items():
            agg_wins[k] += v
        for k, v in r["bucket_pnl"].items():
            agg_pnl[k] += v
    for bucket in ["<0.55", "0.55-0.65", "0.65-0.80", "0.80-0.95", ">=0.95"]:
        c = agg_count.get(bucket, 0)
        w = agg_wins.get(bucket, 0)
        p = agg_pnl.get(bucket, 0.0)
        if c == 0:
            continue
        print(
            f"  {bucket:>10s} {c:>6d} {w:>5d} {w / c * 100:>5.1f}% "
            f"{p:>+9.2f} {p / c:>+7.2f}"
        )

    total_toxic_pnl = sum(r["toxic_pnl"] for r in rows)
    total_toxic_w = sum(r["toxic_winning"] for r in rows)
    total_toxic_l = sum(r["toxic_losing"] for r in rows)
    print(
        f"\nToxic opens (>=0.80): {total_toxic_w} won / {total_toxic_l} lost, "
        f"net PnL contribution = ${total_toxic_pnl:+.2f} "
        f"(vs total bot PnL ${total_pnl:+.2f})"
    )

    # Worst rounds
    print("\nWorst rounds by PnL:")
    for r in sorted(rows, key=lambda x: x["pnl"])[:5]:
        print(
            f"  {r['file']}  pnl={r['pnl']:+.2f}  cost={r['final_cost']:.2f}  "
            f"fills={r['fills']}  toxic_count={r['toxic_count']}  "
            f"burst_fills={r['bursts_total_fills']}"
        )
    print("\nBest rounds by PnL:")
    for r in sorted(rows, key=lambda x: -x["pnl"])[:5]:
        print(
            f"  {r['file']}  pnl={r['pnl']:+.2f}  cost={r['final_cost']:.2f}  "
            f"fills={r['fills']}  toxic_count={r['toxic_count']}  "
            f"burst_fills={r['bursts_total_fills']}"
        )

    return 0


if __name__ == "__main__":
    sys.exit(main())
