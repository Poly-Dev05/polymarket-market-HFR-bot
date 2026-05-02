"""Decompose where the trade count comes from across all rounds.

Categorizes every BUY line as:
  leg1  : a BUY immediately following its own SIGNAL line (open)
  leg2  : a BUY without a preceding SIGNAL on the same/previous tick (hedge)
  dup   : a leg1 that is the 2nd+ same-direction signal within DUP_WINDOW_S sec
"""
from __future__ import annotations

import collections
import re
from datetime import datetime
from pathlib import Path

LOG_DIR = Path(__file__).resolve().parents[1] / "logs"

DUP_WINDOW_S = 1.0

SIGNAL_RE = re.compile(
    r"^\s?(\d{2}/\d{2}/\d{4}, \d{1,2}:\d{2}:\d{2}) UTC \| C:.* SIGNAL: (UP|DOWN)"
)
BUY_RE = re.compile(r"^BUY (UP|DOWN) \| PRICE: ([\d.]+)")
TS_RE = re.compile(r"^\s?(\d{2}/\d{2}/\d{4}, \d{1,2}:\d{2}:\d{2}) UTC")
WINNER_RE = re.compile(r"^(UP|DOWN) WON")


def parse_ts(s: str) -> datetime:
    return datetime.strptime(s, "%d/%m/%Y, %H:%M:%S")


def analyze(path: Path):
    text = path.read_text(errors="replace").splitlines()
    if not any(WINNER_RE.match(l) for l in text):
        return None

    leg1 = 0
    leg2 = 0
    dup = 0
    last_signal_ts: dict[str, datetime] = {}
    last_ts: datetime | None = None
    pending_signal_side: str | None = None
    pending_signal_ts: datetime | None = None
    signals = 0
    inter_signal_gaps_ms: list[float] = []
    same_second_signals = collections.Counter()

    for line in text:
        ts_m = TS_RE.match(line)
        if ts_m:
            last_ts = parse_ts(ts_m.group(1))

        sig_m = SIGNAL_RE.match(line)
        if sig_m:
            signals += 1
            ts = parse_ts(sig_m.group(1))
            side = sig_m.group(2)
            same_second_signals[(ts, side)] += 1
            if side in last_signal_ts:
                gap = (ts - last_signal_ts[side]).total_seconds()
                inter_signal_gaps_ms.append(gap * 1000)
                if gap <= DUP_WINDOW_S:
                    dup += 1
            last_signal_ts[side] = ts
            pending_signal_side = side
            pending_signal_ts = ts
            continue

        b = BUY_RE.match(line)
        if b:
            side = b.group(1)
            if (
                pending_signal_side == side
                and pending_signal_ts is not None
                and last_ts is not None
                and (last_ts - pending_signal_ts).total_seconds() <= 1
            ):
                leg1 += 1
                pending_signal_side = None
            else:
                leg2 += 1
            continue

    return {
        "file": path.name,
        "signals": signals,
        "leg1": leg1,
        "leg2": leg2,
        "dup_within_1s": dup,
        "burst_seconds": sum(1 for v in same_second_signals.values() if v >= 2),
        "burst_fills": sum(v for v in same_second_signals.values() if v >= 2),
    }


def main() -> None:
    rows = [analyze(p) for p in sorted(LOG_DIR.glob("btc-updown-5m-*.log"))]
    rows = [r for r in rows if r]

    total_signals = sum(r["signals"] for r in rows)
    total_leg1 = sum(r["leg1"] for r in rows)
    total_leg2 = sum(r["leg2"] for r in rows)
    total_dup = sum(r["dup_within_1s"] for r in rows)
    total_burst_sec = sum(r["burst_seconds"] for r in rows)
    total_burst_fills = sum(r["burst_fills"] for r in rows)

    print(
        f"{'file':40s} {'sigs':>5s} {'leg1':>5s} {'leg2':>5s} "
        f"{'dup1s':>6s} {'brstSec':>7s} {'brstFill':>8s}"
    )
    for r in rows:
        print(
            f"{r['file']:40s} {r['signals']:>5d} {r['leg1']:>5d} "
            f"{r['leg2']:>5d} {r['dup_within_1s']:>6d} "
            f"{r['burst_seconds']:>7d} {r['burst_fills']:>8d}"
        )

    n = len(rows)
    print(
        f"\nTotal across {n} rounds: signals={total_signals} "
        f"(leg1_fills={total_leg1}, leg2_fills={total_leg2}, "
        f"total_fills={total_leg1 + total_leg2})"
    )
    print(
        f"Of {total_signals} signals, {total_dup} fired within {DUP_WINDOW_S:.0f}s "
        f"of a previous same-direction signal "
        f"({total_dup / max(total_signals, 1) * 100:.1f}%)"
    )
    print(
        f"Same-second multi-signal events: {total_burst_sec} occurrences "
        f"causing {total_burst_fills} signals "
        f"({total_burst_fills / max(total_signals, 1) * 100:.1f}% of all signals)"
    )
    print(
        f"\nAvg per round: {total_signals / n:.1f} signals, "
        f"{total_leg1 / n:.1f} leg1 fills, {total_leg2 / n:.1f} leg2 fills"
    )


if __name__ == "__main__":
    main()
