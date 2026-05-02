#!/usr/bin/env python3
"""Build a CSV summarizing each market log: shares, cost, fills, PnL.

Reads: logs/btc-updown-5m-*.log
Writes: logs/markets_summary.csv

Run from repo root: python scripts/export_markets_csv.py
"""
from __future__ import annotations

import csv
import re
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LOG_DIR = ROOT / "logs"
OUT_CSV = LOG_DIR / "markets_summary.csv"

LOG_GLOB = "btc-updown-5m-*.log"

# Status tick: "... | UP_SIZE: float | DOWN_SIZE: float | COST_USDC: float"
STATS_RE = re.compile(r"UP_SIZE:\s*([\d.+-eE]+)\s*\|\s*DOWN_SIZE:\s*([\d.+-eE]+)\s*\|\s*COST_USDC:\s*([\d.+-eE]+)")
BUY_RE = re.compile(r"^BUY (UP|DOWN) \| PRICE:")
PNL_WIN_RE = re.compile(r"^(UP|DOWN)\s+WON\s*\|\s*PNL\s*=\s*([\-+]?[\d.]+)")
MARKET_START_RE = re.compile(r"market_start=(\d+)")
FILENAME_TS_RE = re.compile(r"btc-updown-5m-(\d+)\.log$")


def parse_log(path: Path) -> dict:
    text = path.read_text(errors="replace")
    lines = text.splitlines()

    market_start: int | None = None
    for line in lines[:5]:
        m = MARKET_START_RE.search(line)
        if m:
            market_start = int(m.group(1))
            break
    if market_start is None:
        fm = FILENAME_TS_RE.search(path.name)
        if fm:
            market_start = int(fm.group(1))

    up_shares = ""
    down_shares = ""
    cost_usdc = ""
    last_stats_line = ""

    trade_count = 0
    for line in lines:
        if BUY_RE.match(line):
            trade_count += 1
        sm = STATS_RE.search(line)
        if sm:
            up_shares, down_shares, cost_usdc = sm.group(1), sm.group(2), sm.group(3)
            last_stats_line = line

    winner = ""
    pnl = ""
    for line in reversed(lines):
        wm = PNL_WIN_RE.match(line.strip())
        if wm:
            winner = wm.group(1)
            pnl = wm.group(2)
            break

    complete = winner != ""

    iso_utc = ""
    if market_start is not None:
        iso_utc = datetime.fromtimestamp(market_start, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    return {
        "market_start_unix": str(market_start) if market_start is not None else "",
        "market_start_utc": iso_utc,
        "log_file": path.name,
        "up_token_shares": up_shares,
        "down_token_shares": down_shares,
        "cost_usdc": cost_usdc,
        "trade_count": str(trade_count),
        "pnl": pnl,
        "winner": winner,
        "round_complete": "yes" if complete else "no",
    }


def main() -> None:
    paths = sorted(LOG_DIR.glob(LOG_GLOB), key=lambda p: p.name)

    rows = []
    for path in paths:
        if not path.is_file():
            continue
        rows.append(parse_log(path))

    fieldnames = [
        "market_start_unix",
        "market_start_utc",
        "log_file",
        "up_token_shares",
        "down_token_shares",
        "cost_usdc",
        "trade_count",
        "pnl",
        "winner",
        "round_complete",
    ]

    OUT_CSV.parent.mkdir(parents=True, exist_ok=True)
    with OUT_CSV.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)

    def _sf(x: str) -> float:
        try:
            return float(x)
        except (TypeError, ValueError):
            return 0.0

    complete_rows = [r for r in rows if r["round_complete"] == "yes"]
    sum_up = sum(_sf(r["up_token_shares"]) for r in complete_rows)
    sum_dn = sum(_sf(r["down_token_shares"]) for r in complete_rows)
    sum_cost = sum(_sf(r["cost_usdc"]) for r in complete_rows)
    sum_trades = sum(int(r["trade_count"]) for r in complete_rows)
    sum_pnl = sum(_sf(r["pnl"]) for r in complete_rows)

    print(f"Wrote {OUT_CSV} ({len(rows)} markets)")
    if complete_rows:
        print(
            f"Complete rounds: {len(complete_rows)} | "
            f"sum(cost_usdc)={sum_cost:.4f} sum(pnl)={sum_pnl:.4f} sum(trades)={sum_trades}"
        )


if __name__ == "__main__":
    main()
