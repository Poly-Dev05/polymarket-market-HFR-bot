# Polymarket market maker (BTC 5m up/down)

## What this is

A bot that watches **Polymarket** short windows (for example **BTC up/down every five minutes**). It reacts to **order book** updates and **spot price momentum**, then may place **small** buy orders when several filters all pass at once.

**Recommended path:** run **paper mode** first and read the logs. **Live** trading needs keys, real funds, and you must **turn on** order submission in code (it is off by default).

---

## Quick start (paper)

1. Install dependencies (from the repo root):

   ```bash
   pip install -r requirements.txt
   ```

2. Copy the environment template and fill in at least what the template comments require (keys may still be needed for API access even in paper):

   ```bash
   cp .env.example .env
   ```

3. From the **`src`** folder, run the paper script so Python sees the package layout:

   ```bash
   cd src
   python script/market_maker_paper.py
   ```

4. Optional in `.env`: `PAPER_INITIAL_CASH_USDC` (starting balance for summaries) and `PAPER_LOGS_DIR` (where JSON logs go; paths are **relative to the directory you run the command from**, usually `src/`).

---

## Quick start (live)

1. Complete the paper steps above; confirm behavior and logs look sane.

2. Put real trading settings in `.env` (`PRIVATE_KEY`, `FUNDER`, RPC, CLOB URLs, etc.).

3. In the **live** script you use, find the book handler and **uncomment** the line that starts the order thread (`thread.start()`). Until you do that, the bot **never sends** real orders—it only evaluates conditions and prints.

4. Run from **`src`** the same way as paper, but use the live script you want:

   ```bash
   cd src
   python script/market_maker.py          # two legs per signal
   # or
   python script/market_maker_v1.py       # one leg per signal, v1 logic
   ```

---

## Three entrypoints (pick one)

| You want… | Use this | What it does |
|-----------|----------|----------------|
| **Safe testing** | `script/market_maker_paper.py` | Same signal logic; **no** CLOB orders; writes **JSON** under `PAPER_LOGS_DIR`; settles each window on paper for PnL. |
| **Live, two buys at once** | `script/market_maker.py` | After a signal, submits **two** limit buys (UP and DOWN ordering depends on the signal); optional hedge-style follow-up in code. |
| **Live, one buy at a time** | `script/market_maker_v1.py` | After a signal, submits **one** limit buy on the chosen outcome; different sizing and **last seconds of the window** behavior. |

Shared pieces: a **bot service** (find market, WebSockets, Chainlink price into `config`, signing helpers) and a **config module** (thresholds and globals).

---

## Strategy in plain language

**Goal:** Only trade when the **UP token’s book** looks a certain way **and** the reference spot price is moving in a consistent direction **and** you are not in a “too extreme” or “too late” part of the window.

**Rough sequence (all variants):**

1. **Stay on the current market** until the window ends, then roll to the next.
2. **Read only the UP token’s book** (best bid / best ask from the snapshot the code uses).
3. **Guess direction:** strong bid above 0.5 → lean **UP**; strong ask below 0.5 → lean **DOWN**; otherwise skip.
4. **Skip** if the book is too close to 0 or 1 (illiquid / lottery-like prices).
5. **Require an exact spread** after rounding: `SPREAD_THRESHOLD` (see config).
6. **Momentum:** compare current Chainlink-based `CURRENT_PRICE` to stored previous ticks; **UP** needs upward-style conditions, **DOWN** the opposite. In the **last few seconds** of the window, extra checks mix **price** with **previous book** levels.
7. **Wait at least** `MIN_PLACE_INTERVAL_SEC` between accepted signals.
8. **Size** using `ORDER_SIZE` plus book-based minimums; flip / streak flags change how aggressive sizing is (**paper** also has extra flip math).

This is **not** full-depth market making on both sides all day. It is **selective, event-driven**, and uses **small** notionals compared to a classic venue MM.

---

## Small size and latency

- **Capital:** Turn down risk by lowering `ORDER_SIZE` in config and (paper) `PAPER_INITIAL_CASH_USDC` in `.env`. Turn down **how often** you fire by raising `MIN_PLACE_INTERVAL_SEC` or using a **tighter** `SPREAD_THRESHOLD` (fewer book states qualify).
- **Latency:** The idea is to react quickly when the book and price line up. **Slow or unstable** network, heavy CPU work on the hot path, or slow signing/API calls mean you **miss** the moment or get **worse** fills. Treat **low delay and stable connectivity** as part of the strategy, not an afterthought.

---

## Config (what each knob does)

| Setting | Meaning |
|---------|--------|
| `SPREAD_THRESHOLD` | Book spread (2 dp) must match this exactly on the UP side. |
| `ORDER_SIZE` | Baseline share count; sizing can grow from book formulas and flip logic. |
| `INITIAL_ORDER_PRICE` | Legacy / straddle-related default in config (see code paths that still use it). |
| `MIN_PLACE_INTERVAL_SEC` | Minimum gap between signals that pass all checks. |
| `COST_USDC` | Used in **live v1** sizing paths. |

---

## Disclaimer

Prediction markets and crypto trading are risky. This software is provided as-is. You are responsible for keys, compliance, and any losses.
