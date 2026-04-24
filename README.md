# Polymarket BTC interval bot

Short-horizon **Bitcoin UP / DOWN** markets on Polymarket: WebSocket CLOB book + **Binance** spot momentum, sized from `src/config/config.py`. **Paper:** `market_maker_arb_paper.py`. **Live:** `market_maker_arb.py` (real orders; optional relayer redeem). Keep secrets in `.env` only — never commit keys.

The section below is a **portfolio / hedge accounting** view (spot + Poly). The same algebra applies if you substitute **BTC** for **SOL**; this repository’s scripts implement the **Polymarket + momentum** leg, not a full automated spot hedge.

---

## Combined portfolio (Poly + spot)

Notation (all prices in **USDC per 1 coin** for the spot leg, e.g. SOL/USDC or BTC/USDC):

- **C** — spot price **now** (before or at entry).
- **B** — the interval **strike** (“bet price”): the level the market resolves against (e.g. Chainlink at interval end vs start in the bot).
- Assume the situation you care about: **C < B** (spot below the strike at the time of the argument).

**Outcomes (prediction side):**

- **YES** wins if spot at resolution is **above B** (price finishes higher than the bet level).
- **NO** wins if spot at resolution is **below B** (price finishes lower than the bet level).

**Polymarket leg (buy NO):**

You spend **X** USDC on Polygon (USDC.e on Polymarket) to buy **NO** at an average **NO** price **P** per share, with **P < 0.5** in this construction. You hold

**T = X / P**

**NO** shares (tokens).

- **If NO wins:** each winning share typically redeems at **1 USDC** per share (standard binary payoff, before fees), so gross USDC from Poly is **T**. Net on that leg vs stake is **T − X** (again before fees).
- **If YES wins:** you lose the **X** USDC staked on **NO** (Poly side).

**Spot hedge (outside Polymarket):**

**YES** means spot is expected to be **higher** than **B**, hence higher than **C** in the scenario **C < B**. You can buy the underlying on a spot venue.

- Spend **S** USDC on the coin at price **C** → you hold **S / C** coins.
- At resolution, if the relevant price is **B** or higher, selling **S / C** coins at **B** USDC each yields **(S / C) · B** USDC.

To **cover** the Poly loss **X** when **YES** wins, you want

**(S / C) · B > X**.

**Combined PnL (Poly + spot wallet), simplified and before fees / slippage:**

| Resolution | Rough combined story |
|------------|----------------------|
| **NO** wins | Poly pays **T** USDC gross on the **NO** position (**T − X** vs stake); unwind of any spot hedge is separate. |
| **YES** wins | Spot sale **(S / C) · B** minus Poly loss **X** → **(S / C) · B − X** USDC from the two wallets together. |

This is the **total** picture when you merge the Polymarket portfolio and the spot trading wallet. Fees, spread, partial fills, and the exact resolution index are not included here.

---

## Strategy (logic)

Values below are **not** documented as fixed constants — they live in `src/script/market_maker_arb.py` / `market_maker_arb_paper.py` and `src/config/config.py` and are meant to be tuned with experience.

1. **Book (UP outcome only):** bid/ask vs **UP**/**DOWN** bias thresholds (hardcoded comparisons in the script).
2. **Filters:** spread band (`LOW_SPREAD_THRESHOLD`, `HIGH_SPREAD_THRESHOLD`), place cooldown (`MIN_PLACE_INTERVAL_SEC`), and guards that skip **near-degenerate** books (very wide ask or bid pinned near the extremes — see script).
3. **Binance:** short sharp moves (rounded price deltas) in the trade direction, plus book not weakening vs stored momentum (`PREV_*` in `config`).
4. **Size:** base from `ORDER_SIZE` scaled by **`LOSS_COUNT`**; extra widening after sustained same-direction **`TRADE_COUNT`** (see script). First leg in a direction can add size from recorded spend vs implied price; later legs use base sizing only.
5. **Buy:** aggressive limit vs best ask (UP) or mirrored vs best bid (DOWN), clamped to the CLOB’s valid price band in code. Matched fills update `COST_USDC`; **CTF** `balanceOf` (Polygon, `FUNDER` + `POLYGON_RPC`) refreshes `COST_SHARE` for sells.
6. **Flip:** if regime changes against `PREV_OBSERVED`, **sell** the other token at the script’s fixed sell limit price, size from `COST_SHARE`.
7. **Interval outcome:** `PRICE_TO_BEAT` = Chainlink at **start**; at **end**, same feed vs that level + last observation (**UP** / **DOWN**) updates **`LOSS_COUNT`** (streak feeds sizing).
8. **Live only:** background **redeem** on previous `conditionId` (relayer; resolution can lag the clock).

---

## Quick start

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # edit locally; do not commit
mkdir -p logs && pm2 start ecosystem.config.cjs && pm2 logs
```

Paper default: `PAPER_TRADING=1`. Live: `pm2 start ecosystem.config.cjs --env live` (real risk).

---

## Secrets (do not publish)

`PRIVATE_KEY`, `FUNDER`, `POLYGON_RPC`, builder / relayer / Chainlink keys — use `.env` on your machine only.

---

## Disclaimer

Experimental software. Trading involves risk of loss. Not investment or legal advice.
