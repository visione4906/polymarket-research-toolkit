# polymarket-research-toolkit

A research toolkit for studying cross-venue price discrepancies between Binance perp prices and Polymarket short-duration binary contracts on BTC and ETH.

**Paper-trade only.** No live-order placement code is included or implied.

---

## What this is

Polymarket runs 5-minute and 15-minute binary contracts on BTC and ETH: "Will BTC be above $X at HH:MM UTC." Polymarket's orderbook is thinner and slower-to-update than Binance's CEX price stream. Empirically, Binance prices lead Polymarket's implied odds by ~2-3 seconds during normal volatility.

This toolkit measures that lag and produces a tradeable edge signal: when Binance shows a strong directional move, the Polymarket binary should update — and for a brief window before it does, there's a price gap.

The code in this repo:

- Subscribes to Binance WebSocket (`btcusdt`, `ethusdt`) for live tick-by-tick prices
- Fetches active Polymarket short-duration BTC/ETH contracts via the Gamma + CLOB APIs
- Maintains live orderbooks for each contract via Polymarket's WebSocket
- Computes an edge signal using a Brownian-motion z-score model on the CEX momentum
- Sizes positions via fractional Kelly with multiple safety caps (max position, max total exposure, loss-streak penalty, volatility-spike guard, daily loss limit, peak-drawdown kill switch)
- Persists every simulated trade to SQLite along with the signal that produced it (edge, confidence, model probability, market probability), plus periodic portfolio snapshots. Signals that the filters reject are logged to stdout and not stored

**The orchestration entry point that ties these together into a running bot is not included** — this toolkit ships the *modules* (price feed, edge detector, risk manager, paper trader, orderbook handler, Polymarket client, persistence layer) and a small example script (`example.py`) showing how to wire them together for offline study.

---

## Why publish it

I built this to explore prediction-market efficiency on my own time. The interesting parts of the code are the model, the orderbook handling, and the risk system — not anything Polymarket-specific. Useful as reference for anyone building:

- Cross-venue arbitrage detection (the pattern generalises to any pair of correlated venues with latency mismatch)
- Kelly sizing with multi-layer safety caps (the risk_manager.py module is reusable)
- Live orderbook handling with bounded-staleness checks
- Brownian-motion edge models (edge_detector.py)

---

## Modules

| File | What it does |
|---|---|
| `config.py` | Strategy parameters, risk controls, market filters, public API endpoints. All settings as dataclass fields with sensible defaults. |
| `price_feed.py` | Binance WebSocket subscriber for spot prices on configured symbols. Maintains a rolling window for momentum calculation. |
| `polymarket_client.py` | Polygon Gamma + CLOB API client. Fetches active short-duration BTC/ETH contracts with dedup by `market_id`. |
| `orderbook_feed.py` | Polymarket WebSocket orderbook subscriber. Maintains bid/ask snapshots per token, exposes `book(token_id)` lookup. |
| `edge_detector.py` | Brownian-motion z-score model. Combines CEX momentum, time-to-expiry, current Polymarket implied probability, and orderbook imbalance into a single edge + confidence score. |
| `risk_manager.py` | Kelly sizing (fractional, capped). Daily P&L tracking, peak drawdown, kill switches, loss-streak penalty mode, total exposure cap. |
| `paper_trader.py` | Simulated trade lifecycle: open position, monitor for early-exit, settle at expiry. All trades persisted to SQLite. |
| `database.py` | SQLite persistence: a `trades` row per simulated trade (carrying the signal that produced it), periodic portfolio `snapshots` (equity, peak, drawdown, daily P&L, win rate), and a single-row `bot_state`. Schema includes `mode` column so future extensions can add modes (live, dry-run, replay) without migration. |
| `example.py` | Minimal example wiring price_feed + edge_detector + risk_manager + paper_trader. Run as `python example.py` to see the loop. |

---

## Key technical decisions worth a read

### 1. Brownian-motion edge model with vol-adjusted time decay

The edge model (in `edge_detector.py`) assumes the underlying price follows geometric Brownian motion and uses a sigmoid of momentum / (volatility × sqrt(remaining_ticks)) to estimate P(up). This is a simplification (real prices have fatter tails and momentum, not just random walks), but it makes the closed-form expression compute cheaply and gives directionally correct results during typical market regimes.

Key parameter: `k=2.5` — the slope coefficient in the sigmoid. Tuned empirically on historical paper trades to maximise edge/risk ratio. You can adjust it for different volatility regimes — higher k for low-vol periods where small momentum changes are more informative, lower k for choppy markets.

### 2. Multi-layer position sizing (not just Kelly)

Fractional Kelly alone is not enough. The risk manager layers six safety controls on top:

1. **Fractional Kelly** (0.5×) — never bet the raw Kelly amount
2. **Max position cap** (6%) — even when Kelly says larger, don't exceed this per trade
3. **Total exposure cap** (20%) — sum of all open position sizes cannot exceed this fraction of equity
4. **One-position-per-asset** — prevents BTC-5m + BTC-15m double-down
5. **Loss-streak penalty** — after 2 consecutive losses, drop to quarter-Kelly for 3 trades
6. **Volatility-spike guard** — skip the signal entirely if 60s move > 0.30% (we're chasing, not leading)

Plus two halt mechanisms:
- **Daily loss limit** (-15%) — pause until next day
- **Peak drawdown kill switch** (-40%) — permanent halt this session

### 3. Database-level open-position guard

A subtle bug we hit: in-memory deduplication is not enough if a second process can start and have its own memory. The fix is a DB-level `is_market_open(market_id)` check inside `paper_trader.open_position()` (see `database.py:is_market_open`). Combined with a process lockfile, this makes the system safe against double-instance races without distributed locks.

### 4. Schema field "mode" for future-proofing

The `trades` table has a `mode TEXT NOT NULL` field. Currently always `"PAPER"`. Kept generic so the same database can host replay/backtest data and (if you extend the toolkit) other modes — without ever needing a migration.

---

## Running

This repo ships the **modules**, not a maintained bot. `price_feed`,
`orderbook_feed`, `edge_detector`, `risk_manager`, `paper_trader`,
`polymarket_client` and `database` are each usable on their own, and
`risk_manager.py` and `edge_detector.py` are the two worth reading first.

```bash
pip install -r requirements.txt
```

Adjust `config.py` to your own risk preferences before wiring anything together.

> **`example.py` does not currently run.** It was written against an earlier
> version of the module API and has drifted: it imports `OrderbookFeed` where
> the class is `OrderBookFeed` (`orderbook_feed.py:81`), and several of its
> constructor and method calls no longer match the signatures they target.
> Treat it as pseudocode showing the intended wiring order, not as a working
> entry point. Fixing it properly needs a run against live market data, so it
> is left visibly broken rather than quietly patched and claimed to work.

There is no offline smoke test, because every path here needs live prices.

Nothing in this repo places a real order. It is paper trading against live
prices, and there is no order-placement code to disable.

## What is NOT in this repo

Deliberately excluded:

- Any live-trading order-placement code
- Any wallet, private-key, or API-credential handling
- Telegram or other notifier integrations (use your own preferred channel)
- A web dashboard (the toolkit is library-shaped; build your own UI on top if you want one)
- News-driven signals (separate project, not included here)
- Settlement / withdrawal flows
- Production deployment artifacts (systemd units, monitoring, etc.)

If you want to extend this to live trading, you would need to write your own order-placement adapter that mirrors the `paper_trader.PaperTrader` interface and handles on-chain transaction signing. That is outside the scope of this research toolkit.

---

## License

MIT. Take it, fork it, change the model. If you build something interesting on top, I would genuinely love to hear about it: sal@consentleads.uk.

## About

Built by Sal (Abdulsalam Oladapo). UK-based. Full profile at https://consentleads.uk/sal.
