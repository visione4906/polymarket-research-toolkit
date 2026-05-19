"""Strategy + risk + market-filter configuration for the research toolkit.

All parameters are tuned for *paper-trading research* on Polymarket's BTC/ETH
short-duration binary contracts. The bot watches Binance CEX prices, computes
an edge signal versus Polymarket's lagged odds, and (in paper mode) simulates
trades through paper_trader.py.

This repo is intentionally paper-only. There is no live-trading entry point
included. The architecture would extend to live trading by adding a separate
order-placement adapter, but that is left as an exercise for the reader and is
out of scope for the research framing.
"""
import os
from dataclasses import dataclass, field


@dataclass
class Config:
    # ── Strategy parameters ──────────────────────────────────────────────────
    min_edge_pct: float = 0.05            # Minimum edge (% over fair value) to enter a trade
    confidence_threshold: float = 0.65    # Minimum model confidence (0-1) to enter a trade
    kelly_fraction: float = 0.5           # Half-Kelly for safety vs full-Kelly
    max_position_pct: float = 0.06        # Max 6% of portfolio per individual trade
    momentum_window_sec: int = 30         # Price history window for momentum signal
    lag_threshold_pct: float = 0.0002     # Minimum CEX momentum to flag as a signal

    # ── Risk management ──────────────────────────────────────────────────────
    daily_loss_limit_pct: float = 0.15    # Halt trading at -15% daily loss
    drawdown_kill_pct: float = 0.40       # Kill switch at -40% from peak capital

    # ── Capital baseline (paper) ─────────────────────────────────────────────
    starting_capital_usdc: float = 1000.0

    # ── Concurrent positions ─────────────────────────────────────────────────
    max_concurrent_positions: int = 4

    # One position per underlying asset prevents correlated double-loss
    # when 5-minute and 15-minute contracts on the same asset move together.
    one_position_per_asset: bool = True

    # Max % of capital deployed across all open positions combined.
    max_total_exposure_pct: float = 0.20

    # Consecutive-loss circuit breaker: after this many losses in a row,
    # drop to quarter-Kelly sizing for the next N trades.
    loss_streak_trigger: int = 2
    loss_streak_penalty_trades: int = 3
    loss_streak_kelly_fraction: float = 0.25

    # Volatility-spike guard: if the asset moved more than this % in the last
    # 60 seconds, the move is too large — we're chasing, not leading. Skip.
    max_60s_momentum_pct: float = 0.30

    # ── Polymarket API endpoints (public, no credentials needed) ─────────────
    polymarket_host: str = "https://clob.polymarket.com"
    gamma_host: str = "https://gamma-api.polymarket.com"
    chain_id: int = 137  # Polygon mainnet

    # ── Binance WebSocket (public market data) ───────────────────────────────
    binance_ws_url: str = "wss://data-stream.binance.vision/ws"
    symbols: list = field(default_factory=lambda: ["btcusdt", "ethusdt"])

    # ── Market filtering ─────────────────────────────────────────────────────
    # Only trade contracts in a useful time-window — too close to expiry and
    # we're chasing, too far out and the signal hasn't propagated.
    min_minutes_remaining: int = 3
    max_minutes_remaining: int = 20
    min_market_liquidity_usdc: float = 50_000   # Skip thin markets
