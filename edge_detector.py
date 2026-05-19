"""
Edge detector: computes the 'true' probability of a contract outcome
from Binance momentum and compares it to Polymarket's implied odds.

Model:
  Given a contract "Will BTC be HIGHER at expiry?" with T minutes remaining:
  - x   = current BTC return since contract open (or last 30s momentum proxy)
  - σ_T = estimated volatility * sqrt(T_remaining) — the expected noise left
  - z   = x / σ_T  (how many 'remaining std devs' ahead we already are)
  - P(up) = sigmoid(z * k)  where k ≈ 2.5 (calibrated constant)

  If Polymarket shows P_market and our model says P_true,
  edge = P_true - P_market
  We trade when |edge| > min_edge_pct and confidence > threshold.
"""

import math
import logging
from dataclasses import dataclass
from typing import Optional, TYPE_CHECKING

from config import Config
from polymarket_client import ShortDurationContract
from price_feed import PriceFeed

if TYPE_CHECKING:
    from orderbook_feed import OrderBookFeed

logger = logging.getLogger(__name__)

# Sigmoid calibration constant — k=2.5 gives ~78% when z≈1.
_K = 2.5


@dataclass
class EdgeSignal:
    contract: ShortDurationContract
    symbol: str
    direction: str           # "YES" (buy yes) or "NO" (buy no)
    token_id: str
    edge: float              # P_true - P_market (positive = edge in our favour)
    true_prob: float         # our model's probability
    market_prob: float       # Polymarket's implied probability
    kelly_fraction_of_edge: float
    confidence: float        # 0–1, how reliable this signal is
    cex_price: float
    cex_momentum_pct: float  # % move over momentum window
    minutes_remaining: float
    book_imbalance: Optional[float] = None  # None if order book not yet available

    @property
    def side_price(self) -> float:
        if self.direction == "YES":
            return self.contract.yes_side.best_ask
        return self.contract.no_side.best_ask


class EdgeDetector:
    """
    Scans active Polymarket contracts and emits EdgeSignal objects
    whenever the CEX price implies a meaningful edge.
    """

    def __init__(self, cfg: Config, price_feed: PriceFeed, orderbook_feed: Optional["OrderBookFeed"] = None):
        self.cfg = cfg
        self.feed = price_feed
        self.orderbook = orderbook_feed

    def scan(self, contracts: list[ShortDurationContract]) -> list[EdgeSignal]:
        signals = []
        for contract in contracts:
            sig = self._evaluate(contract)
            if sig is not None:
                signals.append(sig)
        # Sort by edge descending
        signals.sort(key=lambda s: abs(s.edge), reverse=True)
        return signals

    # ── Internals ─────────────────────────────────────────────────────────────

    def _evaluate(self, contract: ShortDurationContract) -> Optional[EdgeSignal]:
        symbol_key = f"{contract.symbol}USDT"
        tick = self.feed.latest(symbol_key)
        if tick is None:
            return None

        cex_price = tick.price

        # Use momentum since the market's own open price where possible,
        # else fall back to the configured rolling window.
        import time as _time
        window_sec = max(
            self.cfg.momentum_window_sec,
            min(_time.time() - contract.start_ts, 300),  # cap at 5 min
        )
        momentum = self.feed.momentum(symbol_key, window_sec)
        if momentum is None:
            # Try shorter window if feed is new
            momentum = self.feed.momentum(symbol_key, 30)
        if momentum is None:
            return None

        # Volatility spike guard: skip if the asset moved too much in the last 60s.
        momentum_60s = self.feed.momentum(symbol_key, 60)
        if momentum_60s is not None:
            if abs(momentum_60s) > self.cfg.max_60s_momentum_pct / 100.0:
                logger.info(f"[edge] {contract.symbol} BLOCKED spike_guard: 60s={momentum_60s*100:+.3f}%")
                return None

        # Volatility: per-tick std over 5 minutes
        vol = self.feed.volatility(symbol_key, 300)
        if vol is None:
            vol = 0.001
        vol = max(vol, 0.001)

        # True probability of the "YES / UP" outcome
        true_prob_yes = self._compute_prob(momentum, vol, contract.minutes_remaining)
        true_prob_no = 1.0 - true_prob_yes

        # Polymarket implied probabilities
        market_yes = contract.implied_yes_prob
        market_no = contract.implied_no_prob

        # Edges
        edge_yes = true_prob_yes - market_yes
        edge_no = true_prob_no - market_no

        # Pick the side with positive edge (raw comparison, not absolute)
        # edge_yes and edge_no are mirror images: when one is +X the other is -X.
        # Comparing raw values ensures we always pick the tradeable direction.
        if edge_yes >= edge_no:
            edge = edge_yes
            true_prob = true_prob_yes
            market_prob = market_yes
            direction = "YES"
            token_id = contract.yes_side.token_id
        else:
            edge = edge_no
            true_prob = true_prob_no
            market_prob = market_no
            direction = "NO"
            token_id = contract.no_side.token_id

        if edge <= 0:
            logger.info(f"[edge] {contract.symbol} BLOCKED no_edge: edge={edge:.3f}")
            return None

        # Market-lag filter: only trade when Polymarket is still near 50/50.
        if abs(market_prob - 0.50) > 0.03:
            logger.info(f"[edge] {contract.symbol} BLOCKED 50_50: market_prob={market_prob:.3f}")
            return None

        # Momentum filter: CEX must be moving meaningfully.
        if abs(momentum) < self.cfg.lag_threshold_pct:
            logger.info(f"[edge] {contract.symbol} BLOCKED momentum: {momentum*100:+.4f}% < {self.cfg.lag_threshold_pct*100:.4f}%")
            return None

        if edge < self.cfg.min_edge_pct:
            logger.info(f"[edge] {contract.symbol} BLOCKED low_edge: edge={edge:.1%} < {self.cfg.min_edge_pct:.1%}")
            return None

        book_imbalance: Optional[float] = None
        if self.orderbook:
            bk = self.orderbook.book(token_id)
            if bk and bk.last_update > 0:
                book_imbalance = bk.book_imbalance
                if book_imbalance is not None:
                    if direction == "YES" and book_imbalance < 0.30:
                        return None
                    if direction == "NO" and book_imbalance > 0.70:
                        return None

        confidence = self._confidence(
            momentum, vol, contract.minutes_remaining,
            contract.liquidity_usdc, book_imbalance, direction
        )
        if confidence < self.cfg.confidence_threshold:
            logger.info(f"[edge] {contract.symbol} BLOCKED confidence: {confidence:.1%} < {self.cfg.confidence_threshold:.1%}")
            return None

        if book_imbalance is not None:
            logger.debug(
                f"[edge] {contract.symbol} {direction} book_imbalance={book_imbalance:.2f} "
                f"edge={edge:.1%} conf={confidence:.0%}"
            )

        return EdgeSignal(
            contract=contract,
            symbol=contract.symbol,
            direction=direction,
            token_id=token_id,
            edge=edge,
            true_prob=true_prob,
            market_prob=market_prob,
            kelly_fraction_of_edge=edge,  # Kelly uses this as p-q
            confidence=confidence,
            cex_price=cex_price,
            cex_momentum_pct=momentum * 100,
            minutes_remaining=contract.minutes_remaining,
            book_imbalance=book_imbalance,
        )

    @staticmethod
    def _compute_prob(momentum: float, vol_per_tick: float, minutes_remaining: float) -> float:
        """
        Convert current momentum into a win probability using a
        simplified Brownian motion z-score model.
        """
        # Scale volatility to remaining time (approximate: each tick ~1s)
        ticks_remaining = minutes_remaining * 60
        sigma_remaining = vol_per_tick * math.sqrt(max(ticks_remaining, 1))

        if sigma_remaining < 1e-8:
            return 0.5

        z = momentum / sigma_remaining
        # Sigmoid: P = 1 / (1 + exp(-k*z))
        prob = 1.0 / (1.0 + math.exp(-_K * z))
        # Clip to [0.01, 0.99] to avoid division issues
        return max(0.01, min(0.99, prob))

    @staticmethod
    def _confidence(
        momentum: float,
        vol_per_tick: float,
        minutes_remaining: float,
        liquidity_usdc: float,
        book_imbalance: Optional[float] = None,
        direction: str = "YES",
    ) -> float:
        """
        Confidence score [0, 1] based on:
        - Signal strength (momentum / vol): standard sigmoid, 0.5 at z=0, 0.73 at z=1
        - Time remaining (less is better — less noise left)
        - Market liquidity (per-contract orderbook depth, typically $5k–$30k)
        - Order book imbalance (when available): agrees with direction → boost
        """
        ticks_remaining = minutes_remaining * 60
        sigma_remaining = vol_per_tick * math.sqrt(max(ticks_remaining, 1))
        signal_strength = abs(momentum) / max(sigma_remaining, 1e-8)

        # Standard sigmoid — 0.50 at z=0, 0.73 at z=1, 0.88 at z=2
        sig_score = 1.0 / (1.0 + math.exp(-signal_strength))

        # Time score: prefer 1–8 min remaining (sweet spot for latency arb)
        if minutes_remaining < 1:
            time_score = 0.3
        elif minutes_remaining <= 8:
            time_score = 1.0
        elif minutes_remaining <= 15:
            time_score = 0.8
        else:
            time_score = 0.6

        # Liquidity score — use per-contract orderbook depth; $15k is typical
        liq_score = min(liquidity_usdc / 15_000, 1.0)

        score = 0.5 * sig_score + 0.3 * time_score + 0.2 * liq_score

        # Order book agreement modifier
        # book_imbalance > 0.5 = buy pressure; < 0.5 = sell pressure
        if book_imbalance is not None:
            # "agreement score" from the book's perspective
            if direction == "YES":
                agree = book_imbalance          # high imbalance = buyers agree
            else:
                agree = 1.0 - book_imbalance    # low imbalance = sellers agree

            if agree >= 0.65:
                score = min(score * 1.12, 1.0)  # book strongly agrees → +12%
            elif agree >= 0.55:
                score = min(score * 1.05, 1.0)  # mild agreement → +5%
            elif agree <= 0.40:
                score = score * 0.90             # book mildly disagrees → -10%
            # 0.40–0.55: neutral — no adjustment

        return score
