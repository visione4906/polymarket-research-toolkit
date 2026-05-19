"""
Risk manager: Kelly position sizing, drawdown tracking, kill switches.

All state is in-memory. The paper trader calls into this before sizing
any position. Tracks portfolio equity, peak equity, and daily P&L.
Enforces position sizing limits and trading-halt rules.
"""

import logging
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional

from config import Config
from edge_detector import EdgeSignal

logger = logging.getLogger(__name__)


class TradingStatus(Enum):
    ACTIVE = "active"
    DAILY_LIMIT_HIT = "daily_limit_hit"  # daily loss limit reached, halt until next day
    KILL_SWITCH = "kill_switch"           # peak-drawdown limit reached, permanent halt


@dataclass
class PositionSize:
    usdc_amount: float      # dollar amount to stake
    fraction_of_portfolio: float
    kelly_raw: float        # raw Kelly fraction before safety caps
    kelly_capped: float     # after fractional Kelly + position cap


class RiskManager:
    """
    Tracks portfolio equity, peak equity, and daily P&L.
    Enforces all position sizing and kill-switch rules.
    """

    def __init__(self, cfg: Config, starting_capital: float, restored_capital: Optional[tuple] = None):
        self.cfg = cfg
        if restored_capital:
            capital, peak = restored_capital
            logger.info(f"[risk] Restored capital ${capital:.2f} (peak ${peak:.2f}) from DB")
        else:
            capital = starting_capital
            peak = starting_capital
        self._capital = capital
        self._peak_capital = peak
        self._day_start_capital = capital
        self._day_start_ts = time.time()
        self._status = TradingStatus.ACTIVE
        self._trades_today = 0
        self._wins_today = 0
        # Consecutive-loss circuit breaker
        self._consecutive_losses = 0
        self._penalty_trades_remaining = 0
        # Total deployed capital (sum of all open position sizes)
        self._deployed_usdc: float = 0.0

    # ── Public API ────────────────────────────────────────────────────────────

    @property
    def capital(self) -> float:
        return self._capital

    @property
    def peak_capital(self) -> float:
        return self._peak_capital

    @property
    def status(self) -> TradingStatus:
        return self._status

    @property
    def is_trading_allowed(self) -> bool:
        return self._status == TradingStatus.ACTIVE

    @property
    def daily_pnl_pct(self) -> float:
        return (self._capital - self._day_start_capital) / self._day_start_capital

    @property
    def drawdown_pct(self) -> float:
        return (self._capital - self._peak_capital) / self._peak_capital

    @property
    def win_rate_today(self) -> Optional[float]:
        if self._trades_today == 0:
            return None
        return self._wins_today / self._trades_today

    @property
    def deployed_usdc(self) -> float:
        return self._deployed_usdc

    @property
    def in_penalty_mode(self) -> bool:
        return self._penalty_trades_remaining > 0

    def register_open(self, usdc_amount: float):
        """Call when a position is opened to track total deployed capital."""
        self._deployed_usdc += usdc_amount

    def register_close(self, usdc_amount: float):
        """Call when a position closes to free up deployed capital tracking."""
        self._deployed_usdc = max(0.0, self._deployed_usdc - usdc_amount)

    def size_position(self, signal: EdgeSignal) -> Optional[PositionSize]:
        """
        Return the USDC position size for this signal, or None if
        trading is not allowed or the position would be trivially small.
        """
        if not self.is_trading_allowed:
            return None

        # Kelly formula for binary bet:
        # f* = (p * b - q) / b  where b = (1/price - 1), p = true_prob, q = 1-p
        price = signal.side_price
        if price <= 0 or price >= 1:
            return None

        b = (1.0 / price) - 1.0  # net odds
        p = signal.true_prob
        q = 1.0 - p

        kelly_raw = (p * b - q) / b
        if kelly_raw <= 0:
            return None

        # Apply fractional Kelly - reduced during loss-streak penalty
        if self._penalty_trades_remaining > 0:
            effective_kelly = self.cfg.loss_streak_kelly_fraction
            logger.info(
                f"[risk] Penalty mode ({self._penalty_trades_remaining} trades left) "
                f"- sizing at {effective_kelly:.0%} Kelly"
            )
        else:
            effective_kelly = self.cfg.kelly_fraction

        kelly_adjusted = kelly_raw * effective_kelly

        # Cap at max position size
        kelly_capped = min(kelly_adjusted, self.cfg.max_position_pct)

        usdc_amount = self._capital * kelly_capped

        # Total exposure cap: don't breach max_total_exposure_pct
        max_deployable = self._capital * self.cfg.max_total_exposure_pct
        remaining_capacity = max(0.0, max_deployable - self._deployed_usdc)
        if remaining_capacity < 1.0:
            logger.debug(
                f"[risk] Total exposure cap reached "
                f"(deployed=${self._deployed_usdc:.2f} / "
                f"max=${max_deployable:.2f})"
            )
            return None
        usdc_amount = min(usdc_amount, remaining_capacity)

        if usdc_amount < 1.0:  # minimum trade size
            return None

        return PositionSize(
            usdc_amount=usdc_amount,
            fraction_of_portfolio=kelly_capped,
            kelly_raw=kelly_raw,
            kelly_capped=kelly_capped,
        )

    def record_trade_result(self, pnl_usdc: float, won: bool, size_usdc: float = 0.0):
        """
        Update capital and check kill switches after a trade settles.
        """
        self._capital += pnl_usdc
        self._trades_today += 1
        if won:
            self._wins_today += 1

        # Consecutive-loss circuit breaker
        if won:
            self._consecutive_losses = 0
            if self._penalty_trades_remaining > 0:
                self._penalty_trades_remaining -= 1
        else:
            self._consecutive_losses += 1
            if self._penalty_trades_remaining > 0:
                self._penalty_trades_remaining -= 1
            if self._consecutive_losses >= self.cfg.loss_streak_trigger:
                self._penalty_trades_remaining = self.cfg.loss_streak_penalty_trades
                self._consecutive_losses = 0   # reset counter after triggering
                logger.warning(
                    f"[risk] {self.cfg.loss_streak_trigger} consecutive losses - "
                    f"switching to quarter-Kelly for next "
                    f"{self.cfg.loss_streak_penalty_trades} trades"
                )

        # Update peak
        if self._capital > self._peak_capital:
            self._peak_capital = self._capital

        # Check daily reset
        self._maybe_reset_day()

        # Kill switches
        if self.drawdown_pct <= -self.cfg.drawdown_kill_pct:
            self._status = TradingStatus.KILL_SWITCH
            logger.critical(
                f"[risk] KILL SWITCH - drawdown {self.drawdown_pct:.1%} "
                f"exceeded -{self.cfg.drawdown_kill_pct:.0%} limit. "
                f"All trading halted."
            )
            return

        if self.daily_pnl_pct <= -self.cfg.daily_loss_limit_pct:
            self._status = TradingStatus.DAILY_LIMIT_HIT
            logger.warning(
                f"[risk] Daily loss limit hit ({self.daily_pnl_pct:.1%}). "
                f"Trading halted until tomorrow."
            )

    def _maybe_reset_day(self):
        """Reset daily counters if we've crossed midnight."""
        now = time.time()
        # Simple: reset if >24h since day start
        if now - self._day_start_ts >= 86400:
            self._day_start_capital = self._capital
            self._day_start_ts = now
            self._trades_today = 0
            self._wins_today = 0
            if self._status == TradingStatus.DAILY_LIMIT_HIT:
                self._status = TradingStatus.ACTIVE
                logger.info("[risk] Daily reset - trading resumed")

    def summary(self) -> dict:
        return {
            "capital": self._capital,
            "peak": self._peak_capital,
            "drawdown_pct": self.drawdown_pct,
            "daily_pnl_pct": self.daily_pnl_pct,
            "status": self._status.value,
            "trades_today": self._trades_today,
            "win_rate": self.win_rate_today,
            "deployed_usdc": self._deployed_usdc,
            "penalty_trades_remaining": self._penalty_trades_remaining,
            "consecutive_losses": self._consecutive_losses,
        }
