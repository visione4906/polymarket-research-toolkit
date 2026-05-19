"""
Paper trader: simulates trade execution and settlement without
touching real funds. Uses real Polymarket odds and real Binance prices.

A paper trade is opened when the edge detector fires. It settles when
the contract expires — at that point we check the final CEX price to
determine the outcome and record P&L.
"""

import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional

import aiohttp

import database as db
from config import Config
from edge_detector import EdgeSignal
from price_feed import PriceFeed
from risk_manager import RiskManager

logger = logging.getLogger(__name__)

BINANCE_PRICE_URL = "https://api.binance.com/api/v3/ticker/price"
GAMMA_MARKETS_URL = "https://gamma-api.polymarket.com/markets"

# Exit early when Polymarket price has moved this much in our favour
EARLY_EXIT_THRESHOLD = 0.06   # 6 cents on a $0–$1 share
# Don't early-exit within this many seconds of natural expiry (let it settle)
EARLY_EXIT_EXPIRY_BUFFER_SEC = 90


@dataclass
class OpenPosition:
    trade_id: int
    signal: EdgeSignal
    size_usdc: float
    entry_price: float    # price paid for the contract share (0.0–1.0)
    open_ts: float
    expiry_ts: float
    entry_cex_price: float  # BTC/ETH price when we entered


class PaperTrader:
    """
    Opens simulated positions, polls for contract expiry, and
    settles them against the final CEX price.
    """

    def __init__(self, cfg: Config, price_feed: PriceFeed, risk: RiskManager):
        self.cfg = cfg
        self.feed = price_feed
        self.risk = risk
        self._open: Dict[int, OpenPosition] = {}
        self._open_markets: set = set()   # market_ids with an open position
        self._open_symbols: set = set()   # underlying symbols (BTC/ETH) with an open position
        self._session: Optional[aiohttp.ClientSession] = None

    async def start(self):
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=5)
        )
        # Re-hydrate open positions from DB so restarts don't lose track
        open_trades = db.get_open_trades()
        for t in open_trades:
            self._open_markets.add(t["market_id"])
            self._open_symbols.add(t["symbol"])   # populate correlation guard on restart
            logger.info(
                f"[paper] Resuming open position #{t['id']} "
                f"{t['symbol']} {t['direction']} from DB"
            )

    async def stop(self):
        if self._session:
            await self._session.close()

    # ── Public API ────────────────────────────────────────────────────────────

    def open_position(self, signal: EdgeSignal, size_usdc: float) -> Optional[OpenPosition]:
        """Record a new paper trade."""
        if not self.risk.is_trading_allowed:
            return None
        if signal.contract.market_id in self._open_markets:
            return None  # already holding a position in this exact market

        # Correlation guard: only one position per underlying asset (BTC or ETH)
        if self.cfg.one_position_per_asset and signal.symbol in self._open_symbols:
            logger.debug(
                f"[paper] Skipping {signal.symbol} {signal.direction} "
                f"— already holding {signal.symbol} position"
            )
            return None

        # DB-level guard — catches duplicate bot processes sharing the same DB
        if db.is_market_open(signal.contract.market_id):
            logger.debug(f"[paper] Skipping {signal.symbol} {signal.direction} — market already open in DB")
            return None

        entry_price = signal.side_price
        cex_tick = self.feed.latest(f"{signal.symbol}USDT")
        entry_cex = cex_tick.price if cex_tick else 0.0

        trade_id = db.insert_trade(
            market_id=signal.contract.market_id,
            question=signal.contract.question,
            symbol=signal.symbol,
            direction=signal.direction,
            token_id=signal.token_id,
            entry_price=entry_price,
            true_prob=signal.true_prob,
            market_prob=signal.market_prob,
            edge=signal.edge,
            confidence=signal.confidence,
            kelly_fraction=size_usdc / self.risk.capital,
            size_usdc=size_usdc,
            minutes_at_open=signal.minutes_remaining,
            expiry_ts=signal.contract.expiry_ts,
            mode="PAPER",
        )

        pos = OpenPosition(
            trade_id=trade_id,
            signal=signal,
            size_usdc=size_usdc,
            entry_price=entry_price,
            open_ts=time.time(),
            expiry_ts=signal.contract.expiry_ts,
            entry_cex_price=entry_cex,
        )
        self._open[trade_id] = pos
        self._open_markets.add(signal.contract.market_id)
        self._open_symbols.add(signal.symbol)
        self.risk.register_open(size_usdc)

        logger.info(
            f"[paper] OPEN  #{trade_id} {signal.symbol} {signal.direction} "
            f"edge={signal.edge:.1%} price={entry_price:.3f} "
            f"size=${size_usdc:.2f} exp={signal.minutes_remaining:.1f}m"
        )
        return pos

    async def settle_expired(self):
        """Check all open positions and settle any that have expired."""
        now = time.time()
        to_settle = [p for p in self._open.values() if now >= p.expiry_ts]

        for pos in to_settle:
            await self._settle(pos)

    @property
    def open_positions(self) -> List[OpenPosition]:
        return list(self._open.values())

    @property
    def open_symbols(self) -> set:
        return self._open_symbols

    async def check_early_exits(self):
        """
        Simulate early exit: if Polymarket's implied price has moved
        EARLY_EXIT_THRESHOLD (10¢) or more in our favour, close the position
        now rather than waiting for expiry.

        This mirrors the AleiahLock emergencySells() pattern — lock in profit
        before the market has time to revert.
        """
        now = time.time()

        for pos in list(self._open.values()):
            # Skip positions close to expiry — let them settle naturally
            if pos.expiry_ts - now < EARLY_EXIT_EXPIRY_BUFFER_SEC:
                continue

            current_price = await self._get_polymarket_price(
                pos.signal.contract.slug, pos.signal.direction
            )
            if current_price is None:
                continue

            move = current_price - pos.entry_price
            if move >= EARLY_EXIT_THRESHOLD:
                logger.info(
                    f"[paper] Early exit triggered on #{pos.trade_id} "
                    f"{pos.signal.symbol} {pos.signal.direction}: "
                    f"entry={pos.entry_price:.3f} now={current_price:.3f} "
                    f"move={move:+.3f} (threshold={EARLY_EXIT_THRESHOLD:.2f})"
                )
                await self._settle_early(pos, current_price)

    # ── Internals ─────────────────────────────────────────────────────────────

    async def _get_polymarket_price(self, slug: str, direction: str) -> Optional[float]:
        """Fetch the current implied price for YES or NO from the Gamma API."""
        if not self._session:
            return None
        try:
            async with self._session.get(
                GAMMA_MARKETS_URL, params={"slug": slug}
            ) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json()
            if not data:
                return None
            m = data[0] if isinstance(data, list) else data
            prices_raw = m.get("outcomePrices", '["0.5","0.5"]')
            prices = json.loads(prices_raw) if isinstance(prices_raw, str) else prices_raw
            # Index 0 = UP/YES, index 1 = DOWN/NO
            return float(prices[0]) if direction == "YES" else float(prices[1])
        except Exception as e:
            logger.debug(f"[paper] polymarket price fetch error ({slug}): {e}")
            return None

    async def _settle_early(self, pos: OpenPosition, exit_price: float):
        """Close a position at current market price (early exit)."""
        shares = pos.size_usdc / pos.entry_price
        gross_proceeds = shares * exit_price
        pnl = gross_proceeds - pos.size_usdc
        outcome = "WIN" if pnl > 0 else "LOSS"

        self.risk.record_trade_result(pnl, pnl > 0, size_usdc=pos.size_usdc)
        self.risk.register_close(pos.size_usdc)
        db.close_trade(
            trade_id=pos.trade_id,
            exit_price=exit_price,
            outcome=outcome,
            pnl_usdc=pnl,
            capital_after=self.risk.capital,
        )

        del self._open[pos.trade_id]
        self._open_markets.discard(pos.signal.contract.market_id)
        self._open_symbols.discard(pos.signal.symbol)

        logger.info(
            f"[paper] EARLY CLOSE #{pos.trade_id} {pos.signal.symbol} "
            f"{pos.signal.direction} {outcome} "
            f"entry={pos.entry_price:.3f} exit={exit_price:.3f} "
            f"pnl=${pnl:+.2f} capital=${self.risk.capital:.2f}"
        )

    async def _settle(self, pos: OpenPosition):
        signal = pos.signal

        # Get final CEX price
        final_cex = await self._get_cex_price(signal.symbol)
        if final_cex is None:
            # Fall back to feed
            tick = self.feed.latest(f"{signal.symbol}USDT")
            final_cex = tick.price if tick else pos.entry_cex_price

        # Did the contract resolve in our favour?
        price_went_up = final_cex >= pos.entry_cex_price

        if signal.direction == "YES":
            # We bet UP is correct
            won = price_went_up
        else:
            # We bet DOWN is correct
            won = not price_went_up

        # P&L calculation:
        # Contract resolves at $1.00 (win) or $0.00 (loss)
        # We paid entry_price per share
        # Shares = size_usdc / entry_price
        shares = pos.size_usdc / pos.entry_price
        if won:
            exit_price = 1.0
            gross_proceeds = shares * 1.0
            pnl = gross_proceeds - pos.size_usdc
            outcome = "WIN"
        else:
            exit_price = 0.0
            pnl = -pos.size_usdc
            outcome = "LOSS"

        self.risk.record_trade_result(pnl, won, size_usdc=pos.size_usdc)
        self.risk.register_close(pos.size_usdc)

        db.close_trade(
            trade_id=pos.trade_id,
            exit_price=exit_price,
            outcome=outcome,
            pnl_usdc=pnl,
            capital_after=self.risk.capital,
        )

        del self._open[pos.trade_id]
        self._open_markets.discard(pos.signal.contract.market_id)
        self._open_symbols.discard(pos.signal.symbol)

        logger.info(
            f"[paper] CLOSE #{pos.trade_id} {signal.symbol} {signal.direction} "
            f"{outcome} pnl=${pnl:+.2f} capital=${self.risk.capital:.2f} "
            f"(cex_entry={pos.entry_cex_price:.2f} cex_final={final_cex:.2f})"
        )

    async def _get_cex_price(self, symbol: str) -> Optional[float]:
        """Fetch spot price from Binance REST API."""
        if not self._session:
            return None
        try:
            async with self._session.get(
                BINANCE_PRICE_URL, params={"symbol": f"{symbol}USDT"}
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return float(data["price"])
        except Exception as e:
            logger.debug(f"[paper] price fetch error: {e}")
        return None
