"""
Binance WebSocket price feed.

Maintains a rolling price history for each symbol. Other modules
read from PriceFeed.latest and PriceFeed.history.
"""

import asyncio
import json
import logging
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Dict, Optional

import websockets
from websockets.exceptions import ConnectionClosed

from config import Config

logger = logging.getLogger(__name__)


@dataclass
class PriceTick:
    symbol: str       # e.g. "BTCUSDT"
    price: float
    timestamp: float  # unix seconds


@dataclass
class SymbolState:
    symbol: str
    latest: Optional[PriceTick] = None
    history: Deque[PriceTick] = field(default_factory=lambda: deque(maxlen=500))
    connected: bool = False


class PriceFeed:
    """
    Async Binance WebSocket feed. Subscribes to aggTrade streams for
    all configured symbols and keeps a rolling price history.
    """

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._states: Dict[str, SymbolState] = {
            sym.upper(): SymbolState(sym.upper()) for sym in cfg.symbols
        }
        self._running = False

    # ── Public API ────────────────────────────────────────────────────────────

    def latest(self, symbol: str) -> Optional[PriceTick]:
        return self._states[symbol.upper()].latest

    def history(self, symbol: str, window_sec: float) -> list[PriceTick]:
        """Return ticks within the last window_sec seconds."""
        state = self._states[symbol.upper()]
        cutoff = time.time() - window_sec
        return [t for t in state.history if t.timestamp >= cutoff]

    def momentum(self, symbol: str, window_sec: float) -> Optional[float]:
        """
        Return the % price change over the last window_sec seconds.
        Returns None if insufficient data.
        """
        ticks = self.history(symbol, window_sec)
        if len(ticks) < 2:
            return None
        oldest = ticks[0].price
        newest = ticks[-1].price
        if oldest == 0:
            return None
        return (newest - oldest) / oldest

    def volatility(self, symbol: str, window_sec: float = 300) -> Optional[float]:
        """
        Estimate per-second price volatility (std of 1s returns) over window.
        Returns None if insufficient data.
        """
        ticks = self.history(symbol, window_sec)
        if len(ticks) < 10:
            return None
        prices = [t.price for t in ticks]
        returns = [(prices[i] - prices[i-1]) / prices[i-1] for i in range(1, len(prices))]
        mean = sum(returns) / len(returns)
        variance = sum((r - mean) ** 2 for r in returns) / len(returns)
        return variance ** 0.5

    def is_connected(self, symbol: str) -> bool:
        return self._states[symbol.upper()].connected

    # ── Internals ─────────────────────────────────────────────────────────────

    async def run(self):
        """Start all WebSocket streams. Reconnects automatically on drop."""
        self._running = True
        tasks = [self._stream(sym) for sym in self._states]
        await asyncio.gather(*tasks)

    async def stop(self):
        self._running = False

    async def _stream(self, symbol: str):
        stream = f"{symbol.lower()}@aggTrade"
        url = f"{self.cfg.binance_ws_url}/{stream}"
        backoff = 1

        while self._running:
            try:
                logger.info(f"[price_feed] Connecting to {url}")
                async with websockets.connect(url, ping_interval=20) as ws:
                    self._states[symbol].connected = True
                    backoff = 1
                    logger.info(f"[price_feed] {symbol} feed connected")
                    async for raw in ws:
                        if not self._running:
                            break
                        self._handle(symbol, raw)
            except ConnectionClosed as e:
                logger.warning(f"[price_feed] {symbol} disconnected: {e}")
            except Exception as e:
                logger.error(f"[price_feed] {symbol} error: {e}")
            finally:
                self._states[symbol].connected = False

            if self._running:
                logger.info(f"[price_feed] {symbol} reconnecting in {backoff}s")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)

    def _handle(self, symbol: str, raw: str):
        try:
            data = json.loads(raw)
            # aggTrade fields: p=price, T=trade time ms
            price = float(data["p"])
            ts = data["T"] / 1000.0  # convert ms → seconds
            tick = PriceTick(symbol=symbol, price=price, timestamp=ts)
            state = self._states[symbol]
            state.latest = tick
            state.history.append(tick)
        except (KeyError, ValueError, json.JSONDecodeError) as e:
            logger.debug(f"[price_feed] parse error for {symbol}: {e}")
