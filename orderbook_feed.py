"""
Polymarket order book WebSocket feed.

Connects to wss://ws-subscriptions-clob.polymarket.com/ws/market
and maintains live bid/ask snapshots for every token we're tracking.

No auth required — this is a public market data stream.

Key metrics exposed:
  - best_bid / best_ask for each token
  - book_imbalance: ratio of bid liquidity vs ask liquidity (>1 = buy pressure)
  - spread: ask - bid
"""

import asyncio
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

import websockets
from websockets.exceptions import ConnectionClosed

logger = logging.getLogger(__name__)

ORDERBOOK_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"


@dataclass
class PriceLevel:
    price: float
    size: float


@dataclass
class TokenBook:
    token_id: str
    bids: List[PriceLevel] = field(default_factory=list)   # sorted desc
    asks: List[PriceLevel] = field(default_factory=list)   # sorted asc
    last_update: float = 0.0

    @property
    def best_bid(self) -> Optional[float]:
        return self.bids[0].price if self.bids else None

    @property
    def best_ask(self) -> Optional[float]:
        return self.asks[0].price if self.asks else None

    @property
    def spread(self) -> Optional[float]:
        if self.best_bid and self.best_ask:
            return self.best_ask - self.best_bid
        return None

    @property
    def bid_liquidity(self) -> float:
        """Total USDC value sitting on bids (top 5 levels)."""
        return sum(l.price * l.size for l in self.bids[:5])

    @property
    def ask_liquidity(self) -> float:
        """Total USDC value sitting on asks (top 5 levels)."""
        return sum(l.price * l.size for l in self.asks[:5])

    @property
    def book_imbalance(self) -> Optional[float]:
        """
        Ratio of bid liquidity to total liquidity.
        > 0.6 = strong buy pressure
        < 0.4 = strong sell pressure
        ~0.5  = balanced
        """
        total = self.bid_liquidity + self.ask_liquidity
        if total < 1e-6:
            return None
        return self.bid_liquidity / total


class OrderBookFeed:
    """
    Maintains live order books for a set of Polymarket token IDs.
    Subscribe to token IDs, then read .book(token_id) for live data.
    """

    def __init__(self):
        self._books: Dict[str, TokenBook] = {}
        self._subscribed: List[str] = []
        self._ws = None
        self._running = False
        self._connected = False

    # ── Public API ────────────────────────────────────────────────────────────

    def subscribe(self, token_ids: List[str]):
        """Add token IDs to track. Call before run()."""
        for tid in token_ids:
            if tid not in self._books:
                self._books[tid] = TokenBook(token_id=tid)
        self._subscribed = list(self._books.keys())

    def book(self, token_id: str) -> Optional[TokenBook]:
        return self._books.get(token_id)

    def imbalance(self, token_id: str) -> Optional[float]:
        b = self._books.get(token_id)
        return b.book_imbalance if b else None

    @property
    def is_connected(self) -> bool:
        return self._connected

    # ── Run loop ──────────────────────────────────────────────────────────────

    async def run(self):
        self._running = True
        backoff = 1
        while self._running:
            try:
                logger.info(f"[orderbook] Connecting to {ORDERBOOK_WS}")
                async with websockets.connect(
                    ORDERBOOK_WS, ping_interval=20, ping_timeout=30
                ) as ws:
                    self._ws = ws
                    self._connected = True
                    backoff = 1
                    logger.info("[orderbook] Connected")

                    # Subscribe to all tracked tokens
                    if self._subscribed:
                        await ws.send(json.dumps({
                            "type": "market",
                            "assets_ids": self._subscribed,
                        }))
                        logger.info(f"[orderbook] Subscribed to {len(self._subscribed)} tokens")

                    async for raw in ws:
                        if not self._running:
                            break
                        self._handle(raw)

            except ConnectionClosed as e:
                logger.warning(f"[orderbook] Disconnected: {e}")
            except Exception as e:
                logger.error(f"[orderbook] Error: {e}")
            finally:
                self._connected = False
                self._ws = None

            if self._running:
                logger.info(f"[orderbook] Reconnecting in {backoff}s")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)

    async def stop(self):
        self._running = False
        if self._ws:
            await self._ws.close()

    async def resubscribe(self, new_token_ids: List[str]):
        """Add new tokens to subscription (call when new contracts appear)."""
        added = [t for t in new_token_ids if t not in self._books]
        if not added:
            return
        for tid in added:
            self._books[tid] = TokenBook(token_id=tid)
        self._subscribed = list(self._books.keys())
        if self._ws and self._connected:
            await self._ws.send(json.dumps({
                "type": "market",
                "assets_ids": added,
            }))
            logger.info(f"[orderbook] Added {len(added)} new tokens")

    # ── Message handling ──────────────────────────────────────────────────────

    def _handle(self, raw: str):
        try:
            msgs = json.loads(raw)
            if isinstance(msgs, dict):
                msgs = [msgs]
            for msg in msgs:
                mtype = msg.get("type") or msg.get("event_type", "")
                if mtype == "book":
                    self._handle_book(msg)
                elif mtype == "price_change":
                    self._handle_price_change(msg)
        except Exception as e:
            logger.debug(f"[orderbook] parse error: {e}")

    def _handle_book(self, msg: dict):
        token_id = msg.get("asset_id")
        if not token_id or token_id not in self._books:
            return
        book = self._books[token_id]
        bids_raw = msg.get("bids", [])
        asks_raw = msg.get("asks", [])
        book.bids = sorted(
            [PriceLevel(float(b["price"]), float(b["size"])) for b in bids_raw if float(b.get("size", 0)) > 0],
            key=lambda x: -x.price
        )
        book.asks = sorted(
            [PriceLevel(float(a["price"]), float(a["size"])) for a in asks_raw if float(a.get("size", 0)) > 0],
            key=lambda x: x.price
        )
        book.last_update = time.time()

    def _handle_price_change(self, msg: dict):
        for change in msg.get("price_changes", []):
            token_id = change.get("asset_id")
            if not token_id or token_id not in self._books:
                continue
            book = self._books[token_id]
            side = change.get("side", "").lower()
            price = float(change.get("price", 0))
            size = float(change.get("size", 0))
            level = PriceLevel(price, size)
            if side == "buy":
                self._update_level(book.bids, level, descending=True)
            elif side == "sell":
                self._update_level(book.asks, level, descending=False)
            book.last_update = time.time()

    @staticmethod
    def _update_level(levels: List[PriceLevel], update: PriceLevel, descending: bool):
        for i, lvl in enumerate(levels):
            if lvl.price == update.price:
                if update.size == 0:
                    levels.pop(i)
                else:
                    levels[i] = update
                return
        if update.size > 0:
            levels.append(update)
            levels.sort(key=lambda x: -x.price if descending else x.price)
