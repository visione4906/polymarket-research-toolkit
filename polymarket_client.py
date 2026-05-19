"""
Polymarket CLOB client — slug-based short-duration crypto market fetching.

5-minute BTC/ETH markets use the slug pattern:
  btc-updown-5m-{unix_ts}   where unix_ts = (now // 300) * 300
  eth-updown-5m-{unix_ts}

15-minute markets:
  btc-updown-15m-{unix_ts}  where unix_ts = (now // 900) * 900
  eth-updown-15m-{unix_ts}

These markets are created automatically every 5/15 minutes and resolve
via Chainlink BTC/USD & ETH/USD data streams.
"""

import json
import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, List, Optional

import aiohttp

from config import Config

logger = logging.getLogger(__name__)

GAMMA_URL = "https://gamma-api.polymarket.com/markets"
CLOB_BOOK_URL = "https://clob.polymarket.com/book"

# Slug templates: (symbol, interval_sec, slug_prefix)
MARKET_TEMPLATES = [
    ("BTC", 300,  "btc-updown-5m"),
    ("ETH", 300,  "eth-updown-5m"),
    ("BTC", 900,  "btc-updown-15m"),
    ("ETH", 900,  "eth-updown-15m"),
]

# Minimum liquidity to bother trading (USDC)
MIN_LIQUIDITY = 5_000


@dataclass
class ContractSide:
    token_id: str
    outcome: str        # "Up" or "Down"
    price: float        # mid price (0–1)
    best_bid: float
    best_ask: float


@dataclass
class ShortDurationContract:
    market_id: str
    question: str
    symbol: str             # "BTC" or "ETH"
    interval_sec: int       # 300 or 900
    slug: str
    expiry_ts: float        # unix timestamp of market close
    start_ts: float         # unix timestamp of market open (= price reference point)
    minutes_remaining: float
    up_side: ContractSide
    down_side: ContractSide
    liquidity_usdc: float
    volume_24h: float

    @property
    def up_price(self) -> float:
        return self.up_side.price

    @property
    def down_price(self) -> float:
        return self.down_side.price

    @property
    def implied_up_prob(self) -> float:
        return self.up_side.price

    @property
    def implied_down_prob(self) -> float:
        return self.down_side.price

    # Aliases for edge_detector compatibility
    @property
    def yes_side(self) -> ContractSide:
        return self.up_side

    @property
    def no_side(self) -> ContractSide:
        return self.down_side

    @property
    def implied_yes_prob(self) -> float:
        return self.up_side.price

    @property
    def implied_no_prob(self) -> float:
        return self.down_side.price


class PolymarketClient:
    """
    Fetches active BTC/ETH short-duration contracts by constructing
    slugs from the current timestamp. No auth required for reads.
    """

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._session: Optional[aiohttp.ClientSession] = None
        self._cache: Dict[str, ShortDurationContract] = {}
        self._cache_ts: float = 0
        self._cache_ttl: float = 4.0  # refresh every 4 seconds

    async def start(self):
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=10),
            headers={"User-Agent": "polymarket-arb-bot/1.0"},
        )

    async def stop(self):
        if self._session:
            await self._session.close()

    # ── Public API ────────────────────────────────────────────────────────────

    async def get_active_contracts(self) -> List[ShortDurationContract]:
        """
        Return all currently active short-duration BTC/ETH contracts.
        Results cached for cache_ttl seconds.
        """
        now = time.time()
        if now - self._cache_ts < self._cache_ttl and self._cache:
            return list(self._cache.values())

        contracts = await self._fetch_all()
        # Deduplicate by market_id — same market can appear under both 5m and 15m slugs
        seen: dict = {}
        for c in contracts:
            if c.market_id not in seen:
                seen[c.market_id] = c
        contracts = list(seen.values())
        self._cache = {c.slug: c for c in contracts}
        self._cache_ts = now
        logger.debug(f"[polymarket] {len(contracts)} active contracts fetched")
        return contracts

    # ── Internals ─────────────────────────────────────────────────────────────

    async def _fetch_all(self) -> List[ShortDurationContract]:
        now = time.time()
        results = []

        for symbol, interval_sec, prefix in MARKET_TEMPLATES:
            ts = (int(now) // interval_sec) * interval_sec
            # Check current window, next window (opens before current expires),
            # and one back (safety fallback). Take first valid one per template.
            for window_ts in [ts + interval_sec, ts, ts - interval_sec]:
                slug = f"{prefix}-{window_ts}"
                contract = await self._fetch_slug(slug, symbol, interval_sec, now)
                if contract is not None:
                    results.append(contract)
                    break

        return results

    async def _fetch_slug(
        self,
        slug: str,
        symbol: str,
        interval_sec: int,
        now: float,
    ) -> Optional[ShortDurationContract]:
        if not self._session:
            return None
        try:
            async with self._session.get(
                GAMMA_URL, params={"slug": slug}
            ) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json()

            if not data:
                return None

            m = data[0] if isinstance(data, list) else data
            return self._parse_market(m, symbol, interval_sec, now)

        except Exception as e:
            logger.debug(f"[polymarket] fetch error for {slug}: {e}")
            return None

    def _parse_market(
        self,
        m: dict,
        symbol: str,
        interval_sec: int,
        now: float,
    ) -> Optional[ShortDurationContract]:
        try:
            # Parse expiry
            end_date = m.get("endDate") or m.get("endDateIso", "")
            if not end_date:
                return None
            if "T" in str(end_date):
                expiry_ts = datetime.fromisoformat(
                    str(end_date).replace("Z", "+00:00")
                ).timestamp()
            else:
                expiry_ts = datetime.fromisoformat(
                    str(end_date) + "T00:00:00+00:00"
                ).timestamp()

            minutes_remaining = (expiry_ts - now) / 60
            if minutes_remaining <= 0:
                return None  # already expired

            # Check min/max time window from config
            if not (self.cfg.min_minutes_remaining
                    <= minutes_remaining
                    <= self.cfg.max_minutes_remaining):
                return None

            # Parse start time (= the price reference point for this window)
            event_start = None
            events = m.get("events", [])
            if events:
                st = events[0].get("startTime") or events[0].get("startDate")
                if st:
                    event_start = datetime.fromisoformat(
                        str(st).replace("Z", "+00:00")
                    ).timestamp()
            if event_start is None:
                event_start = expiry_ts - interval_sec

            # Parse token IDs
            token_ids_raw = m.get("clobTokenIds", "[]")
            token_ids = json.loads(token_ids_raw) if isinstance(token_ids_raw, str) else token_ids_raw
            if len(token_ids) < 2:
                return None

            # Parse prices
            prices_raw = m.get("outcomePrices", '["0.5","0.5"]')
            prices = json.loads(prices_raw) if isinstance(prices_raw, str) else prices_raw
            up_price = float(prices[0]) if prices else 0.5
            down_price = float(prices[1]) if len(prices) > 1 else 0.5

            # Outcomes
            outcomes_raw = m.get("outcomes", '["Up","Down"]')
            outcomes = json.loads(outcomes_raw) if isinstance(outcomes_raw, str) else outcomes_raw

            # Order book data (from gamma fields, good enough for paper mode)
            best_bid = float(m.get("bestBid") or up_price - 0.005)
            best_ask = float(m.get("bestAsk") or up_price + 0.005)

            up_side = ContractSide(
                token_id=token_ids[0],
                outcome=outcomes[0] if outcomes else "Up",
                price=up_price,
                best_bid=best_bid,
                best_ask=best_ask,
            )
            down_side = ContractSide(
                token_id=token_ids[1],
                outcome=outcomes[1] if len(outcomes) > 1 else "Down",
                price=down_price,
                best_bid=1.0 - best_ask,
                best_ask=1.0 - best_bid,
            )

            liquidity = float(m.get("liquidityNum") or m.get("liquidity") or 0)
            if liquidity < MIN_LIQUIDITY:
                return None

            return ShortDurationContract(
                market_id=str(m.get("id", "")),
                question=m.get("question", ""),
                symbol=symbol,
                interval_sec=interval_sec,
                slug=m.get("slug", ""),
                expiry_ts=expiry_ts,
                start_ts=event_start,
                minutes_remaining=minutes_remaining,
                up_side=up_side,
                down_side=down_side,
                liquidity_usdc=liquidity,
                volume_24h=float(m.get("volume24hr") or 0),
            )

        except Exception as e:
            logger.debug(f"[polymarket] parse error: {e}")
            return None
