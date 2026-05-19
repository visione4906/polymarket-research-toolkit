"""Minimal example wiring the toolkit modules into a paper-trading loop.

This is a simplified driver showing how the modules compose. It is NOT a
production bot. For real research use, you would want better error handling,
graceful shutdown, structured logging, and probably a backtest replay mode.

Run:
    pip install -r requirements.txt
    python example.py

Output:
    All scan/signal/trade activity to stdout.
    All trades to research_trades.db (SQLite, in the same directory).

Stop with Ctrl+C. State (capital, peak) is persisted to the DB so you can
resume across restarts.
"""
import asyncio
import logging
import time

from config import Config
from price_feed import PriceFeed
from polymarket_client import PolymarketClient
from orderbook_feed import OrderbookFeed
from edge_detector import EdgeDetector
from risk_manager import RiskManager
from paper_trader import PaperTrader
from database import init_db, get_saved_capital, save_capital

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("example")


async def main():
    cfg = Config()
    init_db()

    # Restore capital state if we've run before
    restored = get_saved_capital()
    risk = RiskManager(cfg, starting_capital=cfg.starting_capital_usdc,
                       restored_capital=restored)

    # Public-data subscribers
    price_feed = PriceFeed(cfg.symbols, cfg.binance_ws_url)
    polymarket = PolymarketClient(cfg.polymarket_host, cfg.gamma_host)
    orderbooks = OrderbookFeed(cfg.polymarket_host)

    # Pure-function-style modules
    detector = EdgeDetector(cfg)
    trader = PaperTrader(cfg, risk, orderbooks)

    # Start the public feeds
    await asyncio.gather(
        price_feed.start(),
        orderbooks.start(),
        return_exceptions=True,
    )

    logger.info("Toolkit running. Ctrl+C to stop.")

    try:
        while True:
            # Refresh the active-contracts list every minute
            contracts = polymarket.active_btc_eth_contracts(
                min_minutes=cfg.min_minutes_remaining,
                max_minutes=cfg.max_minutes_remaining,
                min_liquidity_usdc=cfg.min_market_liquidity_usdc,
            )
            # Make sure orderbooks are subscribed for each token we care about
            for c in contracts:
                orderbooks.subscribe(c.token_id_yes)
                orderbooks.subscribe(c.token_id_no)

            # Settle any positions that expired since the last loop
            trader.settle_expired()

            # Score each active contract; trade if edge clears thresholds
            for c in contracts:
                signal = detector.compute(c, price_feed, orderbooks)
                if signal is None:
                    continue
                if signal.edge < cfg.min_edge_pct:
                    continue
                if signal.confidence < cfg.confidence_threshold:
                    continue
                size = risk.size_position(signal)
                if size is None:
                    continue
                trader.open_position(c, signal, size)

            # Persist capital state
            save_capital(risk.capital, risk.peak_capital)

            # Wait before next scan (signal model assumes ~5-15s loops)
            await asyncio.sleep(10)
    except KeyboardInterrupt:
        logger.info("Stopped by user. Closing.")


if __name__ == "__main__":
    asyncio.run(main())
