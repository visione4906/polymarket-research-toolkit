"""
SQLite persistence layer. Stores every trade, signal scan, and
portfolio snapshot. All writes are synchronous (fast enough for our
trade frequency; async would be overkill here).
"""

import json
import logging
import sqlite3
import time
from dataclasses import asdict
from pathlib import Path
from typing import List, Optional

logger = logging.getLogger(__name__)

DB_PATH = Path(__file__).parent / "research_trades.db"


def get_connection() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    conn = get_connection()
    with conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS trades (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                ts_opened       REAL NOT NULL,
                ts_closed       REAL,
                market_id       TEXT NOT NULL,
                question        TEXT NOT NULL,
                symbol          TEXT NOT NULL,
                direction       TEXT NOT NULL,  -- YES or NO
                token_id        TEXT NOT NULL,
                entry_price     REAL NOT NULL,
                true_prob       REAL NOT NULL,
                market_prob     REAL NOT NULL,
                edge            REAL NOT NULL,
                confidence      REAL NOT NULL,
                kelly_fraction  REAL NOT NULL,
                size_usdc       REAL NOT NULL,
                minutes_at_open REAL NOT NULL,
                expiry_ts       REAL NOT NULL,
                -- filled after settlement:
                exit_price      REAL,
                outcome         TEXT,           -- WIN / LOSS / PUSH
                pnl_usdc        REAL,
                capital_after   REAL,
                mode            TEXT NOT NULL   -- "PAPER" for research; field kept generic so future extensions can add modes
            );

            CREATE TABLE IF NOT EXISTS snapshots (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                ts          REAL NOT NULL,
                capital     REAL NOT NULL,
                peak        REAL NOT NULL,
                drawdown    REAL NOT NULL,
                daily_pnl   REAL NOT NULL,
                trades_day  INTEGER NOT NULL,
                win_rate    REAL,
                mode        TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_trades_ts ON trades(ts_opened);
            CREATE INDEX IF NOT EXISTS idx_trades_market ON trades(market_id);

            CREATE TABLE IF NOT EXISTS bot_state (
                id      INTEGER PRIMARY KEY CHECK (id = 1),
                capital REAL NOT NULL,
                peak    REAL NOT NULL,
                ts      REAL NOT NULL
            );
        """)
    conn.close()
    logger.info(f"[db] Database ready at {DB_PATH}")


def insert_trade(
    market_id: str,
    question: str,
    symbol: str,
    direction: str,
    token_id: str,
    entry_price: float,
    true_prob: float,
    market_prob: float,
    edge: float,
    confidence: float,
    kelly_fraction: float,
    size_usdc: float,
    minutes_at_open: float,
    expiry_ts: float,
    mode: str,
) -> int:
    conn = get_connection()
    with conn:
        cur = conn.execute(
            """INSERT INTO trades
               (ts_opened, market_id, question, symbol, direction, token_id,
                entry_price, true_prob, market_prob, edge, confidence,
                kelly_fraction, size_usdc, minutes_at_open, expiry_ts, mode)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                time.time(), market_id, question, symbol, direction, token_id,
                entry_price, true_prob, market_prob, edge, confidence,
                kelly_fraction, size_usdc, minutes_at_open, expiry_ts, mode,
            ),
        )
        trade_id = cur.lastrowid
    conn.close()
    return trade_id


def close_trade(trade_id: int, exit_price: float, outcome: str, pnl_usdc: float, capital_after: float):
    conn = get_connection()
    with conn:
        conn.execute(
            """UPDATE trades
               SET ts_closed=?, exit_price=?, outcome=?, pnl_usdc=?, capital_after=?
               WHERE id=?""",
            (time.time(), exit_price, outcome, pnl_usdc, capital_after, trade_id),
        )
    conn.close()


def insert_snapshot(
    capital: float,
    peak: float,
    drawdown: float,
    daily_pnl: float,
    trades_day: int,
    win_rate: Optional[float],
    mode: str,
):
    conn = get_connection()
    with conn:
        conn.execute(
            """INSERT INTO snapshots
               (ts, capital, peak, drawdown, daily_pnl, trades_day, win_rate, mode)
               VALUES (?,?,?,?,?,?,?,?)""",
            (time.time(), capital, peak, drawdown, daily_pnl, trades_day, win_rate, mode),
        )
    conn.close()


def is_market_open(market_id: str) -> bool:
    """Return True if an unsettled trade already exists for this market_id."""
    conn = get_connection()
    row = conn.execute(
        "SELECT 1 FROM trades WHERE market_id=? AND outcome IS NULL LIMIT 1",
        (market_id,),
    ).fetchone()
    conn.close()
    return row is not None


def get_open_trades(mode: Optional[str] = None) -> List[dict]:
    """Return all trades that haven't been settled yet, optionally filtered by mode."""
    conn = get_connection()
    if mode:
        rows = conn.execute(
            "SELECT * FROM trades WHERE outcome IS NULL AND mode=? ORDER BY ts_opened ASC",
            (mode,)
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM trades WHERE outcome IS NULL ORDER BY ts_opened ASC"
        ).fetchall()
    conn.close()
    return [dict(r) for r in rows]


def get_recent_trades(limit: int = 500, mode: Optional[str] = None) -> List[dict]:
    conn = get_connection()
    if mode:
        rows = conn.execute(
            "SELECT * FROM trades WHERE mode=? ORDER BY ts_opened DESC LIMIT ?", (mode, limit)
        ).fetchall()
    else:
        rows = conn.execute(
            "SELECT * FROM trades ORDER BY ts_opened DESC LIMIT ?", (limit,)
        ).fetchall()
    conn.close()
    return [dict(r) for r in rows]


def get_stats(mode: Optional[str] = None) -> dict:
    conn = get_connection()
    where = "WHERE outcome IS NOT NULL" + (f" AND mode='{mode}'" if mode else "")
    row = conn.execute(f"""
        SELECT
            COUNT(*) as total,
            SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END) as wins,
            SUM(pnl_usdc) as total_pnl,
            AVG(pnl_usdc) as avg_pnl,
            SUM(CASE WHEN outcome='WIN' THEN pnl_usdc ELSE 0 END) as total_profit,
            SUM(CASE WHEN outcome='LOSS' THEN pnl_usdc ELSE 0 END) as total_loss,
            AVG(CASE WHEN outcome='WIN' THEN pnl_usdc END) as avg_win,
            AVG(CASE WHEN outcome='LOSS' THEN pnl_usdc END) as avg_loss,
            AVG(size_usdc) as avg_stake
        FROM trades
        {where}
    """).fetchone()
    conn.close()
    if row and row["total"]:
        return {
            "total_trades": row["total"],
            "wins": row["wins"] or 0,
            "win_rate": (row["wins"] or 0) / row["total"],
            "total_pnl": row["total_pnl"] or 0,
            "avg_pnl": row["avg_pnl"] or 0,
            "total_profit": row["total_profit"] or 0,
            "total_loss": row["total_loss"] or 0,
            "avg_win": row["avg_win"] or 0,
            "avg_loss": row["avg_loss"] or 0,
            "avg_stake": row["avg_stake"] or 0,
        }
    return {
        "total_trades": 0, "wins": 0, "win_rate": 0, "total_pnl": 0, "avg_pnl": 0,
        "total_profit": 0, "total_loss": 0, "avg_win": 0, "avg_loss": 0, "avg_stake": 0,
    }


def save_capital(capital: float, peak: float):
    conn = get_connection()
    with conn:
        conn.execute(
            "INSERT OR REPLACE INTO bot_state (id, capital, peak, ts) VALUES (1,?,?,?)",
            (capital, peak, time.time()),
        )
    conn.close()


def get_saved_capital() -> Optional[tuple]:
    """Returns (capital, peak) saved at last shutdown, or None."""
    conn = get_connection()
    row = conn.execute("SELECT capital, peak FROM bot_state WHERE id=1").fetchone()
    conn.close()
    return (row["capital"], row["peak"]) if row else None
