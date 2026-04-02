"""
trader/models.py — Trade & Portfolio ORM models (SQLModel / aiosqlite)

Tables:
  trades            — every trade (open + closed), both paper and live
  portfolio_snapshots — periodic balance snapshots for equity curve
"""

from __future__ import annotations

import time
from enum import Enum
from typing import Optional, List

from sqlmodel import SQLModel, Field, select
from sqlalchemy.ext.asyncio import AsyncSession

from db.database import engine, AsyncSessionLocal
from utils.logger import get_logger

logger = get_logger(__name__)


# ── Enums ─────────────────────────────────────────────────────────────────────

class TradeStatus(str, Enum):
    OPEN    = "OPEN"
    WIN     = "WIN"
    LOSS    = "LOSS"
    PROFIT  = "PROFIT"   # hit take-profit
    STOPPED = "STOPPED"  # hit stop-loss or trailing stop


class TradeDirection(str, Enum):
    LONG  = "LONG"
    SHORT = "SHORT"


# ── ORM Models ────────────────────────────────────────────────────────────────

class Trade(SQLModel, table=True):
    __tablename__ = "trades"

    id:                 Optional[int]   = Field(default=None, primary_key=True)
    trade_id:           str             = Field(index=True, unique=True)
    mode:               str             = Field(default="paper")  # paper | live
    direction:          str             = Field(default="LONG")   # LONG | SHORT
    status:             str             = Field(default="OPEN", index=True)

    # Entry
    entry_price:        float           = Field(default=0.0)
    quantity_btc:       float           = Field(default=0.0)
    notional_usdt:      float           = Field(default=0.0)
    stop_loss:          float           = Field(default=0.0)
    take_profit:        float           = Field(default=0.0)
    entry_time:         Optional[float] = Field(default=None)

    # Exit
    exit_price:         Optional[float] = Field(default=None)
    exit_time:          Optional[float] = Field(default=None)
    exit_reason:        Optional[str]   = Field(default=None)

    # PnL
    pnl_usdt:           Optional[float] = Field(default=None)
    pnl_pct:            Optional[float] = Field(default=None)

    # Signal context
    signal_confidence:  float           = Field(default=0.0)
    signal_reason:      str             = Field(default="")
    rsi_at_entry:       float           = Field(default=0.0)
    macd_at_entry:      float           = Field(default=0.0)
    ema9_at_entry:      float           = Field(default=0.0)
    ema21_at_entry:     float           = Field(default=0.0)

    # Exchange
    exchange_order_id:  str             = Field(default="")


class PortfolioSnapshot(SQLModel, table=True):
    __tablename__ = "portfolio_snapshots"

    id:                 Optional[int]   = Field(default=None, primary_key=True)
    ts:                 float           = Field(default_factory=time.time)
    mode:               str             = Field(default="paper")
    balance_usdt:       float           = Field(default=0.0)
    balance_btc:        float           = Field(default=0.0)
    total_value_usdt:   float           = Field(default=0.0)
    btc_price:          float           = Field(default=0.0)
    open_positions:     int             = Field(default=0)
    total_trades:       int             = Field(default=0)
    winning_trades:     int             = Field(default=0)
    total_pnl:          float           = Field(default=0.0)


# ── Init ──────────────────────────────────────────────────────────────────────

async def init_trader_db() -> None:
    async with engine.begin() as conn:
        await conn.run_sync(SQLModel.metadata.create_all)
    logger.info("Trader DB tables initialised.")


# ── Trade CRUD ────────────────────────────────────────────────────────────────

async def save_trade(trade: Trade) -> Optional[Trade]:
    try:
        async with AsyncSessionLocal() as session:
            session.add(trade)
            await session.commit()
            await session.refresh(trade)
            return trade
    except Exception as exc:
        logger.error("save_trade error: %s", exc, exc_info=True)
        return None


async def update_trade(trade_db_id: Optional[int], updates: dict) -> bool:
    if trade_db_id is None:
        return False
    try:
        async with AsyncSessionLocal() as session:
            result = await session.get(Trade, trade_db_id)
            if result is None:
                return False
            for k, v in updates.items():
                setattr(result, k, v)
            session.add(result)
            await session.commit()
            return True
    except Exception as exc:
        logger.error("update_trade error: %s", exc, exc_info=True)
        return False


async def get_open_trades(mode: Optional[str] = None) -> List[Trade]:
    try:
        async with AsyncSessionLocal() as session:
            stmt = select(Trade).where(Trade.status == TradeStatus.OPEN.value)
            if mode:
                stmt = stmt.where(Trade.mode == mode)
            result = await session.execute(stmt)
            return list(result.scalars().all())
    except Exception as exc:
        logger.error("get_open_trades error: %s", exc)
        return []


async def get_trade_history(limit: int = 100, mode: Optional[str] = None) -> List[Trade]:
    try:
        async with AsyncSessionLocal() as session:
            stmt = select(Trade).order_by(Trade.id.desc()).limit(limit)
            if mode:
                stmt = stmt.where(Trade.mode == mode)
            result = await session.execute(stmt)
            return list(result.scalars().all())
    except Exception as exc:
        logger.error("get_trade_history error: %s", exc)
        return []


def trade_to_dict(t: Trade) -> dict:
    return {
        "id":               t.id,
        "trade_id":         t.trade_id,
        "mode":             t.mode,
        "direction":        t.direction,
        "status":           t.status,
        "entry_price":      t.entry_price,
        "exit_price":       t.exit_price,
        "quantity_btc":     t.quantity_btc,
        "notional_usdt":    t.notional_usdt,
        "stop_loss":        t.stop_loss,
        "take_profit":      t.take_profit,
        "entry_time":       t.entry_time,
        "exit_time":        t.exit_time,
        "exit_reason":      t.exit_reason,
        "pnl_usdt":         t.pnl_usdt,
        "pnl_pct":          t.pnl_pct,
        "signal_confidence": t.signal_confidence,
        "signal_reason":    t.signal_reason,
        "rsi_at_entry":     t.rsi_at_entry,
        "macd_at_entry":    t.macd_at_entry,
    }


# ── Portfolio CRUD ────────────────────────────────────────────────────────────

async def save_portfolio_snapshot(snap: PortfolioSnapshot) -> None:
    try:
        async with AsyncSessionLocal() as session:
            session.add(snap)
            await session.commit()
    except Exception as exc:
        logger.error("save_portfolio_snapshot error: %s", exc)


async def get_latest_portfolio(mode: str = "paper") -> Optional[PortfolioSnapshot]:
    try:
        async with AsyncSessionLocal() as session:
            stmt = (
                select(PortfolioSnapshot)
                .where(PortfolioSnapshot.mode == mode)
                .order_by(PortfolioSnapshot.id.desc())
                .limit(1)
            )
            result = await session.execute(stmt)
            return result.scalars().first()
    except Exception as exc:
        logger.error("get_latest_portfolio error: %s", exc)
        return None


async def get_portfolio_history(limit: int = 500, mode: str = "paper") -> List[PortfolioSnapshot]:
    try:
        async with AsyncSessionLocal() as session:
            stmt = (
                select(PortfolioSnapshot)
                .where(PortfolioSnapshot.mode == mode)
                .order_by(PortfolioSnapshot.id.desc())
                .limit(limit)
            )
            result = await session.execute(stmt)
            rows = list(result.scalars().all())
            return list(reversed(rows))  # oldest first for chart
    except Exception as exc:
        logger.error("get_portfolio_history error: %s", exc)
        return []
