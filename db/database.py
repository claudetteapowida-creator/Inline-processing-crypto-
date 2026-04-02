"""
db/database.py — Async SQLite database layer (v5.3)

Uses SQLModel (built on SQLAlchemy + Pydantic) with aiosqlite for async I/O.
Supports SQLite (dev) or PostgreSQL (prod) — swap DATABASE_URL in .env.

Tables:
  - signals: Persists every BUY/SELL signal with full metrics.

Usage:
  await init_db()            # call once at startup (creates tables)
  await save_signal(data)    # call when signal fires
  await get_signal_history() # returns last 50 signals
"""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Optional, List

from sqlmodel import SQLModel, Field, select
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine, async_sessionmaker

from utils.logger import get_logger

logger = get_logger(__name__)

# ── Database URL ──────────────────────────────────────────────────────────────
# Default: SQLite (dev). Override with DATABASE_URL env var for PostgreSQL.
# PostgreSQL: postgresql+asyncpg://user:pass@host/dbname
_RAW_URL = os.getenv("DATABASE_URL", "sqlite+aiosqlite:///./btc_signals.db")
DATABASE_URL = _RAW_URL

# SQLAlchemy async engine
engine = create_async_engine(
    DATABASE_URL,
    echo=False,           # set True for SQL debug logging
    future=True,
    connect_args={"check_same_thread": False} if "sqlite" in DATABASE_URL else {},
)

# Session factory
AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False,
    autoflush=False,
    autocommit=False,
)


# ── ORM Model ─────────────────────────────────────────────────────────────────
class SignalRecord(SQLModel, table=True):
    """
    Persisted trading signal record.
    Stored on every BUY/SELL (not SCANNING/NEUTRAL).
    """
    __tablename__ = "signals"

    id:             Optional[int]   = Field(default=None, primary_key=True)
    timestamp:      datetime        = Field(default_factory=lambda: datetime.now(timezone.utc))

    # Signal classification
    signal_type:    str             = Field(index=True)   # "BUY" | "SELL"
    confidence:     float           = Field(default=0.0)
    reason:         str             = Field(default="")

    # Price at signal
    price_at_signal: float          = Field(default=0.0)

    # Technical indicators at time of signal
    ema9:           float           = Field(default=0.0)
    ema21:          float           = Field(default=0.0)
    rsi:            float           = Field(default=0.0)
    macd_hist:      float           = Field(default=0.0)
    vol_spike:      bool            = Field(default=False)
    atr:            Optional[float] = Field(default=None)

    # Risk metrics
    entry_price:    float           = Field(default=0.0)
    stop_loss:      float           = Field(default=0.0)
    take_profit:    float           = Field(default=0.0)
    stop_loss_pct:  float           = Field(default=0.0)
    take_profit_pct: float          = Field(default=0.0)
    rr_ratio:       float           = Field(default=0.0)

    # 24h market context at signal time
    avg_price_24h:  Optional[float] = Field(default=None)
    volume_24h_btc: Optional[float] = Field(default=None)


# ── Init ──────────────────────────────────────────────────────────────────────
async def init_db() -> None:
    """Create all tables if they don't exist. Call once at startup."""
    async with engine.begin() as conn:
        await conn.run_sync(SQLModel.metadata.create_all)
    logger.info("Database initialised at: %s", DATABASE_URL)


# ── Write ─────────────────────────────────────────────────────────────────────
async def save_signal(data: dict) -> Optional[SignalRecord]:
    """
    Persist a signal dict to the database.

    Expected keys (from DataFeed sig_dict):
      signal_type, price, rsi, macd_hist, ema9, ema21, vol_spike,
      confidence, reason, risk {stop_loss, take_profit, stop_loss_pct,
      take_profit_pct, risk_reward, atr}, avg_price_24h, volume_btc_24h
    """
    risk = data.get("risk", {})
    record = SignalRecord(
        signal_type     = data.get("signal_type", "SCANNING"),
        confidence      = float(data.get("confidence", 0.0)),
        reason          = str(data.get("reason", ""))[:500],  # cap length
        price_at_signal = float(data.get("price", 0.0)),
        ema9            = float(data.get("ema9", 0.0)),
        ema21           = float(data.get("ema21", 0.0)),
        rsi             = float(data.get("rsi", 0.0)),
        macd_hist       = float(data.get("macd_hist", 0.0)),
        vol_spike       = bool(data.get("vol_spike", False)),
        atr             = risk.get("atr"),
        entry_price     = float(data.get("price", 0.0)),
        stop_loss       = float(risk.get("stop_loss", 0.0)),
        take_profit     = float(risk.get("take_profit", 0.0)),
        stop_loss_pct   = float(risk.get("stop_loss_pct", 0.0)),
        take_profit_pct = float(risk.get("take_profit_pct", 0.0)),
        rr_ratio        = float(risk.get("risk_reward", 0.0)),
        avg_price_24h   = data.get("avg_price_24h"),
        volume_24h_btc  = data.get("volume_btc_24h"),
    )

    try:
        async with AsyncSessionLocal() as session:
            session.add(record)
            await session.commit()
            await session.refresh(record)
            logger.info(
                "Signal saved: %s @ $%.2f (id=%s)",
                record.signal_type, record.price_at_signal, record.id
            )
            return record
    except Exception as exc:
        logger.error("DB save_signal error: %s", exc, exc_info=True)
        return None


# ── Read ──────────────────────────────────────────────────────────────────────
async def get_signal_history(limit: int = 50) -> List[SignalRecord]:
    """Return the last `limit` signals ordered newest-first."""
    try:
        async with AsyncSessionLocal() as session:
            stmt = (
                select(SignalRecord)
                .order_by(SignalRecord.id.desc())
                .limit(limit)
            )
            result = await session.execute(stmt)
            rows = result.scalars().all()
            return list(rows)
    except Exception as exc:
        logger.error("DB get_signal_history error: %s", exc, exc_info=True)
        return []


def signal_record_to_dict(r: SignalRecord) -> dict:
    """Convert a SignalRecord ORM row to a JSON-serialisable dict."""
    return {
        "id":             r.id,
        "timestamp":      r.timestamp.isoformat() if r.timestamp else None,
        "signal_type":    r.signal_type,
        "confidence":     r.confidence,
        "reason":         r.reason,
        "price":          r.price_at_signal,
        "ema9":           r.ema9,
        "ema21":          r.ema21,
        "rsi":            r.rsi,
        "macd_hist":      r.macd_hist,
        "vol_spike":      r.vol_spike,
        "atr":            r.atr,
        "entry_price":    r.entry_price,
        "stop_loss":      r.stop_loss,
        "take_profit":    r.take_profit,
        "stop_loss_pct":  r.stop_loss_pct,
        "take_profit_pct": r.take_profit_pct,
        "rr_ratio":       r.rr_ratio,
        "avg_price_24h":  r.avg_price_24h,
        "volume_24h_btc": r.volume_24h_btc,
    }
