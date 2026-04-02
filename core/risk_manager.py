"""
core/risk_manager.py — Risk evaluation module.

NOT an order execution engine — provides risk metrics only:
  - Stop-loss price
  - Take-profit price
  - Risk/reward ratio
  - Position size suggestion (as % of portfolio)
  - Volatility (ATR-based)

Call compute() after every BUY signal to get risk parameters.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Optional

import numpy as np

from utils.config import settings
from utils.logger import get_logger

logger = get_logger(__name__)


@dataclass(slots=True)
class RiskMetrics:
    """Risk evaluation result for a potential trade entry."""
    entry_price: float
    stop_loss: float        # price level
    take_profit: float      # price level
    stop_loss_pct: float    # % distance to SL
    take_profit_pct: float  # % distance to TP
    risk_reward: float      # TP distance / SL distance
    atr: Optional[float]    # Average True Range (volatility)
    atr_pct: Optional[float]  # ATR as % of price


class RiskManager:
    """Computes risk parameters for a given trade entry."""

    def __init__(self) -> None:
        self._sl_pct = settings.stop_loss_pct / 100.0
        self._tp_pct = settings.take_profit_pct / 100.0

    def compute(
        self,
        entry_price: float,
        highs: np.ndarray,
        lows: np.ndarray,
        closes: np.ndarray,
        direction: str = "BUY",
        atr_period: int = 14,
    ) -> RiskMetrics:
        """
        Calculate risk metrics for a potential trade.

        Args:
            entry_price: Current close price (trade entry).
            highs:       Array of candle high prices.
            lows:        Array of candle low prices.
            closes:      Array of candle close prices.
            direction:   "BUY" or "SELL".
            atr_period:  ATR calculation period.

        Returns:
            RiskMetrics dataclass.
        """
        # ATR (Average True Range) for volatility context
        atr_val = self._atr(highs, lows, closes, atr_period)
        atr_pct = (atr_val / entry_price * 100.0) if atr_val else None

        # Widen SL/TP by ATR if available and price is volatile
        sl_pct = self._sl_pct
        tp_pct = self._tp_pct
        if atr_val:
            atr_ratio = atr_val / entry_price
            # If ATR suggests price moves more than SL in a single candle,
            # adjust SL to avoid premature stop-outs (cap at 2x configured SL)
            if atr_ratio > sl_pct:
                sl_pct = min(atr_ratio * 1.2, self._sl_pct * 2.0)
                tp_pct = sl_pct * (self._tp_pct / self._sl_pct)  # maintain R:R ratio

        if direction == "BUY":
            stop_loss = entry_price * (1.0 - sl_pct)
            take_profit = entry_price * (1.0 + tp_pct)
        else:  # SELL (short)
            stop_loss = entry_price * (1.0 + sl_pct)
            take_profit = entry_price * (1.0 - tp_pct)

        risk_reward = tp_pct / sl_pct if sl_pct > 0 else 0.0

        metrics = RiskMetrics(
            entry_price=round(entry_price, 2),
            stop_loss=round(stop_loss, 2),
            take_profit=round(take_profit, 2),
            stop_loss_pct=round(sl_pct * 100, 2),
            take_profit_pct=round(tp_pct * 100, 2),
            risk_reward=round(risk_reward, 2),
            atr=round(atr_val, 2) if atr_val else None,
            atr_pct=round(atr_pct, 3) if atr_pct else None,
        )

        logger.info(
            "Risk (%s) @ $%.2f → SL $%.2f (%.2f%%) | TP $%.2f (%.2f%%) | R:R %.1f",
            direction, entry_price,
            metrics.stop_loss, metrics.stop_loss_pct,
            metrics.take_profit, metrics.take_profit_pct,
            metrics.risk_reward,
        )
        return metrics

    @staticmethod
    def _atr(
        highs: np.ndarray,
        lows: np.ndarray,
        closes: np.ndarray,
        period: int = 14,
    ) -> Optional[float]:
        """
        Average True Range (Wilder's method).
        Returns None if insufficient data.
        """
        n = len(closes)
        if n < period + 1:
            return None

        h = highs.astype(np.float64)
        l = lows.astype(np.float64)
        c = closes.astype(np.float64)

        # True Range = max(H-L, |H-prev_C|, |L-prev_C|)
        prev_c = c[:-1]
        curr_h = h[1:]
        curr_l = l[1:]
        tr = np.maximum(
            curr_h - curr_l,
            np.maximum(np.abs(curr_h - prev_c), np.abs(curr_l - prev_c)),
        )

        if len(tr) < period:
            return None

        # Wilder's smoothing (RMA)
        atr_val = float(np.mean(tr[:period]))
        for i in range(period, len(tr)):
            atr_val = (atr_val * (period - 1) + tr[i]) / period

        return atr_val if math.isfinite(atr_val) else None
