"""
core/strategy.py — Trading signal engine (v5.3 — Strict Signal Logic)

STRICT BUY SIGNAL (ALL conditions must be true simultaneously):
  1. EMA 9 > EMA 21  AND  current_price > EMA 9
  2. RSI 14 >= 50
  3. MACD HIST > 0
  4. VOL_SPIKE == YES

STRICT SELL SIGNAL (symmetric opposite — ALL conditions must be true):
  1. EMA 9 < EMA 21  AND  current_price < EMA 9
  2. RSI 14 <= 50
  3. MACD HIST < 0
  4. VOL_SPIKE == YES

NEUTRAL / SCANNING: any condition not met → no signal emitted.

Confidence is computed from how strongly each condition fires (0–100).
No two identical consecutive signals are emitted (dedup).
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional

from utils.logger import get_logger

logger = get_logger(__name__)


# ── Signal types ──────────────────────────────────────────────────────────────
class SignalType(str, Enum):
    BUY     = "BUY"
    SELL    = "SELL"
    NEUTRAL = "NEUTRAL"


@dataclass(slots=True)
class TradingSignal:
    """Fully described trading signal emitted by the strategy engine."""
    signal_type:  SignalType
    price:        float
    rsi_value:    float
    macd_hist:    float
    ema9:         float
    ema21:        float
    vol_spike:    bool
    confidence:   float      # 0–100 score derived from condition strength
    reason:       str        # human-readable explanation
    timestamp:    float      # Unix timestamp (time.time())
    candle_index: int = 0    # index in candle deque at time of signal


# ── Strategy engine ───────────────────────────────────────────────────────────
class StrategyEngine:
    """
    Stateful strategy engine applying strict all-conditions signal logic.

    Call `evaluate()` on every closed candle.
    Returns a TradingSignal only when ALL conditions for BUY or SELL are met.
    """

    MIN_CANDLES = 30  # need enough history for indicators to warm up

    def __init__(self) -> None:
        self._last_emitted: SignalType = SignalType.NEUTRAL
        self._last_emit_ts: float = 0.0
        self._eval_count: int = 0

    def evaluate(
        self,
        inds:         dict,
        price:        float,
        candle_index: int,
    ) -> Optional[TradingSignal]:
        """
        Evaluate indicators against strict BUY/SELL rules.

        Args:
            inds:         Output dict from indicators.compute_all().
            price:        Current close price (used for EMA9/price condition).
            candle_index: Index of this candle in the DataFeed deque.

        Returns:
            TradingSignal if ALL conditions for one direction are met, else None.
        """
        self._eval_count += 1

        if candle_index < self.MIN_CANDLES:
            return None  # not enough history for reliable indicators

        # ── Extract scalar indicator values ───────────────────────────────────
        ema9      = inds["curr_ema9"]
        ema21     = inds["curr_ema21"]
        rsi       = inds["curr_rsi"]
        macd_hist = inds["curr_hist"]
        vol_spike = inds["curr_vol_spike"]

        # ── Evaluate BUY conditions ───────────────────────────────────────────
        buy_c1 = (ema9 > ema21) and (price > ema9)   # trend + price above fast EMA
        buy_c2 = rsi >= 50                             # momentum not oversold
        buy_c3 = macd_hist > 0                         # bullish momentum
        buy_c4 = vol_spike                             # volume confirms

        # ── Evaluate SELL conditions ──────────────────────────────────────────
        sell_c1 = (ema9 < ema21) and (price < ema9)  # downtrend + price below fast EMA
        sell_c2 = rsi <= 50                            # momentum not overbought
        sell_c3 = macd_hist < 0                        # bearish momentum
        sell_c4 = vol_spike                            # volume confirms

        all_buy  = buy_c1  and buy_c2  and buy_c3  and buy_c4
        all_sell = sell_c1 and sell_c2 and sell_c3 and sell_c4

        logger.debug(
            "Strategy eval #%d | price=%.2f ema9=%.2f ema21=%.2f rsi=%.1f "
            "macd_hist=%.4f vol_spike=%s | BUY=%s SELL=%s",
            self._eval_count, price, ema9, ema21, rsi, macd_hist, vol_spike,
            all_buy, all_sell,
        )

        if not all_buy and not all_sell:
            return None   # SCANNING / waiting

        # ── Determine direction ───────────────────────────────────────────────
        # If somehow both fire (extremely rare edge case), skip
        if all_buy and all_sell:
            logger.warning("Both BUY and SELL conditions true simultaneously — skipping.")
            return None

        raw_signal = SignalType.BUY if all_buy else SignalType.SELL

        # ── Dedup: suppress same signal type back-to-back ─────────────────────
        if raw_signal == self._last_emitted:
            logger.debug("Signal %s suppressed (same as last emitted).", raw_signal.value)
            return None

        # ── Compute confidence (0–100) ────────────────────────────────────────
        confidence, reason = self._score(
            raw_signal, price, ema9, ema21, rsi, macd_hist
        )

        # ── Emit ──────────────────────────────────────────────────────────────
        self._last_emitted  = raw_signal
        self._last_emit_ts  = time.time()

        signal = TradingSignal(
            signal_type  = raw_signal,
            price        = price,
            rsi_value    = rsi,
            macd_hist    = macd_hist,
            ema9         = ema9,
            ema21        = ema21,
            vol_spike    = vol_spike,
            confidence   = confidence,
            reason       = reason,
            timestamp    = self._last_emit_ts,
            candle_index = candle_index,
        )

        logger.info(
            "🔔 %s SIGNAL @ $%.2f | RSI=%.1f | MACD_HIST=%.4f | "
            "EMA9=%.2f | EMA21=%.2f | VOL_SPIKE=%s | conf=%.0f%%\n   Reason: %s",
            raw_signal.value, price, rsi, macd_hist,
            ema9, ema21, vol_spike, confidence, reason,
        )
        return signal

    # ── Confidence scorer ─────────────────────────────────────────────────────

    def _score(
        self,
        direction: SignalType,
        price:     float,
        ema9:      float,
        ema21:     float,
        rsi:       float,
        macd_hist: float,
    ) -> tuple[float, str]:
        """
        Compute a 0–100 confidence score and human-readable reason string.

        Each of the 4 conditions contributes up to 25 points.
        Strength modifiers push the score within each band.
        """
        reasons: list[str] = []
        score = 0.0

        ema_spread_pct = abs(ema9 - ema21) / ema21 * 100 if ema21 else 0

        if direction == SignalType.BUY:
            # Condition 1: EMA alignment + price position (25 pts)
            c1_pts = min(25, 15 + ema_spread_pct * 50)
            score += c1_pts
            reasons.append(f"EMA9={ema9:.0f}>{ema21:.0f} | Price>{ema9:.0f}")

            # Condition 2: RSI strength above 50 (25 pts)
            c2_pts = min(25, 10 + (rsi - 50) * 0.6)
            score += c2_pts
            reasons.append(f"RSI={rsi:.1f} (≥50)")

            # Condition 3: MACD histogram strength (25 pts)
            c3_pts = min(25, 10 + abs(macd_hist) * 20)
            score += c3_pts
            reasons.append(f"MACD_HIST=+{macd_hist:.4f}")

        else:  # SELL
            c1_pts = min(25, 15 + ema_spread_pct * 50)
            score += c1_pts
            reasons.append(f"EMA9={ema9:.0f}<{ema21:.0f} | Price<{ema9:.0f}")

            c2_pts = min(25, 10 + (50 - rsi) * 0.6)
            score += c2_pts
            reasons.append(f"RSI={rsi:.1f} (≤50)")

            c3_pts = min(25, 10 + abs(macd_hist) * 20)
            score += c3_pts
            reasons.append(f"MACD_HIST={macd_hist:.4f}")

        # Condition 4: Volume spike (always 25 pts — it's binary)
        score += 25
        reasons.append("VOL_SPIKE=YES")

        return round(min(score, 100.0), 1), " | ".join(reasons)

    def reset(self) -> None:
        """Reset state (e.g., after interval change or reconnect)."""
        self._last_emitted = SignalType.NEUTRAL
        self._eval_count   = 0
        logger.info("StrategyEngine state reset.")
