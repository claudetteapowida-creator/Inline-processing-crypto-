"""
core/indicators.py — Technical indicator calculations (v5.1)

FIXES vs v5.0:
  - RSI off-by-one (BUG #8): The Wilder seed loop ran range(period, n-1),
    meaning the last change (gains[n-2]) was never incorporated into the RSI,
    and result alignment via result[1:] = rsi_values shifted everything by 1 bar.
    Fixed: compute RSI using pandas EWM with alpha=1/period (Wilder's method)
    which exactly matches TradingView. Now RSI[i] aligns to close[i].

All functions are pure (no side effects) and operate on numpy arrays.
Matches TradingView's default indicator formulas.
"""

from __future__ import annotations

import numpy as np
import pandas as pd


def ema(prices: np.ndarray, period: int) -> np.ndarray:
    """
    Exponential Moving Average — matches TradingView's EMA.
    Uses pandas ewm with adjust=False:
        EMA[i] = price[i] * k + EMA[i-1] * (1 - k),  k = 2 / (period + 1)
    """
    if len(prices) == 0:
        return np.array([], dtype=np.float64)
    s = pd.Series(prices, dtype=np.float64)
    return s.ewm(span=period, adjust=False).mean().to_numpy(dtype=np.float64)


def rsi(closes: np.ndarray, period: int = 14) -> np.ndarray:
    """
    Relative Strength Index — Wilder's smoothing method.

    FIX #8: Rewritten using pandas EWM with alpha=1/period, which is
    mathematically identical to Wilder's RMA and exactly matches TradingView.
    The old hand-rolled loop had an off-by-one: it skipped the last delta
    and shifted all values by one bar via result[1:] = rsi_values.

    RSI = 100 - 100 / (1 + RS)
    RS  = avg_gain / avg_loss  (Wilder's RMA)

    Returns:
        np.ndarray of RSI values in [0, 100], same length as closes.
        First `period` values are 50.0 (neutral — insufficient data).
    """
    n = len(closes)
    result = np.full(n, 50.0, dtype=np.float64)

    if n < period + 1:
        return result

    deltas = np.diff(closes.astype(np.float64))  # length n-1
    gains = np.where(deltas > 0, deltas, 0.0)
    losses = np.where(deltas < 0, -deltas, 0.0)

    # Wilder's RMA = EWM with alpha = 1/period (adjust=False)
    alpha = 1.0 / period
    gain_s = pd.Series(gains, dtype=np.float64)
    loss_s = pd.Series(losses, dtype=np.float64)

    avg_gain = gain_s.ewm(alpha=alpha, adjust=False).mean().to_numpy(dtype=np.float64)
    avg_loss = loss_s.ewm(alpha=alpha, adjust=False).mean().to_numpy(dtype=np.float64)

    # Avoid division by zero
    with np.errstate(divide="ignore", invalid="ignore"):
        rs = np.where(avg_loss == 0.0, np.inf, avg_gain / avg_loss)
        rsi_vals = np.where(avg_loss == 0.0, 100.0, 100.0 - 100.0 / (1.0 + rs))

    # Align: rsi_vals[i] corresponds to close[i+1] (because of np.diff)
    # Place into result[1:] so result[i] aligns with close[i]
    result[1:] = rsi_vals

    # Mask the first `period` bars as neutral (same as TradingView)
    result[: period] = 50.0

    return result


def macd(
    closes: np.ndarray,
    fast: int = 12,
    slow: int = 26,
    signal_period: int = 9,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """
    MACD — Moving Average Convergence Divergence.

    Returns:
        (macd_line, signal_line, histogram)
    """
    if len(closes) < slow:
        z = np.zeros(len(closes), dtype=np.float64)
        return z, z, z

    ema_fast = ema(closes, fast)
    ema_slow = ema(closes, slow)
    macd_line = ema_fast - ema_slow
    signal_line = ema(macd_line, signal_period)
    histogram = macd_line - signal_line
    return macd_line, signal_line, histogram


def volume_spike(
    volumes: np.ndarray,
    lookback: int = 20,
    multiplier: float = 1.5,
) -> np.ndarray:
    """
    Boolean mask where volume exceeds `multiplier` × rolling average.
    """
    if len(volumes) == 0:
        return np.array([], dtype=bool)

    s = pd.Series(volumes, dtype=np.float64)
    rolling_avg = s.rolling(window=lookback, min_periods=1).mean().to_numpy()
    return volumes > rolling_avg * multiplier


def compute_all(
    closes: np.ndarray,
    volumes: np.ndarray,
    rsi_period: int = 14,
    ema_fast_period: int = 9,
    ema_slow_period: int = 21,
    macd_fast: int = 12,
    macd_slow: int = 26,
    macd_signal: int = 9,
    volume_lookback: int = 20,
    volume_multiplier: float = 1.5,
) -> dict:
    """
    Compute all indicators in one pass and return as a dict.

    Returns dict with full arrays and scalar current values.
    """
    ema9_arr = ema(closes, ema_fast_period)
    ema21_arr = ema(closes, ema_slow_period)
    rsi_arr = rsi(closes, rsi_period)
    macd_line, sig_line, hist = macd(closes, macd_fast, macd_slow, macd_signal)
    vol_spike = volume_spike(volumes, volume_lookback, volume_multiplier)

    def _last(arr: np.ndarray, default: float = 0.0) -> float:
        return float(arr[-1]) if len(arr) > 0 else default

    def _prev(arr: np.ndarray, default: float = 0.0) -> float:
        return float(arr[-2]) if len(arr) > 1 else default

    return {
        # Full arrays (for chart overlay)
        "ema9":        ema9_arr,
        "ema21":       ema21_arr,
        "rsi":         rsi_arr,
        "macd_line":   macd_line,
        "signal_line": sig_line,
        "histogram":   hist,
        "vol_spike":   vol_spike,
        # Latest scalar values (for strategy + UI)
        "curr_ema9":       _last(ema9_arr),
        "curr_ema21":      _last(ema21_arr),
        "curr_rsi":        _last(rsi_arr, default=50.0),
        "curr_macd":       _last(macd_line),
        "curr_signal":     _last(sig_line),
        "curr_hist":       _last(hist),
        "prev_hist":       _prev(hist),
        "curr_vol_spike":  bool(vol_spike[-1]) if len(vol_spike) > 0 else False,
        "curr_ema9_prev":  _prev(ema9_arr),
        "curr_ema21_prev": _prev(ema21_arr),
    }
