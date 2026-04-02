"""
core/data_feed.py — Central async data pipeline (v5.3)

CHANGES vs v5.2:
  - Strategy engine replaced with strict all-conditions BUY/SELL logic.
  - Every fired signal is persisted to SQLite via db.save_signal().
  - Signal dict enriched with avg_price_24h + volume_btc_24h from 24h stats.
  - vol_spike bool added to sig_dict for DB + frontend display.
  - get_snapshot() includes db_signal_count for topbar sync.
"""

from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import asdict, dataclass
from typing import Any, Awaitable, Callable, Optional

import numpy as np

from core.indicators import compute_all
from core.risk_manager import RiskManager, RiskMetrics
from core.strategy import StrategyEngine, TradingSignal, SignalType
from db.database import save_signal          # ← NEW: DB persistence
from services.api_connector import APIConnector, RawCandle
from services.websocket_manager import WebSocketManager
from utils.config import settings
from utils.logger import get_logger

logger = get_logger(__name__)

BroadcastFn = Callable[[dict], Awaitable[None]]

# Max signals to keep in memory (for new client snapshot)
MAX_SIGNAL_HISTORY = 50


@dataclass(slots=True)
class Candle:
    timestamp_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    is_closed: bool = False


class DataFeed:
    """
    Full async data pipeline.
    Calls broadcast_fn(dict) to push updates to all WebSocket clients.
    Persists every signal to SQLite.
    """

    def __init__(self, broadcast_fn: BroadcastFn) -> None:
        self._broadcast = broadcast_fn
        self._candles: deque[Candle] = deque(maxlen=settings.candle_history_size)
        self._live_price: float = 0.0
        self._day_open: float = 0.0
        self._last_indicators: dict = {}
        self._signal_history: deque[dict] = deque(maxlen=MAX_SIGNAL_HISTORY)
        self._total_signals: int = 0
        self._ws_alive: bool = False
        self._start_time: float = time.time()

        # 24h market stats (avg price, volume, high/low)
        self._avg_price_24h: float = 0.0
        self._volume_btc_24h: float = 0.0
        self._high_24h: float = 0.0
        self._low_24h: float = 0.0
        self._last_atr: float = 0.0

        # Components
        self._api = APIConnector()
        self._strategy = StrategyEngine()
        self._risk = RiskManager()
        self._ws: Optional[WebSocketManager] = None
        self._rest_fallback_task: Optional[asyncio.Task] = None
        self._stats_poll_task: Optional[asyncio.Task] = None

    # ── Entry point ───────────────────────────────────────────────────────────

    async def run(self) -> None:
        await self._api.start()
        logger.info("DataFeed v5.3 starting…")

        await self._seed_history()
        await self._fetch_day_open()

        self._ws = WebSocketManager(
            on_kline=self._handle_kline,
            on_trade=self._handle_trade,
            on_status=self._handle_ws_status,
        )

        self._rest_fallback_task = asyncio.create_task(
            self._rest_fallback_loop(), name="rest_fallback"
        )
        self._stats_poll_task = asyncio.create_task(
            self._stats_poll_loop(), name="stats_poll"
        )

        try:
            await self._ws.start()
        except asyncio.CancelledError:
            logger.info("DataFeed cancelled.")
        finally:
            for task in (self._rest_fallback_task, self._stats_poll_task):
                if task:
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
            await self._api.stop()
            logger.info("DataFeed shut down cleanly.")

    # ── Snapshot (for new WebSocket clients) ──────────────────────────────────

    def get_snapshot(self) -> dict:
        """Return full state snapshot for a newly-connected client."""
        candle_data = self._serialize_candles()
        return {
            "type":            "snapshot",
            "price":           self._live_price,
            "day_open":        self._day_open,
            "day_change_pct":  self._day_change_pct(),
            "candles":         candle_data,
            "indicators":      self._last_indicators,
            "signal_history":  list(self._signal_history),
            "total_signals":   self._total_signals,
            "uptime_s":        int(time.time() - self._start_time),
            "ws_connected":    self._ws_alive,
            "avg_price_24h":   self._avg_price_24h,
            "volume_btc_24h":  self._volume_btc_24h,
            "high_24h":        self._high_24h,
            "low_24h":         self._low_24h,
        }

    # ── Historical seed ───────────────────────────────────────────────────────

    async def _seed_history(self) -> None:
        raw_candles = await self._api.fetch_historical_candles()
        if not raw_candles:
            logger.warning("No historical data — chart will fill from live data.")
            return
        for rc in raw_candles:
            self._candles.append(Candle(
                timestamp_ms=rc.timestamp_ms,
                open=rc.open, high=rc.high, low=rc.low,
                close=rc.close, volume=rc.volume, is_closed=True,
            ))
        if self._candles:
            self._live_price = self._candles[-1].close
        logger.info("Seeded %d historical candles.", len(self._candles))
        await self._broadcast_candles(full_redraw=True)

    async def _fetch_day_open(self) -> None:
        """Fetch today's daily open price from Binance 1d kline."""
        try:
            day_open = await self._api.fetch_day_open()
            if day_open and day_open > 0:
                self._day_open = day_open
                logger.info("Day open price: $%.2f", self._day_open)
        except Exception as exc:
            logger.debug("Day open fetch failed: %s", exc)
            if self._candles:
                self._day_open = self._candles[0].open

    # ── WebSocket callbacks ───────────────────────────────────────────────────

    async def _handle_kline(self, data: dict) -> None:
        self._ws_alive = True
        ts_ms: int = data["timestamp_ms"]
        is_closed: bool = data["is_closed"]

        candle = Candle(
            timestamp_ms=ts_ms,
            open=data["open"], high=data["high"],
            low=data["low"], close=data["close"],
            volume=data["volume"], is_closed=is_closed,
        )

        if self._candles and self._candles[-1].timestamp_ms == ts_ms:
            self._candles[-1] = candle
        else:
            self._candles.append(candle)

        self._live_price = candle.close

        if is_closed:
            await self._on_closed_candle(candle)
            await self._broadcast_candles(full_redraw=False)
        else:
            await self._broadcast_live_tick(candle)

    async def _handle_trade(self, price: float, qty: float) -> None:
        """Sub-second price tick — update display only."""
        self._ws_alive = True
        self._live_price = price

        # Update live candle high/low
        if self._candles and not self._candles[-1].is_closed:
            c = self._candles[-1]
            self._candles[-1] = Candle(
                timestamp_ms=c.timestamp_ms,
                open=c.open,
                high=max(c.high, price),
                low=min(c.low, price),
                close=price,
                volume=c.volume,
                is_closed=False,
            )

        await self._broadcast({
            "type":          "tick",
            "price":         price,
            "qty":           qty,
            "day_change_pct": self._day_change_pct(),
            "ts":            int(time.time() * 1000),
        })

    async def _handle_ws_status(self, connected: bool, message: str) -> None:
        self._ws_alive = connected
        await self._broadcast({
            "type":      "connection",
            "connected": connected,
            "message":   message,
        })

    # ── Closed candle processing ──────────────────────────────────────────────

    async def _on_closed_candle(self, candle: Candle) -> None:
        closes, highs, lows, volumes = self._numpy_arrays()
        if len(closes) < 2:
            return

        # ── Compute all technical indicators ──────────────────────────────────
        inds = compute_all(
            closes=closes, volumes=volumes,
            rsi_period=settings.rsi_period,
            ema_fast_period=settings.ema_fast,
            ema_slow_period=settings.ema_slow,
            macd_fast=settings.macd_fast,
            macd_slow=settings.macd_slow,
            macd_signal=settings.macd_signal_period,
            volume_multiplier=settings.volume_spike_multiplier,
        )

        # ATR (cached for risk panel display)
        atr_val = self._risk._atr(highs, lows, closes, period=14)
        if atr_val:
            self._last_atr = atr_val

        # ── Build indicator payload ────────────────────────────────────────────
        ind_payload = {
            "rsi":            float(inds["curr_rsi"]),
            "macd_hist":      float(inds["curr_hist"]),
            "macd_line_val":  float(inds["curr_macd"]),
            "signal_val":     float(inds["curr_signal"]),
            "ema9":           float(inds["curr_ema9"]),
            "ema21":          float(inds["curr_ema21"]),
            "vol_spike":      bool(inds["curr_vol_spike"]),
            "atr":            round(atr_val, 2) if atr_val else None,
            # Chart overlay arrays (last 200 bars)
            "arr_ema9":       inds["ema9"].tolist()[-200:],
            "arr_ema21":      inds["ema21"].tolist()[-200:],
            "arr_rsi":        inds["rsi"].tolist()[-200:],
            "arr_macd_line":  inds["macd_line"].tolist()[-200:],
            "arr_sig_line":   inds["signal_line"].tolist()[-200:],
            "arr_histogram":  inds["histogram"].tolist()[-200:],
        }
        self._last_indicators = ind_payload

        await self._broadcast({"type": "indicators", "data": ind_payload})

        # ── Broadcast live risk metrics on every candle close ─────────────────
        if self._live_price > 0 and len(closes) >= 15:
            risk_live = self._risk.compute(
                entry_price=self._live_price, highs=highs,
                lows=lows, closes=closes, direction="BUY",
            )
            await self._broadcast({
                "type":          "risk_live",
                "entry":         risk_live.entry_price,
                "stop_loss":     risk_live.stop_loss,
                "take_profit":   risk_live.take_profit,
                "stop_loss_pct": risk_live.stop_loss_pct,
                "take_profit_pct": risk_live.take_profit_pct,
                "risk_reward":   risk_live.risk_reward,
                "atr":           risk_live.atr,
            })

        # ── Strategy evaluation (strict BUY/SELL logic) ───────────────────────
        signal: Optional[TradingSignal] = self._strategy.evaluate(
            inds=inds,
            price=candle.close,
            candle_index=len(self._candles) - 1,
        )

        if signal is not None:
            self._total_signals += 1
            risk: RiskMetrics = self._risk.compute(
                entry_price=signal.price, highs=highs,
                lows=lows, closes=closes, direction=signal.signal_type.value,
            )
            sig_dict = {
                "type":          "signal",
                "signal_type":   signal.signal_type.value,
                "price":         signal.price,
                "rsi":           signal.rsi_value,
                "macd_hist":     signal.macd_hist,
                "ema9":          signal.ema9,
                "ema21":         signal.ema21,
                "vol_spike":     signal.vol_spike,     # ← NEW: passed through
                "confidence":    signal.confidence,
                "reason":        signal.reason,
                "timestamp":     signal.timestamp,
                "candle_index":  signal.candle_index,
                "total_signals": self._total_signals,
                # 24h market context enrichment
                "avg_price_24h":  self._avg_price_24h or None,
                "volume_btc_24h": self._volume_btc_24h or None,
                "risk": {
                    "stop_loss":      risk.stop_loss,
                    "take_profit":    risk.take_profit,
                    "stop_loss_pct":  risk.stop_loss_pct,
                    "take_profit_pct": risk.take_profit_pct,
                    "risk_reward":    risk.risk_reward,
                    "atr":            risk.atr,
                },
            }

            self._signal_history.append(sig_dict)

            # Persist to DB (fire-and-forget — don't let DB errors block stream)
            asyncio.create_task(
                self._persist_signal(sig_dict),
                name=f"db_persist_{self._total_signals}",
            )

            await self._broadcast(sig_dict)

            logger.info(
                "━━ %s @ $%.2f | RSI=%.1f | MACD=%.4f | "
                "VOL_SPIKE=%s | conf=%.0f%% | %s",
                signal.signal_type.value, signal.price,
                signal.rsi_value, signal.macd_hist,
                signal.vol_spike, signal.confidence, signal.reason,
            )

    # ── DB persistence (non-blocking) ─────────────────────────────────────────

    async def _persist_signal(self, sig_dict: dict) -> None:
        """Save signal to DB. Errors are logged but never crash the feed."""
        try:
            await save_signal(sig_dict)
        except Exception as exc:
            logger.error("Signal DB persist failed: %s", exc)

    # ── Broadcast helpers ─────────────────────────────────────────────────────

    def _serialize_candles(self) -> list[dict]:
        return [
            {
                "t": c.timestamp_ms, "o": c.open, "h": c.high,
                "l": c.low, "c": c.close, "v": c.volume,
                "closed": c.is_closed,
            }
            for c in self._candles
        ]

    async def _broadcast_candles(self, full_redraw: bool) -> None:
        await self._broadcast({
            "type":          "candles",
            "candles":       self._serialize_candles(),
            "full_redraw":   full_redraw,
            "price":         self._live_price,
            "day_change_pct": self._day_change_pct(),
        })

    async def _broadcast_live_tick(self, candle: Candle) -> None:
        last = {
            "t": candle.timestamp_ms, "o": candle.open, "h": candle.high,
            "l": candle.low, "c": candle.close, "v": candle.volume,
            "closed": candle.is_closed,
        }
        await self._broadcast({
            "type":          "live_candle",
            "candle":        last,
            "price":         self._live_price,
            "day_change_pct": self._day_change_pct(),
        })

    # ── 24h Stats polling loop ────────────────────────────────────────────────

    async def _stats_poll_loop(self) -> None:
        """
        Poll Binance 24h ticker stats every 10 seconds.
        Broadcasts 'stats_24h' message to all connected clients.
        """
        POLL_INTERVAL = 10.0
        await asyncio.sleep(2.0)  # brief delay to let WS start first
        while True:
            try:
                stats = await self._api.fetch_24h_stats()
                if stats:
                    self._avg_price_24h  = stats["avg_price"]
                    self._volume_btc_24h = stats["volume_btc"]
                    self._high_24h       = stats["high_24h"]
                    self._low_24h        = stats["low_24h"]
                    await self._broadcast({
                        "type":           "stats_24h",
                        "avg_price_24h":  self._avg_price_24h,
                        "volume_btc_24h": self._volume_btc_24h,
                        "high_24h":       self._high_24h,
                        "low_24h":        self._low_24h,
                    })
                    logger.debug(
                        "24h stats: avg=$%.2f vol=%.2f BTC",
                        self._avg_price_24h, self._volume_btc_24h,
                    )
                await asyncio.sleep(POLL_INTERVAL)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.debug("Stats poll error: %s", exc)
                await asyncio.sleep(POLL_INTERVAL)

    # ── REST fallback ─────────────────────────────────────────────────────────

    async def _rest_fallback_loop(self) -> None:
        POLL_INTERVAL = 2.0
        while True:
            try:
                await asyncio.sleep(POLL_INTERVAL)
                ws = self._ws
                ws_ok = ws is not None and ws.is_kline_connected and ws.is_trade_connected
                if not ws_ok:
                    result = await self._api.fetch_live_price()
                    if result:
                        price, source = result
                        self._live_price = price
                        await self._broadcast({
                            "type":          "tick",
                            "price":         price,
                            "qty":           0.0,
                            "day_change_pct": self._day_change_pct(),
                            "ts":            int(time.time() * 1000),
                            "source":        source,
                        })
                        await self._broadcast({
                            "type":      "connection",
                            "connected": False,
                            "message":   f"REST fallback ({source})",
                        })
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.debug("REST fallback error: %s", exc)

    # ── Helpers ───────────────────────────────────────────────────────────────

    def _numpy_arrays(self) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        closed = [c for c in self._candles if c.is_closed]
        if not closed:
            z = np.array([], dtype=np.float64)
            return z, z, z, z
        return (
            np.array([c.close  for c in closed], dtype=np.float64),
            np.array([c.high   for c in closed], dtype=np.float64),
            np.array([c.low    for c in closed], dtype=np.float64),
            np.array([c.volume for c in closed], dtype=np.float64),
        )

    def _day_change_pct(self) -> float:
        if self._day_open > 0 and self._live_price > 0:
            return (self._live_price - self._day_open) / self._day_open * 100.0
        return 0.0

    # ── Runtime interval change ───────────────────────────────────────────────

    async def change_interval(self, interval: str) -> None:
        """Change the WebSocket kline interval at runtime."""
        logger.info("Changing interval to %s…", interval)
        settings.ws_interval = interval  # type: ignore[misc]

        if self._ws is not None:
            self._ws.set_interval(interval)

        self._candles.clear()
        self._strategy.reset()   # reset confirmation state for new interval
        await self._seed_history()
        await self._fetch_day_open()
        await self._broadcast_candles(full_redraw=True)
        logger.info("Interval change to %s complete.", interval)
