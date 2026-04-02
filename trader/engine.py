"""
trader/engine.py — BTC Elite Trader Engine v1.0
================================================

The unified trading engine that:
  - Subscribes to signals from the existing DataFeed via WebSocket
  - Executes trades in PAPER mode (virtual balance) or LIVE mode (Binance API)
  - Manages open positions, stop-loss, take-profit, trailing stops
  - Persists all trades and portfolio state to SQLite
  - Broadcasts real-time portfolio updates via the existing broadcast channel

PAPER MODE (default):
  - Simulates trades with a virtual balance
  - No real orders placed — perfect for backtesting strategy behavior live

LIVE MODE:
  - Places real orders via Binance Spot API (requires API key + secret in .env)
  - Uses the same signal engine as paper mode — fully synced
  - Safety limits: max position size, daily loss limit, killswitch

Both modes share the same DB schema and UI panel — you can compare them side by side.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from decimal import Decimal, ROUND_DOWN
from enum import Enum
from typing import Optional

from trader.exchange import ExchangeClient
from trader.models import (
    Trade, TradeStatus, TradeDirection,
    PortfolioSnapshot,
    save_trade, update_trade, get_open_trades, get_trade_history,
    save_portfolio_snapshot, get_latest_portfolio,
)
from utils.config import settings
from utils.logger import get_logger

logger = get_logger(__name__)


# ── Trader configuration ──────────────────────────────────────────────────────

class TradingMode(str, Enum):
    PAPER = "paper"
    LIVE  = "live"


@dataclass
class TraderConfig:
    mode: TradingMode = TradingMode.PAPER

    # Capital management
    initial_balance_usdt: float = 1000.0   # Paper starting balance
    max_position_pct: float = 10.0          # Max % of balance per trade
    max_open_trades: int = 3                # Concurrent open positions
    min_order_usdt: float = 10.0            # Minimum trade size

    # Risk overrides (None = use signal's SL/TP)
    override_sl_pct: Optional[float] = None  # e.g. 1.5 → 1.5% stop-loss
    override_tp_pct: Optional[float] = None  # e.g. 3.0 → 3% take-profit

    # Trailing stop (activates once profit > trail_activate_pct)
    trailing_stop: bool = True
    trail_activate_pct: float = 1.5  # Activate trail after 1.5% profit
    trail_distance_pct: float = 0.8  # Trail 0.8% behind peak

    # Safety limits
    daily_loss_limit_pct: float = 5.0   # Stop trading if daily loss > 5%
    max_drawdown_pct: float = 15.0       # Global killswitch
    confidence_threshold: float = 70.0  # Min signal confidence to trade

    # Live-specific
    binance_api_key: str = ""
    binance_api_secret: str = ""
    dry_run_live: bool = True  # If True, live mode logs orders but doesn't submit


# ── Position tracker ──────────────────────────────────────────────────────────

@dataclass
class OpenPosition:
    trade_id: str
    db_id: Optional[int]
    direction: TradeDirection
    entry_price: float
    quantity_btc: float
    stop_loss: float
    take_profit: float
    entry_time: float = field(default_factory=time.time)

    # Trailing stop state
    peak_price: float = 0.0
    trail_sl: Optional[float] = None
    trail_activated: bool = False

    @property
    def notional_usdt(self) -> float:
        return self.entry_price * self.quantity_btc

    def unrealized_pnl(self, current_price: float) -> float:
        if self.direction == TradeDirection.LONG:
            return (current_price - self.entry_price) * self.quantity_btc
        else:
            return (self.entry_price - current_price) * self.quantity_btc

    def pnl_pct(self, current_price: float) -> float:
        raw = (current_price - self.entry_price) / self.entry_price * 100
        return raw if self.direction == TradeDirection.LONG else -raw

    def update_trailing(self, current_price: float, cfg: TraderConfig) -> Optional[str]:
        """
        Update trailing stop. Returns "HIT" if trailing SL was triggered, else None.
        """
        if not cfg.trailing_stop:
            return None

        pnl = self.pnl_pct(current_price)

        if self.direction == TradeDirection.LONG:
            if current_price > self.peak_price:
                self.peak_price = current_price

            if pnl >= cfg.trail_activate_pct and not self.trail_activated:
                self.trail_activated = True
                self.trail_sl = self.peak_price * (1 - cfg.trail_distance_pct / 100)
                logger.info("Trail ACTIVATED on %s @ $%.2f (trail_sl=$%.2f)",
                            self.trade_id, current_price, self.trail_sl)

            if self.trail_activated:
                new_trail = self.peak_price * (1 - cfg.trail_distance_pct / 100)
                if new_trail > (self.trail_sl or 0):
                    self.trail_sl = new_trail
                if current_price <= self.trail_sl:
                    return "HIT"
        else:  # SHORT
            if current_price < self.peak_price or self.peak_price == 0:
                self.peak_price = current_price

            if pnl >= cfg.trail_activate_pct and not self.trail_activated:
                self.trail_activated = True
                self.trail_sl = self.peak_price * (1 + cfg.trail_distance_pct / 100)
                logger.info("Trail ACTIVATED on %s @ $%.2f (trail_sl=$%.2f)",
                            self.trade_id, current_price, self.trail_sl)

            if self.trail_activated:
                new_trail = self.peak_price * (1 + cfg.trail_distance_pct / 100)
                if new_trail < (self.trail_sl or float("inf")):
                    self.trail_sl = new_trail
                if current_price >= self.trail_sl:
                    return "HIT"

        return None


# ── Trader Engine ─────────────────────────────────────────────────────────────

class TraderEngine:
    """
    Core trading execution engine.
    Feed it signals via on_signal() and price ticks via on_price().
    It handles everything else: sizing, entry, exit, PnL, DB persistence.
    """

    def __init__(self, cfg: TraderConfig, broadcast_fn=None, notify_fn=None) -> None:
        self.cfg = cfg
        self._broadcast = broadcast_fn
        self._notify = notify_fn  # optional: async fn(event, data) → trade notifications

        # Paper balance
        self._paper_balance_usdt: float = cfg.initial_balance_usdt
        self._paper_balance_btc: float = 0.0
        self._peak_balance: float = cfg.initial_balance_usdt
        self._day_start_balance: float = cfg.initial_balance_usdt
        self._day_start_ts: float = time.time()

        # Open positions (in-memory)
        self._positions: dict[str, OpenPosition] = {}

        # Live exchange client
        self._exchange: Optional[ExchangeClient] = None
        if cfg.mode == TradingMode.LIVE:
            self._exchange = ExchangeClient(
                api_key=cfg.binance_api_key,
                api_secret=cfg.binance_api_secret,
                dry_run=cfg.dry_run_live,
            )

        # Stats
        self._total_trades = 0
        self._winning_trades = 0
        self._total_pnl = 0.0
        self._current_price = 0.0
        self._killswitch = False
        self._last_broadcast: float = 0.0

        # Extended stats
        self._current_streak: int = 0        # positive = win streak, negative = loss streak
        self._best_win_streak: int = 0
        self._worst_loss_streak: int = 0
        self._total_hold_seconds: float = 0.0
        self._best_trade_pnl: float = 0.0
        self._worst_trade_pnl: float = 0.0

    # ── Startup ───────────────────────────────────────────────────────────────

    async def start(self) -> None:
        """Initialize trader — load open trades from DB, connect to exchange."""
        logger.info("═══ TraderEngine starting (mode=%s) ═══", self.cfg.mode.value.upper())

        # Restore open positions from DB
        open_trades = await get_open_trades()
        for t in open_trades:
            pos = OpenPosition(
                trade_id=t.trade_id,
                db_id=t.id,
                direction=TradeDirection(t.direction),
                entry_price=t.entry_price,
                quantity_btc=t.quantity_btc,
                stop_loss=t.stop_loss,
                take_profit=t.take_profit,
                entry_time=t.entry_time or time.time(),
                peak_price=t.entry_price,
            )
            self._positions[t.trade_id] = pos
            logger.info("Restored open position: %s %s @ $%.2f",
                        t.direction, t.trade_id, t.entry_price)

        # Restore paper balance from latest snapshot
        snapshot = await get_latest_portfolio()
        if snapshot and self.cfg.mode == TradingMode.PAPER:
            self._paper_balance_usdt = snapshot.balance_usdt
            self._paper_balance_btc  = snapshot.balance_btc
            self._total_trades       = snapshot.total_trades
            self._winning_trades     = snapshot.winning_trades
            self._total_pnl          = snapshot.total_pnl
            self._peak_balance       = max(snapshot.balance_usdt, self.cfg.initial_balance_usdt)
            logger.info("Restored paper balance: $%.2f USDT + %.6f BTC",
                        self._paper_balance_usdt, self._paper_balance_btc)

        if self._exchange:
            await self._exchange.start()

        logger.info("TraderEngine ready. Open positions: %d", len(self._positions))

    async def stop(self) -> None:
        if self._exchange:
            await self._exchange.stop()
        await self._save_portfolio_snapshot()
        logger.info("TraderEngine stopped.")

    # ── Signal handler ────────────────────────────────────────────────────────

    async def on_signal(self, signal_data: dict) -> None:
        """
        Called by DataFeed when a BUY or SELL signal fires.
        signal_data is the same dict broadcast to the frontend.
        """
        if self._killswitch:
            logger.warning("KILLSWITCH active — ignoring signal.")
            return

        sig_type   = signal_data.get("signal_type", "SCANNING")
        confidence = float(signal_data.get("confidence", 0))
        price      = float(signal_data.get("price", 0))
        mode       = self.cfg.mode.value.upper()

        if sig_type not in ("BUY", "SELL"):
            return

        if confidence < self.cfg.confidence_threshold:
            logger.info("[%s] Signal %s ignored — confidence %.1f < threshold %.1f",
                        mode, sig_type, confidence, self.cfg.confidence_threshold)
            return

        if self._check_daily_loss_limit():
            logger.warning("[%s] Daily loss limit reached — not opening new trades.", mode)
            return

        if len(self._positions) >= self.cfg.max_open_trades:
            logger.info("[%s] Max open trades (%d) reached — skipping %s signal.",
                        mode, self.cfg.max_open_trades, sig_type)
            return

        # Risk params from signal (or overrides)
        risk = signal_data.get("risk", {})
        sl_price = float(risk.get("stop_loss", 0) or signal_data.get("stop_loss", 0) or 0)
        tp_price = float(risk.get("take_profit", 0) or signal_data.get("take_profit", 0) or 0)

        if self.cfg.override_sl_pct:
            factor = self.cfg.override_sl_pct / 100
            sl_price = price * (1 - factor) if sig_type == "BUY" else price * (1 + factor)
        if self.cfg.override_tp_pct:
            factor = self.cfg.override_tp_pct / 100
            tp_price = price * (1 + factor) if sig_type == "BUY" else price * (1 - factor)

        if sl_price <= 0 or tp_price <= 0:
            sl_pct = 0.02
            tp_pct = 0.04
            if sig_type == "BUY":
                sl_price = price * (1 - sl_pct)
                tp_price = price * (1 + tp_pct)
            else:
                sl_price = price * (1 + sl_pct)
                tp_price = price * (1 - tp_pct)

        direction = TradeDirection.LONG if sig_type == "BUY" else TradeDirection.SHORT
        await self._open_position(price, direction, sl_price, tp_price, signal_data)

    # ── Price tick handler ────────────────────────────────────────────────────

    async def on_price(self, price: float) -> None:
        """Called on every price tick — checks SL/TP for all open positions."""
        self._current_price = price
        if not self._positions:
            return

        closed_ids = []
        for tid, pos in list(self._positions.items()):
            exit_reason = self._check_exit(pos, price)
            if exit_reason:
                await self._close_position(pos, price, exit_reason)
                closed_ids.append(tid)

        for tid in closed_ids:
            self._positions.pop(tid, None)

        # Broadcast portfolio update every ~2 seconds
        now = time.time()
        if now - self._last_broadcast > 2.0:
            self._last_broadcast = now
            await self._broadcast_portfolio(price)

    # ── Open position ─────────────────────────────────────────────────────────

    async def _open_position(
        self,
        price: float,
        direction: TradeDirection,
        sl: float,
        tp: float,
        signal_data: dict,
    ) -> None:
        balance = await self._get_available_balance(price)
        position_usdt = balance * (self.cfg.max_position_pct / 100)
        position_usdt = max(self.cfg.min_order_usdt, position_usdt)

        if position_usdt > balance:
            logger.warning("[TRADER] Insufficient balance (%.2f) for position (%.2f)",
                           balance, position_usdt)
            return

        # Calculate quantity with 6 decimal places (BTC precision)
        qty = Decimal(str(position_usdt)) / Decimal(str(price))
        qty = float(qty.quantize(Decimal("0.000001"), rounding=ROUND_DOWN))

        if qty <= 0:
            logger.warning("[TRADER] Calculated quantity is zero — skipping.")
            return

        trade_id = str(uuid.uuid4())[:12]
        exchange_order_id = None

        if self.cfg.mode == TradingMode.LIVE and self._exchange:
            try:
                side = "BUY" if direction == TradeDirection.LONG else "SELL"
                order = await self._exchange.place_market_order(
                    symbol="BTCUSDT", side=side, quantity=qty
                )
                exchange_order_id = str(order.get("orderId", ""))
                # Use actual fill price if available
                fills = order.get("fills", [])
                if fills:
                    price = float(fills[0].get("price", price))
                logger.info("[LIVE] Order placed: %s %s BTC @ $%.2f (id=%s)",
                            side, qty, price, exchange_order_id)
            except Exception as exc:
                logger.error("[LIVE] Order placement failed: %s", exc)
                return
        else:
            # Paper: deduct from virtual balance
            if direction == TradeDirection.LONG:
                self._paper_balance_usdt -= position_usdt
                self._paper_balance_btc  += qty
            else:  # SHORT (simulated — no actual short in paper)
                self._paper_balance_usdt -= position_usdt * 0.1  # margin reserve
            logger.info("[PAPER] Opened %s %s @ $%.2f | qty=%.6f BTC | notional=$%.2f",
                        direction.value, trade_id, price, qty, position_usdt)

        pos = OpenPosition(
            trade_id=trade_id,
            db_id=None,
            direction=direction,
            entry_price=price,
            quantity_btc=qty,
            stop_loss=sl,
            take_profit=tp,
            peak_price=price,
        )
        self._positions[trade_id] = pos

        # Persist to DB
        trade = Trade(
            trade_id=trade_id,
            mode=self.cfg.mode.value,
            direction=direction.value,
            status=TradeStatus.OPEN.value,
            entry_price=price,
            quantity_btc=qty,
            notional_usdt=price * qty,
            stop_loss=sl,
            take_profit=tp,
            entry_time=time.time(),
            signal_confidence=float(signal_data.get("confidence", 0)),
            signal_reason=str(signal_data.get("reason", ""))[:300],
            rsi_at_entry=float(signal_data.get("rsi", 0) or 0),
            macd_at_entry=float(signal_data.get("macd_hist", 0) or 0),
            ema9_at_entry=float(signal_data.get("ema9", 0) or 0),
            ema21_at_entry=float(signal_data.get("ema21", 0) or 0),
            exchange_order_id=exchange_order_id or "",
        )
        saved = await save_trade(trade)
        if saved:
            pos.db_id = saved.id

        await self._broadcast_trade_event("OPENED", pos, price)

    # ── Close position ────────────────────────────────────────────────────────

    async def _close_position(
        self, pos: OpenPosition, price: float, reason: str
    ) -> None:
        pnl = pos.unrealized_pnl(price)
        pnl_pct = pos.pnl_pct(price)

        if self.cfg.mode == TradingMode.LIVE and self._exchange:
            try:
                side = "SELL" if pos.direction == TradeDirection.LONG else "BUY"
                order = await self._exchange.place_market_order(
                    symbol="BTCUSDT", side=side, quantity=pos.quantity_btc
                )
                fills = order.get("fills", [])
                if fills:
                    price = float(fills[0].get("price", price))
                    pnl = pos.unrealized_pnl(price)
                logger.info("[LIVE] Position closed: %s @ $%.2f (reason=%s)",
                            pos.trade_id, price, reason)
            except Exception as exc:
                logger.error("[LIVE] Close order failed: %s", exc)
                return
        else:
            # Paper: restore/adjust balance
            close_value = price * pos.quantity_btc
            if pos.direction == TradeDirection.LONG:
                self._paper_balance_btc  -= pos.quantity_btc
                self._paper_balance_usdt += close_value
            else:
                self._paper_balance_usdt += pnl + pos.notional_usdt * 0.1
            logger.info(
                "[PAPER] Closed %s %s @ $%.2f | PnL=%.4f USDT (%.2f%%) | Reason=%s",
                pos.direction.value, pos.trade_id, price, pnl, pnl_pct, reason,
            )

        # Update peak balance
        total_val = self._paper_balance_usdt + self._paper_balance_btc * price
        if total_val > self._peak_balance:
            self._peak_balance = total_val

        # Stats
        self._total_trades += 1
        self._total_pnl    += pnl
        hold_secs = time.time() - pos.entry_time
        self._total_hold_seconds += hold_secs

        if pnl > 0:
            self._winning_trades += 1
            self._current_streak = max(0, self._current_streak) + 1
            self._best_win_streak = max(self._best_win_streak, self._current_streak)
            self._best_trade_pnl  = max(self._best_trade_pnl, pnl)
        else:
            self._current_streak = min(0, self._current_streak) - 1
            self._worst_loss_streak = min(self._worst_loss_streak, self._current_streak)
            self._worst_trade_pnl   = min(self._worst_trade_pnl, pnl)

        # Persist to DB
        status = TradeStatus.WIN if pnl > 0 else TradeStatus.LOSS
        if reason in ("TRAILING_SL", "STOP_LOSS"):
            status = TradeStatus.STOPPED
        elif reason == "TAKE_PROFIT":
            status = TradeStatus.PROFIT

        await update_trade(pos.db_id, {
            "status":     status.value,
            "exit_price": price,
            "exit_time":  time.time(),
            "pnl_usdt":   round(pnl, 4),
            "pnl_pct":    round(pnl_pct, 4),
            "exit_reason": reason,
        })

        await self._broadcast_trade_event("CLOSED", pos, price, pnl, reason)
        await self._save_portfolio_snapshot(price)

    # ── Exit logic ────────────────────────────────────────────────────────────

    def _check_exit(self, pos: OpenPosition, price: float) -> Optional[str]:
        """Returns exit reason string or None."""

        # Check trailing stop first (dynamic SL)
        trail_result = pos.update_trailing(price, self.cfg)
        if trail_result == "HIT":
            return "TRAILING_SL"

        if pos.direction == TradeDirection.LONG:
            if price <= pos.stop_loss:
                return "STOP_LOSS"
            if price >= pos.take_profit:
                return "TAKE_PROFIT"
        else:  # SHORT
            if price >= pos.stop_loss:
                return "STOP_LOSS"
            if price <= pos.take_profit:
                return "TAKE_PROFIT"

        return None

    # ── Safety checks ─────────────────────────────────────────────────────────

    def _check_daily_loss_limit(self) -> bool:
        """Returns True if daily loss limit is breached."""
        now = time.time()
        if now - self._day_start_ts > 86400:
            self._day_start_balance = self._paper_balance_usdt
            self._day_start_ts = now

        if self._day_start_balance > 0:
            daily_loss_pct = (
                (self._day_start_balance - self._paper_balance_usdt)
                / self._day_start_balance * 100
            )
            if daily_loss_pct >= self.cfg.daily_loss_limit_pct:
                return True

        # Global drawdown killswitch
        total_val = self._paper_balance_usdt + self._paper_balance_btc * self._current_price
        if self._peak_balance > 0:
            drawdown = (self._peak_balance - total_val) / self._peak_balance * 100
            if drawdown >= self.cfg.max_drawdown_pct:
                self._killswitch = True
                logger.critical(
                    "KILLSWITCH TRIGGERED — max drawdown %.1f%% exceeded!", drawdown
                )
                return True

        return False

    # ── Balance helpers ───────────────────────────────────────────────────────

    async def _get_available_balance(self, price: float) -> float:
        if self.cfg.mode == TradingMode.PAPER:
            return self._paper_balance_usdt
        if self._exchange:
            try:
                bal = await self._exchange.get_balance("USDT")
                return float(bal)
            except Exception as exc:
                logger.error("Balance fetch failed: %s", exc)
        return 0.0

    # ── Broadcast helpers ─────────────────────────────────────────────────────

    async def _broadcast_portfolio(self, price: float) -> None:
        if not self._broadcast:
            return
        total_val = self._paper_balance_usdt + self._paper_balance_btc * price
        drawdown = 0.0
        if self._peak_balance > 0:
            drawdown = max(0, (self._peak_balance - total_val) / self._peak_balance * 100)

        positions_data = []
        for tid, pos in self._positions.items():
            pnl = pos.unrealized_pnl(price)
            positions_data.append({
                "trade_id":     tid,
                "direction":    pos.direction.value,
                "entry_price":  pos.entry_price,
                "quantity_btc": pos.quantity_btc,
                "notional":     pos.notional_usdt,
                "stop_loss":    pos.stop_loss,
                "take_profit":  pos.take_profit,
                "trail_sl":     pos.trail_sl,
                "trail_active": pos.trail_activated,
                "unrealized_pnl": round(pnl, 4),
                "pnl_pct":      round(pos.pnl_pct(price), 2),
            })

        win_rate = (
            round(self._winning_trades / self._total_trades * 100, 1)
            if self._total_trades > 0 else 0
        )

        avg_hold = (
            round(self._total_hold_seconds / self._total_trades)
            if self._total_trades > 0 else 0
        )

        await self._broadcast({
            "type":              "trader_portfolio",
            "mode":              self.cfg.mode.value,
            "ts":                int(time.time() * 1000),
            "balance_usdt":      round(self._paper_balance_usdt, 2),
            "balance_btc":       round(self._paper_balance_btc, 6),
            "total_value":       round(total_val, 2),
            "peak_balance":      round(self._peak_balance, 2),
            "total_pnl":         round(self._total_pnl, 4),
            "drawdown_pct":      round(drawdown, 2),
            "open_positions":    positions_data,
            "total_trades":      self._total_trades,
            "winning_trades":    self._winning_trades,
            "win_rate":          win_rate,
            "killswitch":        self._killswitch,
            "initial_balance":   self.cfg.initial_balance_usdt,
            # Extended stats
            "current_streak":    self._current_streak,
            "best_win_streak":   self._best_win_streak,
            "worst_loss_streak": self._worst_loss_streak,
            "avg_hold_seconds":  avg_hold,
            "best_trade_pnl":    round(self._best_trade_pnl, 4),
            "worst_trade_pnl":   round(self._worst_trade_pnl, 4),
        })

    async def _broadcast_trade_event(
        self,
        event: str,
        pos: OpenPosition,
        price: float,
        pnl: float = 0.0,
        reason: str = "",
    ) -> None:
        if not self._broadcast:
            return
        await self._broadcast({
            "type":         "trader_event",
            "event":        event,
            "mode":         self.cfg.mode.value,
            "ts":           int(time.time() * 1000),
            "trade_id":     pos.trade_id,
            "direction":    pos.direction.value,
            "entry_price":  pos.entry_price,
            "exit_price":   price if event == "CLOSED" else None,
            "quantity_btc": pos.quantity_btc,
            "stop_loss":    pos.stop_loss,
            "take_profit":  pos.take_profit,
            "pnl_usdt":     round(pnl, 4) if event == "CLOSED" else None,
            "reason":       reason,
        })
        # Fire-and-forget trade notification (Telegram/email)
        if self._notify:
            trade_data = {
                "event":        event,
                "mode":         self.cfg.mode.value,
                "trade_id":     pos.trade_id,
                "direction":    pos.direction.value,
                "entry_price":  pos.entry_price,
                "exit_price":   price if event == "CLOSED" else None,
                "quantity_btc": pos.quantity_btc,
                "stop_loss":    pos.stop_loss,
                "take_profit":  pos.take_profit,
                "pnl_usdt":     round(pnl, 4) if event == "CLOSED" else None,
                "reason":       reason,
            }
            try:
                await self._notify(event, trade_data)
            except Exception as exc:
                logger.debug("Trade notify error: %s", exc)

    async def _save_portfolio_snapshot(self, price: float = 0.0) -> None:
        price = price or self._current_price
        total = self._paper_balance_usdt + self._paper_balance_btc * price
        snap = PortfolioSnapshot(
            mode=self.cfg.mode.value,
            balance_usdt=round(self._paper_balance_usdt, 4),
            balance_btc=round(self._paper_balance_btc, 8),
            total_value_usdt=round(total, 4),
            btc_price=price,
            open_positions=len(self._positions),
            total_trades=self._total_trades,
            winning_trades=self._winning_trades,
            total_pnl=round(self._total_pnl, 4),
        )
        await save_portfolio_snapshot(snap)

    # ── Public state ──────────────────────────────────────────────────────────

    def get_state(self) -> dict:
        price = self._current_price
        total = self._paper_balance_usdt + self._paper_balance_btc * price
        drawdown = 0.0
        if self._peak_balance > 0:
            drawdown = max(0.0, (self._peak_balance - total) / self._peak_balance * 100)
        win_rate = (
            round(self._winning_trades / self._total_trades * 100, 1)
            if self._total_trades > 0 else 0.0
        )
        avg_hold = (
            round(self._total_hold_seconds / self._total_trades)
            if self._total_trades > 0 else 0
        )
        return {
            "mode":             self.cfg.mode.value,
            "balance_usdt":     round(self._paper_balance_usdt, 2),
            "balance_btc":      round(self._paper_balance_btc, 6),
            "total_value":      round(total, 2),
            "total_pnl":        round(self._total_pnl, 4),
            "total_trades":     self._total_trades,
            "winning_trades":   self._winning_trades,
            "win_rate":         win_rate,
            "open_positions":   len(self._positions),
            "drawdown_pct":     round(drawdown, 2),
            "peak_balance":     round(self._peak_balance, 2),
            "killswitch":       self._killswitch,
            "initial_balance":  self.cfg.initial_balance_usdt,
            "current_streak":   self._current_streak,
            "best_win_streak":  self._best_win_streak,
            "worst_loss_streak": self._worst_loss_streak,
            "avg_hold_seconds": avg_hold,
            "best_trade_pnl":   round(self._best_trade_pnl, 4),
            "worst_trade_pnl":  round(self._worst_trade_pnl, 4),
        }
