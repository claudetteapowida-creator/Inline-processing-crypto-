"""
BTC Elite Trading Terminal v5.3 — FastAPI + WebSocket + SQLite
==============================================================

NEW in v5.3:
  - Strict BUY/SELL signal logic (all 4 conditions must be met)
  - SQLite database (via SQLModel + aiosqlite) for signal persistence
  - GET /signals/history — returns last 50 signals from DB
  - GET /btc/signal — inline processing endpoint (fetch price + compute + return)
  - POST /api/interval — runtime interval switching (unchanged)
  - GET /api/snapshot — current live state
  - GET /health — server health check

Run:
    python main.py

Then open:  http://127.0.0.1:8000
"""

from __future__ import annotations

import asyncio
import json
import time
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse

from core.data_feed import DataFeed
from db.database import (
    init_db,
    get_signal_history,
    signal_record_to_dict,
)
from services.notifier import Notifier
from utils.config import settings
from utils.logger import get_logger

# ── Trader bot ────────────────────────────────────────────────────────────────
from trader import (
    TraderEngine, TraderConfig, TradingMode,
    init_trader_db,
    get_trade_history, trade_to_dict,
    get_portfolio_history,
)

logger = get_logger(__name__)


# ── Broadcast manager ─────────────────────────────────────────────────────────
class BroadcastManager:
    """
    Fan-out WebSocket broadcaster.
    All access is from a single asyncio thread — no locking required.
    """

    def __init__(self) -> None:
        self._clients: set[WebSocket] = set()

    async def connect(self, ws: WebSocket) -> None:
        await ws.accept()
        self._clients.add(ws)
        logger.info("Client connected  (+1 = %d total)", len(self._clients))

    def disconnect(self, ws: WebSocket) -> None:
        self._clients.discard(ws)
        logger.info("Client disconnected (-1 = %d total)", len(self._clients))

    async def broadcast(self, message: dict) -> None:
        if not self._clients:
            return
        raw = json.dumps(message, default=str)
        dead: set[WebSocket] = set()
        for client in self._clients.copy():
            try:
                await client.send_text(raw)
            except Exception:
                dead.add(client)
        for d in dead:
            self._clients.discard(d)

    async def ping_all(self) -> None:
        """Lightweight ping to keep backgrounded browser tabs connected."""
        if not self._clients:
            return
        ping_msg = json.dumps({"type": "ping", "ts": int(time.time() * 1000)})
        dead: set[WebSocket] = set()
        for client in self._clients.copy():
            try:
                await client.send_text(ping_msg)
            except Exception:
                dead.add(client)
        for d in dead:
            self._clients.discard(d)

    @property
    def count(self) -> int:
        return len(self._clients)


# ── Global singletons ─────────────────────────────────────────────────────────
broadcast_mgr: BroadcastManager = BroadcastManager()
_data_feed: DataFeed | None = None
_notifier: Notifier | None = None
_trader_paper: TraderEngine | None = None
_trader_live: TraderEngine | None = None


async def _keep_alive_loop() -> None:
    """Ping all browser clients every 15 s to prevent silent WS drops."""
    while True:
        try:
            await asyncio.sleep(15)
            await broadcast_mgr.ping_all()
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.debug("Keep-alive error: %s", exc)


# ── Lifespan ──────────────────────────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    global _data_feed, _notifier, _trader_paper, _trader_live

    logger.info("═══════════════════════════════════════════")
    logger.info("  Inline Processing Crypto Api v5.3")
    logger.info("  http://%s:%d", settings.host, settings.port)
    logger.info("═══════════════════════════════════════════")

    # ── Init database ─────────────────────────────────────────────────────────
    await init_db()
    await init_trader_db()

    # ── Start notifier first (traders need its notify_fn) ─────────────────────
    _notifier = Notifier()
    await _notifier.start()

    # ── Start trader bots ─────────────────────────────────────────────────────
    paper_cfg = TraderConfig(
        mode=TradingMode.PAPER,
        initial_balance_usdt=float(settings.paper_balance),
        max_position_pct=settings.paper_max_position_pct,
        max_open_trades=settings.paper_max_open_trades,
        confidence_threshold=settings.paper_confidence_threshold,
        trailing_stop=settings.paper_trailing_stop,
        trail_activate_pct=settings.paper_trail_activate_pct,
        trail_distance_pct=settings.paper_trail_distance_pct,
        daily_loss_limit_pct=settings.paper_daily_loss_limit_pct,
        max_drawdown_pct=settings.paper_max_drawdown_pct,
    )
    _trader_paper = TraderEngine(
        paper_cfg,
        broadcast_fn=broadcast_mgr.broadcast,
        notify_fn=_notifier.notify_trade,
    )
    await _trader_paper.start()

    # Live trader — only starts if LIVE_TRADING_ENABLED=true AND API keys configured in .env
    if settings.live_trading_enabled and settings.binance_api_key and settings.binance_api_secret:
        live_cfg = TraderConfig(
            mode=TradingMode.LIVE,
            max_position_pct=settings.live_max_position_pct,
            max_open_trades=1,
            confidence_threshold=settings.live_confidence_threshold,
            trailing_stop=settings.paper_trailing_stop,
            trail_activate_pct=settings.paper_trail_activate_pct,
            trail_distance_pct=settings.paper_trail_distance_pct,
            daily_loss_limit_pct=settings.paper_daily_loss_limit_pct,
            max_drawdown_pct=settings.paper_max_drawdown_pct,
            binance_api_key=settings.binance_api_key,
            binance_api_secret=settings.binance_api_secret,
            dry_run_live=settings.live_dry_run,
        )
        _trader_live = TraderEngine(
            live_cfg,
            broadcast_fn=broadcast_mgr.broadcast,
            notify_fn=_notifier.notify_trade,
        )
        await _trader_live.start()
        logger.info("Live trader started (dry_run=%s)", live_cfg.dry_run_live)
    elif settings.live_trading_enabled:
        logger.warning("LIVE_TRADING_ENABLED=true but BINANCE_API_KEY/SECRET missing — live trader not started.")
    else:
        logger.info("Live trader not started — set LIVE_TRADING_ENABLED=true in .env to enable.")

    async def _broadcast_with_notify(message: dict) -> None:
        await broadcast_mgr.broadcast(message)

        if message.get("type") == "signal" and _notifier is not None:
            try:
                from core.strategy import TradingSignal, SignalType
                from core.risk_manager import RiskMetrics

                risk_d = message.get("risk", {})
                signal = TradingSignal(
                    signal_type  = SignalType(message["signal_type"]),
                    price        = message["price"],
                    rsi_value    = message["rsi"],
                    macd_hist    = message["macd_hist"],
                    ema9         = message["ema9"],
                    ema21        = message["ema21"],
                    vol_spike    = message.get("vol_spike", False),
                    confidence   = message["confidence"],
                    reason       = message["reason"],
                    timestamp    = message["timestamp"],
                    candle_index = message.get("candle_index", 0),
                )
                risk = RiskMetrics(
                    entry_price     = risk_d.get("entry_price", message["price"]),
                    stop_loss       = risk_d.get("stop_loss", 0.0),
                    take_profit     = risk_d.get("take_profit", 0.0),
                    stop_loss_pct   = risk_d.get("stop_loss_pct", 0.0),
                    take_profit_pct = risk_d.get("take_profit_pct", 0.0),
                    risk_reward     = risk_d.get("risk_reward", 0.0),
                    atr             = risk_d.get("atr"),
                    atr_pct         = risk_d.get("atr_pct"),
                )
                await _notifier.notify_signal(signal, risk)
            except Exception as exc:
                logger.debug("Notifier signal reconstruction error: %s", exc)

        # ── Route signal to trader bots ───────────────────────────────────────
        if message.get("type") == "signal":
            try:
                if _trader_paper is not None:
                    await _trader_paper.on_signal(message)
                if _trader_live is not None:
                    await _trader_live.on_signal(message)
            except Exception as exc:
                logger.debug("Trader signal routing error: %s", exc)

        # ── Route price ticks to trader bots ─────────────────────────────────
        if message.get("type") in ("tick", "price_update", "kline", "live_candle"):
            price = float(message.get("price", 0))
            if price > 0:
                try:
                    if _trader_paper is not None:
                        await _trader_paper.on_price(price)
                    if _trader_live is not None:
                        await _trader_live.on_price(price)
                except Exception as exc:
                    logger.debug("Trader price tick error: %s", exc)

    _data_feed = DataFeed(broadcast_fn=_broadcast_with_notify)
    feed_task      = asyncio.create_task(_data_feed.run(),      name="data_feed")
    keepalive_task = asyncio.create_task(_keep_alive_loop(),    name="keep_alive")

    yield  # ← server is running

    logger.info("Shutting down…")
    keepalive_task.cancel()
    feed_task.cancel()
    for task in (keepalive_task, feed_task):
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=5.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass

    if _trader_paper:
        await _trader_paper.stop()
    if _trader_live:
        await _trader_live.stop()
    await _notifier.stop()
    logger.info("═══ Inline Processing Crypto Api — Shutdown complete ═══")


# ── FastAPI application ───────────────────────────────────────────────────────
app = FastAPI(
    title="Inline Processing Crypto Api",
    version="5.3",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url=None,
)


# ── Dashboard ─────────────────────────────────────────────────────────────────
@app.get("/", response_class=HTMLResponse)
async def dashboard() -> HTMLResponse:
    html_path = Path(__file__).parent / "ui" / "dashboard.html"
    try:
        content = html_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        content = "<h1>Dashboard not found — check ui/dashboard.html</h1>"
    return HTMLResponse(content=content)


# ── WebSocket ─────────────────────────────────────────────────────────────────
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    await broadcast_mgr.connect(websocket)

    # Send full snapshot to newly connected client
    if _data_feed is not None:
        try:
            snapshot = _data_feed.get_snapshot()
            if snapshot:
                await websocket.send_text(json.dumps(snapshot, default=str))
        except Exception as exc:
            logger.debug("Snapshot send error: %s", exc)

    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        broadcast_mgr.disconnect(websocket)
    except Exception:
        broadcast_mgr.disconnect(websocket)


# ── NEW: Inline processing endpoint ──────────────────────────────────────────
@app.get("/btc/signal")
async def btc_signal_inline() -> dict:
    """
    Inline Processing Crypto API.

    On every request:
      1. Fetches current BTC price from Binance.
      2. Computes real 24h average (VWAP from Binance 24h ticker).
      3. Returns BUY / SELL / SCANNING based on:
           BUY:  EMA9>EMA21 AND price>EMA9 AND RSI>=50 AND MACD>0 AND VOL_SPIKE
           SELL: EMA9<EMA21 AND price<EMA9 AND RSI<=50 AND MACD<0 AND VOL_SPIKE
           else: SCANNING

    This is a stateless REST endpoint — it reads from the live DataFeed state.
    For real-time streaming, connect to the WebSocket at /ws.
    """
    if _data_feed is None:
        return JSONResponse(status_code=503, content={"error": "Data feed not ready"})

    snapshot = _data_feed.get_snapshot()
    inds = snapshot.get("indicators", {})
    price = snapshot.get("price", 0.0)

    if not inds or price == 0.0:
        return {
            "signal_type":    "SCANNING",
            "reason":         "Waiting for live data — please retry in a few seconds.",
            "current_price":  price,
            "avg_price_24h":  snapshot.get("avg_price_24h", 0.0),
            "vol_24h_btc":    snapshot.get("volume_btc_24h", 0.0),
            "high_24h":       snapshot.get("high_24h", 0.0),
            "low_24h":        snapshot.get("low_24h", 0.0),
            "ema9":           None,
            "ema21":          None,
            "rsi":            None,
            "macd_hist":      None,
            "vol_spike":      None,
            "confidence":     0,
            "entry_price":    None,
            "stop_loss":      None,
            "take_profit":    None,
            "rr_ratio":       None,
            "atr":            None,
        }

    ema9      = inds.get("ema9", 0.0)
    ema21     = inds.get("ema21", 0.0)
    rsi       = inds.get("rsi", 50.0)
    macd_hist = inds.get("macd_hist", 0.0)
    vol_spike = inds.get("vol_spike", False)
    atr       = inds.get("atr")

    # ── Apply strict BUY/SELL logic inline ───────────────────────────────────
    buy_c1 = (ema9 > ema21) and (price > ema9)
    buy_c2 = rsi >= 50
    buy_c3 = macd_hist > 0
    buy_c4 = vol_spike

    sell_c1 = (ema9 < ema21) and (price < ema9)
    sell_c2 = rsi <= 50
    sell_c3 = macd_hist < 0
    sell_c4 = vol_spike

    all_buy  = buy_c1  and buy_c2  and buy_c3  and buy_c4
    all_sell = sell_c1 and sell_c2 and sell_c3 and sell_c4

    if all_buy:
        signal_type = "BUY"
        confidence  = min(100, 25 + (rsi - 50) * 0.6 + abs(macd_hist) * 20 + 25)
        reason      = f"EMA9>{ema21:.0f} | Price>{ema9:.0f} | RSI={rsi:.1f} | MACD_HIST=+{macd_hist:.4f} | VOL_SPIKE"
        # Risk metrics for BUY
        sl_pct = 0.02
        tp_pct = 0.04
        if atr:
            atr_ratio = atr / price
            if atr_ratio > sl_pct:
                sl_pct = min(atr_ratio * 1.2, sl_pct * 2)
                tp_pct = sl_pct * 2
        entry_price  = price
        stop_loss    = round(price * (1 - sl_pct), 2)
        take_profit  = round(price * (1 + tp_pct), 2)
        rr_ratio     = round(tp_pct / sl_pct, 2)
    elif all_sell:
        signal_type = "SELL"
        confidence  = min(100, 25 + (50 - rsi) * 0.6 + abs(macd_hist) * 20 + 25)
        reason      = f"EMA9<{ema21:.0f} | Price<{ema9:.0f} | RSI={rsi:.1f} | MACD_HIST={macd_hist:.4f} | VOL_SPIKE"
        sl_pct = 0.02
        tp_pct = 0.04
        if atr:
            atr_ratio = atr / price
            if atr_ratio > sl_pct:
                sl_pct = min(atr_ratio * 1.2, sl_pct * 2)
                tp_pct = sl_pct * 2
        entry_price  = price
        stop_loss    = round(price * (1 + sl_pct), 2)
        take_profit  = round(price * (1 - tp_pct), 2)
        rr_ratio     = round(tp_pct / sl_pct, 2)
    else:
        signal_type  = "SCANNING"
        confidence   = 0
        reason       = "Conditions not met — monitoring indicators"
        entry_price  = price
        stop_loss    = None
        take_profit  = None
        rr_ratio     = None
        # Condition breakdown for debugging
        pending_conditions = []
        if not buy_c1 and not sell_c1:
            pending_conditions.append(f"EMA_CROSS: ema9={ema9:.0f} ema21={ema21:.0f}")
        if not buy_c2 and not sell_c2:
            pending_conditions.append(f"RSI={rsi:.1f} (need ≥50 for BUY or ≤50 for SELL)")
        if not buy_c3 and not sell_c3:
            pending_conditions.append(f"MACD_HIST={macd_hist:.4f} (need >0 BUY or <0 SELL)")
        if not buy_c4:
            pending_conditions.append("VOL_SPIKE=NO (need volume confirmation)")
        if pending_conditions:
            reason += " | " + " | ".join(pending_conditions)

    return {
        "signal_type":    signal_type,
        "reason":         reason,
        "confidence":     round(confidence, 1) if signal_type != "SCANNING" else 0,
        "current_price":  price,
        "avg_price_24h":  snapshot.get("avg_price_24h", 0.0),
        "vol_24h_btc":    snapshot.get("volume_btc_24h", 0.0),
        "high_24h":       snapshot.get("high_24h", 0.0),
        "low_24h":        snapshot.get("low_24h", 0.0),
        "ema9":           round(ema9, 2),
        "ema21":          round(ema21, 2),
        "rsi":            round(rsi, 2),
        "macd_hist":      round(macd_hist, 6),
        "vol_spike":      vol_spike,
        "entry_price":    entry_price,
        "stop_loss":      stop_loss,
        "take_profit":    take_profit,
        "rr_ratio":       rr_ratio,
        "atr":            round(atr, 2) if atr else None,
        "conditions": {
            "buy": {
                "ema_trend_and_price": buy_c1,
                "rsi_gte_50":         buy_c2,
                "macd_hist_positive": buy_c3,
                "vol_spike":          buy_c4,
            },
            "sell": {
                "ema_trend_and_price": sell_c1,
                "rsi_lte_50":         sell_c2,
                "macd_hist_negative": sell_c3,
                "vol_spike":          sell_c4,
            },
        },
    }


# ── NEW: Signal history endpoint ──────────────────────────────────────────────
@app.get("/signals/history")
async def signals_history(limit: int = 50) -> dict:
    """
    Returns the last `limit` signals (default 50) from the SQLite database.
    Used by the SIGNAL LOG panel in the frontend.
    Ordered newest-first.
    """
    limit = min(max(limit, 1), 200)  # clamp 1–200
    records = await get_signal_history(limit=limit)
    return {
        "count":   len(records),
        "limit":   limit,
        "signals": [signal_record_to_dict(r) for r in records],
    }


# ── Existing endpoints (unchanged) ────────────────────────────────────────────
@app.post("/api/interval")
async def set_interval(body: dict) -> dict:
    """
    Runtime interval switching.
    Body: {"interval": "5m"}
    Valid: 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 6h, 12h, 1d
    """
    valid_intervals = {"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d"}
    interval = str(body.get("interval", "")).strip()

    if interval not in valid_intervals:
        return JSONResponse(
            status_code=400,
            content={"error": f"Invalid interval '{interval}'. Valid: {sorted(valid_intervals)}"},
        )

    if _data_feed is not None:
        try:
            await _data_feed.change_interval(interval)
            logger.info("Interval changed to %s via API", interval)
            return {"status": "ok", "interval": interval}
        except Exception as exc:
            logger.error("Interval change failed: %s", exc)
            return JSONResponse(status_code=500, content={"error": str(exc)})

    return JSONResponse(status_code=503, content={"error": "feed not ready"})


@app.get("/api/snapshot")
async def api_snapshot() -> dict:
    """Return current live state snapshot."""
    if _data_feed is not None:
        return _data_feed.get_snapshot() or {}
    return {"error": "data feed not ready"}


@app.get("/health")
async def health() -> dict:
    return {
        "status":     "ok",
        "version":    "5.3",
        "time":       time.time(),
        "ws_clients": broadcast_mgr.count,
        "feed_ready": _data_feed is not None,
        "interval":   settings.ws_interval,
    }


# ── Trader API endpoints ───────────────────────────────────────────────────────

@app.get("/trader/state")
async def trader_state() -> dict:
    """Current state of both paper and live traders."""
    paper = _trader_paper.get_state() if _trader_paper else {"status": "not_running"}
    live  = _trader_live.get_state()  if _trader_live  else {"status": "not_configured"}
    return {"paper": paper, "live": live}


@app.get("/trader/trades")
async def trader_trades(limit: int = 50, mode: str = "paper") -> dict:
    """Trade history for a given mode (paper / live)."""
    limit = min(max(limit, 1), 500)
    trades = await get_trade_history(limit=limit, mode=mode)
    return {
        "count":  len(trades),
        "mode":   mode,
        "trades": [trade_to_dict(t) for t in trades],
    }


@app.get("/trader/equity")
async def trader_equity(limit: int = 500, mode: str = "paper") -> dict:
    """Equity curve snapshots for chart rendering."""
    snaps = await get_portfolio_history(limit=limit, mode=mode)
    return {
        "mode":   mode,
        "count":  len(snaps),
        "points": [
            {
                "ts":          s.ts,
                "total_value": s.total_value_usdt,
                "balance_usdt": s.balance_usdt,
                "btc_price":   s.btc_price,
                "total_pnl":   s.total_pnl,
                "open_positions": s.open_positions,
            }
            for s in snaps
        ],
    }


@app.post("/trader/config")
async def trader_config(body: dict) -> dict:
    """
    Runtime-update paper trader config.
    Body keys (all optional): confidence_threshold, max_position_pct,
    max_open_trades, trailing_stop, trail_activate_pct, trail_distance_pct
    """
    if _trader_paper is None:
        return JSONResponse(status_code=503, content={"error": "paper trader not running"})

    cfg = _trader_paper.cfg
    for key in (
        "confidence_threshold", "max_position_pct", "max_open_trades",
        "trailing_stop", "trail_activate_pct", "trail_distance_pct",
        "override_sl_pct", "override_tp_pct",
    ):
        if key in body:
            try:
                val = body[key]
                if isinstance(getattr(cfg, key), bool):
                    val = bool(val)
                elif isinstance(getattr(cfg, key), int):
                    val = int(val)
                elif isinstance(getattr(cfg, key), float):
                    val = float(val)
                setattr(cfg, key, val)
            except Exception:
                pass

    return {"status": "ok", "config": {
        "confidence_threshold": cfg.confidence_threshold,
        "max_position_pct":     cfg.max_position_pct,
        "max_open_trades":      cfg.max_open_trades,
        "trailing_stop":        cfg.trailing_stop,
        "trail_activate_pct":   cfg.trail_activate_pct,
        "trail_distance_pct":   cfg.trail_distance_pct,
    }}


@app.get("/trader/config-get")
async def trader_config_get() -> dict:
    """Return current paper trader config for the dashboard Config tab."""
    if _trader_paper is None:
        return JSONResponse(status_code=503, content={"error": "paper trader not running"})
    cfg = _trader_paper.cfg
    return {
        "confidence_threshold": cfg.confidence_threshold,
        "max_position_pct":     cfg.max_position_pct,
        "max_open_trades":      cfg.max_open_trades,
        "trailing_stop":        cfg.trailing_stop,
        "trail_activate_pct":   cfg.trail_activate_pct,
        "trail_distance_pct":   cfg.trail_distance_pct,
        "override_sl_pct":      cfg.override_sl_pct,
        "override_tp_pct":      cfg.override_tp_pct,
        "daily_loss_limit_pct": cfg.daily_loss_limit_pct,
        "max_drawdown_pct":     cfg.max_drawdown_pct,
        "initial_balance_usdt": cfg.initial_balance_usdt,
        "mode":                 cfg.mode.value,
    }


@app.post("/trader/reset")
async def trader_reset(body: dict) -> dict:
    """Reset paper trader balance (for fresh paper-trading session)."""
    global _trader_paper
    if _trader_paper is None:
        return JSONResponse(status_code=503, content={"error": "paper trader not running"})

    new_balance = float(body.get("balance", 1000.0))
    _trader_paper._paper_balance_usdt  = new_balance
    _trader_paper._paper_balance_btc   = 0.0
    _trader_paper._total_pnl           = 0.0
    _trader_paper._total_trades        = 0
    _trader_paper._winning_trades      = 0
    _trader_paper._peak_balance        = new_balance
    _trader_paper._killswitch          = False
    _trader_paper._current_streak      = 0
    _trader_paper._best_win_streak     = 0
    _trader_paper._worst_loss_streak   = 0
    _trader_paper._total_hold_seconds  = 0.0
    _trader_paper._best_trade_pnl      = 0.0
    _trader_paper._worst_trade_pnl     = 0.0
    _trader_paper._positions.clear()
    logger.info("Paper trader reset — new balance $%.2f", new_balance)
    return {"status": "ok", "new_balance": new_balance}


@app.post("/trader/close/{trade_id}")
async def trader_close_position(trade_id: str, body: dict = None) -> dict:
    """
    Manually close an open position by trade_id.
    Works on paper trader only (live positions require exchange cancel logic).
    Body: optional {"mode": "paper"}
    """
    trader = _trader_paper
    mode   = (body or {}).get("mode", "paper")
    if mode == "live":
        trader = _trader_live

    if trader is None:
        return JSONResponse(status_code=503, content={"error": f"{mode} trader not running"})

    pos = trader._positions.get(trade_id)
    if pos is None:
        return JSONResponse(status_code=404, content={"error": f"Position {trade_id!r} not found"})

    price = trader._current_price
    if price <= 0:
        return JSONResponse(status_code=503, content={"error": "No live price available yet"})

    await trader._close_position(pos, price, reason="MANUAL_CLOSE")
    trader._positions.pop(trade_id, None)
    logger.info("Manual close: %s @ $%.2f", trade_id, price)
    return {"status": "ok", "trade_id": trade_id, "closed_at": round(price, 2)}


@app.post("/trader/killswitch/reset")
async def trader_killswitch_reset() -> dict:
    """Re-enable trading after a killswitch trigger (use with caution)."""
    if _trader_paper is None:
        return JSONResponse(status_code=503, content={"error": "paper trader not running"})
    _trader_paper._killswitch = False
    logger.warning("Paper trader killswitch manually reset by user.")
    return {"status": "ok", "killswitch": False}


# ── Entry point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host=settings.host,
        port=settings.port,
        log_level="warning",
        ws_ping_interval=20,
        ws_ping_timeout=10,
        reload=False,
        workers=1,  # MUST be 1 — asyncio state is not process-safe
    )
