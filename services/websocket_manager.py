"""
services/websocket_manager.py — Binance WebSocket manager (v5.1)

FIXES vs v5.0:
  - REMOVED close_timeout=5 from websockets.connect() calls (BUG #4).
    The close_timeout parameter was removed in websockets 14.0.
    Passing it caused TypeError on every connection attempt, preventing
    all WebSocket data from ever flowing.
  - Added dynamic interval support via restart() for UI interval switching
  - Exponential backoff delay reset on successful connect

Compatible with: websockets >= 12.0 (tested with 16.0)
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Awaitable, Callable, Optional

import websockets
from websockets.exceptions import ConnectionClosed, WebSocketException

from utils.config import settings
from utils.logger import get_logger

logger = get_logger(__name__)

KlineCallback = Callable[[dict], Awaitable[None]]
TradeCallback = Callable[[float, float], Awaitable[None]]
StatusCallback = Callable[[bool, str], Awaitable[None]]


class WebSocketManager:
    def __init__(
        self,
        on_kline: KlineCallback,
        on_trade: TradeCallback,
        on_status: StatusCallback,
    ) -> None:
        self._on_kline = on_kline
        self._on_trade = on_trade
        self._on_status = on_status
        self._running = False
        self._kline_connected = False
        self._trade_connected = False
        self._kline_delay = settings.ws_reconnect_delay
        self._trade_delay = settings.ws_reconnect_delay
        self._kline_msgs = 0
        self._trade_msgs = 0
        self._interval = settings.ws_interval
        self._symbol = settings.ws_symbol

    async def start(self) -> None:
        self._running = True
        logger.info(
            "WebSocketManager starting — %s %s",
            self._symbol.upper(),
            self._interval,
        )
        await asyncio.gather(
            self._run_kline_stream(),
            self._run_trade_stream(),
            return_exceptions=True,
        )

    def stop(self) -> None:
        self._running = False

    def set_interval(self, interval: str) -> None:
        """Update the interval for the next reconnect cycle."""
        self._interval = interval
        self._kline_connected = False  # triggers reconnect

    @property
    def is_kline_connected(self) -> bool:
        return self._kline_connected

    @property
    def is_trade_connected(self) -> bool:
        return self._trade_connected

    def _kline_url(self) -> str:
        return (
            f"wss://stream.binance.com:9443/ws/"
            f"{self._symbol}@kline_{self._interval}"
        )

    def _trade_url(self) -> str:
        return f"wss://stream.binance.com:9443/ws/{self._symbol}@aggTrade"

    async def _run_kline_stream(self) -> None:
        while self._running:
            url = self._kline_url()
            try:
                # FIX #4: close_timeout removed — not available in websockets >= 14.0
                async with websockets.connect(
                    url,
                    ping_interval=settings.ws_ping_interval,
                    ping_timeout=settings.ws_ping_timeout,
                    max_size=1_048_576,
                ) as ws:
                    self._kline_connected = True
                    self._kline_delay = settings.ws_reconnect_delay  # reset backoff
                    logger.info("Kline WS connected ✓ (%s)", self._interval)
                    await self._safe_status(True, "WebSocket Live ✓")

                    async for raw_msg in ws:
                        if not self._running:
                            break
                        # If interval changed, disconnect to reconnect with new URL
                        if self._kline_url() != url:
                            logger.info("Interval changed — reconnecting kline stream.")
                            break
                        try:
                            data = json.loads(raw_msg)
                            kline = data.get("k")
                            if kline is None:
                                continue
                            parsed = self._parse_kline(kline)
                            if parsed:
                                self._kline_msgs += 1
                                await self._on_kline(parsed)
                        except (json.JSONDecodeError, KeyError, ValueError) as exc:
                            logger.debug("Kline parse error: %s", exc)
                        except Exception as exc:
                            logger.error("Kline callback error: %s", exc, exc_info=True)

            except asyncio.CancelledError:
                break
            except (ConnectionClosed, WebSocketException, OSError) as exc:
                logger.warning("Kline WS disconnected: %s", exc)
            except Exception as exc:
                logger.error("Kline unexpected error: %s", exc, exc_info=True)
            finally:
                self._kline_connected = False
                await self._safe_status(False, "WebSocket reconnecting…")

            if self._running:
                logger.info("Kline reconnecting in %.1fs…", self._kline_delay)
                await asyncio.sleep(self._kline_delay)
                self._kline_delay = min(
                    self._kline_delay * 2, settings.ws_max_reconnect_delay
                )

    async def _run_trade_stream(self) -> None:
        while self._running:
            url = self._trade_url()
            try:
                # FIX #4: close_timeout removed — not available in websockets >= 14.0
                async with websockets.connect(
                    url,
                    ping_interval=settings.ws_ping_interval,
                    ping_timeout=settings.ws_ping_timeout,
                    max_size=65_536,
                ) as ws:
                    self._trade_connected = True
                    self._trade_delay = settings.ws_reconnect_delay  # reset backoff
                    logger.info("Trade WS connected ✓")

                    async for raw_msg in ws:
                        if not self._running:
                            break
                        try:
                            data = json.loads(raw_msg)
                            price = float(data["p"])
                            qty = float(data["q"])
                            self._trade_msgs += 1
                            await self._on_trade(price, qty)
                        except (json.JSONDecodeError, KeyError, ValueError) as exc:
                            logger.debug("Trade parse error: %s", exc)
                        except Exception as exc:
                            logger.error("Trade callback error: %s", exc, exc_info=True)

            except asyncio.CancelledError:
                break
            except (ConnectionClosed, WebSocketException, OSError) as exc:
                logger.warning("Trade WS disconnected: %s", exc)
            except Exception as exc:
                logger.error("Trade unexpected error: %s", exc, exc_info=True)
            finally:
                self._trade_connected = False

            if self._running:
                logger.info("Trade reconnecting in %.1fs…", self._trade_delay)
                await asyncio.sleep(self._trade_delay)
                self._trade_delay = min(
                    self._trade_delay * 2, settings.ws_max_reconnect_delay
                )

    async def _safe_status(self, connected: bool, message: str) -> None:
        try:
            await self._on_status(connected, message)
        except Exception as exc:
            logger.debug("Status callback error: %s", exc)

    @staticmethod
    def _parse_kline(k: dict) -> Optional[dict]:
        try:
            return {
                "timestamp_ms": int(k["t"]),
                "open":   float(k["o"]),
                "high":   float(k["h"]),
                "low":    float(k["l"]),
                "close":  float(k["c"]),
                "volume": float(k["v"]),
                "is_closed": bool(k["x"]),
            }
        except (KeyError, ValueError, TypeError):
            return None
