"""
services/notifier.py — Notification dispatcher (Telegram + Gmail) v5.0

FIXES vs v4:
  - smtplib.sendmail() was called directly in async context (BLOCKING BUG).
    Now runs in ThreadPoolExecutor via loop.run_in_executor().
  - Cooldown checked before spawning task.
  - Email built with proper UTF-8 encoding.
  - Telegram payload uses safe escaping to avoid MarkdownV2 parse errors.
"""

from __future__ import annotations

import asyncio
import smtplib
import ssl
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Optional

import aiohttp

from core.risk_manager import RiskMetrics
from core.strategy import TradingSignal
from utils.config import settings
from utils.logger import get_logger

logger = get_logger(__name__)

COOLDOWN_SECONDS = 1800
GMAIL_SMTP_HOST  = "smtp.gmail.com"
GMAIL_SMTP_PORT  = 465


class Notifier:
    def __init__(self) -> None:
        self._session: Optional[aiohttp.ClientSession] = None
        self._last_sent: dict[str, float] = {"BUY": 0.0, "SELL": 0.0}
        self._executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="notifier")

        if settings.telegram_enabled:
            logger.info("Telegram notifications enabled → %s", settings.telegram_chat_id)
        if settings.email_enabled:
            logger.info("Email notifications enabled → %s", settings.gmail_recipient)
        if not (settings.telegram_enabled or settings.email_enabled):
            logger.info("Notifications disabled (no credentials configured).")

    async def start(self) -> None:
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=15.0, connect=5.0),
            headers={"User-Agent": "BTCEliteBot/5.0"},
        )

    async def stop(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._executor.shutdown(wait=False)

    async def notify_trade(self, event: str, trade_data: dict) -> None:
        """
        Send a notification when a trade is opened or closed.
        event: 'OPENED' | 'CLOSED'
        trade_data: dict from _broadcast_trade_event
        Cooldown: 60s per event type to avoid spam on fast markets.
        """
        if not (settings.telegram_enabled or settings.email_enabled):
            return
        key = f"trade_{event}"
        now = time.time()
        if now - self._last_sent.get(key, 0.0) < 60:
            return
        self._last_sent[key] = now
        asyncio.create_task(
            self._dispatch_trade(event, trade_data),
            name=f"notify_trade_{event}",
        )

    async def _dispatch_trade(self, event: str, data: dict) -> None:
        tasks = []
        if settings.telegram_enabled:
            tasks.append(self._send_telegram_trade(event, data))
        if settings.email_enabled:
            tasks.append(self._send_email_trade(event, data))
        if tasks:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for r in results:
                if isinstance(r, Exception):
                    logger.error("Trade notification error: %s", r)

    async def _send_telegram_trade(self, event: str, data: dict) -> None:
        if not self._session:
            return
        direction = data.get("direction", "")
        mode      = data.get("mode", "paper").upper()
        tid       = data.get("trade_id", "")
        entry     = data.get("entry_price", 0)
        qty       = data.get("quantity_btc", 0)
        sl        = data.get("stop_loss", 0)
        tp        = data.get("take_profit", 0)
        pnl       = data.get("pnl_usdt")
        reason    = data.get("reason", "")
        exit_px   = data.get("exit_price")

        dir_emoji = "📈" if direction == "LONG" else "📉"

        if event == "OPENED":
            text = (
                f"{dir_emoji} TRADE OPENED [{mode}]\n"
                f"ID: {tid}\n"
                f"Direction: {direction}\n"
                f"Entry: ${entry:,.2f}\n"
                f"Qty: {qty:.6f} BTC\n"
                f"Stop Loss: ${sl:,.2f}\n"
                f"Take Profit: ${tp:,.2f}"
            )
        else:
            pnl_str = f"{'+' if pnl and pnl >= 0 else ''}${pnl:,.4f}" if pnl is not None else "N/A"
            result_emoji = "✅" if pnl and pnl > 0 else "❌"
            text = (
                f"{result_emoji} TRADE CLOSED [{mode}]\n"
                f"ID: {tid}\n"
                f"Direction: {direction}\n"
                f"Entry: ${entry:,.2f} → Exit: ${exit_px:,.2f}\n"
                f"P&L: {pnl_str}\n"
                f"Reason: {reason}"
            )

        payload = {"chat_id": settings.telegram_chat_id, "text": text[:4000]}
        try:
            async with self._session.post(settings.telegram_api_url, json=payload) as resp:
                if resp.status != 200:
                    body = await resp.text()
                    logger.warning("Telegram trade notify HTTP %d: %s", resp.status, body[:200])
                else:
                    logger.info("Telegram trade notify sent (%s %s).", event, tid)
        except aiohttp.ClientError as exc:
            logger.error("Telegram trade notify error: %s", exc)

    async def _send_email_trade(self, event: str, data: dict) -> None:
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(self._executor, self._send_email_trade_sync, event, data)

    def _send_email_trade_sync(self, event: str, data: dict) -> None:
        direction = data.get("direction", "")
        mode      = data.get("mode", "paper").upper()
        tid       = data.get("trade_id", "")
        entry     = data.get("entry_price", 0)
        qty       = data.get("quantity_btc", 0)
        sl        = data.get("stop_loss", 0)
        tp        = data.get("take_profit", 0)
        pnl       = data.get("pnl_usdt")
        reason    = data.get("reason", "")
        exit_px   = data.get("exit_price")
        ts        = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

        color = "#00e5a0" if (pnl is None or pnl >= 0) else "#ff2d55"
        subject = f"BTC Elite — Trade {event} [{mode}] {direction} @ ${entry:,.2f}"

        rows = f"""
        <tr><td>ID</td><td>{tid}</td></tr>
        <tr><td>Mode</td><td>{mode}</td></tr>
        <tr><td>Direction</td><td>{direction}</td></tr>
        <tr><td>Entry</td><td>${entry:,.2f}</td></tr>
        <tr><td>Qty</td><td>{qty:.6f} BTC</td></tr>
        """
        if event == "OPENED":
            rows += f"""
            <tr><td>Stop Loss</td><td>${sl:,.2f}</td></tr>
            <tr><td>Take Profit</td><td>${tp:,.2f}</td></tr>
            """
        else:
            pnl_str = f"{'+' if pnl and pnl >= 0 else ''}${pnl:.4f}" if pnl is not None else "N/A"
            rows += f"""
            <tr><td>Exit Price</td><td>${exit_px:,.2f if exit_px else 0}</td></tr>
            <tr><td>P&L</td><td style="color:{color}">{pnl_str}</td></tr>
            <tr><td>Reason</td><td>{reason}</td></tr>
            """

        html = f"""<html><body style="font-family:monospace;background:#0a0e1a;color:#c5d0e6;padding:24px">
<h2 style="color:{color}">{'📈' if direction=='LONG' else '📉'} Trade {event} — BTC/USDT</h2>
<table style="border-collapse:collapse">{rows}</table>
<p style="color:#2a4060;font-size:11px;margin-top:24px">BTC Elite v5.3 — {ts}<br>Not financial advice.</p>
</body></html>"""

        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"]    = settings.gmail_sender
        msg["To"]      = settings.gmail_recipient
        msg.attach(MIMEText(html, "html", "utf-8"))

        try:
            ctx = ssl.create_default_context()
            with smtplib.SMTP_SSL(GMAIL_SMTP_HOST, GMAIL_SMTP_PORT, context=ctx) as server:
                server.login(settings.gmail_sender, settings.gmail_app_password)
                server.sendmail(settings.gmail_sender, settings.gmail_recipient, msg.as_string())
            logger.info("Email trade notify sent (%s %s).", event, tid)
        except Exception as exc:
            logger.error("Email trade notify error: %s", exc)

    async def notify_signal(self, signal: TradingSignal, risk: RiskMetrics) -> None:
        direction = signal.signal_type.value
        now = time.time()
        if now - self._last_sent.get(direction, 0.0) < COOLDOWN_SECONDS:
            return
        self._last_sent[direction] = now
        asyncio.create_task(
            self._dispatch(signal, risk),
            name=f"notify_{direction}",
        )

    async def _dispatch(self, signal: TradingSignal, risk: RiskMetrics) -> None:
        tasks = []
        if settings.telegram_enabled:
            tasks.append(self._send_telegram(signal, risk))
        if settings.email_enabled:
            tasks.append(self._send_email(signal, risk))
        if tasks:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for r in results:
                if isinstance(r, Exception):
                    logger.error("Notification error: %s", r)

    async def _send_telegram(self, signal: TradingSignal, risk: RiskMetrics) -> None:
        if not self._session:
            return
        direction = signal.signal_type.value
        emoji = "BUY" if direction == "BUY" else "SELL"
        ts = datetime.fromtimestamp(signal.timestamp, tz=timezone.utc).strftime("%H:%M:%S UTC")

        # Plain text (no MarkdownV2 to avoid escape issues)
        text = (
            f"{'🟢' if direction == 'BUY' else '🔴'} {emoji} SIGNAL — BTC/USDT\n"
            f"Price: ${signal.price:,.2f}\n"
            f"RSI: {signal.rsi_value:.1f} | MACD: {signal.macd_hist:+.4f}\n"
            f"EMA9/21: {signal.ema9:,.0f} / {signal.ema21:,.0f}\n"
            f"Confidence: {signal.confidence:.0f}%\n"
            f"Stop Loss: ${risk.stop_loss:,.2f} (-{risk.stop_loss_pct}%)\n"
            f"Take Profit: ${risk.take_profit:,.2f} (+{risk.take_profit_pct}%)\n"
            f"R:R = 1:{risk.risk_reward:.2f}\n"
            f"{signal.reason}\n"
            f"{ts}"
        )
        payload = {
            "chat_id": settings.telegram_chat_id,
            "text": text[:4000],
        }
        try:
            async with self._session.post(settings.telegram_api_url, json=payload) as resp:
                if resp.status == 200:
                    logger.info("Telegram sent (%s).", direction)
                else:
                    body = await resp.text()
                    logger.warning("Telegram HTTP %d: %s", resp.status, body[:200])
        except aiohttp.ClientError as exc:
            logger.error("Telegram error: %s", exc)

    async def _send_email(self, signal: TradingSignal, risk: RiskMetrics) -> None:
        """FIX: Run blocking smtplib in executor to avoid freezing event loop."""
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(self._executor, self._send_email_sync, signal, risk)

    def _send_email_sync(self, signal: TradingSignal, risk: RiskMetrics) -> None:
        direction = signal.signal_type.value
        ts = datetime.fromtimestamp(signal.timestamp, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        color = "#00e5a0" if direction == "BUY" else "#ff2d55"

        subject = f"BTC Elite — {direction} @ ${signal.price:,.2f}"
        html = f"""<html><body style="font-family:monospace;background:#0a0e1a;color:#c5d0e6;padding:24px">
<h2 style="color:{color}">{'🟢 BUY' if direction == 'BUY' else '🔴 SELL'} — BTC/USDT</h2>
<table style="border-collapse:collapse">
<tr><td style="color:#4a6882;padding:3px 12px 3px 0">Price</td><td style="color:#e8f4ff;font-weight:bold">${signal.price:,.2f}</td></tr>
<tr><td style="color:#4a6882;padding:3px 12px 3px 0">RSI</td><td>{signal.rsi_value:.1f}</td></tr>
<tr><td style="color:#4a6882;padding:3px 12px 3px 0">MACD Hist</td><td>{signal.macd_hist:+.4f}</td></tr>
<tr><td style="color:#4a6882;padding:3px 12px 3px 0">EMA 9 / 21</td><td>{signal.ema9:,.0f} / {signal.ema21:,.0f}</td></tr>
<tr><td style="color:#4a6882;padding:3px 12px 3px 0">Confidence</td><td>{signal.confidence:.0f}%</td></tr>
<tr><td style="color:#ff2d55;padding:3px 12px 3px 0">Stop Loss</td><td>${risk.stop_loss:,.2f} (-{risk.stop_loss_pct}%)</td></tr>
<tr><td style="color:#00e5a0;padding:3px 12px 3px 0">Take Profit</td><td>${risk.take_profit:,.2f} (+{risk.take_profit_pct}%)</td></tr>
<tr><td style="color:#4a6882;padding:3px 12px 3px 0">R:R Ratio</td><td>1 : {risk.risk_reward:.2f}</td></tr>
<tr><td style="color:#4a6882;padding:3px 12px 3px 0">Reason</td><td>{signal.reason}</td></tr>
<tr><td style="color:#4a6882;padding:3px 12px 3px 0">Time</td><td>{ts}</td></tr>
</table>
<p style="color:#2a4060;font-size:11px;margin-top:24px">BTC Elite v5 — Not financial advice.</p>
</body></html>"""

        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"]    = settings.gmail_sender
        msg["To"]      = settings.gmail_recipient
        msg.attach(MIMEText(html, "html", "utf-8"))

        ctx = ssl.create_default_context()
        with smtplib.SMTP_SSL(GMAIL_SMTP_HOST, GMAIL_SMTP_PORT, context=ctx) as server:
            server.login(settings.gmail_sender, settings.gmail_app_password)
            server.sendmail(settings.gmail_sender, settings.gmail_recipient, msg.as_string())
        logger.info("Email sent (%s) → %s", direction, settings.gmail_recipient)
