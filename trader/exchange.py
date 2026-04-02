"""
trader/exchange.py — Binance REST API client for order execution

Supports:
  - Market orders (BUY / SELL)
  - Account balance queries
  - Order status checks
  - Dry-run mode (logs but doesn't submit)

Requires: BINANCE_API_KEY + BINANCE_API_SECRET in .env for live mode
"""

from __future__ import annotations

import hashlib
import hmac
import time
from typing import Optional
from urllib.parse import urlencode

import aiohttp

from utils.logger import get_logger

logger = get_logger(__name__)

BINANCE_BASE = "https://api.binance.com"


class ExchangeClient:
    """Lightweight async Binance REST client for order execution."""

    def __init__(
        self,
        api_key: str,
        api_secret: str,
        dry_run: bool = True,
        base_url: str = BINANCE_BASE,
    ) -> None:
        self._api_key    = api_key
        self._api_secret = api_secret
        self._dry_run    = dry_run
        self._base_url   = base_url
        self._session: Optional[aiohttp.ClientSession] = None

    async def start(self) -> None:
        self._session = aiohttp.ClientSession(
            headers={
                "X-MBX-APIKEY": self._api_key,
                "Content-Type": "application/x-www-form-urlencoded",
            }
        )
        logger.info("ExchangeClient started (dry_run=%s)", self._dry_run)

    async def stop(self) -> None:
        if self._session:
            await self._session.close()
            self._session = None

    # ── Orders ────────────────────────────────────────────────────────────────

    async def place_market_order(
        self, symbol: str, side: str, quantity: float
    ) -> dict:
        """
        Place a MARKET order.
        Returns the Binance order response dict.
        In dry_run mode, returns a simulated response without API call.
        """
        params = {
            "symbol":   symbol,
            "side":     side.upper(),
            "type":     "MARKET",
            "quantity": f"{quantity:.6f}",
        }

        if self._dry_run:
            logger.info(
                "[DRY RUN] Market order: %s %s %.6f %s",
                side, quantity, 0.0, symbol,
            )
            return {
                "orderId":       f"DRY_{int(time.time())}",
                "symbol":        symbol,
                "side":          side,
                "type":          "MARKET",
                "origQty":       f"{quantity:.6f}",
                "executedQty":   f"{quantity:.6f}",
                "status":        "FILLED",
                "fills":         [{"price": "0", "qty": f"{quantity:.6f}", "commission": "0"}],
            }

        return await self._signed_post("/api/v3/order", params)

    # ── Account ───────────────────────────────────────────────────────────────

    async def get_balance(self, asset: str = "USDT") -> float:
        """Return free balance for the given asset."""
        data = await self._signed_get("/api/v3/account")
        balances = data.get("balances", [])
        for b in balances:
            if b.get("asset") == asset:
                return float(b.get("free", 0))
        return 0.0

    async def get_order_status(self, symbol: str, order_id: str) -> dict:
        params = {"symbol": symbol, "orderId": order_id}
        return await self._signed_get("/api/v3/order", params)

    # ── Signed request helpers ────────────────────────────────────────────────

    def _sign(self, params: dict) -> dict:
        params["timestamp"] = int(time.time() * 1000)
        query_string = urlencode(params)
        signature = hmac.new(
            self._api_secret.encode("utf-8"),
            query_string.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        params["signature"] = signature
        return params

    async def _signed_get(self, path: str, params: Optional[dict] = None) -> dict:
        params = self._sign(params or {})
        url = f"{self._base_url}{path}"
        assert self._session
        async with self._session.get(url, params=params) as resp:
            data = await resp.json()
            if resp.status != 200:
                logger.error("Binance GET error %d: %s", resp.status, data)
                raise RuntimeError(f"Binance API error: {data}")
            return data

    async def _signed_post(self, path: str, params: dict) -> dict:
        params = self._sign(params)
        url = f"{self._base_url}{path}"
        assert self._session
        async with self._session.post(url, data=urlencode(params)) as resp:
            data = await resp.json()
            if resp.status != 200:
                logger.error("Binance POST error %d: %s", resp.status, data)
                raise RuntimeError(f"Binance API error: {data}")
            return data
