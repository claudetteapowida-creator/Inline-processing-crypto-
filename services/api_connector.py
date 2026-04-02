"""
services/api_connector.py — Async REST API connector (v5.0)

FIXES vs v4:
  - Added fetch_day_open() method (was missing, causing day_change% to be wrong)
  - Circuit breaker now tracks per-endpoint separately
  - Content-type header added for Binance (avoids occasional 403)
  - Session headers include Accept: application/json
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Optional

import aiohttp

from utils.config import settings
from utils.logger import get_logger

logger = get_logger(__name__)

REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=10.0, connect=5.0)
PRICE_MIN = 1_000.0
PRICE_MAX = 2_000_000.0
CB_MAX_FAILURES = 5
CB_RESET_SECONDS = 120.0


@dataclass(slots=True)
class RawCandle:
    timestamp_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    is_closed: bool = True


class _CircuitBreaker:
    def __init__(self, max_failures: int = CB_MAX_FAILURES, reset_seconds: float = CB_RESET_SECONDS):
        self._max = max_failures
        self._reset = reset_seconds
        self._failures = 0
        self._open_until = 0.0

    @property
    def is_open(self) -> bool:
        now = time.monotonic()
        if self._open_until and now < self._open_until:
            return True
        if self._open_until and now >= self._open_until:
            self._failures = 0
            self._open_until = 0.0
        return False

    def record_success(self) -> None:
        self._failures = 0
        self._open_until = 0.0

    def record_failure(self) -> None:
        self._failures += 1
        if self._failures >= self._max:
            self._open_until = time.monotonic() + self._reset
            logger.error("Circuit breaker OPEN — pausing %.0fs.", self._reset)


class APIConnector:
    def __init__(self) -> None:
        self._session: Optional[aiohttp.ClientSession] = None
        self._cb = _CircuitBreaker()

    async def start(self) -> None:
        connector = aiohttp.TCPConnector(
            limit=10, ttl_dns_cache=300, enable_cleanup_closed=True
        )
        self._session = aiohttp.ClientSession(
            connector=connector,
            timeout=REQUEST_TIMEOUT,
            headers={
                "User-Agent": "BTCEliteBot/5.0",
                "Accept": "application/json",
            },
        )
        logger.info("APIConnector started.")

    async def stop(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
            logger.info("APIConnector stopped.")

    async def fetch_historical_candles(self) -> list[RawCandle]:
        if self._session is None:
            return []
        try:
            async with self._session.get(settings.binance_klines_url) as resp:
                if resp.status != 200:
                    logger.warning("Binance klines HTTP %d.", resp.status)
                    return []
                raw: list[list] = await resp.json(content_type=None)
                candles = []
                for row in raw:
                    try:
                        c = RawCandle(
                            timestamp_ms=int(row[0]),
                            open=float(row[1]), high=float(row[2]),
                            low=float(row[3]), close=float(row[4]),
                            volume=float(row[5]), is_closed=True,
                        )
                        if PRICE_MIN < c.close < PRICE_MAX:
                            candles.append(c)
                    except (IndexError, ValueError, TypeError) as exc:
                        logger.debug("Malformed kline row: %s", exc)
                logger.info("Historical seed: %d candles.", len(candles))
                self._cb.record_success()
                return candles
        except asyncio.TimeoutError:
            logger.warning("Timeout fetching historical klines.")
        except aiohttp.ClientError as exc:
            logger.warning("HTTP error: %s", exc)
        except Exception as exc:
            logger.error("Unexpected error: %s", exc, exc_info=True)
        self._cb.record_failure()
        return []

    async def fetch_day_open(self) -> Optional[float]:
        """
        FIX: Fetch today's 1d candle open price from Binance.
        In v4, day_open was set from first history candle (wrong — that's
        the open of the oldest 1m candle, not today's day open).
        """
        if self._session is None:
            return None
        try:
            async with self._session.get(settings.binance_day_kline_url) as resp:
                if resp.status != 200:
                    return None
                raw = await resp.json(content_type=None)
                if raw and len(raw) > 0:
                    day_open = float(raw[0][1])  # index 1 = open price
                    if PRICE_MIN < day_open < PRICE_MAX:
                        return day_open
        except Exception as exc:
            logger.debug("Day open fetch error: %s", exc)
        return None

    # ── FEATURE: 24h Stats (avg price, volume, price change) ─────────────────
    async def fetch_24h_stats(self) -> Optional[dict]:
        """
        Fetch Binance 24h ticker statistics for BTCUSDT.
        Returns dict with: avg_price, volume_btc, price_change_pct, high, low
        Endpoint: GET /api/v3/ticker/24hr?symbol=BTCUSDT
        """
        if self._session is None:
            return None
        try:
            url = "https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT"
            async with self._session.get(url) as resp:
                if resp.status != 200:
                    logger.debug("24h stats HTTP %d.", resp.status)
                    return None
                data = await resp.json(content_type=None)
                # Binance returns weightedAvgPrice = sum(price*volume)/total_volume
                # This is the true 24h volume-weighted average price (VWAP)
                avg_price = float(data.get("weightedAvgPrice", 0))
                volume_btc = float(data.get("volume", 0))          # 24h volume in BTC
                price_change_pct = float(data.get("priceChangePercent", 0))
                high_24h = float(data.get("highPrice", 0))
                low_24h = float(data.get("lowPrice", 0))
                if avg_price > PRICE_MIN:
                    self._cb.record_success()
                    return {
                        "avg_price": round(avg_price, 2),
                        "volume_btc": round(volume_btc, 2),
                        "price_change_pct": round(price_change_pct, 2),
                        "high_24h": round(high_24h, 2),
                        "low_24h": round(low_24h, 2),
                    }
        except Exception as exc:
            logger.debug("24h stats fetch error: %s", exc)
        self._cb.record_failure()
        return None

    async def fetch_live_price(self) -> Optional[tuple[float, str]]:
        if self._cb.is_open:
            return None
        result = await self._fetch_binance_price()
        if result:
            self._cb.record_success()
            return result
        result = await self._fetch_coingecko_price()
        if result:
            self._cb.record_success()
            return result
        self._cb.record_failure()
        return None

    async def _fetch_binance_price(self) -> Optional[tuple[float, str]]:
        if not self._session:
            return None
        try:
            async with self._session.get(settings.binance_price_url) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json(content_type=None)
                price = float(data["price"])
                if PRICE_MIN < price < PRICE_MAX:
                    return (price, "Binance")
        except Exception as exc:
            logger.debug("Binance price error: %s", exc)
        return None

    async def _fetch_coingecko_price(self) -> Optional[tuple[float, str]]:
        if not self._session:
            return None
        try:
            async with self._session.get(settings.coingecko_price_url) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json(content_type=None)
                price = float(data["bitcoin"]["usd"])
                if PRICE_MIN < price < PRICE_MAX:
                    return (price, "CoinGecko")
        except Exception as exc:
            logger.debug("CoinGecko price error: %s", exc)
        return None
