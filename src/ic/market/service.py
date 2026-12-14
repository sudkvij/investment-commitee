"""Async, cached, retried access to market data."""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from typing import Any

import structlog
from tenacity import (
    AsyncRetrying,
    retry_if_not_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from ic.config import Settings
from ic.domain import clean_json
from ic.market.cache import Cache, MemoryCache
from ic.market.yahoo import MarketDataError

log = structlog.get_logger(__name__)


class MarketData:
    def __init__(self, settings: Settings, cache: Cache) -> None:
        self.settings = settings
        self.cache = cache
        if settings.use_fake_market_data:
            from ic.market import fake as source
        else:
            from ic.market import yahoo as source  # type: ignore[no-redef]
        self._src = source

    async def _call(self, fn: Callable[..., Any], *args: Any) -> Any:
        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(3),
            wait=wait_exponential(multiplier=1, max=8),
            retry=retry_if_not_exception_type(MarketDataError),
            reraise=True,
        ):
            with attempt:
                return clean_json(await asyncio.to_thread(fn, *args))
        raise AssertionError("unreachable")

    async def _cached(self, key: str, ttl_s: int, fn: Callable[..., Any], *args: Any) -> Any:
        # Synthetic data must never be served to real runs sharing the database.
        key = ("fake:" if self.settings.use_fake_market_data else "") + key
        try:
            hit = await self.cache.get(key)
        except Exception:  # noqa: BLE001 — a cache outage must not fail the job
            log.warning("market.cache_get_failed", key=key, exc_info=True)
            hit = None
        if hit is not None:
            return hit
        value = await self._call(fn, *args)
        try:
            await self.cache.set(key, value, ttl_s)
        except Exception:  # noqa: BLE001
            log.warning("market.cache_set_failed", key=key, exc_info=True)
        return value

    async def fundamentals(self, ticker: str) -> dict:
        return await self._cached(
            f"fund:{ticker}", self.settings.cache_ttl_fundamentals_s,
            self._src.fetch_fundamentals, ticker,
        )

    async def indicators(self, ticker: str) -> dict:
        return await self._cached(
            f"ind:{ticker}", self.settings.cache_ttl_indicators_s,
            self._src.compute_indicators, ticker,
        )

    async def news(self, ticker: str) -> list[str]:
        return await self._cached(
            f"news:{ticker}", self.settings.cache_ttl_news_s, self._src.fetch_news, ticker,
        )

    async def macro(self) -> dict:
        return await self._cached(
            "macro", self.settings.cache_ttl_macro_s, self._src.fetch_macro_snapshot,
        )

    async def price_history(self, ticker: str, start: str, end: str) -> list[list]:
        return await self._call(self._src.fetch_price_history, ticker, start, end)

    async def close(self) -> None:
        await self.cache.close()


_market: MarketData | None = None


def init_market(settings: Settings, cache: Cache | None = None) -> MarketData:
    """The API and workers pass PgCache (shared); one-off CLI runs use memory."""
    global _market
    _market = MarketData(settings, cache or MemoryCache())
    return _market


def get_market() -> MarketData:
    if _market is None:
        raise RuntimeError("Market data service not initialised; call init_market() first")
    return _market


__all__ = ["MarketData", "MarketDataError", "get_market", "init_market"]
