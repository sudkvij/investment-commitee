"""Async TTL cache for market data: a PostgreSQL table shared by the API and
all workers, or process memory for one-off CLI runs and unit tests."""
from __future__ import annotations

import time
from datetime import timedelta
from typing import Any, Protocol

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from ic.db import session_scope
from ic.db.models import MarketCacheEntry, utcnow


class Cache(Protocol):
    async def get(self, key: str) -> Any | None: ...
    async def set(self, key: str, value: Any, ttl_s: int) -> None: ...
    async def close(self) -> None: ...


class MemoryCache:
    def __init__(self) -> None:
        self._data: dict[str, tuple[float, Any]] = {}

    async def get(self, key: str) -> Any | None:
        item = self._data.get(key)
        if item is None:
            return None
        expires, value = item
        if expires < time.monotonic():
            self._data.pop(key, None)
            return None
        return value

    async def set(self, key: str, value: Any, ttl_s: int) -> None:
        self._data[key] = (time.monotonic() + ttl_s, value)

    async def close(self) -> None:
        self._data.clear()


class PgCache:
    """Rows in the UNLOGGED market_cache table; expired rows are ignored on
    read and swept by the worker's maintenance loop."""

    async def get(self, key: str) -> Any | None:
        async with session_scope() as s:
            return await s.scalar(
                select(MarketCacheEntry.value)
                .where(MarketCacheEntry.key == key, MarketCacheEntry.expires_at > utcnow())
            )

    async def set(self, key: str, value: Any, ttl_s: int) -> None:
        expires = utcnow() + timedelta(seconds=ttl_s)
        stmt = insert(MarketCacheEntry).values(key=key, value=value, expires_at=expires)
        stmt = stmt.on_conflict_do_update(
            index_elements=[MarketCacheEntry.key],
            set_={"value": stmt.excluded.value, "expires_at": stmt.excluded.expires_at},
        )
        async with session_scope() as s:
            await s.execute(stmt)
            await s.commit()

    async def close(self) -> None:
        pass
