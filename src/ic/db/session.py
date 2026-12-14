"""Async engine / session management (PostgreSQL via asyncpg)."""
from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

_engine: AsyncEngine | None = None
_sessionmaker: async_sessionmaker[AsyncSession] | None = None

# NOTIFY channels
JOBS_CHANNEL = "ic_jobs"  # payload: job kind; wakes idle workers
EVENTS_CHANNEL = "ic_job_events"  # payload: job id; wakes SSE streams


def init_db(database_url: str, pool_size: int = 10, max_overflow: int = 10) -> AsyncEngine:
    global _engine, _sessionmaker
    _engine = create_async_engine(
        database_url, pool_pre_ping=True, pool_size=pool_size, max_overflow=max_overflow,
    )
    _sessionmaker = async_sessionmaker(_engine, expire_on_commit=False)
    return _engine


def get_engine() -> AsyncEngine:
    if _engine is None:
        raise RuntimeError("Database not initialised; call init_db() first")
    return _engine


@asynccontextmanager
async def session_scope() -> AsyncIterator[AsyncSession]:
    if _sessionmaker is None:
        raise RuntimeError("Database not initialised; call init_db() first")
    async with _sessionmaker() as session:
        yield session


async def get_session() -> AsyncIterator[AsyncSession]:
    """FastAPI dependency."""
    async with session_scope() as session:
        yield session


async def notify(session: AsyncSession, channel: str, payload: str) -> None:
    """pg_notify inside the caller's transaction: delivered only on COMMIT."""
    await session.execute(select(func.pg_notify(channel, payload)))


async def dispose_db() -> None:
    global _engine, _sessionmaker
    if _engine is not None:
        await _engine.dispose()
    _engine, _sessionmaker = None, None
