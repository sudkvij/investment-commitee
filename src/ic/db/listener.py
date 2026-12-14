"""One long-lived LISTEN connection per process, fanning NOTIFYs out to
in-process subscribers (SSE streams, the worker loop).

Notifications are only a wake-up signal: every consumer re-reads state from
the tables and also wakes on a timeout, so a dropped connection or a missed
NOTIFY delays work by at most one poll interval and never loses it.
"""
from __future__ import annotations

import asyncio
import contextlib
from collections import defaultdict
from collections.abc import Iterator
from typing import Any

import structlog
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

log = structlog.get_logger(__name__)


class Subscription:
    def __init__(self, listener: PgListener, channel: str, key: str | None) -> None:
        self.channel, self.key = channel, key
        self.event = asyncio.Event()
        self._listener = listener

    async def wait(self, limit_s: float) -> bool:
        """True if notified, False on timeout. Clears the flag either way."""
        try:
            await asyncio.wait_for(self.event.wait(), limit_s)
            return True
        except TimeoutError:
            return False
        finally:
            self.event.clear()

    def close(self) -> None:
        self._listener._subs[self.channel].discard(self)


def _resolver(fut: asyncio.Future[None]) -> Any:
    def on_terminate(_conn: Any) -> None:
        if not fut.done():
            fut.set_result(None)
    return on_terminate


class PgListener:
    def __init__(self, engine: AsyncEngine, channels: tuple[str, ...]) -> None:
        self._engine = engine
        self._channels = channels
        self._subs: dict[str, set[Subscription]] = defaultdict(set)
        self._task: asyncio.Task[None] | None = None
        self._connected = asyncio.Event()

    @property
    def connected(self) -> bool:
        return self._connected.is_set()

    async def start(self, wait_s: float = 10.0) -> None:
        self._task = asyncio.create_task(self._run(), name="pg-listener")
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._connected.wait(), wait_s)

    @contextlib.contextmanager
    def subscribe(self, channel: str, key: str | None = None) -> Iterator[Subscription]:
        """key=None receives every notification on the channel; otherwise only
        those whose payload equals key."""
        sub = Subscription(self, channel, key)
        self._subs[channel].add(sub)
        try:
            yield sub
        finally:
            sub.close()

    def _dispatch(self, _conn: Any, _pid: int, channel: str, payload: str) -> None:
        for sub in list(self._subs.get(channel, ())):
            if sub.key is None or sub.key == payload:
                sub.event.set()

    def _wake_all(self) -> None:
        for subs in self._subs.values():
            for sub in subs:
                sub.event.set()

    async def _run(self) -> None:
        backoff = 1.0
        while True:
            conn: AsyncConnection | None = None
            try:
                conn = await self._engine.connect()
                raw: Any = (await conn.get_raw_connection()).driver_connection
                lost: asyncio.Future[None] = asyncio.get_running_loop().create_future()
                raw.add_termination_listener(_resolver(lost))
                for ch in self._channels:
                    await raw.add_listener(ch, self._dispatch)
                self._connected.set()
                self._wake_all()  # anything sent while we were away: go re-check
                log.info("listener.connected", channels=self._channels)
                backoff = 1.0
                while not lost.done():  # also catch silent drops
                    await asyncio.wait({lost}, timeout=30)
                    if not lost.done():
                        await raw.execute("SELECT 1")
                log.warning("listener.connection_lost")
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                log.warning("listener.error", error=f"{type(exc).__name__}: {exc}")
            finally:
                self._connected.clear()
                if conn is not None:
                    with contextlib.suppress(Exception):
                        await conn.invalidate()
                        await conn.close()
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30.0)

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
        self._wake_all()
