"""Server-Sent Events from the job_events table.

Each new event row is followed by NOTIFY ic_job_events '<job id>'; the stream
waits on that, then reads the rows from the table. Reading from the table
(not the notification) is what makes Last-Event-ID resume exact, and it works
the same whichever process ran the job. If the LISTEN connection is down the
stream falls back to polling every POLL_S.
"""
from __future__ import annotations

import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable

from fastapi.responses import StreamingResponse
from sqlalchemy import select

from ic.db import EVENTS_CHANNEL, session_scope
from ic.db.listener import PgListener
from ic.db.models import JobEvent
from ic.domain import TERMINAL_STATUSES

POLL_S = 1.0
KEEPALIVE_S = 15.0
END_EVENT = "event: end\ndata: {}\n\n"
KEEPALIVE = ": keepalive\n\n"


def _format(e: JobEvent) -> str:
    payload = {
        "id": e.id,
        "event": e.event,
        "node": e.node,
        "data": e.data,
        "created_at": e.created_at.isoformat() if e.created_at else None,
    }
    return f"id: {e.id}\nevent: {e.event}\ndata: {json.dumps(payload)}\n\n"


async def _fetch(job_id: str, after: int) -> list[JobEvent]:
    async with session_scope() as s:
        rows = await s.scalars(
            select(JobEvent).where(JobEvent.job_id == job_id, JobEvent.id > after)
            .order_by(JobEvent.id).limit(500)
        )
        return list(rows)


async def event_stream(
    listener: PgListener,
    job_id: str,
    get_status: Callable[[], Awaitable[str | None]],
    last_id: int = 0,
) -> AsyncIterator[str]:
    last_sent = time.monotonic()
    with listener.subscribe(EVENTS_CHANNEL, job_id) as sub:
        while True:
            sub.event.clear()  # before reading, so a NOTIFY during the read isn't lost
            rows = await _fetch(job_id, last_id)
            for e in rows:
                yield _format(e)
                last_id = e.id
                last_sent = time.monotonic()
            if rows:
                continue
            if (await get_status()) in TERMINAL_STATUSES:
                # The terminal event is committed with the status, so one more
                # fetch is guaranteed to drain everything.
                for e in await _fetch(job_id, last_id):
                    yield _format(e)
                yield END_EVENT
                return
            if time.monotonic() - last_sent > KEEPALIVE_S:
                yield KEEPALIVE
                last_sent = time.monotonic()
            await sub.wait(KEEPALIVE_S if listener.connected else POLL_S)


def sse_response(stream: AsyncIterator[str]) -> StreamingResponse:
    return StreamingResponse(
        stream,
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


def parse_last_event_id(header: str | None) -> int:
    try:
        return max(0, int(header)) if header else 0
    except ValueError:
        return 0
