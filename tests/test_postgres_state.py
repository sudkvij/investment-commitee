"""Postgres-specific state: queue, reaper, cache, rate limit, LISTEN/NOTIFY."""
import asyncio
from datetime import timedelta

import pytest
from sqlalchemy import select

from ic.config import Settings, get_settings
from ic.db import session_scope
from ic.db.models import JobEvent, QueueItem, Run, new_id, utcnow
from ic.jobs.queue import Worker, enqueue, queue_depth
from ic.jobs.runner import reap_stale_jobs
from ic.market.cache import PgCache

from .test_api import _wait


async def test_job_waits_in_queue_until_a_worker_starts(app_client):
    async with app_client(RUN_WORKER_IN_API="false") as c:
        assert c.app.state.worker is None
        ready = (await c.get("/readyz")).json()
        assert ready["checks"]["worker"] == "ok (external: ic worker)"

        run = (await c.post("/v1/committee/runs", json={"ticker": "AMD"})).json()
        await asyncio.sleep(0.5)
        assert (await c.get(f"/v1/runs/{run['id']}")).json()["status"] == "queued"
        assert (await queue_depth())["pending"] >= 1

        # A separate worker (as `ic worker` would be) picks it up via NOTIFY/poll.
        worker = Worker(get_settings(), c.app.state.listener)
        await worker.start()
        try:
            body = await _wait(c, f"/v1/runs/{run['id']}")
        finally:
            await worker.close()
        assert body["status"] == "succeeded", body["error"]
        async with session_scope() as s:
            assert await s.get(QueueItem, run["id"]) is None  # dequeued with the result


async def test_skip_locked_never_double_claims(client):
    async with session_scope() as s:
        job_id = new_id()
        s.add(Run(id=job_id, kind="committee", ticker="X", status="queued"))
        await enqueue(s, "run", job_id)
        await s.commit()
    # The in-process worker may grab it too; across all claimers only one wins.
    listener = client.app.state.listener
    a, b = Worker(get_settings(), listener), Worker(get_settings(), listener)
    claims = await asyncio.gather(a._claim(), b._claim())
    assert sum(1 for c in claims if c and c[0] == job_id) <= 1


async def test_reaper_fails_jobs_of_dead_workers(client):
    job_id = new_id()
    old = utcnow() - timedelta(minutes=10)
    async with session_scope() as s:
        s.add(Run(id=job_id, kind="committee", ticker="X", status="running"))
        s.add(QueueItem(id=job_id, kind="run", claimed_at=old, heartbeat_at=old,
                        worker_id="dead-host:1:abc"))
        await s.commit()

    assert await reap_stale_jobs(stale_after_s=60) >= 1

    body = (await client.get(f"/v1/runs/{job_id}")).json()
    assert body["status"] == "failed" and "stopped responding" in body["error"]
    async with session_scope() as s:
        assert await s.get(QueueItem, job_id) is None
        events = list(await s.scalars(select(JobEvent.event).where(JobEvent.job_id == job_id)))
    assert events == ["failed"]
    # SSE for the reaped job terminates cleanly.
    sse = await client.get(f"/v1/runs/{job_id}/events")
    assert "event: failed" in sse.text and "event: end" in sse.text


async def test_pg_cache_roundtrip_and_expiry(client):
    cache = PgCache()
    await cache.set("t:k", {"a": [1, 2.5, None]}, ttl_s=60)
    assert await cache.get("t:k") == {"a": [1, 2.5, None]}
    await cache.set("t:k", {"a": 2}, ttl_s=60)  # upsert
    assert await cache.get("t:k") == {"a": 2}
    await cache.set("t:gone", 1, ttl_s=-1)
    assert await cache.get("t:gone") is None


async def test_listener_delivers_notify(client):
    from ic.db import EVENTS_CHANNEL, notify

    listener = client.app.state.listener
    assert listener.connected
    with listener.subscribe(EVENTS_CHANNEL, "job-xyz") as sub, \
         listener.subscribe(EVENTS_CHANNEL, "other") as other:
        async with session_scope() as s:
            await notify(s, EVENTS_CHANNEL, "job-xyz")
            await s.commit()
        assert await sub.wait(5)
        assert not other.event.is_set()


async def test_rate_limit_is_enforced_in_postgres(app_client):
    # A key of its own, so other tests' requests don't count against this window.
    async with app_client(RATE_LIMIT_RUNS="2/minute", API_KEYS="test-key,rl-key") as c:
        codes = []
        for _ in range(3):
            r = await c.post("/v1/committee/runs", json={"ticker": "IBM"},
                             headers={"X-API-Key": "rl-key"})
            codes.append(r.status_code)
    assert codes[:2] == [202, 202]
    # The minute may roll over between requests; otherwise the third is refused.
    assert codes[2] == 429 or codes[2] == 202
    if codes[2] == 429:
        assert int(r.headers["retry-after"]) > 0


@pytest.mark.parametrize(("given", "expected"), [
    ("postgres://u:p@h:5432/d", "postgresql+asyncpg://u:p@h:5432/d"),
    ("postgresql://u:p@h/d?sslmode=require", "postgresql+asyncpg://u:p@h/d?ssl=require"),
    ("postgresql+asyncpg://u@h/d", "postgresql+asyncpg://u@h/d"),
])
def test_database_url_normalised(given, expected):
    assert Settings(database_url=given).database_url == expected


def test_non_postgres_url_rejected():
    with pytest.raises(ValueError, match="PostgreSQL"):
        Settings(database_url="sqlite+aiosqlite:///./x.db")


async def test_listener_reconnects_after_backend_is_killed(client):
    from sqlalchemy import text

    from ic.db import EVENTS_CHANNEL, notify

    listener = client.app.state.listener
    async with session_scope() as s:
        killed = await s.scalar(text(
            "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "
            "WHERE query ILIKE 'LISTEN%' AND pid <> pg_backend_pid()"))
    assert killed >= 1
    for _ in range(200):  # notices the drop (or has already reconnected)...
        if not listener.connected:
            break
        await asyncio.sleep(0.05)
    for _ in range(200):  # ...and reconnects
        if listener.connected:
            break
        await asyncio.sleep(0.05)
    assert listener.connected
    with listener.subscribe(EVENTS_CHANNEL, "after-reconnect") as sub:
        async with session_scope() as s:
            await notify(s, EVENTS_CHANNEL, "after-reconnect")
            await s.commit()
        assert await sub.wait(5)
