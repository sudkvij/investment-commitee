"""Job queue on PostgreSQL.

  enqueue()  inserts a job_queue row in the caller's transaction, so a run and
             its queue entry commit (or roll back) together, and NOTIFYs idle
             workers on commit.
  Worker     claims rows with FOR UPDATE SKIP LOCKED (any number of workers,
             no double-claims), heartbeats them while they execute, and reaps
             jobs whose worker died. It runs inside the API process
             (RUN_WORKER_IN_API=true) or standalone as `ic worker`.

No retries: a retried job would re-bill every LLM call. Failures, timeouts and
lost workers mark the job failed; the client resubmits.
"""
from __future__ import annotations

import asyncio
import contextlib
import os
import socket
import uuid
from typing import Literal

import structlog
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ic.config import Settings
from ic.db import JOBS_CHANNEL, notify, session_scope
from ic.db.listener import PgListener
from ic.db.models import QueueItem, utcnow
from ic.jobs.runner import dequeue, execute_backtest, execute_run, fail_job, reap_stale_jobs

log = structlog.get_logger(__name__)

JobKind = Literal["run", "backtest"]


async def enqueue(session: AsyncSession, kind: JobKind, job_id: str) -> None:
    """Add to the queue within the caller's transaction (the caller commits)."""
    session.add(QueueItem(id=job_id, kind=kind))
    await notify(session, JOBS_CHANNEL, kind)


async def queue_depth() -> dict[str, int]:
    async with session_scope() as s:
        rows = (await s.execute(
            select(QueueItem.claimed_at.is_(None), func.count()).group_by(
                QueueItem.claimed_at.is_(None))
        )).all()
    counts = {"pending": 0, "running": 0}
    for pending, n in rows:
        counts["pending" if pending else "running"] += n
    return counts


class Worker:
    def __init__(self, settings: Settings, listener: PgListener) -> None:
        self.settings = settings
        self.listener = listener
        self.id = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"
        self._slots = asyncio.Semaphore(settings.worker_concurrency)
        self._jobs: dict[str, tuple[JobKind, asyncio.Task[None]]] = {}
        self._loops: list[asyncio.Task[None]] = []

    @property
    def active_jobs(self) -> int:
        return len(self._jobs)

    async def start(self) -> None:
        self._loops = [
            asyncio.create_task(self._claim_loop(), name="worker-claim"),
            asyncio.create_task(self._maintenance_loop(), name="worker-maintenance"),
        ]
        log.info("worker.started", worker_id=self.id,
                 concurrency=self.settings.worker_concurrency)

    async def _claim(self) -> tuple[str, JobKind] | None:
        next_id = (
            select(QueueItem.id)
            .where(QueueItem.claimed_at.is_(None))
            .order_by(QueueItem.enqueued_at, QueueItem.id)
            .limit(1)
            .with_for_update(skip_locked=True)
            .scalar_subquery()
        )
        now = utcnow()
        async with session_scope() as s:
            row = (await s.execute(
                update(QueueItem).where(QueueItem.id == next_id)
                .values(claimed_at=now, heartbeat_at=now, worker_id=self.id)
                .returning(QueueItem.id, QueueItem.kind)
            )).first()
            await s.commit()
        return (row[0], row[1]) if row else None  # type: ignore[return-value]

    async def _claim_loop(self) -> None:
        with self.listener.subscribe(JOBS_CHANNEL) as wake:
            while True:
                await self._slots.acquire()
                try:
                    wake.event.clear()  # before claiming, so a NOTIFY during it isn't lost
                    job = await self._claim()
                except asyncio.CancelledError:
                    self._slots.release()
                    raise
                except Exception:  # noqa: BLE001 — DB blip: back off and retry
                    self._slots.release()
                    log.exception("worker.claim_failed")
                    await asyncio.sleep(self.settings.worker_poll_s)
                    continue
                if job is None:
                    self._slots.release()
                    await wake.wait(self.settings.worker_poll_s)
                    continue
                job_id, kind = job
                task = asyncio.create_task(self._execute(kind, job_id), name=f"job:{job_id}")
                self._jobs[job_id] = (kind, task)

    async def _execute(self, kind: JobKind, job_id: str) -> None:
        try:
            async with asyncio.timeout(self.settings.job_timeout_s):
                if kind == "run":
                    await execute_run(job_id)
                else:
                    await execute_backtest(job_id)
        except TimeoutError:
            log.error("job.timeout", job_id=job_id, kind=kind)
            await fail_job(kind, job_id,
                           f"Timed out after {self.settings.job_timeout_s}s (JOB_TIMEOUT_S).")
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 — execute_* records its own failures
            log.exception("job.crashed", job_id=job_id)
            await fail_job(kind, job_id, "Worker error while running the job.")
        else:
            # Normally removed with the terminal status already; this covers a
            # job that was skipped because it was no longer queued.
            await dequeue(job_id)
        finally:
            self._jobs.pop(job_id, None)
            self._slots.release()

    async def _maintenance_loop(self) -> None:
        tick = 0
        while True:
            await asyncio.sleep(self.settings.worker_heartbeat_s)
            try:
                if self._jobs:
                    async with session_scope() as s:
                        await s.execute(
                            update(QueueItem).where(QueueItem.id.in_(list(self._jobs)))
                            .values(heartbeat_at=utcnow())
                        )
                        await s.commit()
                tick += 1
                if tick % 2 == 0:
                    await reap_stale_jobs(self.settings.worker_stale_after_s)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                log.exception("worker.maintenance_failed")

    async def reap_now(self) -> int:
        return await reap_stale_jobs(self.settings.worker_stale_after_s)

    async def close(self) -> None:
        """Stop claiming, cancel running jobs and mark them failed right away
        (rather than waiting for another worker to reap them)."""
        for t in self._loops:
            t.cancel()
        jobs = dict(self._jobs)
        for _, task in jobs.values():
            task.cancel()
        await asyncio.gather(*self._loops, *(t for _, t in jobs.values()),
                             return_exceptions=True)
        for job_id, (kind, _) in jobs.items():
            with contextlib.suppress(Exception):
                await fail_job(kind, job_id, "Interrupted: the worker shut down mid-job.")
        log.info("worker.stopped", worker_id=self.id, interrupted=len(jobs))
