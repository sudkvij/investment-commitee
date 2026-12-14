"""Standalone worker process: `ic worker`. Executes queued jobs from Postgres.

Run as many as you like (each takes WORKER_CONCURRENCY jobs at a time); set
RUN_WORKER_IN_API=false on the API so it only enqueues.
"""
from __future__ import annotations

import asyncio
import contextlib
import signal

import structlog

from ic.config import get_settings
from ic.db import EVENTS_CHANNEL, JOBS_CHANNEL, dispose_db, init_db
from ic.db.listener import PgListener
from ic.jobs.queue import Worker
from ic.log import configure_logging
from ic.market import init_market
from ic.market.cache import PgCache

log = structlog.get_logger(__name__)


async def run_worker() -> None:
    s = get_settings()
    configure_logging(s)
    engine = init_db(s.database_url, s.db_pool_size, s.db_max_overflow)
    market = init_market(s, PgCache())
    listener = PgListener(engine, (JOBS_CHANNEL, EVENTS_CHANNEL))
    await listener.start()
    if s.worker_metrics_port:
        from prometheus_client import start_http_server

        start_http_server(s.worker_metrics_port)
    worker = Worker(s, listener)
    await worker.start()

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):  # Windows: Ctrl+C cancels instead
            loop.add_signal_handler(sig, stop.set)
    try:
        await stop.wait()
    finally:
        log.info("worker.shutting_down")
        await worker.close()
        await listener.close()
        await market.close()
        await dispose_db()


def main() -> None:
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run_worker())
