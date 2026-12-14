"""FastAPI application factory."""
from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware

from ic import __version__
from ic.api.deps import parse_rate
from ic.api.routes import backtests, health, market, runs
from ic.config import get_settings
from ic.db import EVENTS_CHANNEL, JOBS_CHANNEL, dispose_db, init_db
from ic.db.listener import PgListener
from ic.db.migrate import upgrade_head
from ic.jobs.queue import Worker
from ic.log import configure_logging
from ic.market import get_market, init_market
from ic.market.cache import PgCache
from ic.metrics import HTTP_LATENCY, HTTP_REQUESTS

log = structlog.get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    s = get_settings()
    configure_logging(s)
    parse_rate(s.rate_limit_runs)  # fail fast on a malformed RATE_LIMIT_RUNS
    if s.auto_migrate:
        await asyncio.to_thread(upgrade_head, s.database_url)
    engine = init_db(s.database_url, s.db_pool_size, s.db_max_overflow)
    init_market(s, PgCache())
    listener = PgListener(engine, (JOBS_CHANNEL, EVENTS_CHANNEL))
    await listener.start()
    app.state.listener = listener
    worker: Worker | None = None
    if s.run_worker_in_api:
        worker = Worker(s, listener)
        await worker.start()
    app.state.worker = worker
    if not s.api_key_set:
        log.warning("startup.auth_disabled", hint="set API_KEYS to require X-API-Key")
    if s.use_fake_llm or s.use_fake_market_data:
        log.warning("startup.fake_mode", fake_llm=s.use_fake_llm,
                    fake_market_data=s.use_fake_market_data)
    log.info("startup.ready", version=__version__,
             worker="in-process" if worker else "external (ic worker)")
    try:
        yield
    finally:
        if worker is not None:
            await worker.close()
        await listener.close()
        await get_market().close()
        await dispose_db()


def create_app() -> FastAPI:
    s = get_settings()
    app = FastAPI(
        title="Investment Committee API",
        version=__version__,
        description=(
            "Multi-agent investment committee (4 analysts -> PM -> risk officer) and an "
            "adversarial debate layer (bull / bear / devil's advocate / judge), built on "
            "LangGraph. Runs are asynchronous: POST returns 202 with a run id; poll "
            "`GET /v1/runs/{id}` or stream `GET /v1/runs/{id}/events` (SSE). "
            "Not investment advice."
        ),
        lifespan=lifespan,
    )
    if s.cors_origin_list:
        app.add_middleware(CORSMiddleware, allow_origins=s.cors_origin_list,
                           allow_methods=["*"], allow_headers=["*"])

    @app.middleware("http")
    async def observe(request: Request, call_next) -> Response:
        request_id = request.headers.get("x-request-id") or uuid.uuid4().hex
        structlog.contextvars.bind_contextvars(request_id=request_id)
        t0 = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
            response.headers["x-request-id"] = request_id
            return response
        finally:
            route = request.scope.get("route")
            path = getattr(route, "path", "unmatched")
            HTTP_LATENCY.labels(request.method, path).observe(time.perf_counter() - t0)
            HTTP_REQUESTS.labels(request.method, path, str(status_code)).inc()
            structlog.contextvars.unbind_contextvars("request_id")

    app.include_router(health.router)
    app.include_router(runs.router)
    app.include_router(backtests.router)
    app.include_router(market.router)
    return app


app = create_app()
